#!/usr/bin/env python3
"""Measure cross-node shared-volume consistency through the public sandbox API."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import secrets
import subprocess
import time

from drill_client import request, ResponseError, run_guest


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", required=True)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--base-image", required=True, help="guest image containing ktd and Python")
    parser.add_argument("--files-per-writer", type=int, default=128)
    parser.add_argument("--block-kib", type=int, default=256)
    parser.add_argument("--cordon-first", action="store_true",
                        help="temporarily cordon the first writer's node while placing the second writer")
    parser.add_argument("--kubeconfig")
    parser.add_argument("--context")
    args = parser.parse_args()
    if min(args.files_per_writer, args.block_kib) < 1:
        parser.error("both workload sizes must be positive")
    if args.cordon_first and not (args.kubeconfig and args.context):
        parser.error("--cordon-first requires an explicit --kubeconfig and --context")
    return args


def verify_reader(reader, proof, count, expected):
    code = f"""import errno,hashlib,stat
from pathlib import Path
root=Path('/data')/{proof!r}
assert len(list(root.iterdir())) == {2*count}
for lane in range(2):
    h=hashlib.sha256()
    for i in range({count}):
        p=root/f'{{lane}}-{{i}}'
        s=p.stat()
        assert (s.st_uid,s.st_gid,stat.S_IMODE(s.st_mode)) == (1000,1000,0o640)
        h.update(p.read_bytes())
    print(h.hexdigest())
try:
    (root/'readonly-write').touch(exist_ok=False)
except OSError as e:
    assert e.errno == errno.EROFS
else:
    raise RuntimeError('read-only sandbox wrote to shared volume')
"""
    observed = run_guest(args.gateway, reader["sandboxId"], reader["accessToken"], ["python3", "-c", code])
    if observed.splitlines() != expected:
        raise RuntimeError("read-only guest returned different checksums")


def measure(writers, reader, proof):
    count, block = args.files_per_writer, args.block_kib * 1024
    workload = Path(__file__).with_name("volume-workload.py").read_text()

    def write_and_read(lane, box):
        command = ["python3", "-c", workload, str(lane), proof, str(count), str(block)]
        return run_guest(args.gateway, box["sandboxId"], box["accessToken"], command)

    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        runs = [pool.submit(write_and_read, i, box) for i, box in enumerate(writers)]
        observed = [run.result() for run in runs]
    elapsed = time.monotonic() - start
    expected = []
    for lane in range(2):
        checksum = hashlib.sha256()
        for i in range(count):
            checksum.update(hashlib.shake_256(f"{proof}:{lane}:{i}".encode()).digest(block))
        expected.append(checksum.hexdigest())
    if observed != list(reversed(expected)):
        raise RuntimeError("cross-node readers returned different checksums")
    verify_reader(reader, proof, count, expected)
    print(f"{2*count} fsynced renames and peer reads across {writers[0]['currentNodeId']} and "
          f"{writers[1]['currentNodeId']}: {2*count*block} bytes in {elapsed:.2f}s. "
          "Third mount verified all data, ownership, permissions and read-only enforcement.")


def kubectl(*command):
    return subprocess.check_output(["kubectl", "--kubeconfig", args.kubeconfig, "--context", args.context, *command],
                                   text=True, timeout=20).strip()


def run():
    proof = "rwx-" + secrets.token_hex(12)
    ids, boxes = [], []
    headers = {"Authorization": "Bearer " + os.environ["KONTINUE_TENANT_TOKEN"]}
    volume_path = "/v1/volumes/" + proof
    request(args.api, "POST", "/v1/volumes", headers, {"volumeId": proof})
    cordoned = None
    try:
        for i, role in enumerate(("left", "right", "reader")):
            name = proof + "-" + role
            ids.append(name)
            box = request(args.api, "POST", "/v1/sandboxes", headers, {"sandboxId": name, "baseImage": args.base_image,
                          "volumes": [{"volumeId": proof, "mountPath": "/data", "readOnly": role == "reader"}]})
            boxes.append(box)
            node = box["currentNodeId"]
            if i == 0 and args.cordon_first and kubectl("get", "node", node, "-o", "jsonpath={.spec.unschedulable}") != "true":
                cordoned = node
                kubectl("cordon", node)
            if i == 1:
                if cordoned:
                    kubectl("uncordon", cordoned)
                    cordoned = None
                if node == boxes[0]["currentNodeId"]:
                    raise RuntimeError("both writers landed on the same worker; --cordon-first can separate them on a test cluster")
        try:
            request(args.api, "DELETE", volume_path, headers)
        except ResponseError as err:
            if err.status != 409:
                raise
        else:
            raise RuntimeError("the API deleted a mounted volume")
        measure(boxes[:2], boxes[2], proof)
    finally:
        # Release every guest. Preserve the named volume if its payload could not be cleaned.
        errors = []
        if cordoned:
            try:
                kubectl("uncordon", cordoned)
            except Exception as err:
                errors.append(err)
        for name in reversed(ids):
            try:
                request(args.api, "DELETE", "/v1/sandboxes/" + name, headers, missing_ok=True)
            except Exception as err:
                errors.append(err)
        # Close the reader and both writers before unlinking. NFS clients can
        # defer unlinks while those runtimes still hold file handles.
        if boxes and not errors:
            cleaner = proof + "-cleanup"
            try:
                cleanup_box = request(args.api, "POST", "/v1/sandboxes", headers, {"sandboxId": cleaner,
                                      "baseImage": args.base_image, "volumes": [{"volumeId": proof, "mountPath": "/data"}]})
                code = f"""import errno,shutil,time
p='/data/{proof}'
deadline=time.monotonic()+15
while True:
    try:
        shutil.rmtree(p)
        break
    except FileNotFoundError:
        break
    except OSError as e:
        if e.errno not in (errno.ENOTEMPTY,errno.EBUSY) or time.monotonic() >= deadline:
            raise
        time.sleep(.2)
"""
                run_guest(args.gateway, cleaner, cleanup_box["accessToken"], ["python3", "-c", code])
            except Exception as err:
                errors.append(err)
            finally:
                try:
                    request(args.api, "DELETE", "/v1/sandboxes/" + cleaner, headers, missing_ok=True)
                except Exception as err:
                    errors.append(err)
        if not errors:
            request(args.api, "DELETE", volume_path, headers, missing_ok=True)
        if errors:
            raise RuntimeError(f"cleanup for {proof} failed: {errors}")


if __name__ == "__main__":
    args = parse_args()
    run()
