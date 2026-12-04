"""Two gVisor guests publish and verify files on the same volume, one lane per guest."""
import hashlib
import os
from pathlib import Path
import sys
import time


def content(lane, index):
    return hashlib.shake_256(f"{proof}:{lane}:{index}".encode()).digest(block_bytes)


lane, proof, file_count, block_bytes = sys.argv[1:]
lane, file_count, block_bytes = int(lane), int(file_count), int(block_bytes)
root = Path("/data") / proof
root.mkdir(exist_ok=True)
peer = 1 - lane
dir_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
checksums = hashlib.sha256()
try:
    for index in range(file_count):
        tmp = root / f".{lane}-{index}.tmp"
        with tmp.open("xb") as f:
            f.write(content(lane, index))
            os.fchmod(f.fileno(), 0o640)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, root / f"{lane}-{index}")
        os.fsync(dir_fd)

        other = root / f"{peer}-{index}"
        deadline = time.monotonic() + 15
        while True:
            try:
                data = other.read_bytes()
                break
            except FileNotFoundError:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"peer publication {index} was never visible") from None
                time.sleep(0.01)
        if data != content(peer, index):
            raise RuntimeError(f"incorrect peer data at publication {index}")
        checksums.update(data)
finally:
    os.close(dir_fd)
print(checksums.hexdigest())
