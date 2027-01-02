"""One non-database preflight. No PostgreSQL command or entrypoint is invoked."""

import hashlib
import json
import shutil
import sys
import time
from pathlib import Path

import docker

from audit import check_trace, offline, require

IMAGE = "sha256:75795e745dd26118f190af57c6b0b9ce23da8b4927c55297572fbc32a7df3473"
SOURCE = "f28cef3e04b97fc7bebab8a1a7d5404912882887"
STRESS = """
set -eu
test -f /out/token
test "$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)" -gt 8388608
for i in {1..8}; do (while :; do :; done) & done
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
for i in {1..25}; do
  dd if=/dev/zero of=/out/pressure bs=65536 count=1 conv=fsync status=none
  sleep .2
done
"""


def main(work, deadline):
    volume = work / "volume"
    require(shutil.disk_usage(work).free > 32*2**30, "host space")
    require(volume.stat().st_dev != work.stat().st_dev and
            16*2**30 < shutil.disk_usage(volume).free <= shutil.disk_usage(volume).total <= 18*2**30,
            "quota")
    with (volume / "token").open("x") as f:
        f.write(work.name)
    print(json.dumps(offline(work / "failed.watch")))
    client = docker.from_env(timeout=10)
    image = client.images.get(IMAGE)
    require(image.id == IMAGE and image.labels["org.opencontainers.image.revision"] == SOURCE
            and image.attrs["Architecture"] == "amd64", "image mismatch")
    print(IMAGE, SOURCE)
    for name in ("watch", "verifier", "window.c", "watch.c"):
        print(hashlib.sha256((work / name).read_bytes()).hexdigest(), name)
    for mode, marker in [("stall", "last<=100*MS"), ("missing", "n>0"),
                         ("lost", "s.seq==i"), ("overflow", "i-r->tail"), ("stress", None)]:
        require(time.time()+30 < deadline, "preflight deadline")
        print(mode, time.time())
        job = ["/bin/bash", "-c", STRESS] if not marker else ["/bin/sleep", "2"]
        container = client.containers.create(
            IMAGE, command=[f"/out/{mode}.bin", mode, *job], entrypoint="/tools/watch",
            network_mode="none", read_only=True, platform="linux/amd64", nano_cpus=10**10,
            mem_limit=6656*2**20, memswap_limit=6656*2**20, shm_size=2**31,
            volumes={str(work): {"bind": "/tools", "mode": "ro"},
                     str(volume): {"bind": "/out", "mode": "rw"}},
            labels={"n1.run": work.name})
        print(container.id)
        try:
            container.start()
            result = container.wait(timeout=20)
            logs = container.logs().decode()
            print(result, logs)
            if marker:
                require(result["StatusCode"] == 92 and marker in logs, "fault not detected as expected")
            else:
                require(result["StatusCode"] == 0, "monitor stress failed")
                print(json.dumps(check_trace((volume / "stress.bin").read_bytes())))
        finally:
            container.reload()
            require(container.labels["n1.run"] == work.name, "lost ownership")
            container.remove(force=True, v=True)
            require(not client.containers.list(all=True, filters={"id": container.id}), "container leak")
            print("removed", container.id, time.time())


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(), float(sys.argv[2]))
