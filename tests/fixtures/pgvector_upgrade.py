#!/usr/bin/env python3
"""Exercise a real pgvector 0.8.7 -> 1.0.0 upgrade on one disposable volume."""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent
SOURCE = "pg_trickle_e2e_pgvector:0.8.7"
TARGET = "pg_trickle_e2e_pgvector:1.0.0"


def docker(*args: str, sql: str | None = None, check: bool = True) -> str:
    result = subprocess.run(
        ["docker", *args],
        input=sql,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=180,
        check=False,
    )
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]} failed ({result.returncode}): {result.stdout}")
    return result.stdout.strip()


def query(container: str, sql: str) -> str:
    return docker(
        "exec", "-e", "LC_ALL=C", container, "psql", "-X", "-qAt",
        "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "postgres", "-c", sql,
    )


def run_fixture(container: str, name: str) -> str:
    output = docker(
        "exec", "-i", "-e", "LC_ALL=C", container, "psql", "-X", "-At",
        "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "postgres",
        sql=(FIXTURES / name).read_text(encoding="utf-8"),
    )
    print(output, flush=True)
    return output


def start(image: str, volume: str) -> str:
    args = ["run", "-d", "--pull", "never", "--shm-size=1g",
            "-e", "POSTGRES_PASSWORD=postgres", "-e", "POSTGRES_DB=postgres",
            "-v", f"{volume}:/var/lib/postgresql", "--label", "com.pgtrickle.test=true",
            "--label", "com.pgtrickle.suite=full-e2e"]
    if run_id := os.environ.get("PGT_E2E_RUN_ID"):
        args.extend(["--label", f"com.pgtrickle.run-id={run_id}"])
    if platform := os.environ.get("PGS_E2E_PLATFORM"):
        args.extend(["--platform", platform])
    return docker(*args, image, "postgres", "-c", "pg_trickle.enabled=off")


def wait_ready(container: str) -> None:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            # The entrypoint's temporary init server does not listen on TCP.
            docker("exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres")
            if query(container, "SELECT 1") == "1":
                return
        except RuntimeError:
            pass
        time.sleep(1)
    raise RuntimeError("PostgreSQL did not become ready")


def identity(container: str, version: str) -> tuple[str, str, str, str]:
    actual = query(container, "SELECT default_version FROM pg_available_extensions WHERE name='vector'")
    if actual != version:
        raise RuntimeError(f"wrong pgvector image: expected {version}, got {actual!r}")
    pg = query(container, "SHOW server_version")
    if not pg.startswith("18."):
        raise RuntimeError(f"wrong PostgreSQL version: {pg}")
    vector_sha = docker("exec", container, "sha256sum", "/usr/lib/postgresql/18/lib/vector.so").split()[0]
    trickle_sha = docker("exec", container, "sha256sum", "/usr/lib/postgresql/18/lib/pg_trickle.so").split()[0]
    server_start = query(container, "SELECT pg_postmaster_start_time()::text")
    print(f"PGT_ACTUAL_POSTGRESQL_VERSION={pg}", flush=True)
    print(f"pgvector={actual} vector.so={vector_sha} pg_trickle.so={trickle_sha} postmaster={server_start}", flush=True)
    if os.environ.get("PGT_RELEASE_ATTESTATION_PATH"):
        subprocess.run(
            [sys.executable, str(ROOT / "scripts/release_install_attestation.py"),
             "--container", container, "--candidate-root", os.environ["PGT_EXTENSION_DIR"],
             "--output", os.environ["PGT_RELEASE_ATTESTATION_PATH"]],
            check=True, timeout=180,
        )
    return pg, vector_sha, trickle_sha, server_start


def verify_notifications(output: str) -> None:
    payloads = re.findall(
        r'Asynchronous notification "pgvector_upgrade_crossing" with payload "(.*)" received from server process with PID \d+\.',
        output,
    )
    events = [(p["entered"], p["exited"]) for p in map(json.loads, payloads)]
    if events != [(1, 0), (0, 1), (0, 1)]:
        raise AssertionError(f"unexpected post-upgrade membership crossings: {events!r}")


def main() -> None:
    for image in (SOURCE, TARGET):
        print(f"{image} image ID: {docker('image', 'inspect', '--format', '{{.Id}}', image)}", flush=True)
    volume = docker("volume", "create", "--label", "com.pgtrickle.test=true")
    container = None
    try:
        container = start(SOURCE, volume)
        wait_ready(container)
        old_pg, old_vector, old_trickle, old_start = identity(container, "0.8.7")
        run_fixture(container, "pgvector_upgrade_before.sql")
        docker("stop", "--time", "30", container)
        docker("rm", container)
        container = None

        container = start(TARGET, volume)
        wait_ready(container)
        pg, vector, trickle, server_start = identity(container, "1.0.0")
        if pg != old_pg or trickle != old_trickle or vector == old_vector or server_start == old_start:
            raise AssertionError("expected the same PostgreSQL and pg_trickle package, a new vector binary and fresh postmaster")
        verify_notifications(run_fixture(container, "pgvector_upgrade_after.sql"))
        print("pgvector 0.8.7 -> 1.0.0 upgrade witness passed", flush=True)
    except BaseException:
        if container:
            print(docker("logs", "--tail", "100", container, check=False), file=sys.stderr)
        raise
    finally:
        if container:
            docker("rm", "-f", container, check=False)
        docker("volume", "rm", volume, check=False)


def terminate(_signum: int, _frame: object) -> None:
    raise SystemExit("pgvector upgrade witness interrupted")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    main()
