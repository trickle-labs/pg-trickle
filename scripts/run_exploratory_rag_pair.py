#!/usr/bin/env python3
"""Run one source-built exploratory RAG pair on one isolated hosted runner."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import build_exploratory_package as builder
import candidate_provenance

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "benchmarks/pgvector"))
import run_release_live_rag as rag

VECTOR_IMAGES = {
    "0.8.7": "pgvector/pgvector:0.8.7-pg18@sha256:c29f30688a9ad961691bdf0ec1650717cc132a5814619d80f80463d6e4c42e47",
    "1.0.0": "pgvector/pgvector:1.0.0-pg18-bookworm@sha256:a4ef0e037c156e06c65a59e5633ef42cb70bf7c4008a48b2d36ebad76aa34784",
}
INHERITED_IMAGE_CONFIG = ("Entrypoint", "Cmd", "Env", "WorkingDir", "StopSignal", "ExposedPorts", "Volumes",
                          "Healthcheck", "Labels", "Shell", "OnBuild")


def write_status(path: Path, status: dict) -> None:
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as output:
        json.dump(status, output, indent=2, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    os.replace(tmp, path)


def logged(command: list[str], log_path: Path, **kwargs) -> None:
    with log_path.open("x", encoding="utf-8") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True, **kwargs)
        try:
            result = process.wait()
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                pass
            try:
                os.killpg(process.pid, 0)
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            raise
        if result:
            raise subprocess.CalledProcessError(result, command)


def build_package(source: Path, commit: str, pg_config: Path, output: Path, harness: str) -> Path:
    command = [sys.executable, str(ROOT / "scripts/build_exploratory_package.py"),
               "--source", str(source), "--commit", commit, "--pg-config", str(pg_config),
               "--output", str(output), "--harness-commit", harness]
    logged(command, output.parent / "build-driver.log", cwd=ROOT)
    status = json.loads((output / "status.json").read_text())
    if status.get("status") != "built":
        raise ValueError("exploratory source build did not complete")
    return Path(status["package"])


def check_runner_idle() -> None:
    running = subprocess.run(["docker", "ps", "-q"], check=True, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
    if running:
        raise ValueError("runner has other active containers")


def capture_host(output: Path) -> None:
    for filename, command in (("host-uname.log", ["uname", "-a"]),
                              ("host-cpu.log", ["lscpu"]),
                              ("docker-version.log", ["docker", "version"])):
        logged(command, output / filename, cwd=ROOT)


def inspect_image(reference: str) -> tuple[str, dict]:
    def inspect(*args: str) -> dict:
        completed = subprocess.run(["docker", "image", "inspect", *args, reference], check=True,
                                   text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        images = json.loads(completed.stdout)
        if not isinstance(images, list) or len(images) != 1 or not isinstance(images[0], dict):
            raise ValueError("image inspection returned unexpected metadata")
        return images[0]

    image = inspect()
    identity = image.get("Id")
    if not isinstance(identity, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", identity):
        raise ValueError("image did not return an immutable image ID")
    platform = image if image.get("Os") == "linux" and image.get("Architecture") == "amd64" else inspect("--platform", "linux/amd64")
    if platform.get("Os") != "linux" or platform.get("Architecture") != "amd64":
        raise ValueError("image is not available for linux/amd64")
    if not isinstance(platform.get("Config"), dict) or not isinstance(platform.get("RootFS", {}).get("Layers"), list):
        raise ValueError("image is missing its runtime configuration or rootfs layers")
    return identity, platform


def verify_image_lineage(parent: dict, child: dict, *, user: str | None) -> dict:
    parent_layers, child_layers = parent["RootFS"]["Layers"], child["RootFS"]["Layers"]
    if not parent_layers or child_layers[:len(parent_layers)] != parent_layers:
        raise ValueError("built image rootfs does not extend the selected parent")
    parent_config, child_config = parent["Config"], child["Config"]
    for key in INHERITED_IMAGE_CONFIG:
        if parent_config.get(key) != child_config.get(key):
            raise ValueError(f"built image changed inherited {key}")
    if child_config.get("User") != user:
        raise ValueError("built image has an unexpected runtime user")
    return {"parent_layers": parent_layers, "child_layers": child_layers,
            "config": {key: child_config.get(key) for key in (*INHERITED_IMAGE_CONFIG, "User")}}


def provision(package: Path, commit: str, version: str, directory: Path, label: str) -> str:
    vector_ref = VECTOR_IMAGES[version]
    if vector_ref not in (ROOT / "tests/build_e2e_pgvector_image.sh").read_text(encoding="utf-8"):
        raise ValueError("the pinned pgvector image does not match the harness build script")
    context = directory / "image-context"
    shutil.copytree(package / "usr/lib/postgresql/18/lib", context / "candidate/lib")
    shutil.copytree(package / "usr/share/postgresql/18/extension", context / "candidate/extension")
    base_tag = f"pgt-explore-{label}-base:local"
    vector_tag = f"pgt-explore-{label}-vector:local"
    logged(["docker", "pull", "--platform", "linux/amd64", "postgres:18.6"], directory / "image-postgres-pull.log", cwd=ROOT)
    postgres_id, postgres_image = inspect_image("postgres:18.6")
    digests = postgres_image.get("RepoDigests", [])
    matches = {value for value in digests if isinstance(value, str)
               and re.fullmatch(r"(?:docker\.io/library/)?postgres@sha256:[0-9a-f]{64}", value)} if isinstance(digests, list) else set()
    if len(matches) != 1:
        raise ValueError("PostgreSQL image lacks an unambiguous repository digest")
    postgres_ref = matches.pop()
    pinned_id, pinned_image = inspect_image(postgres_ref)
    if postgres_id != pinned_id or postgres_image["RootFS"]["Layers"] != pinned_image["RootFS"]["Layers"]:
        raise ValueError("PostgreSQL repository digest does not identify the selected image")
    dockerfile = (ROOT / "tests/Dockerfile.release-e2e").read_text(encoding="utf-8")
    base_image_arg = "ARG POSTGRES_BASE_IMAGE=postgres:18.6\nFROM ${POSTGRES_BASE_IMAGE}\n"
    if not dockerfile.startswith(base_image_arg):
        raise ValueError("release image recipe has an unexpected PostgreSQL base")
    pinned_dockerfile = context / "Dockerfile.exploratory"
    with pinned_dockerfile.open("x", encoding="utf-8") as output:
        output.write(dockerfile.replace(base_image_arg, f"FROM {postgres_ref}\n", 1))
    logged(["docker", "build", "--platform", "linux/amd64", "-t", base_tag, "-f", str(pinned_dockerfile), str(context)],
           directory / "image-base.log", cwd=ROOT)
    base_id, base_image = inspect_image(base_tag)
    base_lineage = verify_image_lineage(pinned_image, base_image, user=pinned_image["Config"].get("User"))
    if inspect_image(base_tag)[0] != base_id:
        raise ValueError("base image tag changed before vector build")
    logged(["docker", "build", "--platform", "linux/amd64", "--build-arg", f"PGVECTOR_IMAGE={vector_ref}", "--build-arg",
            f"PGS_E2E_BASE_IMAGE={base_tag}", "-t", vector_tag, "-f",
            str(ROOT / "tests/Dockerfile.e2e-pgvector"), str(ROOT)], directory / "image-vector.log", cwd=ROOT)
    image_id, vector_image = inspect_image(vector_tag)
    if inspect_image(base_tag)[0] != base_id:
        raise ValueError("base image tag changed during vector build")
    vector_lineage = verify_image_lineage(base_image, vector_image, user="postgres")
    image_record = {"status": "unverified", "base_image_id": base_id, "postgres_base_image_id": postgres_id,
                    "postgres_repository_digest": postgres_ref, "base_lineage": base_lineage,
                    "vector_lineage": vector_lineage, "image_id": image_id,
                    "lineage_limit": "layer and inherited config checks do not rule out a transient local tag change",
                    "pgvector_source": vector_ref}
    write_status(directory / "image.json", image_record)
    provenance = candidate_provenance.verify_provenance(
        package_dir=package, expected_commit=commit, expected_run_id=os.environ["GITHUB_RUN_ID"],
        expected_run_attempt=os.environ["GITHUB_RUN_ATTEMPT"], expected_platform="linux/amd64",
        expected_pg_major=18, required_features=["pg18"], forbidden_features=["pg_test", "e2e-unsafe-test-hooks"],
    )
    image_verification = candidate_provenance.verify_pgvector_image(image=image_id, provenance=provenance,
        expected_pgvector_version=version, expected_pg_major=18, platform="linux/amd64")
    image_record.update(status="verified", payload_digest=provenance["payload_digest"], verification=image_verification)
    write_status(directory / "image.json", image_record)
    return image_id


def measure(package: Path, commit: str, image_id: str, version: str, rows: int,
            dimensions: int, directory: Path, label: str) -> None:
    container = f"pgt-explore-{label}"
    container_id = None
    stats = None
    try:
        port = rag.start_database(image_id, container)
        container_id = subprocess.run(
            ["docker", "inspect", "--format={{.Id}}", container], check=True,
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ).stdout.strip()
        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            raise ValueError("running database did not return a full container ID")
        stats = rag.DockerStats(container_id, directory / "docker-stats.jsonl")
        stats.start()
        env = os.environ.copy()
        env.update(rag.connection_environment(port))
        command = [sys.executable, str(ROOT / "benchmarks/pgvector/run_exploratory_rag.py"),
            "--package", str(package), "--commit", commit, "--container", container_id,
            "--image-id", image_id, "--pgvector", version, "--build-run-id", env["GITHUB_RUN_ID"],
            "--build-run-attempt", env["GITHUB_RUN_ATTEMPT"], "--rows", str(rows),
            "--dimensions", str(dimensions), "--output", str(directory / "measurement")]
        logged(command, directory / "case.log", cwd=ROOT, env=env)
    finally:
        original_failure = sys.exc_info()[0] is not None
        cleanup_errors = []
        if stats is not None:
            try:
                stats.stop()
            except Exception as error:
                cleanup_errors.append(f"sampler: {type(error).__name__}: {error}")
        try:
            removed = subprocess.run(["docker", "rm", "-f", container_id or container], check=False,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            if removed.returncode:
                cleanup_errors.append(f"container removal exited {removed.returncode}: {removed.stdout}")
        except OSError as error:
            cleanup_errors.append(f"container removal: {error}")
        try:
            write_status(directory / "cleanup.json", {"errors": cleanup_errors})
        except OSError as error:
            cleanup_errors.append(f"cleanup evidence: {error}")
        if cleanup_errors and not original_failure:
            raise RuntimeError("; ".join(cleanup_errors))
    samples = [json.loads(line) for line in (directory / "docker-stats.jsonl").read_text().splitlines()]
    if not any(sample.get("stats") and not sample.get("error") for sample in samples):
        raise ValueError("measurement has no successful Docker resource sample")
    checkpoint = json.loads((directory / "measurement/checkpoint.json").read_text())
    before = json.loads((directory / "measurement/attestation-before.json").read_text())
    after = json.loads((directory / "measurement/attestation-after.json").read_text())
    observation = before.get("observation") or {}
    provenance = json.loads((package / "candidate-provenance.json").read_text())
    if (checkpoint.get("status") != "complete" or checkpoint.get("release_qualification") is not False
        or checkpoint.get("result_kind") != "exploratory-package-measurement"
        or checkpoint.get("candidate_commit") != commit or checkpoint.get("rows") != rows
        or checkpoint.get("dimensions") != dimensions or len(checkpoint.get("samples", [])) != 3
        or before.get("status") != "verified" or after.get("status") != "verified"
        or before.get("observation") != after.get("observation")
        or observation.get("kind") != "exploratory-package-attestation"
        or observation.get("release_qualification") is not False
        or observation.get("candidate_commit") != commit or observation.get("image_id") != image_id
        or observation.get("pgvector_version") != version or observation.get("package_provenance") != provenance
        or checkpoint.get("package_payload_digest") != provenance.get("payload_digest")
        or checkpoint.get("attestation") != before.get("observation")
        or checkpoint.get("final_attestation") != after.get("observation")):
        raise ValueError("exploratory case did not produce a complete non-release measurement")


def run_pair(args: argparse.Namespace) -> None:
    if args.baseline_commit == args.candidate_commit:
        raise ValueError("baseline and candidate commits must differ")
    output = args.output
    if output.is_symlink():
        raise FileExistsError("pair attempt already exists")
    output = output.resolve()
    if output == ROOT / "target" or not output.is_relative_to(ROOT / "target"):
        raise ValueError("pair attempt must be under the harness target directory")
    output.mkdir(parents=True, exist_ok=False)
    status = {"status": "running", "kind": "exploratory-rag-pair", "release_qualification": False,
              "harness_commit": args.harness_commit, "pgvector": args.pgvector,
              "rows": args.rows, "dimensions": args.dimensions,
              "sides": [{"side": "baseline", "commit": args.baseline_commit, "status": "not_run"},
                        {"side": "candidate", "commit": args.candidate_commit, "status": "not_run"}],
              "attempts": [{"sequence": sequence, "side": side, "status": "not_run"}
                           for sequence, side in enumerate(("baseline", "candidate", "candidate", "baseline"), 1)],
              "github_run_id": os.environ.get("GITHUB_RUN_ID"),
              "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
              "started_at_utc": datetime.now(timezone.utc).isoformat()}
    write_status(output / "status.json", status)
    previous_term = signal.getsignal(signal.SIGTERM)
    def interrupted(_signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise InterruptedError("received SIGTERM")
    signal.signal(signal.SIGTERM, interrupted)
    active_attempt = None
    try:
        capture_host(output)
        prepared = {}
        for entry, (side, source, commit) in zip(status["sides"],
                (("baseline", args.baseline_source, args.baseline_commit),
                 ("candidate", args.candidate_source, args.candidate_commit)), strict=True):
            side_dir = output / side
            side_dir.mkdir()
            entry.update(status="running", preparation_started_at_utc=datetime.now(timezone.utc).isoformat())
            preparation_started = time.monotonic()
            write_status(output / "status.json", status)
            try:
                package = build_package(source, commit, args.pg_config, side_dir / "build", args.harness_commit)
            finally:
                entry["build_elapsed_seconds"] = time.monotonic() - preparation_started
                write_status(output / "status.json", status)
            if side == "candidate":
                first = json.loads((output / "baseline/build/status.json").read_text())
                second = json.loads((side_dir / "build/status.json").read_text())
                for field in ("harness_commit", "pg_config_sha256", "pg_config_version", "tool_versions", "source_cargo_config"):
                    if first.get(field) is None or first.get(field) != second.get(field):
                        raise ValueError(f"paired builds have mismatched {field}")
            label = f"{os.getpid()}-{time.time_ns()}-{side}"
            image_id = provision(package, commit, args.pgvector, side_dir, label)
            if side == "candidate":
                first_image = json.loads((output / "baseline/image.json").read_text())
                second_image = json.loads((side_dir / "image.json").read_text())
                if (not first_image.get("postgres_base_image_id")
                    or first_image.get("postgres_base_image_id") != second_image.get("postgres_base_image_id")):
                    raise ValueError("paired images have different PostgreSQL base images")
            entry.update(package=str(package), image_id=image_id)
            entry["status"] = "prepared"
            write_status(output / "status.json", status)
            prepared[side] = (entry, package, commit, image_id)
        measurements = output / "measurements"
        measurements.mkdir()
        for attempt in status["attempts"]:
            active_attempt = attempt
            side = attempt["side"]
            _, package, commit, image_id = prepared[side]
            attempt_dir = measurements / f"{attempt['sequence']:02d}-{side}"
            attempt.update(status="running", directory=attempt_dir.relative_to(output).as_posix(),
                           started_at_utc=datetime.now(timezone.utc).isoformat())
            write_status(output / "status.json", status)
            attempt_dir.mkdir()
            label = f"{os.getpid()}-{time.time_ns()}-{side}-{attempt['sequence']:02d}"
            check_runner_idle()
            builder.check_harness(args.harness_commit, output)
            measure_started = time.monotonic()
            write_status(output / "status.json", status)
            try:
                measure(package, commit, image_id, args.pgvector, args.rows, args.dimensions, attempt_dir, label)
            except BaseException:
                try:
                    builder.check_harness(args.harness_commit, output)
                except BaseException as harness_error:
                    attempt["post_measurement_harness_error"] = f"{type(harness_error).__name__}: {harness_error}"
                raise
            finally:
                attempt["measurement_elapsed_seconds"] = time.monotonic() - measure_started
                write_status(output / "status.json", status)
            builder.check_harness(args.harness_commit, output)
            attempt["status"] = "complete"
            attempt["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
            write_status(output / "status.json", status)
        active_attempt = None
        status["status"] = "complete"
        status["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
        write_status(output / "status.json", status)
    except BaseException as error:
        status.update(status="failed", error=f"{type(error).__name__}: {error}")
        status["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
        if active_attempt is not None and active_attempt["status"] == "running":
            active_attempt.update(status="failed", error=f"{type(error).__name__}: {error}",
                                  completed_at_utc=datetime.now(timezone.utc).isoformat())
        for entry in status["sides"]:
            if entry["status"] == "running":
                entry["status"] = "failed"
        write_status(output / "status.json", status)
        raise
    finally:
        signal.signal(signal.SIGTERM, previous_term)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for side in ("baseline", "candidate"):
        parser.add_argument(f"--{side}-source", type=Path, required=True)
        parser.add_argument(f"--{side}-commit", required=True)
    parser.add_argument("--harness-commit", required=True)
    parser.add_argument("--pg-config", type=Path, required=True)
    parser.add_argument("--pgvector", choices=tuple(VECTOR_IMAGES), required=True)
    parser.add_argument("--rows", type=int, choices=(10_000, 100_000), required=True)
    parser.add_argument("--dimensions", type=int, choices=(384, 768, 1536), required=True)
    parser.add_argument("--output", type=Path, required=True)
    run_pair(parser.parse_args())
    return 0


if __name__ == "__main__":
    sys.exit(main())
