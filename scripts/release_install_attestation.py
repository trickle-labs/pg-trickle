#!/usr/bin/env python3
"""Attest the payload and PostgreSQL process used by one release suite."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from decimal import Decimal, InvalidOperation
from pathlib import Path


PAYLOAD_ROOTS = (
    Path("usr/lib/postgresql/18/lib"),
    Path("usr/share/postgresql/18/extension"),
)


def payload_files(candidate_root: Path) -> list[dict[str, int | str]]:
    files: list[dict[str, int | str]] = []
    for relative_root in PAYLOAD_ROOTS:
        root = candidate_root / relative_root
        if not root.is_dir():
            raise ValueError(f"candidate payload is missing {relative_root}")
        for path in sorted(root.rglob("*")):
            if path.is_symlink() or not path.is_file():
                continue
            data = path.read_bytes()
            files.append(
                {
                    "path": path.relative_to(candidate_root).as_posix(),
                    "bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                }
            )
    if not files:
        raise ValueError("candidate payload has no installed files")
    return files


def payload_digest(files: list[dict[str, int | str]]) -> str:
    encoded = json.dumps(files, separators=(",", ":"), sort_keys=True).encode()
    return hashlib.sha256(encoded).hexdigest()


def source_build_payload_manifest(
    release_payload: object,
    measurement: object,
    candidate_commit: str,
    *,
    expected_upgrade_case: str = "published-v0.109.0-upgrade",
) -> dict[str, object]:
    if not isinstance(release_payload, dict) or not isinstance(release_payload.get("files"), list):
        raise ValueError("release artifact payload manifest is missing")
    if not isinstance(measurement, dict) or measurement.get("candidate_commit") != candidate_commit:
        raise ValueError("source-build evidence is not bound to the release candidate")
    archive = measurement.get("pgxn_archive")
    if (
        measurement.get("source_build") != "passed"
        or not isinstance(archive, dict)
        or not isinstance(archive.get("bytes"), int)
        or isinstance(archive["bytes"], bool)
        or archive["bytes"] <= 0
        or not isinstance(archive.get("sha256"), str)
        or not re.fullmatch(r"[0-9a-f]{64}", archive["sha256"])
    ):
        raise ValueError("PGXN source-build provenance is incomplete")
    expected_cases = {
        "archive-build-and-verification",
        "source-build",
        "fresh-install-smoke",
        expected_upgrade_case,
        "supported-upgrade-matrix",
        "unsupported-source-and-overlay-containment",
    }
    cases = measurement.get("cases")
    case_statuses = {
        item["id"]: item.get("status")
        for item in cases
        if isinstance(item, dict) and isinstance(item.get("id"), str)
    } if isinstance(cases, list) else {}
    if not isinstance(cases, list) or len(case_statuses) != len(cases) or case_statuses != {
        case: "passed" for case in expected_cases
    }:
        raise ValueError("PGXN source-build qualification cases are incomplete")

    source_payload = measurement.get("source_install_payload")
    if not isinstance(source_payload, dict) or not isinstance(source_payload.get("files"), list):
        raise ValueError("PGXN source-install payload manifest is missing")
    release_files = release_payload["files"]
    source_files = source_payload["files"]
    if source_payload.get("sha256") != payload_digest(source_files):
        raise ValueError("PGXN source-install payload digest is invalid")

    def by_path(files: list[object]) -> dict[str, object]:
        output: dict[str, object] = {}
        for item in files:
            if (
                not isinstance(item, dict)
                or not isinstance(item.get("path"), str)
                or not isinstance(item.get("bytes"), int)
                or isinstance(item["bytes"], bool)
                or item["bytes"] < 0
                or not isinstance(item.get("sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"])
                or item["path"] in output
            ):
                raise ValueError("PGXN source-install payload contains an invalid file entry")
            output[item["path"]] = item
        return output

    release_by_path = by_path(release_files)
    source_by_path = by_path(source_files)
    library = "usr/lib/postgresql/18/lib/pg_trickle.so"
    if (
        source_files != sorted(source_files, key=lambda item: item["path"])
        or set(release_by_path) != set(source_by_path)
        or library not in release_by_path
    ):
        raise ValueError("PGXN source-install payload file set differs from the release artifact")
    if any(
        release_by_path[path] != source_by_path[path]
        for path in release_by_path
        if path != library
    ):
        raise ValueError("PGXN source-install SQL payload differs from the release artifact")
    return source_payload


def docker_exec(container: str, *args: str) -> str:
    completed = subprocess.run(
        ["docker", "exec", container, *args],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip() or f"docker exec failed with {completed.returncode}")
    return completed.stdout.strip()


def image_observation(container: str, expected: str) -> dict[str, str]:
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", expected):
        raise ValueError("expected image ID must be an immutable sha256 image ID")
    completed = subprocess.run(
        ["docker", "inspect", "--format={{.Image}}", container],
        check=False, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip() or "cannot inspect container image")
    observed = completed.stdout.strip()
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", observed):
        raise ValueError("container image ID is not an immutable sha256 image ID")
    return {"expected": expected, "observed": observed}


def server_observation(container: str) -> dict[str, object]:
    row = docker_exec(
        container,
        "psql",
        "-U",
        "postgres",
        "-d",
        "postgres",
        "-Atqc",
        "SELECT current_setting('server_version'), "
        "extract(epoch FROM pg_postmaster_start_time()), "
        "current_setting('fsync'), current_setting('synchronous_commit'), "
        "current_setting('full_page_writes'), current_setting('shared_preload_libraries')",
    )
    values = row.split("|")
    if len(values) != 6:
        raise ValueError(f"unexpected PostgreSQL identity response: {row!r}")
    version, start_epoch, fsync, synchronous_commit, full_page_writes, preload = values
    start = float(start_epoch)
    minimum_start = float(os.environ.get("PGT_RELEASE_MIN_POSTMASTER_START_EPOCH", "0"))
    container_id = subprocess.run(
        ["docker", "inspect", "--format={{.Id}}", container],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    ).stdout.strip()
    return {
        "container_id": container_id or container,
        "server_version": version,
        "postmaster_start_epoch": start,
        "postmaster_start_time": start_epoch,
        "minimum_postmaster_start_epoch": minimum_start,
        "fresh_postmaster": start >= minimum_start,
        "settings": {
            "fsync": fsync,
            "synchronous_commit": synchronous_commit,
            "full_page_writes": full_page_writes,
            "shared_preload_libraries": preload,
        },
    }


_INSTALLED_FILE_BATCH_SIZE = 500
_BATCH_MARKER = "---PG_TRICKLE_SHA256---"


def installed_files(container: str, files: list[dict[str, int | str]]) -> list[dict[str, int | str]]:
    if not files:
        return []
    observed: list[dict[str, int | str]] = []
    for start in range(0, len(files), _INSTALLED_FILE_BATCH_SIZE):
        batch = files[start : start + _INSTALLED_FILE_BATCH_SIZE]
        paths: list[str] = []
        for expected in batch:
            relative = str(expected["path"])
            if "\n" in relative or "\0" in relative or "\t" in relative:
                raise ValueError(f"unsupported character in candidate path: {relative!r}")
            paths.append(f"/{relative}")
        output = docker_exec(
            container,
            "sh",
            "-eu",
            "-c",
            f'stat -c "%s\t%F\t%n" -- "$@"\nprintf -- "%s\\n" "{_BATCH_MARKER}"\nsha256sum -- "$@"',
            "release-attest",
            *paths,
        )
        stat_block, sep, sha_block = output.partition(f"\n{_BATCH_MARKER}\n")
        if not sep:
            raise RuntimeError("unexpected batched attestation output missing SHA-256 separator")
        stat_lines = [line for line in stat_block.splitlines() if line]
        sha_lines = [line for line in sha_block.splitlines() if line]
        if len(stat_lines) != len(batch) or len(sha_lines) != len(batch):
            raise RuntimeError(
                f"expected {len(batch)} installed file entries, observed {len(stat_lines)} stat and {len(sha_lines)} sha256 entries"
            )
        for expected, stat_line, sha_line in zip(batch, stat_lines, sha_lines):
            expected_path = f"/{expected['path']}"
            stat_parts = stat_line.split("\t", 2)
            if len(stat_parts) != 3:
                raise RuntimeError(f"unexpected stat line format: {stat_line!r}")
            size_text, file_type, stat_path = stat_parts
            if stat_path != expected_path:
                raise RuntimeError(f"stat path mismatch: expected {expected_path!r}, got {stat_path!r}")
            if file_type not in ("regular file", "regular empty file"):
                raise RuntimeError(f"installed path is not a regular file ({file_type}): {expected_path!r}")
            sha_parts = sha_line.split(None, 1)
            if len(sha_parts) != 2:
                raise RuntimeError(f"unexpected sha256sum line format: {sha_line!r}")
            digest, sha_path = sha_parts
            if sha_path != expected_path:
                raise RuntimeError(f"sha256sum path mismatch: expected {expected_path!r}, got {sha_path!r}")
            observed.append(
                {
                    "path": str(expected["path"]),
                    "bytes": int(size_text),
                    "sha256": digest,
                }
            )
    return observed


def restart_check(previous: list, observation: dict[str, object]) -> dict[str, object]:
    """Compare against the latest observation of the same container."""
    server = observation.get("server")
    if not isinstance(server, dict):
        return {"status": "failed", "reason": "missing server identity"}
    container_id = server.get("container_id")
    matches = [item for item in previous if isinstance(item, dict)
               and isinstance(item.get("server"), dict) and item["server"].get("container_id") == container_id]
    if not isinstance(container_id, str) or not re.fullmatch(r"[0-9a-f]{64}", container_id) or not matches:
        return {"status": "failed", "reason": "missing prior observation for container"}
    prior = matches[-1]
    digest = observation.get("payload_digest")
    if (not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
        or prior.get("payload_digest") != digest
        or prior.get("installed_payload_digest") != prior.get("payload_digest")
        or prior.get("candidate_commit") != observation.get("candidate_commit")
        or prior.get("artifact_digest") != observation.get("artifact_digest")
        or (("image" in prior or "image" in observation) and prior.get("image") != observation.get("image"))
        or ("restart_check" in prior and (not isinstance(prior["restart_check"], dict)
                                          or prior["restart_check"].get("status") != "passed"))):
        return {"status": "failed", "reason": "prior observation does not match verified candidate"}
    before, after = prior["server"].get("postmaster_start_time"), server.get("postmaster_start_time")
    try:
        before_value, after_value = Decimal(str(before)), Decimal(str(after))
        valid = (before_value.is_finite() and after_value.is_finite()
                 and before_value > 0 and after_value > before_value)
    except InvalidOperation:
        valid = False
    return {"status": "passed" if valid else "failed",
            "reason": "new postmaster observed" if valid else "postmaster start time did not advance",
            "previous_start_time": before, "current_start_time": after}


def append_observation(path: Path, observation: dict[str, object], *, require_restart: bool = False) -> bool:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(path.suffix + ".lock").open("a", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        previous = []
        if path.is_file():
            previous = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(previous, list):
                raise ValueError("release installation attestation must contain a list")
        if require_restart:
            observation["restart_check"] = restart_check(previous, observation)
        previous.append(observation)

        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=path.parent, delete=False
            ) as temporary_file:
                temporary_path = Path(temporary_file.name)
                temporary_file.write(json.dumps(previous, indent=2) + "\n")
                temporary_file.flush()
                os.fsync(temporary_file.fileno())
            os.replace(temporary_path, path)
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
        return not require_restart or observation["restart_check"]["status"] == "passed"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", required=True)
    parser.add_argument("--candidate-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--require-new-postmaster", action="store_true")
    args = parser.parse_args()

    expected_image = os.environ.get("PGT_RELEASE_EXPECTED_IMAGE_ID")
    if expected_image is not None and not re.fullmatch(r"[0-9a-f]{64}", args.container):
        raise ValueError("image identity check requires a full immutable container ID")
    files = payload_files(args.candidate_root.resolve())
    digest = payload_digest(files)
    server = server_observation(args.container)
    if expected_image is not None and server.get("container_id") != args.container:
        raise ValueError("server observation returned a different container ID")
    observed = installed_files(args.container, files)
    image = image_observation(args.container, expected_image) if expected_image is not None else None
    image_matches = image is None or image["observed"] == image["expected"]
    if observed != files:
        print("ERROR: installed PostgreSQL payload differs from the candidate payload", file=sys.stderr, flush=True)
    if not image_matches:
        print("ERROR: running container image differs from the expected image", file=sys.stderr, flush=True)
    restart_valid = append_observation(
        args.output.resolve(),
        {
            "candidate_commit": os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT"),
            "artifact_id": os.environ.get("PGT_RELEASE_ARTIFACT_ID"),
            "artifact_digest": os.environ.get("PGT_RELEASE_ARTIFACT_SHA256"),
            "platform": os.environ.get("PGT_RELEASE_PLATFORM"),
            "build_kind": os.environ.get("PGT_RELEASE_BUILD_KIND", "exact-release"),
            "feature_scope": os.environ.get("PGT_RELEASE_FEATURE_SCOPE", "default-release"),
            "payload_digest": digest,
            "installed_payload_digest": payload_digest(observed),
            "candidate_files": files,
            "installed_files": observed,
            "server": server,
            **({"image": image} if image is not None else {}),
        },
        require_restart=args.require_new_postmaster,
    )
    if not restart_valid:
        print("ERROR: post-restart observation did not establish a new postmaster", file=sys.stderr, flush=True)
    return int(observed != files or not restart_valid or not image_matches)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError) as error:
        raise SystemExit(f"release installation attestation failed: {error}")
