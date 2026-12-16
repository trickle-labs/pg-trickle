"""Attest an exploratory package and running image; this is not release qualification."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import candidate_provenance, release_install_attestation


IDENTITY_SQL = (
    "SELECT pg_catalog.json_build_object('system_identifier', "
    "(pg_catalog.pg_control_system()).system_identifier::text, "
    "'postmaster_start_epoch', extract(epoch FROM "
    "pg_catalog.pg_postmaster_start_time())::text)::text"
)


def attest(
    *, package_dir: Path, commit: str, container: str, image_id: str,
    pgvector_version: str, database_identity: dict, build_run_id: str,
    build_run_attempt: str, platform: str = "linux/amd64",
) -> dict:
    """Verify package, image and connected instance on every call.

    The caller must invoke this before and after measurement and retain both
    observations. The package must have been built and its manifest emitted by
    the recorded clean-source build; this function does not prove that build.
    """
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("expected commit must be a full lowercase SHA")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id):
        raise ValueError("expected immutable image ID is required")
    if not re.fullmatch(r"[0-9a-f]{64}", container):
        raise ValueError("full immutable container ID is required")
    if pgvector_version not in ("0.8.7", "1.0.0"):
        raise ValueError("unsupported pgvector version")
    if not re.fullmatch(r"[1-9][0-9]*", build_run_id) or not re.fullmatch(r"[1-9][0-9]*", build_run_attempt):
        raise ValueError("build run ID and attempt are required")
    if not isinstance(database_identity, dict) or not database_identity.get("system_identifier") or not database_identity.get("postmaster_start_epoch"):
        raise ValueError("benchmark database identity is incomplete")

    provenance = candidate_provenance.verify_provenance(
        package_dir=package_dir, expected_commit=commit, expected_platform=platform,
        expected_run_id=build_run_id, expected_run_attempt=build_run_attempt,
        expected_pg_major=18, expected_profile="release", expected_instrumentation="none",
        required_features=["pg18"], forbidden_features=["e2e-unsafe-test-hooks", "pg_test"],
    )
    image_result = candidate_provenance.verify_pgvector_image(
        image=image_id, provenance=provenance, expected_pgvector_version=pgvector_version,
        expected_pg_major=18, platform=platform,
    )
    observed_image = subprocess.run(
        ["docker", "inspect", "--format={{.Image}}", container],
        check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ).stdout.strip()
    if observed_image != image_id:
        raise ValueError("running container image does not match the verified image")
    expected_files = provenance["files"]
    installed = release_install_attestation.installed_files(container, expected_files)
    if installed != expected_files:
        raise ValueError("installed payload differs from verified package")
    observed_identity = json.loads(release_install_attestation.docker_exec(
        container, "psql", "-X", "-U", "postgres", "-d", "postgres", "-Atqc", IDENTITY_SQL,
    ))
    if observed_identity != database_identity:
        raise ValueError("benchmark connection and attested container are different instances")
    return {
        "kind": "exploratory-package-attestation",
        "release_qualification": False,
        "candidate_commit": commit,
        "payload_digest": provenance["payload_digest"],
        "package_provenance": provenance,
        "image_id": image_id,
        "container": container,
        "platform": platform,
        "pgvector_version": image_result["pgvector_version"],
        "database_identity": observed_identity,
        "verified_files": len(expected_files),
    }
