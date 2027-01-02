#!/usr/bin/env python3
"""Run exact TimescaleDB or native PostgreSQL cases from the pinned matrix."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    from scripts.candidate_provenance import (
        verify_pgtrickle_image,
        verify_provenance,
        verify_published_release_payload,
        verify_timescaledb_image,
    )
    from scripts.release_install_attestation import payload_digest
    from scripts.run_release_pgvector_suite import verify_ci_invocation
    from scripts.run_release_suite import machine_case_attempts, machine_summary
    from scripts.timescaledb_compatibility import (
        MATRIX_PATH,
        configuration,
        configuration_for_version,
        configurations_for_tier,
        load_matrix,
        lifecycle_capability_results,
        required_cases,
    )
except ImportError:  # pragma: no cover - direct script invocation
    from candidate_provenance import (
        verify_pgtrickle_image,
        verify_provenance,
        verify_published_release_payload,
        verify_timescaledb_image,
    )
    from release_install_attestation import payload_digest
    from run_release_pgvector_suite import verify_ci_invocation
    from run_release_suite import machine_case_attempts, machine_summary
    from timescaledb_compatibility import (
        MATRIX_PATH,
        configuration,
        configuration_for_version,
        configurations_for_tier,
        load_matrix,
        lifecycle_capability_results,
        required_cases,
    )


ROOT = Path(__file__).resolve().parents[1]
TIMESCALEDB_PERFORMANCE_SMOKE_FIELDS = frozenset(
    {
        "postgres_version",
        "source_rows",
        "logical_chunks",
        "ingest_throughput_rows_per_second",
        "total_refresh_duration_ms",
        "per_batch_refresh_duration_ms",
        "ordinary_rollover_refresh_latency_median_ms",
        "ordinary_rollover_refresh_latency_p95_ms",
        "refresh_strategy_counts",
        "full_refresh_count",
        "maintenance_full_refresh_count",
        "reinitialize_count",
        "change_buffer_rows_initial",
        "change_buffer_rows_peak",
        "change_buffer_rows_final",
        "metadata_observation_duration_ms",
        "consumer_frontiers",
        "source_frontier",
        "consumer_refresh_cadence_batches",
    }
)


def validate_timescaledb_performance_smoke(report: Any) -> None:
    if not isinstance(report, dict):
        raise ValueError("TimescaleDB performance smoke report is incomplete")
    missing = TIMESCALEDB_PERFORMANCE_SMOKE_FIELDS - set(report)
    if missing:
        fields = ", ".join(sorted(missing))
        raise ValueError(f"TimescaleDB performance smoke report is incomplete; missing: {fields}")


def current_platform() -> str:
    value = os.environ.get("DOCKER_PLATFORM") or os.environ.get("DOCKER_DEFAULT_PLATFORM")
    if value:
        return value
    arch = platform.machine().lower()
    if arch in {"x86_64", "amd64"}:
        return "linux/amd64"
    if arch in {"aarch64", "arm64"}:
        return "linux/arm64"
    raise ValueError(f"unsupported test runner architecture: {platform.machine()!r}")


def test_source_identity() -> dict[str, str | None]:
    revision = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, check=False, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    ).stdout.strip() or None
    digest = hashlib.sha256()
    for path in sorted((ROOT / "tests").rglob("*.rs")):
        digest.update(path.relative_to(ROOT).as_posix().encode())
        digest.update(path.read_bytes())
    return {"commit": revision, "tree_sha256": digest.hexdigest()}


def release_suite_cases(config: dict[str, Any], matrix_cases: list[str], qualification_path: str | None) -> list[str]:
    if not qualification_path:
        return matrix_cases
    contract_path = Path(qualification_path)
    if not contract_path.is_absolute():
        contract_path = ROOT / contract_path
    contract = json.loads(contract_path.read_text(encoding="utf-8"))
    version = config.get("timescaledb_version")
    aliases = {config["id"]}
    if version:
        aliases.add(f"timescaledb-{version}")
    else:
        aliases.add("native-postgresql-controls")
    matches = [suite for suite in contract.get("required_suites", []) if suite.get("id") in aliases]
    if len(matches) != 1:
        raise ValueError(
            f"qualification contract must contain exactly one suite for {config['id']}; found {len(matches)}"
        )
    declared = matches[0].get("required_cases")
    if not isinstance(declared, list) or not declared or len(declared) != len(set(declared)):
        raise ValueError(f"qualification contract suite {matches[0]['id']} has missing or duplicate required cases")
    if declared != matrix_cases:
        raise ValueError(f"qualification contract suite {matches[0]['id']} case selection differs from the matrix")
    return declared


def validate_observed_cases(required: list[str], attempts: list[list[dict[str, str]]]) -> list[dict[str, str]]:
    if not required or len(required) != len(set(required)):
        raise ValueError("required test-case selection is empty or contains duplicates")
    if len(attempts) != 1:
        raise ValueError(f"expected exactly one zero-retry test attempt, observed {len(attempts)}")
    observed = attempts[0]
    ids = [case.get("id") for case in observed]
    if len(ids) != len(set(ids)) or set(ids) != set(required):
        missing = sorted(set(required) - set(ids))
        extra = sorted(set(ids) - set(required))
        raise ValueError(f"required test report is incomplete or duplicated; missing={missing}, extra={extra}")
    failed = [case for case in observed if case.get("status") != "passed"]
    if failed:
        raise ValueError(f"required cases failed, skipped, or were not observed: {failed}")
    return observed


def machine_test_counts(output: str, command: list[str]) -> dict[str, int]:
    summary = machine_summary(output)
    if summary is None:
        raise ValueError("missing machine-readable nextest summary")
    passed, failed, skipped = summary
    if "--run-ignored" in command:
        skipped = 0
    return {"passed": passed, "failed": failed, "skipped": skipped}


def validate_machine_test_counts(counts: dict[str, int], observed: list[dict[str, str]]) -> dict[str, int]:
    expected = {"passed": len(observed), "failed": 0, "skipped": 0}
    if counts != expected:
        raise ValueError(f"machine-readable test counts disagree with selected cases: expected {expected}, got {counts}")
    return counts


def validate_installation_attestations(
    path: Path,
    *,
    candidate_commit: str,
    artifact_digest: str,
    expected_image_id: str,
    package_provenance: dict[str, Any],
    expected_postgres_version: str,
) -> int:
    if not path.is_file():
        raise ValueError("missing installed-package attestation report")
    observations = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(observations, list) or not observations:
        raise ValueError("installed-package attestation report is empty or malformed")
    files = package_provenance.get("files")
    digest = package_provenance.get("package_payload_sha256")
    if not isinstance(files, list) or digest != payload_digest(files):
        raise ValueError("candidate package provenance payload is incomplete")
    for observation in observations:
        if not isinstance(observation, dict):
            raise ValueError("installed-package attestation contains a malformed observation")
        server = observation.get("server")
        image = observation.get("image")
        match = re.search(r"(?:PostgreSQL\s+)?(\d+\.\d+)", str(server.get("server_version")) if isinstance(server, dict) else "")
        if (
            observation.get("candidate_commit") != candidate_commit
            or observation.get("artifact_digest") != artifact_digest
            or observation.get("payload_digest") != digest
            or observation.get("installed_payload_digest") != digest
            or observation.get("candidate_files") != files
            or observation.get("installed_files") != files
            or not isinstance(server, dict)
            or server.get("fresh_postmaster") is not True
            or not isinstance(match, re.Match)
            or match.group(1) != expected_postgres_version
            or not isinstance(image, dict)
            or image.get("expected") != expected_image_id
            or image.get("observed") != expected_image_id
        ):
            raise ValueError("installed-package attestation does not match the selected package, image, or PostgreSQL version")
    return len(observations)


def image_identity(config: dict[str, Any], image: str, expected_platform: str) -> dict[str, Any]:
    completed = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{json .}}", image],
        cwd=ROOT,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"could not inspect E2E image {image}: {completed.stderr.strip()}")
    try:
        inspected = json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        raise ValueError(f"Docker returned an incomplete image identity for {image}") from error
    actual_platform = f"{inspected.get('Os')}/{inspected.get('Architecture')}"
    if actual_platform != expected_platform:
        raise ValueError(f"E2E image platform mismatch: expected {expected_platform}, got {actual_platform}")
    labels = inspected.get("Config", {}).get("Labels") or {}
    label_name = (
        "com.pgtrickle.timescaledb.base-image"
        if config["kind"] == "timescaledb"
        else "com.pgtrickle.postgres.base-image"
    )
    if labels.get(label_name) != config["base_image"]:
        raise ValueError(
            f"E2E image base provenance mismatch for {config['id']}: "
            f"expected {config['base_image']!r}, got {labels.get(label_name)!r}"
        )
    pg_version = subprocess.run(
        ["docker", "run", "--rm", "--platform", expected_platform, "--entrypoint", "pg_config", image, "--version"],
        cwd=ROOT,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if pg_version.returncode != 0:
        raise RuntimeError(f"could not verify PostgreSQL version in {image}: {pg_version.stderr.strip()}")
    match = re.search(r"PostgreSQL\s+(\d+\.\d+)", pg_version.stdout)
    if not match or match.group(1) != config["postgres_version"]:
        raise ValueError(
            f"installed PostgreSQL version mismatch for {config['id']}: "
            f"expected {config['postgres_version']}, got {pg_version.stdout.strip()!r}"
        )
    timescaledb_absent = None
    if config["kind"] == "postgres":
        extension_files = subprocess.run(
            [
                "docker", "run", "--rm", "--platform", expected_platform,
                "--entrypoint", "sh", image, "-ec",
                'test ! -e "$(pg_config --sharedir)/extension/timescaledb.control" '
                '&& test ! -e "$(pg_config --pkglibdir)/timescaledb.so"',
            ],
            cwd=ROOT,
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if extension_files.returncode != 0:
            raise ValueError(
                f"TimescaleDB extension files are present or could not be checked in {image}: "
                f"{extension_files.stderr.strip()}"
            )
        timescaledb_absent = True
    return {
        "image": image,
        "image_id": inspected.get("Id"),
        "repo_digests": inspected.get("RepoDigests", []),
        "platform": actual_platform,
        "base_image": config["base_image"],
        "base_image_platform_digest": config["base_image_arch_digests"].get(expected_platform),
        "postgres_version_observed": pg_version.stdout.strip(),
        "timescaledb_absent": timescaledb_absent,
    }


def verify_candidate_image(config: dict[str, Any], image: str, package_dir: Path, expected_platform: str) -> dict[str, Any]:
    provenance_path = package_dir / "candidate-provenance.json"
    if not package_dir.is_dir():
        raise ValueError(f"candidate package directory is missing: {package_dir}")
    expected_commit = os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT") or os.environ.get("GITHUB_SHA")
    if provenance_path.is_file():
        with provenance_path.open(encoding="utf-8") as source:
            declared_provenance = json.load(source)
        provenance = verify_provenance(
            package_dir=package_dir,
            expected_commit=expected_commit,
            expected_run_id=os.environ.get("PGT_EXPECTED_RUN_ID"),
            expected_run_attempt=os.environ.get("PGT_EXPECTED_RUN_ATTEMPT"),
            expected_platform=expected_platform,
            expected_pg_major=18,
            expected_profile="release",
            expected_instrumentation="none",
            required_features=["pg18"],
            forbidden_features=["e2e-unsafe-test-hooks", "pg_test"],
        )
        if provenance.get("candidate_commit") != declared_provenance.get("candidate_commit"):
            raise ValueError("candidate-provenance.json changed during verification")
    else:
        archive_text = os.environ.get("PGT_RELEASE_CANDIDATE_ARCHIVE")
        archive_digest = os.environ.get("PGT_RELEASE_ARTIFACT_SHA256")
        if not expected_commit or not archive_text or not archive_digest:
            raise ValueError("candidate provenance or verified published-release archive identity is required")
        provenance = verify_published_release_payload(
            package_dir=package_dir,
            archive_path=Path(archive_text),
            expected_commit=expected_commit,
            expected_archive_sha256=archive_digest,
        )
        if provenance.get("platform") != expected_platform:
            raise ValueError(
                f"published release package platform mismatch: expected {expected_platform}, "
                f"got {provenance.get('platform')}"
            )
    if config["kind"] == "timescaledb":
        result = verify_timescaledb_image(
            image=image,
            provenance=provenance,
            expected_timescaledb_version=config["timescaledb_version"],
            platform=expected_platform,
        )
    else:
        result = verify_pgtrickle_image(image=image, provenance=provenance, platform=expected_platform)
    return {
        "candidate_commit": provenance.get("candidate_commit"),
        "provenance_kind": provenance.get("provenance_kind", "candidate-provenance"),
        "release_archive_sha256": provenance.get("archive_sha256"),
        "package_payload_sha256": provenance.get("payload_digest"),
        "files": provenance.get("files"),
        "installed_extension_version": (
            result.get("timescaledb_version") if config["kind"] == "timescaledb"
            else result.get("pg_trickle_version")
        ),
        "verified_files": result["verified_files"],
    }


def _write_report(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() or path.is_symlink():
        raise FileExistsError(f"refusing to overwrite qualification report: {path}")
    with path.open("x", encoding="utf-8") as output:
        output.write(json.dumps(report, indent=2, sort_keys=True) + "\n")


def stage_pg_trickle_upgrade_source(report_dir: Path, platform_name: str) -> tuple[Path, dict[str, str]]:
    assets = {
        "linux/amd64": (
            "pg_trickle-0.110.0-pg18-linux-amd64.tar.gz",
            "0fcd8bf532fa30d05d67a77f184b5da6be7a633b53f141f2599326ba09062a2f",
        ),
        "linux/arm64": (
            "pg_trickle-0.110.0-pg18-linux-arm64.tar.gz",
            "4f2aac90e52d4f786ef265b3c4da500c9d05b1ded0038d795738664d89da6141",
        ),
    }
    try:
        asset, expected_sha256 = assets[platform_name]
    except KeyError as error:
        raise ValueError(f"no verified v0.110.0 upgrade package for {platform_name}") from error

    input_dir = report_dir / "upgrade-input"
    if input_dir.exists():
        raise FileExistsError(f"refusing to overwrite historical package evidence: {input_dir}")
    input_dir.mkdir(parents=True)
    archive_path = input_dir / asset
    url = f"https://github.com/trickle-labs/pg-trickle/releases/download/v0.110.0/{asset}"
    with urllib.request.urlopen(url, timeout=60) as response, archive_path.open("xb") as archive:
        while chunk := response.read(1024 * 1024):
            archive.write(chunk)
    digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    if digest != expected_sha256:
        raise ValueError(f"published v0.110.0 package digest mismatch: expected {expected_sha256}, got {digest}")

    package_dir = input_dir / "package"
    package_dir.mkdir()
    subprocess.run(
        ["tar", "xzf", str(archive_path), "-C", str(package_dir), "--strip-components=1"],
        cwd=ROOT,
        check=True,
    )
    library = package_dir / "lib/pg_trickle.so"
    control = package_dir / "extension/pg_trickle.control"
    if not library.is_file() or not control.is_file() or "default_version = '0.110.0'" not in control.read_text(encoding="utf-8"):
        raise ValueError("verified v0.110.0 package does not contain its expected library and control file")
    return package_dir, {
        "version": "0.110.0",
        "asset": asset,
        "url": url,
        "archive_sha256": digest,
    }


def run_configuration(
    *,
    matrix: dict[str, Any],
    config: dict[str, Any],
    report_root: Path,
) -> int:
    expected_cases = release_suite_cases(
        config,
        required_cases(matrix, config),
        os.environ.get("PGT_QUALIFICATION_PATH"),
    )
    if not expected_cases:
        raise ValueError(f"{config['id']}: empty test selection")
    image = config["e2e_image"]
    requested_image = os.environ.get("PGS_E2E_IMAGE")
    legacy_image = f"pg_trickle_e2e_timescaledb:{config['timescaledb_version']}" if config["kind"] == "timescaledb" else None
    if requested_image and requested_image != image and requested_image != legacy_image:
        raise ValueError(f"selected E2E image does not match the matrix: expected {image}, got {requested_image}")
    image = requested_image or image
    platform_name = current_platform()
    if platform_name not in config["supported_architectures"]:
        raise ValueError(f"{config['id']}: unsupported runner architecture {platform_name}")

    package_dir_text = os.environ.get("PGT_EXTENSION_DIR")
    if not package_dir_text:
        raise ValueError("PGT_EXTENSION_DIR is required to verify the installed candidate package")
    package_dir = Path(package_dir_text)
    package_proof = verify_candidate_image(config, image, package_dir, platform_name)
    base_proof = image_identity(config, image, platform_name)
    package_archive = os.environ.get("PGT_RELEASE_CANDIDATE_ARCHIVE")
    package_sha256 = None
    if package_archive:
        archive_path = Path(package_archive)
        if not archive_path.is_file():
            raise ValueError(f"candidate package archive is missing: {archive_path}")
        package_sha256 = hashlib.sha256(archive_path.read_bytes()).hexdigest()
        declared_archive_digest = os.environ.get("PGT_RELEASE_ARTIFACT_SHA256")
        if declared_archive_digest and package_sha256 != declared_archive_digest:
            raise ValueError("candidate package archive SHA-256 differs from release qualification identity")
    artifact_digest = package_sha256 or str(package_proof["package_payload_sha256"])

    release_machine = os.environ.get("PGT_RELEASE_MACHINE_FORMAT") == "1"
    report_dir = report_root / config["id"]
    report_dir.mkdir(parents=True, exist_ok=True)
    report_path = report_dir / "qualification.json"
    log_path = report_dir / "execution.log"
    if report_path.exists() or report_path.is_symlink() or log_path.exists() or log_path.is_symlink():
        raise FileExistsError(f"refusing to overwrite first-attempt evidence in {report_dir}")

    binaries = sorted({case.split("::", 1)[0] for case in expected_cases})
    expression = " | ".join(
        f"(binary(={binary}) & test(={case.split('::', 1)[1]}))"
        for case in expected_cases
        for binary in (case.split("::", 1)[0],)
    )
    command = ["bash", "scripts/run_e2e_tests.sh", "--run-ignored", "all", "--no-tests", "fail"]
    if release_machine:
        command.extend(["--retries", "0", "--test-threads", "2"])
    else:
        command.extend(["--profile", "ci", "--retries", "0", "--test-threads", "2"])
    for binary in binaries:
        command.extend(["--test", binary])
    command.extend(["-E", expression])

    env = os.environ.copy()
    env["PGS_E2E_IMAGE"] = image
    env["PGS_E2E_PLATFORM"] = platform_name
    env["PGT_RELEASE_CANDIDATE_COMMIT"] = str(package_proof["candidate_commit"])
    env["PGT_RELEASE_ARTIFACT_ID"] = config["id"]
    env["PGT_RELEASE_ARTIFACT_SHA256"] = artifact_digest
    env["PGT_RELEASE_PLATFORM"] = platform_name
    env["PGT_RELEASE_BUILD_KIND"] = "exact-release"
    env["PGT_RELEASE_FEATURE_SCOPE"] = "default-release"
    env["PGT_RELEASE_EXPECTED_IMAGE_ID"] = str(base_proof["image_id"])
    env["PGT_RELEASE_ATTESTATION_PATH"] = str(report_dir / "installation.json")
    performance_path = report_dir / "performance-smoke.json"
    env["PGT_TIMESCALEDB_SMOKE_PATH"] = str(performance_path)
    policy_evidence_path = report_dir / "autonomous-policy-evidence.json"
    env["PGT_TIMESCALEDB_POLICY_EVIDENCE_PATH"] = str(policy_evidence_path)
    env["PGT_RELEASE_MIN_POSTMASTER_START_EPOCH"] = str(time.time())
    env["PGT_EXPECTED_POSTGRES_VERSION"] = config["postgres_version"]
    historical_package = None
    legacy_upgrade_cases = {
        "e2e_timescaledb_recovery_tests::test_timescaledb_pg_trickle_upgrade_from_v01100_preserves_pending_cdc",
        "e2e_timescaledb_recovery_tests::test_timescaledb_pg_trickle_upgrade_from_v01100_timescaledb_first",
    }
    if legacy_upgrade_cases.intersection(expected_cases):
        historical_dir, historical_package = stage_pg_trickle_upgrade_source(report_dir, platform_name)
        env["PGS_UPGRADE_HISTORICAL_DIR"] = str(historical_dir)
    if config["kind"] == "timescaledb":
        env["TIMESCALEDB_EXPECTED_VERSION"] = config["timescaledb_version"]
    else:
        env.pop("TIMESCALEDB_EXPECTED_VERSION", None)
    if not release_machine:
        env["PGT_TEST_REPORT_DIR"] = str(report_dir / "test-reports")
        env["PGT_TEST_REPORT_LABEL"] = f"timescaledb-{config['id']}"
        env["PGT_TEST_REPORT_ATTEMPT"] = "1"
    test_report_dir = report_dir / "test-reports"
    before_reports = set((test_report_dir / "invocations").glob("*.meta.json")) if test_report_dir.exists() else set()

    output_parts: list[str] = []
    with log_path.open("x", encoding="utf-8") as log_file:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        assert process.stdout is not None
        for chunk in iter(lambda: process.stdout.read1(64 * 1024), b""):
            decoded = chunk.decode("utf-8", errors="replace")
            log_file.write(decoded)
            log_file.flush()
            output_parts.append(decoded)
            sys.stdout.write(decoded)
            sys.stdout.flush()
        return_code = process.wait()
    output = "".join(output_parts)

    observed_cases: list[dict[str, str]] = []
    report_error: str | None = None
    test_counts: dict[str, int] = {"passed": 0, "failed": 0, "skipped": 0}
    performance_smoke: dict[str, Any] | None = None
    autonomous_policy_evidence: dict[str, Any] | None = None
    try:
        if release_machine:
            attempts = machine_case_attempts(output, expected_cases)
            if len(attempts) == 1:
                observed_cases = attempts[0]
            summary = machine_summary(output)
            if summary is not None:
                test_counts = machine_test_counts(output, command)
        if return_code != 0:
            raise ValueError(f"test command failed with exit code {return_code}")
        installation_count = validate_installation_attestations(
            Path(env["PGT_RELEASE_ATTESTATION_PATH"]),
            candidate_commit=str(package_proof["candidate_commit"]),
            artifact_digest=artifact_digest,
            expected_image_id=str(base_proof["image_id"]),
            package_provenance=package_proof,
            expected_postgres_version=config["postgres_version"],
        )
        if release_machine:
            observed_cases = validate_observed_cases(expected_cases, attempts)
            if summary is None:
                raise ValueError("missing machine-readable nextest summary")
            test_counts = validate_machine_test_counts(test_counts, observed_cases)
        else:
            verify_ci_invocation(
                test_report_dir,
                before_reports,
                expected_cases,
                env["PGT_TEST_REPORT_LABEL"],
                suite_name="TimescaleDB compatibility",
            )
            reports = list((report_dir / "test-reports" / "invocations").glob("*.meta.json"))
            if len(reports) != 1:
                raise ValueError(f"expected one immutable test report, observed {len(reports)}")
            invocation = json.loads(reports[0].read_text(encoding="utf-8"))
            observed_cases = invocation["observed_cases"]
            test_counts = {
                "passed": len(observed_cases),
                "failed": 0,
                "skipped": 0,
            }
        smoke_case = "e2e_timescaledb_tests::test_timescaledb_chunk_rollover_ingest_refresh_smoke"
        if config["kind"] == "timescaledb" and smoke_case in expected_cases:
            if not performance_path.is_file():
                raise ValueError("missing TimescaleDB performance smoke report")
            performance_smoke = json.loads(performance_path.read_text(encoding="utf-8"))
            validate_timescaledb_performance_smoke(performance_smoke)
        policy_case = (
            "e2e_timescaledb_tests::"
            "test_timescaledb_autonomous_retention_and_columnstore_policies_recover_consumers"
        )
        if config["kind"] == "timescaledb" and policy_case in expected_cases:
            if not policy_evidence_path.is_file():
                raise ValueError("missing autonomous TimescaleDB policy evidence")
            policy_evidence = json.loads(policy_evidence_path.read_text(encoding="utf-8"))
            if not isinstance(policy_evidence, dict):
                raise ValueError("autonomous TimescaleDB policy evidence is malformed")
            autonomous_policy_evidence = policy_evidence
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as error:
        report_error = str(error)

    status = "passed" if report_error is None else "failed"
    report = {
        "schema_version": 1,
        "scope": "TimescaleDB compatibility configuration; not release readiness",
        "configuration_id": config["id"],
        "kind": config["kind"],
        "postgres_version_expected": config["postgres_version"],
        "timescaledb_version_expected": config["timescaledb_version"],
        "source_commit": os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT") or os.environ.get("GITHUB_SHA"),
        "test_source": test_source_identity(),
        "package_archive_sha256": package_sha256 or os.environ.get("PGT_RELEASE_ARTIFACT_SHA256"),
        "package_provenance": package_proof,
        "historical_upgrade_source": historical_package,
        "installation_attestation_count": installation_count if report_error is None else 0,
        "image": base_proof,
        "runner": {
            "os": os.environ.get("RUNNER_OS", platform.system()),
            "architecture": os.environ.get("RUNNER_ARCH", platform.machine()),
            "platform": platform_name,
        },
        "command": command,
        "required_cases": expected_cases,
        "excluded_cases": [],
        "observed_cases": observed_cases,
        "lifecycle_capabilities": lifecycle_capability_results(
            matrix,
            config,
            observed_cases,
            suite_passed=status == "passed",
        ),
        "counts": test_counts,
        "performance_smoke": performance_smoke,
        "autonomous_policy_evidence": autonomous_policy_evidence,
        "retry_count": 0,
        "status": status,
        "exit_code": return_code,
        "failure": report_error,
        "log": str(log_path),
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    _write_report(report_path, report)
    print(f"TimescaleDB compatibility report: {report_path}")
    return 0 if status == "passed" else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--configuration-id")
    selection.add_argument("--all", action="store_true")
    selection.add_argument("--tier", choices=("A", "B", "C"))
    parser.add_argument("version", nargs="?", help="legacy TimescaleDB version selector, such as 2.32.3")
    parser.add_argument("--matrix", type=Path, default=MATRIX_PATH)
    parser.add_argument("--report-dir", type=Path)
    args = parser.parse_args(argv)
    if args.version and (args.configuration_id or args.all or args.tier):
        parser.error("legacy version selector cannot be combined with another selection")
    if not args.version and not (args.configuration_id or args.all or args.tier):
        parser.error("select a configuration ID, --all, or --tier")

    matrix = load_matrix(args.matrix)
    if args.version:
        selected = [configuration_for_version(matrix, args.version)["id"]]
    elif args.configuration_id:
        selected = [configuration(matrix, args.configuration_id)["id"]]
    elif args.tier:
        selected = configurations_for_tier(matrix, args.tier)
    else:
        selected = [config["id"] for config in matrix["configurations"]]

    if args.report_dir:
        report_root = args.report_dir if args.report_dir.is_absolute() else ROOT / args.report_dir
    elif os.environ.get("PGT_TEST_REPORT_DIR"):
        report_root = Path(os.environ["PGT_TEST_REPORT_DIR"])
    else:
        report_root = ROOT / "qualification-logs/timescaledb-compatibility"

    failed = 0
    for config_id in selected:
        config = configuration(matrix, config_id)
        print(f"=== TimescaleDB compatibility configuration: {config_id} ===", flush=True)
        try:
            failed |= run_configuration(matrix=matrix, config=config, report_root=report_root)
        except (OSError, ValueError, RuntimeError, KeyError, json.JSONDecodeError) as error:
            print(f"ERROR: {config_id}: {error}", file=sys.stderr, flush=True)
            failed = 1
            failure_dir = report_root / config_id
            failure_dir.mkdir(parents=True, exist_ok=True)
            log_path = failure_dir / "execution.log"
            with log_path.open("a", encoding="utf-8") as log:
                log.write(f"PRE-FLIGHT FAILURE: {error}\n")
            report_path = failure_dir / "qualification.json"
            if not report_path.exists() and not report_path.is_symlink():
                cases = required_cases(matrix, config)
                _write_report(report_path, {
                    "schema_version": 1,
                    "scope": "TimescaleDB compatibility configuration; not release readiness",
                    "configuration_id": config_id,
                    "kind": config["kind"],
                    "postgres_version_expected": config["postgres_version"],
                    "timescaledb_version_expected": config["timescaledb_version"],
                    "source_commit": os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT") or os.environ.get("GITHUB_SHA"),
                    "test_source": test_source_identity(),
                    "package_archive_sha256": os.environ.get("PGT_RELEASE_ARTIFACT_SHA256"),
                    "package_provenance": None,
                    "image": None,
                    "runner": {
                        "os": os.environ.get("RUNNER_OS", platform.system()),
                        "architecture": os.environ.get("RUNNER_ARCH", platform.machine()),
                    },
                    "command": [],
                    "required_cases": cases,
                    "observed_cases": [],
                    "lifecycle_capabilities": lifecycle_capability_results(
                        matrix,
                        config,
                        [],
                        suite_passed=False,
                    ),
                    "excluded_cases": [],
                    "counts": {"passed": 0, "failed": 0, "skipped": 0},
                    "performance_smoke": None,
                    "retry_count": 0,
                    "status": "failed",
                    "exit_code": 1,
                    "failure_phase": "preflight",
                    "failure": str(error),
                    "log": str(log_path),
                    "completed_at_utc": datetime.now(timezone.utc).isoformat(),
                })
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
