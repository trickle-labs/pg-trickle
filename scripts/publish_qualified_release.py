#!/usr/bin/env python3
"""Fail-closed validation, staging, routing, and provenance for qualified releases."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

if __package__:
    from . import check_upgrade_boundary
    from . import extract_release_notes
    from . import qualification_recovery
    from . import recover_v0_110_0_cnpg as cnpg_recovery
    from . import recover_v0_110_0_release as prior
    from . import release_evidence, release_qualification_plan
else:
    import check_upgrade_boundary
    import extract_release_notes
    import qualification_recovery
    import recover_v0_110_0_cnpg as cnpg_recovery
    import recover_v0_110_0_release as prior
    import release_evidence
    import release_qualification_plan


ROOT = Path(__file__).resolve().parents[1]
PUBLICATION_WORKFLOW = ".github/workflows/release-publish-qualified.yml"
PUBLICATION_VALIDATE_JOB = "Validate authorization, evidence, artifacts, and conflicts"
PUBLICATION_RELEASE_JOB = "Publish official GitHub Release"
_PUBLICATION_TOOLING_PATHS = (
    PUBLICATION_WORKFLOW,
    ".github/workflows/release.yml",
    ".github/workflows/ghcr.yml",
    ".github/workflows/pgxn.yml",
    "scripts/publish_qualified_release.py",
    "scripts/release_evidence.py",
    "scripts/criterion_regression_check.py",
    "scripts/qualification_recovery.py",
    "scripts/recover_v0_110_0_cnpg.py",
    "scripts/recover_v0_110_0_release.py",
    "scripts/release_qualification_plan.py",
    "scripts/run_release_suite.py",
    "scripts/release_install_attestation.py",
    "scripts/v0_108_3_release_gate.py",
    "scripts/v0_108_0_release_gate.py",
    "scripts/v0_106_1_release_gate.py",
    "scripts/generate_capability_manifest.py",
    "scripts/run_release_criterion.py",
    "scripts/extract_release_notes.py",
    "scripts/check_upgrade_boundary.py",
    "Dockerfile.ghcr-packaged",
    "cnpg/Dockerfile.ext",
    "scripts/package_pgxn.py",
    "scripts/verify_pgxn_archive.py",
    "scripts/publish_pgxn.sh",
    "tests/release/schemas/publication-contract-v2.schema.json",
)
APPROVED_EVIDENCE_EQUIVALENCE_PATHS = {
    ".github/workflows/release.yml",
    "scripts/test_release_qualification_parallel.py",
    "scripts/v0_110_0_release_gate.py",
}
REQUIRED_PLATFORMS = ("linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64")
PUBLICATION_CONTRACT_SCHEMA_VERSION = 2
CRITERION_ORDER_STRATEGY = "seeded-balanced-pair-orientation-sha256-v2"
SAFE_RELEASE_METADATA_PATHS = {"CHANGELOG.md", "META.json", "README.md"}
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
SHA40_RE = re.compile(r"^[0-9a-f]{40}$")

require = prior.require
read_json = prior.read_json
digest = prior.digest
file_digest = prior.file_digest
approval_contract_sha256 = prior.approval_contract_sha256
verify_zip = prior.verify_zip
extract_zip = prior.extract_zip
read_docker_image_inspection = prior.read_docker_image_inspection


def read_json_array(path: Path, label: str) -> list:
    value = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(value, list), f"{label} must contain a JSON array")
    return value


def _is_pos_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def load_publication_manifest(path: Path) -> dict:
    doc = read_json(path)
    if doc.get("schema_version") == 1:
        return _validate_legacy_publication_manifest(doc)
    if doc.get("schema_version") == PUBLICATION_CONTRACT_SCHEMA_VERSION:
        return _validate_publication_manifest_v2(doc)
    raise ValueError(f"unsupported publication contract schema_version: {doc.get('schema_version')!r}")


def _validate_legacy_publication_manifest(doc: dict) -> dict:
    version = doc.get("release_version")
    tag = doc.get("release_tag")
    require(
        isinstance(version, str) and re.fullmatch(r"\d+\.\d+\.\d+", version) is not None,
        f"invalid release_version: {version!r}",
    )
    require(tag == f"v{version}", f"release_tag {tag!r} does not match release_version {version!r}")

    for field in (
        "runtime_candidate_commit",
        "accepted_release_commit",
        "recovery_implementation_commit",
        "intervening_main_commit",
    ):
        require(
            isinstance(doc.get(field), str) and SHA40_RE.fullmatch(doc[field]) is not None,
            f"invalid full commit SHA for {field}",
        )

    source = doc.get("source_run", {})
    require(
        source.get("repository") == "trickle-labs/pg-trickle"
        and _is_pos_int(source.get("repository_id"))
        and _is_pos_int(source.get("workflow_id"))
        and source.get("workflow_path") == ".github/workflows/release.yml"
        and _is_pos_int(source.get("run_id"))
        and _is_pos_int(source.get("run_attempt"))
        and source.get("event") == "workflow_dispatch"
        and source.get("conclusion") == "failure"
        and source.get("candidate_commit") == doc["runtime_candidate_commit"],
        "source_run identity is invalid or does not preserve the original failed conclusion",
    )

    recovery_run = doc.get("recovery_run", {})
    require(
        recovery_run.get("repository") == source["repository"]
        and recovery_run.get("repository_id") == source["repository_id"]
        and recovery_run.get("workflow_path") == cnpg_recovery.RECOVERY_WORKFLOW
        and _is_pos_int(recovery_run.get("run_id"))
        and recovery_run["run_id"] != source["run_id"]
        and _is_pos_int(recovery_run.get("run_attempt"))
        and recovery_run.get("event") == "workflow_dispatch"
        and recovery_run.get("conclusion") == "success"
        and recovery_run.get("head_sha") == doc["recovery_implementation_commit"],
        "recovery_run identity is invalid or did not succeed",
    )

    auth = doc.get("authorization", {})
    require(
        _is_pos_int(auth.get("issue"))
        and _is_pos_int(auth.get("approval_comment_id"))
        and isinstance(auth.get("approved_by"), str) and bool(auth["approved_by"])
        and auth.get("approved_permission") == "admin"
        and auth.get("contract_sha256") == approval_contract_sha256(doc)
        and auth.get("preserves_runtime_candidate") is True
        and auth.get("allows_publication") is True
        and auth.get("allows_new_test_execution") is False
        and auth.get("allows_criterion_reexecution") is False
        and auth.get("allows_extension_rebuild") is False,
        "publication authorization contract is invalid, missing approval, or broadens scope",
    )

    recovery_contract = doc.get("recovery_contract", {})
    require(
        isinstance(recovery_contract.get("path"), str)
        and _is_pos_int(recovery_contract.get("approval_comment_id"))
        and SHA256_RE.fullmatch(recovery_contract.get("contract_sha256", "")) is not None,
        "recovery_contract binding is invalid",
    )

    packages = doc.get("packages")
    require(isinstance(packages, list) and len(packages) == len(REQUIRED_PLATFORMS),
            "publication contract must pin all four official platform packages")
    seen_platforms: set[str] = set()
    seen_ids: set[int] = set()
    for pkg in packages:
        require(isinstance(pkg, dict), "package pin must be an object")
        platform = pkg.get("platform")
        pkg_id = pkg.get("id")
        require(platform in REQUIRED_PLATFORMS and platform not in seen_platforms,
                f"invalid or duplicate package platform: {platform!r}")
        require(_is_pos_int(pkg_id) and pkg_id not in seen_ids,
                f"invalid or duplicate package artifact id: {pkg_id!r}")
        require(
            SHA256_RE.fullmatch(pkg.get("artifact_sha256", "")) is not None
            and SHA256_RE.fullmatch(pkg.get("package_sha256", "")) is not None
            and isinstance(pkg.get("filename"), str) and bool(pkg["filename"])
            and isinstance(pkg.get("name"), str) and bool(pkg["name"]),
            f"package pin for {platform} is incomplete or malformed",
        )
        seen_platforms.add(platform)
        seen_ids.add(pkg_id)

    pgxn = doc.get("pgxn_archive", {})
    require(
        pgxn.get("filename") == f"pg_trickle-{version}.zip"
        and _is_pos_int(pgxn.get("bytes"))
        and SHA256_RE.fullmatch(pgxn.get("sha256", "")) is not None
        and pgxn.get("source_commit") == doc["runtime_candidate_commit"],
        "pgxn_archive pin is invalid or does not match the runtime candidate",
    )

    expected = doc.get("expected_evidence", {})
    for key in (
        "release_evidence_artifact_sha256",
        "release_evidence_sha256",
        "recovery_record_artifact_sha256",
        "cnpg_recovery_record_sha256",
        "cnpg_recovery_revalidation_sha256",
    ):
        require(
            SHA256_RE.fullmatch(expected.get(key, "")) is not None,
            f"expected_evidence.{key} is missing or malformed",
        )
    for key in (
        "release_evidence_artifact_id",
        "recovery_record_artifact_id",
        "expected_suite_count",
        "expected_required_case_count",
        "expected_required_shard_count",
        "expected_criterion_diff_count",
        "expected_criterion_refresh_count",
        "expected_cnpg_payload_files",
        "expected_pgxn_cases",
        "expected_unsafe_asan_passed",
    ):
        require(_is_pos_int(expected.get(key)), f"expected_evidence.{key} must be a positive integer")
    policy = expected.get("criterion_policy", {})
    require(
        policy.get("maximum_relative_regression_pct") == 10
        and policy.get("minimum_absolute_delta_ns") == 250,
        "Criterion regression thresholds must remain unchanged (10% / 250 ns)",
    )
    return doc


def _validate_publication_manifest_v2(doc: dict) -> dict:
    version = doc.get("release_version")
    require(isinstance(version, str) and re.fullmatch(r"\d+\.\d+\.\d+", version) is not None,
            f"invalid release_version: {version!r}")
    require(doc.get("release_tag") == f"v{version}", "release_tag does not match release_version")
    for field in ("runtime_candidate_commit", "accepted_release_commit", "publication_tooling_commit"):
        require(isinstance(doc.get(field), str) and SHA40_RE.fullmatch(doc[field]) is not None,
                f"invalid full commit SHA for {field}")

    qualification = doc.get("qualification")
    require(isinstance(qualification, dict), "qualification identity is missing")
    contract = qualification.get("contract")
    require(
        isinstance(contract, dict)
        and isinstance(contract.get("path"), str)
        and contract["path"].startswith("tests/release/")
        and contract["path"] == f"tests/release/v{version}-qualification.json"
        and SHA256_RE.fullmatch(contract.get("sha256", "")) is not None,
        "qualification contract path or checksum is invalid",
    )
    run = qualification.get("run")
    require(
        isinstance(run, dict)
        and run.get("repository") == "trickle-labs/pg-trickle"
        and _is_pos_int(run.get("repository_id"))
        and _is_pos_int(run.get("workflow_id"))
        and run.get("workflow_path") == ".github/workflows/release.yml"
        and _is_pos_int(run.get("run_id"))
        and _is_pos_int(run.get("run_attempt"))
        and run.get("event") in {"push", "workflow_dispatch"}
        and run.get("conclusion") in {"success", "failure", "cancelled", "timed_out", "startup_failure"}
        and isinstance(run.get("head_branch"), str) and bool(run["head_branch"])
        and run.get("candidate_commit") == doc["runtime_candidate_commit"],
        "qualification run identity or accepted conclusion is invalid",
    )

    evidence = qualification.get("evidence")
    require(isinstance(evidence, dict), "qualification evidence pin is missing")
    evidence_unavailable = evidence.get("status") == "unavailable"
    if evidence_unavailable:
        require(
            set(evidence) == {"status", "original_aggregate_status", "reason"}
            and evidence.get("original_aggregate_status") in qualification_recovery.INCOMPLETE_AGGREGATE_STATUSES
            and isinstance(evidence.get("reason"), str) and len(evidence["reason"].strip()) >= 10,
            "unavailable qualification evidence declaration is malformed",
        )
    else:
        require(
            _is_pos_int(evidence.get("artifact_id"))
            and isinstance(evidence.get("artifact_name"), str) and bool(evidence["artifact_name"])
            and SHA256_RE.fullmatch(evidence.get("artifact_sha256", "")) is not None
            and evidence.get("file_name") == "RELEASE-EVIDENCE.json"
            and SHA256_RE.fullmatch(evidence.get("file_sha256", "")) is not None,
            "qualification evidence artifact or RELEASE-EVIDENCE.json pin is invalid",
        )

    acceptance = doc.get("final_acceptance")
    require(
        isinstance(acceptance, dict)
        and acceptance.get("status") == "passed"
        and acceptance.get("kind") in {"qualification", "recovery"}
        and _is_pos_int(acceptance.get("run_id"))
        and _is_pos_int(acceptance.get("run_attempt"))
        and _is_pos_int(acceptance.get("artifact_id"))
        and isinstance(acceptance.get("artifact_name"), str) and bool(acceptance["artifact_name"])
        and SHA256_RE.fullmatch(acceptance.get("artifact_sha256", "")) is not None,
        "final acceptance result is missing or malformed",
    )
    if acceptance["kind"] == "qualification":
        require(not evidence_unavailable, "direct qualification acceptance cannot use unavailable evidence")
        require(
            run["conclusion"] == "success"
            and acceptance["run_id"] == run["run_id"]
            and acceptance["run_attempt"] == run["run_attempt"]
            and acceptance["artifact_id"] == evidence["artifact_id"]
            and acceptance["artifact_name"] == evidence["artifact_name"]
            and acceptance["artifact_sha256"] == evidence["artifact_sha256"]
            and acceptance.get("file_name") == evidence["file_name"]
            and acceptance.get("file_sha256") == evidence["file_sha256"],
            "direct qualification acceptance does not match original qualification evidence",
        )
    else:
        require(
            acceptance.get("record_file_name") == "QUALIFICATION-RECOVERY-ACCEPTANCE.json",
            "final recovery acceptance record path is invalid",
        )
        if evidence_unavailable:
            require(run["conclusion"] != "success", "unavailable original evidence requires a non-success original qualification run")

    recoveries = doc.get("recovery_records", [])
    require(isinstance(recoveries, list), "recovery_records must be an array")
    if evidence_unavailable:
        require(bool(recoveries), "unavailable original evidence requires at least one verified recovery record")
    seen_recovery_runs: set[int] = set()
    for recovery in recoveries:
        require(isinstance(recovery, dict), "recovery record binding must be an object")
        rec_contract = recovery
        rec_auth = recovery.get("approval", {})
        rec_run = recovery.get("recovery_workflow", {})
        rec_artifact = recovery.get("result_artifact", {})
        binds = recovery.get("binds_to", {})
        if evidence_unavailable:
            ev_bind_ok = (
                binds.get("original_evidence_state") == "incomplete"
                and binds.get("qualification_result_artifact_id") is None
                and binds.get("unchanged_qualification_evidence_sha256") is None
            )
        else:
            ev_bind_ok = (
                binds.get("original_evidence_state", "complete") == "complete"
                and binds.get("qualification_result_artifact_id") == evidence["artifact_id"]
                and binds.get("unchanged_qualification_evidence_sha256") == evidence["file_sha256"]
            )
        require(
            rec_contract.get("recovery_contract_path") == f"tests/release/v{version}-recovery.json"
            and SHA256_RE.fullmatch(rec_contract.get("recovery_contract_sha256", "")) is not None
            and _is_pos_int(rec_auth.get("issue"))
            and _is_pos_int(rec_auth.get("comment_id"))
            and isinstance(rec_auth.get("approved_by"), str) and bool(rec_auth["approved_by"])
            and rec_auth.get("approved_permission") == "admin"
            and SHA256_RE.fullmatch(rec_auth.get("body_sha256", "")) is not None
            and rec_run.get("repository") == run["repository"]
            and rec_run.get("workflow_path") == ".github/workflows/release-qualification-recovery.yml"
            and _is_pos_int(rec_run.get("run_id"))
            and _is_pos_int(rec_run.get("run_attempt"))
            and rec_run.get("event") == "workflow_dispatch"
            and rec_run.get("conclusion") == "success"
            and isinstance(rec_run.get("head_sha"), str) and SHA40_RE.fullmatch(rec_run["head_sha"]) is not None
            and rec_run["run_id"] != run["run_id"]
            and rec_run["run_id"] not in seen_recovery_runs
            and _is_pos_int(rec_artifact.get("id"))
            and isinstance(rec_artifact.get("name"), str) and bool(rec_artifact["name"])
            and SHA256_RE.fullmatch(rec_artifact.get("sha256", "")) is not None
            and binds.get("source_run_id") == run["run_id"]
            and binds.get("source_run_attempt") == run["run_attempt"]
            and binds.get("original_workflow_conclusion") == run["conclusion"]
            and binds.get("runtime_candidate_commit") == doc["runtime_candidate_commit"]
            and binds.get("intended_release_commit") == doc["accepted_release_commit"]
            and binds.get("qualification_contract_path") == contract["path"]
            and binds.get("qualification_contract_sha256") == contract["sha256"]
            and ev_bind_ok
            and isinstance(recovery.get("recovered_stage_ids"), list)
            and bool(recovery["recovered_stage_ids"]),
            "approved recovery record binding is invalid",
        )
        seen_recovery_runs.add(rec_run["run_id"])

    run_by_id = {run["run_id"]: run}
    run_by_id.update({item["recovery_workflow"]["run_id"]: item["recovery_workflow"] for item in recoveries})
    for package in doc.get("packages", []):
        package_origin = package.get("origin", "original")
        require(package_origin in {"original", "recovered"}, f"invalid package origin {package_origin!r}")
        if package_origin == "recovered":
            require(
                _is_pos_int(package.get("run_id"))
                and _is_pos_int(package.get("run_attempt"))
                and package["run_id"] != run["run_id"]
                and package["run_id"] in run_by_id
                and package["run_attempt"] == run_by_id[package["run_id"]]["run_attempt"],
                f"recovered package {package.get('platform')!r} must bind to an approved recovery run and attempt",
            )
        else:
            package_run_id = package.get("run_id", run["run_id"])
            package_run_attempt = package.get("run_attempt", run_by_id.get(package_run_id, {}).get("run_attempt"))
            require(
                package_run_id in run_by_id
                and package_run_attempt == run_by_id[package_run_id]["run_attempt"],
                f"package {package.get('platform')!r} run identity is not the qualification run or an approved recovery run",
            )

    if acceptance["kind"] == "recovery":
        match = next((r for r in recoveries if r["recovery_workflow"]["run_id"] == acceptance["run_id"]), None)
        require(
            match is not None
            and match["recovery_workflow"]["run_attempt"] == acceptance["run_attempt"]
            and match["result_artifact"]["id"] == acceptance["artifact_id"]
            and match["result_artifact"]["name"] == acceptance["artifact_name"]
            and match["result_artifact"]["sha256"] == acceptance["artifact_sha256"],
            "final recovery acceptance does not match an approved recovery record",
        )

    auth = doc.get("authorization", {})
    require(
        _is_pos_int(auth.get("issue"))
        and _is_pos_int(auth.get("approval_comment_id"))
        and isinstance(auth.get("approved_by"), str) and bool(auth["approved_by"])
        and auth.get("approved_permission") == "admin"
        and auth.get("contract_sha256") == approval_contract_sha256(doc)
        and isinstance(auth.get("expires_at"), str)
        and auth.get("allows_publication") is True
        and auth.get("allows_new_test_execution") is False
        and auth.get("allows_criterion_reexecution") is False
        and auth.get("allows_extension_rebuild") is False,
        "publication authorization contract is invalid, expired, or broadens scope",
    )
    _parse_utc(auth["expires_at"], "publication authorization expires_at")

    packages = doc.get("packages")
    require(isinstance(packages, list) and len(packages) == len(REQUIRED_PLATFORMS),
            "publication contract must pin every official platform package")
    seen_platforms: set[str] = set()
    seen_ids: set[int] = set()
    for pkg in packages:
        require(isinstance(pkg, dict), "package pin must be an object")
        platform, artifact_id = pkg.get("platform"), pkg.get("id")
        require(platform in REQUIRED_PLATFORMS and platform not in seen_platforms,
                f"invalid or duplicate package platform: {platform!r}")
        require(_is_pos_int(artifact_id) and artifact_id not in seen_ids,
                f"invalid or duplicate package artifact id: {artifact_id!r}")
        require(
            SHA256_RE.fullmatch(pkg.get("artifact_sha256", "")) is not None
            and SHA256_RE.fullmatch(pkg.get("package_sha256", "")) is not None
            and pkg.get("filename") == f"pg_trickle-{version}-pg18-{platform}.{'zip' if platform == 'windows-amd64' else 'tar.gz'}"
            and isinstance(pkg.get("name"), str) and bool(pkg["name"]),
            f"package pin for {platform} is incomplete or malformed",
        )
        seen_platforms.add(platform)
        seen_ids.add(artifact_id)
    require(
        len({pkg["filename"] for pkg in packages}) == len(packages)
        and len({pkg["name"] for pkg in packages}) == len(packages),
        "package artifact names and filenames must be unique",
    )

    pgxn = doc.get("pgxn_archive", {})
    require(
        pgxn.get("filename") == f"pg_trickle-{version}.zip"
        and _is_pos_int(pgxn.get("bytes"))
        and SHA256_RE.fullmatch(pgxn.get("sha256", "")) is not None
        and pgxn.get("source_commit") == doc["runtime_candidate_commit"],
        "PGXN archive identity or checksum is invalid",
    )
    expected = doc.get("expected_evidence", {})
    require(_is_pos_int(expected.get("expected_cnpg_payload_files")),
            "expected_evidence.expected_cnpg_payload_files must be a positive integer")
    return doc


def _source_run(manifest: dict) -> dict:
    return manifest["source_run"] if manifest["schema_version"] == 1 else manifest["qualification"]["run"]


def _release_evidence_pin(manifest: dict) -> dict:
    if manifest["schema_version"] == 1:
        expected = manifest["expected_evidence"]
        return {
            "artifact_id": expected["release_evidence_artifact_id"],
            "artifact_sha256": expected["release_evidence_artifact_sha256"],
            "file_name": "RELEASE-EVIDENCE.json",
            "file_sha256": expected["release_evidence_sha256"],
        }
    return manifest["qualification"]["evidence"]


def _expected_cnpg_payload_files(manifest: dict) -> int:
    return manifest["expected_evidence"]["expected_cnpg_payload_files"]


def publication_plan(manifest: dict) -> dict:
    if manifest["schema_version"] == 1:
        expected = manifest["expected_evidence"]
        return {
            "schema_version": 1,
            "release_tag": manifest["release_tag"],
            "release_version": manifest["release_version"],
            "accepted_release_commit": manifest["accepted_release_commit"],
            "runtime_candidate_commit": manifest["runtime_candidate_commit"],
            "source_run": manifest["source_run"],
            "qualification_evidence": {
                "artifact_id": expected["release_evidence_artifact_id"],
                "artifact_sha256": expected["release_evidence_artifact_sha256"],
                "file_sha256": expected["release_evidence_sha256"],
            },
            "recovery_records": [{
                "run": manifest["recovery_run"],
                "artifact_id": expected["recovery_record_artifact_id"],
                "artifact_sha256": expected["recovery_record_artifact_sha256"],
            }],
            "package_artifact_ids": [p["id"] for p in manifest["packages"]],
            "publication_tooling_commit": None,
        }
    return {
        "schema_version": 2,
        "release_tag": manifest["release_tag"],
        "release_version": manifest["release_version"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "source_run": manifest["qualification"]["run"],
        "qualification_evidence": manifest["qualification"]["evidence"],
        "recovery_records": manifest.get("recovery_records", []),
        "package_artifact_ids": [p["id"] for p in manifest["packages"]],
        "publication_tooling_commit": manifest["publication_tooling_commit"],
    }


def verify_frozen_recovery_contract(manifest: dict, recovery_manifest_path: Path) -> dict:
    rec = cnpg_recovery.recovery_manifest(recovery_manifest_path)
    expected = manifest["recovery_contract"]
    require(
        rec["authorization"]["contract_sha256"] == expected["contract_sha256"]
        and rec["authorization"]["approval_comment_id"] == expected["approval_comment_id"]
        and rec["authorization"]["allows_publication"] is False
        and rec["source_run"] == manifest["source_run"]
        and rec["intended_release_commit"] == manifest["accepted_release_commit"],
        "frozen CNPG recovery contract does not match the publication contract",
    )
    return rec


def verify_publication_authorization(
    manifest: dict,
    comment: dict,
    permission: dict,
    *,
    now: datetime | None = None,
) -> dict:
    auth = manifest["authorization"]
    comment_user = comment.get("user")
    perm_user = permission.get("user")
    body = comment.get("body", "")
    contract_sha = auth["contract_sha256"]
    expected_issue_url = f"https://api.github.com/repos/{_source_run(manifest)['repository']}/issues/{auth['issue']}"
    require(isinstance(comment_user, dict) and isinstance(perm_user, dict),
            "maintainer publication approval comment or permission metadata is missing")
    valid_comment = (
        comment.get("id") == auth["approval_comment_id"]
        and comment.get("issue_url") == expected_issue_url
        and comment_user.get("login") == auth["approved_by"]
        and perm_user.get("login") == auth["approved_by"]
        and permission.get("permission") == "admin"
        and isinstance(body, str)
        and "explicitly authorized publication-only delivery" in body
        and manifest["release_tag"] in body
        and manifest["accepted_release_commit"] in body
        and manifest["runtime_candidate_commit"] in body
        and str(_source_run(manifest)["run_id"]) in body
        and f"Publication contract SHA-256: `{contract_sha}`" in body
    )
    if manifest["schema_version"] == 1:
        valid_comment = (
            valid_comment
            and str(manifest["recovery_run"]["run_id"]) in body
        )
    else:
        qualification = manifest["qualification"]
        expiry = _parse_utc(auth.get("expires_at"), "publication authorization expires_at")
        now = now or datetime.now(timezone.utc)
        created_at = _parse_utc(comment.get("created_at"), "publication approval created_at")
        valid_comment = (
            valid_comment
            and now < expiry
            and created_at <= expiry
            and manifest["release_version"] in body
            and manifest["accepted_release_commit"] in body
            and manifest["publication_tooling_commit"] in body
            and qualification["run"]["candidate_commit"] in body
            and str(qualification["run"]["run_id"]) in body
            and str(qualification["run"]["run_attempt"]) in body
            and qualification["contract"]["path"] in body
            and qualification["contract"]["sha256"] in body
            and manifest["pgxn_archive"]["filename"] in body
            and str(manifest["pgxn_archive"]["bytes"]) in body
            and manifest["pgxn_archive"]["source_commit"] in body
            and manifest["pgxn_archive"]["sha256"] in body
        )
        valid_comment = valid_comment and all(
            pin["platform"] in body and str(pin["id"]) in body and pin["filename"] in body
            and pin["artifact_sha256"] in body and pin["package_sha256"] in body
            and (pin.get("run_id") is None or str(pin["run_id"]) in body)
            for pin in manifest["packages"]
        )
        valid_comment = valid_comment and all(
            record["recovery_contract_sha256"] in body
            and str(record["approval"]["comment_id"]) in body
            and str(record["recovery_workflow"]["run_id"]) in body
            and str(record["recovery_workflow"]["run_attempt"]) in body
            and str(record["result_artifact"]["id"]) in body
            and record["result_artifact"]["sha256"] in body
            for record in manifest.get("recovery_records", [])
        )
    require(valid_comment, "maintainer publication authorization comment is missing, stale, unapproved, or inconsistent")
    return {
        "issue": auth["issue"],
        "comment_id": comment["id"],
        "approved_by": comment_user["login"],
        "approved_permission": permission["permission"],
        "contract_sha256": contract_sha,
        "created_at": comment.get("created_at"),
        "body_sha256": digest(body.encode("utf-8")),
    }


def _parse_utc(value: object, label: str) -> datetime:
    require(isinstance(value, str), f"{label} is missing")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as err:
        raise ValueError(f"{label} is malformed") from err
    require(parsed.tzinfo is not None, f"{label} must include a timezone")
    return parsed.astimezone(timezone.utc)


def verify_recovery_authorization(record: dict, contract: dict, comment: dict, permission: dict) -> dict:
    auth = record["approval"]
    binds = record["binds_to"]
    contract_auth = contract.get("authorization", {})
    evidence_artifacts = contract.get("evidence_artifacts")
    require(isinstance(evidence_artifacts, list), "recovery contract evidence artifact list is malformed")
    comment_user, perm_user = comment.get("user"), permission.get("user")
    body = comment.get("body", "")
    # The acceptance record binds release and evidence; this exact approved comment binds recovery scope.
    require(
        isinstance(comment_user, dict)
        and isinstance(perm_user, dict)
        and comment.get("id") == auth["comment_id"]
        and comment.get("issue_url") == f"https://api.github.com/repos/trickle-labs/pg-trickle/issues/{auth['issue']}"
        and comment_user.get("login") == auth["approved_by"]
        and perm_user.get("login") == auth["approved_by"]
        and permission.get("permission") == "admin"
        and auth.get("issue") == contract_auth.get("issue")
        and auth.get("comment_id") == contract_auth.get("approval_comment_id")
        and auth.get("approved_by") == contract_auth.get("approved_by")
        and auth.get("approved_permission") == "admin"
        and isinstance(body, str)
        and digest(body.encode("utf-8")) == auth["body_sha256"]
        and "explicitly approved" in body
        and re.search(r"\bnot\s+explicitly\s+approved\b|\bdo\s+not\s+approve\b", body, flags=re.IGNORECASE) is None
        and contract["release_version"] in body
        and str(contract["source_run"]["run_id"]) in body
        and re.search(rf"\battempt\s+`?{contract['source_run']['run_attempt']}`?\b", body) is not None
        and contract["runtime_candidate_commit"] in body
        and contract["intended_release_commit"] in body
        and contract["recovery_tooling_commit"] in body
        and f"Recovery contract SHA-256: `{record['recovery_contract_sha256']}`" in body
        and ("does not authorize any release tag" in body or "does not authorize publication" in body)
        and binds["source_run_id"] == contract["source_run"]["run_id"]
        and binds["source_run_attempt"] == contract["source_run"]["run_attempt"]
        and binds["runtime_candidate_commit"] == contract["runtime_candidate_commit"]
        and binds["intended_release_commit"] == contract["intended_release_commit"]
        and (
            (
                contract.get("original_evidence_state", "complete") == "incomplete"
                and binds.get("original_evidence_state") == "incomplete"
                and binds.get("qualification_result_artifact_id") is None
                and binds.get("unchanged_qualification_evidence_sha256") is None
            )
            or any(
                item.get("release_evidence_sha256") == binds["unchanged_qualification_evidence_sha256"]
                for item in evidence_artifacts
                if isinstance(item, dict)
            )
        ),
        "maintainer recovery authorization is missing, stale, unapproved, or inconsistent",
    )
    return {
        "issue": auth["issue"],
        "comment_id": comment["id"],
        "approved_by": comment_user["login"],
        "approved_permission": permission["permission"],
        "contract_sha256": record["recovery_contract_sha256"],
        "created_at": comment.get("created_at"),
        "body_sha256": digest(body.encode("utf-8")),
    }


def check_diff_equivalence(manifest: dict, repo_root: Path) -> dict:
    if manifest["schema_version"] == 2:
        return check_release_revision_equivalence(manifest, repo_root)
    changed = subprocess.run(
        ["git", "diff", "--name-only", manifest["runtime_candidate_commit"], manifest["accepted_release_commit"]],
        cwd=repo_root, text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    unexpected = set(changed) - APPROVED_EVIDENCE_EQUIVALENCE_PATHS
    require(
        not unexpected,
        f"runtime/packaging inputs changed between candidate and accepted release commit: {sorted(unexpected)}",
    )
    return {
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "changed_paths": sorted(changed),
        "runtime_and_packaging_inputs_unchanged": True,
    }


def verify_publication_tooling(manifest: dict, repo_root: Path = ROOT) -> dict:
    require(manifest["schema_version"] == 2, "tooling revision pin requires publication contract schema v2")
    trusted = manifest["publication_tooling_commit"]
    verify_publication_tooling_revision(manifest, "HEAD", repo_root)
    return {"status": "passed", "publication_tooling_commit": trusted, "checked_paths": _PUBLICATION_TOOLING_PATHS}


def check_release_revision_equivalence(manifest: dict, repo_root: Path) -> dict:
    changed = subprocess.run(
        ["git", "diff", "--name-only", manifest["runtime_candidate_commit"], manifest["accepted_release_commit"]],
        cwd=repo_root, text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    approved = manifest.get("runtime_equivalence", {}).get("allowed_changed_paths", [])
    require(isinstance(approved, list) and len(approved) == len(set(approved)),
            "runtime_equivalence.allowed_changed_paths is malformed")
    unsafe = [
        path for path in approved
        if not isinstance(path, str)
        or (path not in SAFE_RELEASE_METADATA_PATHS and not (path.startswith("docs/") and path.endswith(".md")))
    ]
    require(not unsafe, f"runtime equivalence may allow only release metadata or Markdown documentation: {unsafe}")
    require(set(changed) == set(approved),
            f"runtime/release revision changes differ from the authorized path set: {sorted(changed)}")
    return {
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "changed_paths": sorted(changed),
        "runtime_and_packaging_inputs_unchanged": True,
    }


def verify_source_and_recovery_runs(manifest: dict, source_run: dict, recovery_run: dict) -> None:
    if manifest["schema_version"] == 2:
        verify_qualification_run(manifest, source_run)
        return
    src = _source_run(manifest)
    for actual_key, expected_key in (
        ("id", "run_id"), ("run_attempt", "run_attempt"), ("workflow_id", "workflow_id"),
        ("path", "workflow_path"), ("event", "event"), ("conclusion", "conclusion"),
        ("head_sha", "candidate_commit"),
    ):
        require(source_run.get(actual_key) == src.get(expected_key),
                f"source run {actual_key} differs from pinned qualification run")
    require(
        isinstance(source_run.get("repository"), dict)
        and isinstance(source_run.get("head_repository"), dict)
        and source_run["repository"].get("full_name") == src["repository"]
        and source_run["repository"].get("id") == src["repository_id"]
        and source_run["head_repository"].get("full_name") == src["repository"]
        and source_run.get("head_branch") == "main",
        "source run repository or branch mismatch",
    )

    rec = manifest["recovery_run"]
    for actual_key, expected_key in (
        ("id", "run_id"), ("run_attempt", "run_attempt"), ("path", "workflow_path"),
        ("event", "event"), ("conclusion", "conclusion"), ("head_sha", "head_sha"),
    ):
        require(recovery_run.get(actual_key) == rec.get(expected_key),
                f"recovery run {actual_key} differs from pinned CNPG recovery run")
    require(
        isinstance(recovery_run.get("repository"), dict)
        and isinstance(recovery_run.get("head_repository"), dict)
        and recovery_run["repository"].get("full_name") == rec["repository"]
        and recovery_run["repository"].get("id") == rec["repository_id"]
        and recovery_run["head_repository"].get("full_name") == rec["repository"]
        and recovery_run.get("head_branch") == "main",
        "recovery run repository or branch mismatch",
    )


def verify_qualification_run(manifest: dict, actual: dict) -> None:
    expected = _source_run(manifest)
    for actual_key, expected_key in (
        ("id", "run_id"), ("run_attempt", "run_attempt"), ("workflow_id", "workflow_id"),
        ("path", "workflow_path"), ("event", "event"), ("conclusion", "conclusion"),
        ("head_sha", "candidate_commit"), ("head_branch", "head_branch"),
    ):
        require(actual.get(actual_key) == expected.get(expected_key),
                f"qualification run {actual_key} differs from the pinned qualification run")
    require(
        isinstance(actual.get("repository"), dict)
        and isinstance(actual.get("head_repository"), dict)
        and actual["repository"].get("full_name") == expected["repository"]
        and actual["repository"].get("id") == expected["repository_id"]
        and actual["head_repository"].get("full_name") == expected["repository"]
        and actual.get("head_branch") == expected["head_branch"],
        "qualification run repository or branch mismatch",
    )


def verify_evidence(
    manifest: dict,
    source_run: dict,
    recovery_run: dict,
    recovery_zip: Path,
    release_evidence_zip: Path,
    output_dir: Path,
) -> dict:
    if manifest["schema_version"] == 2:
        raise ValueError("schema v2 evidence requires verify-evidence-v2 inputs")
    verify_source_and_recovery_runs(manifest, source_run, recovery_run)
    exp = manifest["expected_evidence"]

    verify_zip(recovery_zip, exp["recovery_record_artifact_sha256"])
    with zipfile.ZipFile(recovery_zip) as zf:
        raw_rec = zf.read("CNPG-RECOVERY-RECORD.json")
    require(digest(raw_rec) == exp["cnpg_recovery_record_sha256"],
            "CNPG-RECOVERY-RECORD.json SHA-256 mismatch")
    rec_doc = json.loads(raw_rec)
    require(
        rec_doc.get("status") == "passed"
        and rec_doc.get("intended_release_sha") == manifest["accepted_release_commit"]
        and rec_doc.get("runtime_candidate_sha") == manifest["runtime_candidate_commit"]
        and rec_doc.get("original_workflow_conclusion") == "failure"
        and rec_doc.get("publication_performed") is False
        and rec_doc.get("artifact_publication_performed") is False
        and rec_doc.get("runtime_and_packaging_inputs_unchanged") is True
        and rec_doc.get("revalidation_record", {}).get("sha256") == exp["cnpg_recovery_revalidation_sha256"]
        and rec_doc.get("release_evidence", {}).get("sha256") == exp["release_evidence_sha256"]
        and rec_doc.get("release_evidence", {}).get("required_suite_count") == exp["expected_suite_count"]
        and rec_doc.get("release_evidence", {}).get("executed_suite_count") == exp["expected_suite_count"],
        "CNPG-RECOVERY-RECORD.json does not satisfy publication provenance requirements",
    )

    # Criterion checks
    crit = rec_doc.get("criterion", {})
    require(crit.get("reexecuted") is False, "Criterion must not have been re-executed")
    require(crit.get("policy") == exp["criterion_policy"], "Criterion policy changed")
    comparisons = crit.get("comparisons", [])
    by_suite = {c.get("suite"): c.get("compared_benchmarks") for c in comparisons if isinstance(c, dict)}
    require(
        by_suite.get("criterion-diff-operators") == exp["expected_criterion_diff_count"]
        and by_suite.get("criterion-refresh-bench") == exp["expected_criterion_refresh_count"],
        f"Criterion comparison counts mismatch: {by_suite}",
    )

    # S1, ASan, PGXN preflight
    s1 = rec_doc.get("s1", {})
    require(s1.get("s1_result") in {"PASS", "PASS_OWNER_APPROVED_FLOOR"} and s1.get("reexecuted") is False,
            "S1 exact-image evidence failed or was re-executed")
    asan = rec_doc.get("unsafe_asan", {})
    require(asan.get("passed_tests") == exp["expected_unsafe_asan_passed"]
            and asan.get("failed_tests") == 0
            and asan.get("reexecuted") is False,
            "unsafe-boundary ASan evidence incomplete")
    pgxn_pre = rec_doc.get("pgxn_preflight", {})
    require(pgxn_pre.get("cases_passed") == exp["expected_pgxn_cases"]
            and pgxn_pre.get("source_install_payload_files") == exp["expected_cnpg_payload_files"]
            and pgxn_pre.get("pgxn_archive", {}).get("sha256") == manifest["pgxn_archive"]["sha256"]
            and pgxn_pre.get("pgxn_archive", {}).get("bytes") == manifest["pgxn_archive"]["bytes"]
            and pgxn_pre.get("reexecuted") is False,
            "PGXN preflight evidence incomplete or archive mismatch")

    # CNPG build-only recovery records
    cnpg_items = rec_doc.get("cnpg_build_only", [])
    require(len(cnpg_items) == 2 and {x.get("platform") for x in cnpg_items} == {"linux/amd64", "linux/arm64"},
            "CNPG recovery must cover both linux/amd64 and linux/arm64")
    pkg_pins = {p["platform"]: p for p in manifest["packages"]}
    for item in cnpg_items:
        img = item.get("image", {})
        pkg = item.get("package", {})
        plat = item["platform"].replace("linux/", "linux-")
        pin = pkg_pins[plat]
        require(
            item.get("status") == "passed"
            and img.get("published") is False
            and img.get("push_performed") is False
            and img.get("payload_files") == exp["expected_cnpg_payload_files"]
            and re.fullmatch(r"sha256:[0-9a-f]{64}", img.get("id", "")) is not None
            and SHA256_RE.fullmatch(img.get("payload_sha256", "")) is not None
            and pkg.get("artifact_id") == pin["id"]
            and pkg.get("artifact_sha256") == pin["artifact_sha256"]
            and pkg.get("package_sha256") == pin["package_sha256"],
            f"CNPG recovery build record invalid for {item.get('platform')}",
        )

    # Original RELEASE-EVIDENCE.json
    verify_zip(release_evidence_zip, exp["release_evidence_artifact_sha256"])
    with zipfile.ZipFile(release_evidence_zip) as zf:
        raw_ev = zf.read("RELEASE-EVIDENCE.json")
    require(digest(raw_ev) == exp["release_evidence_sha256"],
            "original RELEASE-EVIDENCE.json SHA-256 mismatch")
    ev_doc = json.loads(raw_ev)
    executed = ev_doc.get("executed_suites", [])
    executed_ids = [item.get("suite_id") for item in executed if isinstance(item, dict)]
    require(len(executed_ids) == len(executed) and len(executed_ids) == len(set(executed_ids)),
            "RELEASE-EVIDENCE.json contains malformed or duplicate executed_suites entries")
    executed_by_id = {item["suite_id"]: item for item in executed}
    required_suites = ev_doc.get("required_suites", [])
    require(
        ev_doc.get("status") == "passed"
        and ev_doc.get("candidate_commit") == manifest["runtime_candidate_commit"]
        and not ev_doc.get("missing_required_suites")
        and not ev_doc.get("incomplete_required_suites")
        and len(required_suites) == exp["expected_suite_count"]
        and len(executed) == exp["expected_suite_count"]
        and set(executed_by_id) == set(required_suites)
        and all(item.get("status") == "passed" for item in executed_by_id.values()),
        "original RELEASE-EVIDENCE.json did not pass all required suites",
    )
    for witness in exp.get("required_witness_suites", []):
        require(executed_by_id.get(witness, {}).get("status") == "passed",
                f"required witness suite {witness!r} missing or not passed")

    # Verify exact required cases / shards counts from RELEASE-EVIDENCE.json and qualification contract
    ev_cases = ev_doc.get("required_cases", [])
    ev_shards = ev_doc.get("required_shards", [])
    require(
        len(ev_cases) == exp["expected_required_case_count"]
        and len(ev_shards) == exp["expected_required_shard_count"],
        f"RELEASE-EVIDENCE.json case/shard count mismatch ({len(ev_cases)}/{len(ev_shards)})",
    )
    qual_contract = read_json(ROOT / f"tests/release/v{manifest['release_version']}-qualification.json")
    qual_shards = {s["id"] if isinstance(s, dict) else s for s in qual_contract.get("required_shards", [])}
    require(
        set(ev_cases) == set(qual_contract.get("required_cases", []))
        and set(ev_shards) == qual_shards,
        "RELEASE-EVIDENCE.json required cases or shards differ from the qualification contract",
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "CNPG-RECOVERY-RECORD.json").write_bytes(raw_rec)
    (output_dir / "RELEASE-EVIDENCE.json").write_bytes(raw_ev)
    summary = {
        "status": "passed",
        "release_version": manifest["release_version"],
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "original_workflow_conclusion": source_run["conclusion"],
        "release_evidence_sha256": exp["release_evidence_sha256"],
        "cnpg_recovery_record_sha256": exp["cnpg_recovery_record_sha256"],
        "cnpg_recovery_revalidation_sha256": exp["cnpg_recovery_revalidation_sha256"],
        "suites_passed": len(executed_by_id),
        "required_cases": exp["expected_required_case_count"],
        "required_shards": exp["expected_required_shard_count"],
        "criterion_diff_operators": exp["expected_criterion_diff_count"],
        "criterion_refresh_benchmarks": exp["expected_criterion_refresh_count"],
        "criterion_policy": exp["criterion_policy"],
        "s1_result": s1["s1_result"],
        "unsafe_asan_passed": asan["passed_tests"],
        "pgxn_preflight_cases": pgxn_pre["cases_passed"],
        "witness_suites_passed": exp.get("required_witness_suites", []),
        "cnpg_build_only": cnpg_items,
    }
    (output_dir / "EVIDENCE-SUMMARY.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def _artifact_by_id(index: dict, artifact_id: int, run: dict, label: str) -> dict:
    entries = index.get("artifacts")
    require(isinstance(entries, list) and index.get("total_count") == len(entries),
            f"{label} artifact index is missing or incomplete")
    matches = [item for item in entries if isinstance(item, dict) and item.get("id") == artifact_id]
    require(len(matches) == 1, f"{label} artifact {artifact_id} is missing or duplicated")
    artifact = matches[0]
    artifact_run = artifact.get("workflow_run", {})
    repository = run.get("repository", {})
    repository_id = run.get("repository_id", repository.get("id"))
    run_id = run.get("run_id", run.get("id"))
    require(
        artifact.get("expired") is False
        and artifact_run.get("id") == run_id
        and artifact_run.get("head_sha") == run.get("head_sha", run.get("candidate_commit"))
        and (repository_id is None or artifact_run.get("repository_id") == repository_id)
        and (repository_id is None or artifact_run.get("head_repository_id") == repository_id)
        and (run.get("head_branch") is None or artifact_run.get("head_branch") == run["head_branch"]),
        f"{label} artifact {artifact_id} is expired or belongs to a different run/revision",
    )
    return artifact


def _gh_api_json(endpoint: str, *, paginate: bool = False) -> object:
    command = ["gh", "api"]
    if paginate:
        command.extend(("--paginate", "--slurp"))
    command.append(endpoint)
    result = subprocess.run(command, text=True, capture_output=True, check=True)
    return json.loads(result.stdout)


def _gh_api_bytes(endpoint: str) -> bytes:
    result = subprocess.run(["gh", "api", "--method", "GET", endpoint], capture_output=True, check=True)
    return result.stdout


def verify_routing_artifacts(manifest: dict, *, event_head_sha: str | None = None) -> dict:
    """Refuse qualification bypass when exact pinned source/recovery artifacts are unavailable."""
    if event_head_sha is not None:
        require(event_head_sha == manifest["accepted_release_commit"],
                "release tag event head does not match the accepted release revision")
    source_pin = _source_run(manifest)
    source_run = _gh_api_json(f"repos/{source_pin['repository']}/actions/runs/{source_pin['run_id']}")
    if manifest["schema_version"] == 2:
        verify_qualification_run(manifest, source_run)
    else:
        expected = manifest["source_run"]
        for actual_key, expected_key in (
            ("id", "run_id"), ("run_attempt", "run_attempt"), ("workflow_id", "workflow_id"),
            ("path", "workflow_path"), ("event", "event"), ("conclusion", "conclusion"),
            ("head_sha", "candidate_commit"),
        ):
            require(source_run.get(actual_key) == expected.get(expected_key),
                    f"historical qualification run {actual_key} differs from its pinned identity")
        require(
            source_run.get("repository", {}).get("full_name") == expected["repository"]
            and source_run.get("repository", {}).get("id") == expected["repository_id"]
            and source_run.get("head_repository", {}).get("full_name") == expected["repository"]
            and source_run.get("head_branch") == "main",
            "historical qualification run repository or branch mismatch",
        )

    def artifact_index(run_id: int) -> dict:
        pages = _gh_api_json(f"repos/{source_pin['repository']}/actions/runs/{run_id}/artifacts?per_page=100", paginate=True)
        require(isinstance(pages, list) and bool(pages), f"artifact listing for run {run_id} is empty")
        totals = {page.get("total_count") for page in pages if isinstance(page, dict)}
        require(len(totals) == 1 and type(next(iter(totals))) is int,
                f"artifact listing for run {run_id} has inconsistent pagination metadata")
        artifacts = [item for page in pages for item in page.get("artifacts", [])]
        require(len(artifacts) == next(iter(totals)), f"artifact listing for run {run_id} is incomplete")
        return {"total_count": len(artifacts), "artifacts": artifacts}

    source_index = artifact_index(source_pin["run_id"])
    runs = {source_pin["run_id"]: source_run}
    indexes = {source_pin["run_id"]: source_index}
    recovery_runs = {}
    recovery_approvals = {}
    legacy_revalidation_id = None
    if manifest["schema_version"] == 1:
        expected = manifest["recovery_run"]
        actual = _gh_api_json(f"repos/{source_pin['repository']}/actions/runs/{expected['run_id']}")
        verify_source_and_recovery_runs(manifest, source_run, actual)
        recovery_index = artifact_index(expected["run_id"])
        pin = manifest["expected_evidence"]
        artifact = _artifact_by_id(recovery_index, pin["recovery_record_artifact_id"], actual, "historical recovery record")
        require(
            artifact.get("name") == pin["recovery_record_artifact_name"]
            and artifact.get("digest") == f"sha256:{pin['recovery_record_artifact_sha256']}",
            "historical recovery artifact identity or checksum mismatch",
        )
        revalidation = [item for item in recovery_index["artifacts"]
                        if item.get("name") == "v0-110-0-cnpg-revalidation"]
        require(len(revalidation) == 1, "historical CNPG revalidation artifact is missing or ambiguous")
        _artifact_by_id(recovery_index, revalidation[0].get("id"), actual, "historical CNPG revalidation")
        legacy_revalidation_id = revalidation[0]["id"]
        recovery_contract_path = (ROOT / manifest["recovery_contract"]["path"]).resolve()
        recovery_contract = verify_frozen_recovery_contract(manifest, recovery_contract_path)
        recovery_comment = _gh_api_json(
            f"repos/{source_pin['repository']}/issues/comments/{manifest['recovery_contract']['approval_comment_id']}"
        )
        recovery_permission = _gh_api_json(
            f"repos/{source_pin['repository']}/collaborators/{recovery_contract['authorization']['approved_by']}/permission"
        )
        cnpg_recovery.verify_maintainer_approval(recovery_contract, recovery_comment, recovery_permission)
        recovery_approvals[expected["run_id"]] = (recovery_comment, recovery_permission)
        recovery_runs[expected["run_id"]] = actual
        runs[expected["run_id"]] = actual
        indexes[expected["run_id"]] = recovery_index
    for record in manifest.get("recovery_records", []):
        expected = record["recovery_workflow"]
        actual = _gh_api_json(f"repos/{source_pin['repository']}/actions/runs/{expected['run_id']}")
        for actual_key, expected_key in (
            ("id", "run_id"), ("run_attempt", "run_attempt"), ("path", "workflow_path"),
            ("event", "event"), ("conclusion", "conclusion"), ("head_sha", "head_sha"),
        ):
            require(actual.get(actual_key) == expected.get(expected_key),
                    f"recovery run {actual_key} differs from the pinned recovery run")
        require(
            actual.get("status", "completed") == "completed"
            and actual.get("conclusion") == "success",
            f"recovery run is not completed with success (status={actual.get('status')!r}, conclusion={actual.get('conclusion')!r})",
        )
        require(
            actual.get("head_branch") == "main"
            and actual.get("repository", {}).get("full_name") == source_pin["repository"]
            and actual.get("head_repository", {}).get("full_name") == source_pin["repository"],
            "recovery run is not from the trusted repository main branch",
        )
        index = artifact_index(expected["run_id"])
        pin = record["result_artifact"]
        artifact = _artifact_by_id(index, pin["id"], actual, "recovery acceptance")
        require(artifact.get("name") == pin["name"] and artifact.get("digest") == f"sha256:{pin['sha256']}",
                "recovery acceptance artifact identity or checksum mismatch")
        if manifest["schema_version"] == 2:
            recovery_contract_path = (ROOT / record["recovery_contract_path"]).resolve()
            recovery_contract = qualification_recovery.load_recovery_contract(recovery_contract_path)
            comment = _gh_api_json(
                f"repos/{source_pin['repository']}/issues/comments/{record['approval']['comment_id']}"
            )
            permission = _gh_api_json(
                f"repos/{source_pin['repository']}/collaborators/{record['approval']['approved_by']}/permission"
            )
            verify_recovery_authorization(record, recovery_contract, comment, permission)
            recovery_approvals[expected["run_id"]] = (comment, permission)
        recovery_runs[expected["run_id"]] = actual
        runs[expected["run_id"]] = actual
        indexes[expected["run_id"]] = index

    evidence = _release_evidence_pin(manifest)
    evidence_unavailable = manifest["schema_version"] == 2 and evidence.get("status") == "unavailable"
    if not evidence_unavailable:
        evidence_artifact = _artifact_by_id(source_index, evidence["artifact_id"], source_run, "qualification evidence")
        require(
            evidence_artifact.get("digest") == f"sha256:{evidence['artifact_sha256']}",
            "qualification evidence artifact identity or checksum mismatch",
        )
        evidence_name = evidence.get("artifact_name")
        if manifest["schema_version"] == 1:
            evidence_name = manifest["expected_evidence"]["release_evidence_artifact_name"]
        require(evidence_artifact.get("name") == evidence_name,
                "qualification evidence artifact name mismatch")
    package_records = []
    for pin in manifest["packages"]:
        run_id = pin.get("run_id", source_pin["run_id"])
        require(run_id in runs, f"package {pin['platform']} references an unavailable source run")
        package_run = runs[run_id]
        expected_attempt = pin.get("run_attempt", source_pin["run_attempt"] if run_id == source_pin["run_id"] else package_run["run_attempt"])
        require(expected_attempt == package_run.get("run_attempt"), f"package {pin['platform']} run attempt mismatch")
        artifact = _artifact_by_id(indexes[run_id], pin["id"], package_run, f"{pin['platform']} package")
        require(artifact.get("name") == pin["name"] and artifact.get("digest") == f"sha256:{pin['artifact_sha256']}",
                f"{pin['platform']} package artifact identity or checksum mismatch")
        package_records.append(pin["id"])
    with tempfile.TemporaryDirectory(prefix="publication-route-") as temp_dir:
        root = Path(temp_dir)
        downloads = root / "artifacts"
        downloads.mkdir()

        def download(artifact_id: int) -> Path:
            path = downloads / f"{artifact_id}.zip"
            path.write_bytes(_gh_api_bytes(
                f"repos/{source_pin['repository']}/actions/artifacts/{artifact_id}/zip"
            ))
            return path

        evidence_pin = _release_evidence_pin(manifest)
        evidence_zip = None if evidence_unavailable else download(evidence_pin["artifact_id"])
        if manifest["schema_version"] == 1:
            legacy = manifest["expected_evidence"]
            recovery_zip = download(legacy["recovery_record_artifact_id"])
            revalidation_zip = download(legacy_revalidation_id)
            with zipfile.ZipFile(revalidation_zip) as archive:
                revalidation_members = [item for item in archive.infolist()
                                        if item.filename == "CNPG-RECOVERY-REVALIDATION.json"]
                require(len(revalidation_members) == 1, "historical CNPG revalidation payload is missing or duplicated")
                revalidation_path = root / "CNPG-RECOVERY-REVALIDATION.json"
                revalidation_path.write_bytes(archive.read(revalidation_members[0]))
            require(file_digest(revalidation_path) == legacy["cnpg_recovery_revalidation_sha256"],
                    "historical CNPG revalidation payload checksum mismatch")
            evidence_result = verify_evidence(
                manifest, source_run, recovery_runs[manifest["recovery_run"]["run_id"]],
                recovery_zip, evidence_zip, root / "verified-evidence",
            )
        else:
            recovery_inputs = []
            for record in manifest.get("recovery_records", []):
                recovery_run_id = record["recovery_workflow"]["run_id"]
                recovery_inputs.append({
                    "run_id": recovery_run_id,
                    "run": recovery_runs[recovery_run_id],
                    "artifact_index": indexes[recovery_run_id],
                    "artifact_zip": download(record["result_artifact"]["id"]),
                    "approval_comment": recovery_approvals[recovery_run_id][0],
                    "permission": recovery_approvals[recovery_run_id][1],
                })
            evidence_result = verify_evidence_v2(
                manifest, source_run, source_index, evidence_zip, recovery_inputs,
                root / "verified-evidence",
            )

        package_inputs = root / "packages"
        package_inputs.mkdir()
        for pin in manifest["packages"]:
            package_inputs.joinpath(f"{pin['id']}.zip").write_bytes(
                _gh_api_bytes(f"repos/{source_pin['repository']}/actions/artifacts/{pin['id']}/zip")
            )
        package_artifacts = [item for index in indexes.values() for item in index["artifacts"]]
        package_index = {"total_count": len(package_artifacts), "artifacts": package_artifacts}
        packages_result = verify_packages(
            manifest, source_run, package_index, package_inputs, root / "verified-packages",
            related_runs=[run for run_id, run in runs.items() if run_id != source_pin["run_id"]],
        )
    return {"status": "passed", "source_run_id": source_pin["run_id"], "package_artifact_ids": package_records,
            "recovery_run_ids": sorted(recovery_runs), "qualification_evidence": evidence_result["status"],
            "verified_packages": len(packages_result["packages"])}


def _zip_json(
    zip_path: Path, member_name: str, label: str, *, max_bytes: int = 32 * 1024 * 1024,
) -> tuple[bytes, dict]:
    try:
        with zipfile.ZipFile(zip_path) as zf:
            infos = [i for i in zf.infolist() if i.filename == member_name]
            require(len(infos) == 1 and infos[0].file_size <= max_bytes,
                    f"{label} file is missing, duplicated, or too large: {member_name}")
            raw = zf.read(infos[0])
    except (OSError, zipfile.BadZipFile) as err:
        raise ValueError(f"{label} artifact is not a readable ZIP archive") from err
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError as err:
        raise ValueError(f"{label} file is malformed JSON") from err
    require(isinstance(doc, dict), f"{label} file must contain a JSON object")
    return raw, doc


def _criterion_shard_measurements(artifact_zip: Path) -> tuple[dict[str, dict], dict[str, bytes]]:
    reports: dict[str, dict] = {}
    raw_files: dict[str, bytes] = {}
    try:
        with zipfile.ZipFile(artifact_zip) as zf:
            for info in zf.infolist():
                if info.is_dir() or info.file_size > 32 * 1024 * 1024:
                    continue
                if info.filename.endswith(".json") and "criterion-regression" in info.filename:
                    try:
                        candidate = json.loads(zf.read(info))
                    except json.JSONDecodeError:
                        raise ValueError(f"malformed Criterion shard evidence JSON: {info.filename}")
                    measurement = candidate.get("measurement") if isinstance(candidate, dict) else None
                    if isinstance(measurement, dict) and measurement.get("kind") == "criterion" and isinstance(measurement.get("samples"), list):
                        shard_id = measurement.get("shard_id")
                        require(isinstance(shard_id, str) and shard_id not in reports,
                                f"missing or duplicate Criterion shard identity in {info.filename}")
                        reports[shard_id] = measurement
                elif info.filename.endswith((".tar.gz", ".tgz")):
                    require(info.filename not in raw_files, f"duplicate raw evidence archive: {info.filename}")
                    raw_files[info.filename] = zf.read(info)
    except (OSError, zipfile.BadZipFile) as err:
        raise ValueError("qualification evidence artifact is not a readable ZIP archive") from err
    return reports, raw_files


def _raw_member(raw_files: dict[str, bytes], path: str) -> bytes:
    # Actions strips the uploaded qualification-logs/ directory from ZIP member names.
    matches = [data for name, data in raw_files.items()
               if name in {path, path.removeprefix("qualification-logs/")} or name.endswith("/" + path)]
    require(len(matches) == 1, f"Criterion raw archive is missing or ambiguous: {path}")
    return matches[0]


def _verify_criterion_measurement(
    measurement: dict,
    *,
    expected_shard_id: str,
    source_run: dict,
    runtime_commit: str,
    qualification_contract: dict,
    linux_package_sha256: str,
    raw_files: dict[str, bytes],
) -> None:
    require(
        measurement.get("status") == "pass"
        and measurement.get("kind") == "criterion"
        and measurement.get("shard_id") == expected_shard_id
        and measurement.get("candidate_commit") == runtime_commit
        and measurement.get("artifact_digest") == linux_package_sha256
        and measurement.get("paired_repetitions") == 3
        and measurement.get("execution_order_strategy") == CRITERION_ORDER_STRATEGY,
        f"Criterion shard {expected_shard_id} is failed, mismatched, or uses an unapproved protocol",
    )
    samples = measurement.get("samples")
    order = measurement.get("execution_order")
    require(
        isinstance(samples, list) and len(samples) == 6
        and isinstance(order, list) and len(order) == 6
        and order.count("baseline") == 3 and order.count("candidate") == 3
        and all(order[i] != order[i + 1] for i in (0, 2, 4))
        and measurement.get("execution_order_seed") is not None
        and isinstance(measurement.get("execution_order_seed"), int)
        and not isinstance(measurement.get("execution_order_seed"), bool),
        f"Criterion shard {expected_shard_id} does not retain three complete paired samples and order",
    )
    settings = measurement.get("criterion_settings")
    require(
        settings == {
            "sample_size": 100,
            "measurement_time_seconds": 5,
            "warm_up_seconds": 1,
            "execution_context": "shared-per-shard-binary-working-directory-and-preload-path",
        }
        and type(settings.get("sample_size")) is int
        and type(settings.get("measurement_time_seconds")) is int
        and type(settings.get("warm_up_seconds")) is int
        and measurement.get("threshold_fraction") == 0.10
        and measurement.get("minimum_absolute_delta_ns") == 250,
        f"Criterion shard {expected_shard_id} settings or approved thresholds are malformed",
    )
    provenance = measurement.get("provenance")
    require(isinstance(provenance, dict) and isinstance(provenance.get("environment"), dict),
            f"Criterion shard {expected_shard_id} provenance environment is missing")
    workflow = provenance["environment"].get("workflow", {})
    require(isinstance(workflow, dict), f"Criterion shard {expected_shard_id} workflow provenance is malformed")
    run_id = str(workflow.get("run_id", ""))
    seed = int.from_bytes(
        hashlib.sha256(f"pg-trickle-criterion-order-v1\0{run_id}\0{expected_shard_id}".encode("utf-8")).digest()[:8],
        "big",
    )
    orientations = ((0, 0, 1), (0, 1, 0), (1, 0, 0), (1, 1, 0), (1, 0, 1), (0, 1, 1))
    expected_order = [
        side
        for candidate_first in orientations[seed % len(orientations)]
        for side in (("candidate", "baseline") if candidate_first else ("baseline", "candidate"))
    ]
    require(
        str(workflow.get("run_id")) == str(source_run["run_id"])
        and str(workflow.get("run_attempt")) == str(source_run["run_attempt"])
        and measurement["execution_order_seed"] == seed
        and order == expected_order,
        f"Criterion shard {expected_shard_id} seed, order, or original workflow identity is mismatched",
    )
    require(isinstance(provenance, dict) and provenance.get("schema_version") == 1,
            f"Criterion shard {expected_shard_id} provenance schema is missing")
    baseline, candidate = provenance.get("baseline"), provenance.get("candidate")
    environment = provenance.get("environment")
    source_versions = qualification_contract.get("source_versions", [])
    expected_baseline = max(source_versions, key=lambda v: tuple(map(int, v.split(".")))) if source_versions else None
    require(
        isinstance(baseline, dict)
        and baseline.get("release_version") == expected_baseline
        and baseline.get("ref") == f"v{expected_baseline}"
        and isinstance(baseline.get("commit"), str) and SHA40_RE.fullmatch(baseline["commit"]) is not None
        and isinstance(baseline.get("builds"), dict)
        and isinstance(candidate, dict)
        and candidate.get("commit") == runtime_commit
        and isinstance(candidate.get("builds"), dict)
        and isinstance(environment, dict),
        f"Criterion shard {expected_shard_id} baseline/candidate source and build identities are malformed",
    )
    runner, host = environment.get("runner"), environment.get("host")
    toolchain, build, workflow = environment.get("toolchain"), environment.get("build"), environment.get("workflow")
    require(
        isinstance(runner, dict)
        and all(isinstance(runner.get(key), str) and runner[key] for key in ("provider", "class", "environment", "os", "architecture", "image_os", "image_version"))
        and isinstance(host, dict)
        and isinstance(host.get("cpu_model"), str) and bool(host["cpu_model"])
        and isinstance(host.get("architecture"), str) and bool(host["architecture"])
        and isinstance(host.get("os"), str) and isinstance(host.get("kernel"), str)
        and isinstance(toolchain, dict)
        and all(isinstance(toolchain.get(key), str) and toolchain[key] for key in ("python_version", "rustc_verbose", "cargo", "criterion_version", "rustc_target"))
        and isinstance(build, dict)
        and all(isinstance(build.get(key), str) and build[key] for key in ("profile", "target", "cargo_lock_sha256"))
        and SHA256_RE.fullmatch(build["cargo_lock_sha256"]) is not None
        and build["target"] == toolchain.get("rustc_target")
        and runner.get("os") == "Linux"
        and str(runner.get("architecture", "")).lower() in {"x64", "amd64"}
        and str(host.get("architecture", "")).lower() in {"x86_64", "amd64"}
        and build["target"].startswith("x86_64-")
        and "-linux-" in build["target"]
        and isinstance(workflow, dict)
        and str(workflow.get("run_id")) == str(source_run["run_id"])
        and str(workflow.get("run_attempt")) == str(source_run["run_attempt"])
        and isinstance(workflow.get("job"), str) and bool(workflow["job"]),
        f"Criterion shard {expected_shard_id} must use native Linux/AMD64 and complete runner, CPU, toolchain, build, and original workflow provenance",
    )
    topology = host.get("topology")
    cpu_id = topology.get("measurement_cpu_id") if isinstance(topology, dict) else None
    cpu_ids = topology.get("available_cpu_ids") if isinstance(topology, dict) else None
    require(
        isinstance(topology, dict)
        and type(cpu_id) is int and cpu_id >= 0
        and isinstance(cpu_ids, list) and cpu_id in cpu_ids,
        f"Criterion shard {expected_shard_id} pinned measurement CPU is missing or unavailable",
    )
    for side, identity in (("baseline", baseline), ("candidate", candidate)):
        builds = identity["builds"]
        require(isinstance(builds.get("binaries"), dict) and bool(builds["binaries"]),
                f"Criterion shard {expected_shard_id} {side} benchmark build identities are missing")
        require(
            isinstance(builds.get("criterion_version"), str)
            and builds["criterion_version"] == toolchain["criterion_version"]
            and builds.get("profile") == "bench"
            and isinstance(builds.get("features"), str) and bool(builds["features"])
            and isinstance(builds.get("rustflags"), str)
            and isinstance(builds.get("cargo_encoded_rustflags"), str)
            and isinstance(builds.get("cargo_lock_sha256"), str)
            and SHA256_RE.fullmatch(builds["cargo_lock_sha256"]) is not None
            and all(
                isinstance(binary, dict)
                and isinstance(binary.get("path"), str) and bool(binary["path"])
                and type(binary.get("size_bytes")) is int and binary["size_bytes"] > 0
                and SHA256_RE.fullmatch(binary.get("sha256", "")) is not None
                for binary in builds["binaries"].values()
            ),
            f"Criterion shard {expected_shard_id} {side} build provenance is malformed",
        )
        preload = builds.get("preload_library")
        require(
            isinstance(preload, dict)
            and isinstance(preload.get("path"), str) and bool(preload["path"])
            and type(preload.get("size_bytes")) is int and preload["size_bytes"] > 0
            and SHA256_RE.fullmatch(preload.get("sha256", "")) is not None,
            f"Criterion shard {expected_shard_id} {side} preload build identity is malformed",
        )
    base_preload = baseline["builds"]["preload_library"]
    candidate_preload = candidate["builds"]["preload_library"]
    require(
        base_preload["size_bytes"] == candidate_preload["size_bytes"]
        and base_preload["sha256"] == candidate_preload["sha256"],
        f"Criterion shard {expected_shard_id} used mismatched preload libraries",
    )
    for index, sample in enumerate(samples):
        require(
            isinstance(sample, dict)
            and sample.get("order") == index + 1
            and sample.get("side") == order[index]
            and sample.get("measurement_cpu_id") == cpu_id
            and sample.get("source_commit") == (runtime_commit if order[index] == "candidate" else baseline["commit"])
            and isinstance(sample.get("estimates"), dict)
            and bool(sample["estimates"]),
            f"Criterion shard {expected_shard_id} sample {index + 1} is incomplete or mismatched",
        )
        require(
            all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v > 0 for v in sample["estimates"].values()),
            f"Criterion shard {expected_shard_id} sample {index + 1} has invalid estimates",
        )
    benches = measurement.get("benches")
    require(
        isinstance(benches, list) and bool(benches)
        and all(isinstance(bench, str) and bench for bench in benches)
        and len(benches) == len(set(benches))
        and all(set(identity["builds"]["binaries"]) == set(benches) for identity in (baseline, candidate)),
        f"Criterion shard {expected_shard_id} benchmark build inventories do not match the selected shard",
    )
    # A bench binary produces many distinct Criterion labels.
    benchmarks = measurement.get("benchmarks")
    candidate_only = measurement.get("candidate_only_benchmarks", [])
    require(isinstance(benchmarks, list) and benchmarks and isinstance(candidate_only, list)
            and all(isinstance(item, dict) and isinstance(item.get("label"), str) and item["label"]
                    for item in benchmarks)
            and all(isinstance(label, str) and label for label in candidate_only),
            f"Criterion shard {expected_shard_id} has a malformed benchmark inventory")
    labels = {item["label"] for item in benchmarks}
    inventories = {"baseline": labels, "candidate": labels.union(candidate_only)}
    require(
        len(labels) == len(benchmarks)
        and len(inventories["candidate"]) == len(labels) + len(candidate_only)
        and all(set(sample["estimates"]) == inventories[sample["side"]] for sample in samples),
        f"Criterion shard {expected_shard_id} samples differ from the reported benchmark inventory",
    )
    warnings = measurement.get("diagnostic_warnings")
    require(isinstance(warnings, list) and all(isinstance(item, dict) for item in warnings),
            f"Criterion shard {expected_shard_id} diagnostics are missing or malformed")
    require(
        all(
            warning.get("code") == "material_pair_outliers_below_median_gate"
            and isinstance(warning.get("benchmark"), str) and bool(warning["benchmark"])
            and isinstance(warning.get("pairs"), list) and bool(warning["pairs"])
            and all(type(pair) is int and pair in {1, 2, 3} for pair in warning["pairs"])
            for warning in warnings
        ),
        f"Criterion shard {expected_shard_id} contains malformed diagnostic warnings",
    )
    raw_records = measurement.get("raw_evidence")
    raw_paths = measurement.get("raw_evidence_files")
    raw_path = raw_records[0].get("path") if isinstance(raw_records, list) and raw_records and isinstance(raw_records[0], dict) else None
    require(
        isinstance(raw_records, list) and len(raw_records) == 1
        and isinstance(raw_paths, list) and len(raw_paths) == 1
        and raw_records[0].get("path") == raw_paths[0]
        and isinstance(raw_path, str)
        and not PurePosixPath(raw_path).is_absolute()
        and ".." not in PurePosixPath(raw_path).parts
        and type(raw_records[0].get("size_bytes")) is int and raw_records[0]["size_bytes"] > 0
        and SHA256_RE.fullmatch(raw_records[0].get("sha256", "")) is not None,
        f"Criterion shard {expected_shard_id} raw archive identity is incomplete",
    )
    raw = _raw_member(raw_files, raw_path)
    require(
        len(raw) == raw_records[0]["size_bytes"] and digest(raw) == raw_records[0]["sha256"],
        f"Criterion shard {expected_shard_id} raw archive size or SHA-256 mismatch",
    )
    baseline_version = max(
        qualification_contract.get("source_versions", []),
        key=lambda version: tuple(map(int, version.split("."))),
    )
    with tempfile.TemporaryDirectory(prefix="criterion-report-") as temp_dir:
        raw_archive = Path(temp_dir) / "criterion.tar.gz"
        raw_archive.write_bytes(raw)
        qualification_recovery.verify_criterion_paired_report(
            measurement,
            expected_candidate_commit=runtime_commit,
            expected_baseline_version=baseline_version,
            expected_baseline_commit=baseline["commit"],
            expected_shard_id=expected_shard_id,
            expected_source_run_id=str(source_run["run_id"]),
            raw_archive_path=raw_archive,
            expected_raw_sha256=raw_records[0]["sha256"],
            expected_raw_size_bytes=raw_records[0]["size_bytes"],
        )


def _valid_aggregate_criterion_benchmark(item: object) -> bool:
    if not isinstance(item, dict) or item.get("status") != "pass":
        return False
    if any(
        not isinstance(item.get(field), (int, float))
        or isinstance(item[field], bool)
        or not math.isfinite(item[field])
        for field in ("baseline_ns", "candidate_ns", "delta_ns", "regression_pct", "median_delta_ns", "median_regression_pct")
    ):
        return False
    pairs = item.get("pairs")
    positions = [
        position
        for pair in pairs if isinstance(pair, dict)
        for position in (pair.get("baseline_order"), pair.get("candidate_order"))
    ] if isinstance(pairs, list) else []
    return (
        isinstance(pairs, list)
        and len(pairs) == 3
        and sorted(positions) == list(range(1, 7))
        and all(
            isinstance(pair, dict)
            and pair.get("pair") == number
            and type(pair.get("baseline_order")) is int and 1 <= pair["baseline_order"] <= 6
            and type(pair.get("candidate_order")) is int and 1 <= pair["candidate_order"] <= 6
            and pair["baseline_order"] != pair["candidate_order"]
            and {pair["baseline_order"], pair["candidate_order"]} == {number * 2 - 1, number * 2}
            and isinstance(pair.get("baseline_ns"), (int, float)) and not isinstance(pair["baseline_ns"], bool)
            and math.isfinite(pair["baseline_ns"]) and pair["baseline_ns"] > 0
            and isinstance(pair.get("candidate_ns"), (int, float)) and not isinstance(pair["candidate_ns"], bool)
            and math.isfinite(pair["candidate_ns"]) and pair["candidate_ns"] > 0
            and isinstance(pair.get("delta_ns"), (int, float)) and not isinstance(pair["delta_ns"], bool)
            and math.isfinite(pair["delta_ns"])
            and isinstance(pair.get("regression_pct"), (int, float)) and not isinstance(pair["regression_pct"], bool)
            and math.isfinite(pair["regression_pct"])
            and type(pair.get("material_regression")) is bool
            for number, pair in enumerate(pairs, start=1)
        )
        and item["delta_ns"] == item["median_delta_ns"]
        and item["regression_pct"] == item["median_regression_pct"]
    )


def _recovery_record_artifact_matches(acceptance: dict, pin: dict) -> bool:
    embedded = acceptance.get("recovery_record_artifact")
    if not isinstance(embedded, dict) or embedded.get("name") != pin["name"]:
        return False
    embedded_id, embedded_sha = embedded.get("id"), embedded.get("sha256")
    return (
        (embedded_id is None or (type(embedded_id) is int and embedded_id == pin["id"]))
        and (embedded_sha is None or embedded_sha == pin["sha256"])
    )


def _criterion_samples_from_archive(raw_archive: bytes, comparison: dict) -> list[dict]:
    """Read individual samples from the checksum-pinned archive without rerunning Criterion."""
    try:
        with tarfile.open(fileobj=io.BytesIO(raw_archive), mode="r:gz") as archive:
            members = archive.getmembers()
            names = [item.name for item in members]
            require(
                len(names) == len(set(names))
                and all(not name.startswith("/") and ".." not in PurePosixPath(name).parts for name in names)
                and all(item.isfile() or item.isdir() for item in members),
                "Criterion raw archive has duplicate, unsafe, or unsupported members",
            )
            by_name = {item.name: item for item in members}

            def read_json(name: str) -> dict:
                member = by_name.get(name)
                require(member is not None and member.isfile() and member.size <= 32 * 1024 * 1024,
                        f"Criterion raw archive member is missing or too large: {name}")
                stream = archive.extractfile(member)
                require(stream is not None, f"Criterion raw archive member is unreadable: {name}")
                try:
                    value = json.loads(stream.read())
                except (UnicodeDecodeError, json.JSONDecodeError) as err:
                    raise ValueError(f"Criterion raw archive member is malformed JSON: {name}") from err
                require(isinstance(value, dict), f"Criterion raw archive member is not an object: {name}")
                return value

            provenance = comparison["provenance"]
            require(
                read_json("environment.json") == provenance.get("environment")
                and read_json("builds.json") == {
                    "baseline": provenance.get("baseline", {}).get("builds"),
                    "candidate": provenance.get("candidate", {}).get("builds"),
                },
                "Criterion raw archive environment or build provenance differs from the accepted record",
            )
            samples = []
            for index, side in enumerate(comparison["execution_order"], start=1):
                prefix = f"runs/{index:02d}-{side}"
                sample = read_json(f"{prefix}/run.json")
                require(
                    read_json(f"{prefix}/build.json") == provenance.get(side, {}).get("builds"),
                    f"Criterion raw archive {side} build identity differs for sample {index}",
                )
                estimates = {}
                for name in names:
                    if name.startswith(prefix + "/criterion/") and name.endswith("/new/estimates.json"):
                        label = "/".join(name[len(prefix + "/criterion/"):].split("/")[:-2])
                        estimate_doc = read_json(name)
                        mean = estimate_doc.get("mean")
                        value = mean.get("estimate", mean.get("point_estimate")) if isinstance(mean, dict) else None
                        require(
                            bool(label) and label not in estimates
                            and isinstance(value, (int, float)) and not isinstance(value, bool)
                            and math.isfinite(value) and value > 0,
                            f"Criterion raw archive estimate is invalid or duplicated: {name}",
                        )
                        estimates[label] = value
                require(bool(estimates), f"Criterion raw archive has no estimates for sample {index}")
                samples.append({**sample, "estimates": estimates})
            return samples
    except (OSError, tarfile.TarError) as err:
        raise ValueError("Criterion raw evidence is not a readable gzip tar archive") from err


def _verify_recovery_acceptance(
    acceptance: dict,
    manifest: dict,
    recovery: dict,
    recovery_contract: dict,
    *,
    qualification_contract: dict | None = None,
    qualification_raw_files: dict[str, bytes] | None = None,
    recovery_raw_files: dict[str, bytes] | None = None,
) -> None:
    source = manifest["qualification"]["run"]
    evidence = manifest["qualification"]["evidence"]
    evidence_unavailable = evidence.get("status") == "unavailable"
    rec_run = recovery["recovery_workflow"]
    rec_artifact = recovery["result_artifact"]
    original = acceptance.get("original_qualification", {})
    original_artifact = original.get("qualification_result_artifact")
    rec_execution = acceptance.get("recovery_execution", {})
    rec_authorization = acceptance.get("recovery_authorization", {})
    trusted_tooling = recovery_contract.get("recovery_tooling_commit")
    require(
        acceptance.get("schema_version") == 2
        and acceptance.get("status") == "passed"
        and acceptance.get("overall_verdict") == "accepted"
        and acceptance.get("release_version") == manifest["release_version"]
        and acceptance.get("runtime_candidate_commit") == manifest["runtime_candidate_commit"]
        and acceptance.get("intended_release_commit") == manifest["accepted_release_commit"]
        and acceptance.get("original_workflow_conclusion_preserved") is True
        and acceptance.get("publication_performed") is False
        and acceptance.get("artifact_publication_performed") is False,
        "recovery acceptance result is failed or changes the authorized release identity",
    )
    qualification_recovery.validate_acceptance_record(
        acceptance,
        expected_release_version=manifest["release_version"],
        expected_runtime_candidate=manifest["runtime_candidate_commit"],
        expected_intended_commit=manifest["accepted_release_commit"],
        expected_source_run_id=source["run_id"],
        expected_source_run_attempt=source["run_attempt"],
        expected_qualification_evidence_sha256=None if evidence_unavailable else evidence["file_sha256"],
        expected_recovery_contract_sha256=recovery["recovery_contract_sha256"],
    )
    if evidence_unavailable:
        orig_ev_ok = (
            acceptance.get("original_evidence_state") == "incomplete"
            and original_artifact is None
            and isinstance(original.get("incomplete_evidence"), dict)
            and original["incomplete_evidence"].get("original_aggregate_status") == evidence["original_aggregate_status"]
            and recovery_contract.get("original_evidence_state") == "incomplete"
        )
    else:
        orig_ev_ok = (
            acceptance.get("original_evidence_state", "complete") == "complete"
            and isinstance(original_artifact, dict)
            and original_artifact.get("id") == evidence["artifact_id"]
            and original_artifact.get("name") == evidence["artifact_name"]
            and original_artifact.get("sha256") == evidence["artifact_sha256"]
            and original_artifact.get("release_evidence_sha256") == evidence["file_sha256"]
        )
    require(
        original.get("repository") == source["repository"]
        and original.get("repository_id") == source["repository_id"]
        and original.get("workflow_id") == source["workflow_id"]
        and original.get("workflow_path") == source["workflow_path"]
        and original.get("run_id") == source["run_id"]
        and original.get("run_attempt") == source["run_attempt"]
        and original.get("event") == source["event"]
        and original.get("conclusion") == source["conclusion"]
        and original.get("candidate_commit") == source["candidate_commit"]
        and orig_ev_ok,
        "recovery acceptance result rewrites the original qualification or evidence identity",
    )
    require(
        acceptance.get("qualification_contract") == manifest["qualification"]["contract"]
        and rec_execution.get("repository") == source["repository"]
        and rec_execution.get("workflow_path") == rec_run["workflow_path"]
        and rec_execution.get("run_id") == rec_run["run_id"]
        and rec_execution.get("run_attempt") == rec_run["run_attempt"]
        and rec_execution.get("event") == rec_run["event"]
        and rec_execution.get("head_sha") == rec_run["head_sha"]
        and rec_execution.get("conclusion") in {None, "success"}
        and isinstance(trusted_tooling, str) and SHA40_RE.fullmatch(trusted_tooling) is not None
        and acceptance.get("recovery_tooling_commit") == trusted_tooling
        and acceptance.get("recovery_implementation_commit") == rec_run["head_sha"]
        and rec_authorization.get("contract_path") == recovery["recovery_contract_path"]
        and rec_authorization.get("contract_sha256") == recovery["recovery_contract_sha256"]
        and rec_authorization.get("issue") == recovery["approval"]["issue"]
        and rec_authorization.get("comment_id") == recovery["approval"]["comment_id"]
        and rec_authorization.get("approved_by") == recovery["approval"]["approved_by"]
        and rec_authorization.get("approved_permission") == "admin"
        and rec_authorization.get("body_sha256") == recovery["approval"]["body_sha256"],
        "recovery acceptance result does not match its authorized workflow or maintainer approval",
    )
    require(
        _recovery_record_artifact_matches(acceptance, rec_artifact),
        "recovery acceptance artifact name or optional embedded identity mismatch",
    )
    recovered = acceptance.get("recovered_stages")
    recovered_ids = [item.get("stage_id") for item in recovered if isinstance(item, dict)] if isinstance(recovered, list) else []
    allowed_stages = {item["stage_id"]: item for item in recovery_contract.get("allowed_stages", [])}
    require(
        bool(recovered_ids)
        and len(recovered_ids) == len(set(recovered_ids))
        and set(recovered_ids) == set(recovery["recovered_stage_ids"])
        and set(recovered_ids) <= set(allowed_stages)
        and all(
            item.get("action") == allowed_stages[item["stage_id"]].get("action")
            and item.get("failure_category") == allowed_stages[item["stage_id"]].get("failure_category")
            for item in recovered if isinstance(item, dict)
        )
        and all(item.get("status") == "passed" for item in recovered),
        "recovery acceptance has missing, duplicate, blocked, or unauthorized recovered stages",
    )
    accounting = acceptance.get("suite_accounting", {})
    require(
        isinstance(accounting, dict)
        and not accounting.get("missing_suites")
        and not accounting.get("duplicate_suites")
        and not accounting.get("failed_suites")
        and not accounting.get("missing_cases")
        and not accounting.get("duplicate_cases")
        and set(accounting.get("passed_suites", [])) == set(accounting.get("required_suites", [])),
        "recovery acceptance suite or case accounting is incomplete",
    )
    requirements = acceptance.get("requirements")
    require(
        isinstance(requirements, list) and bool(requirements)
        and all(isinstance(item, dict) and item.get("status") == "passed" for item in requirements),
        "recovery acceptance has missing or failed mandatory requirements",
    )
    if "criterion-regression" in accounting.get("required_suites", []):
        criterion = acceptance.get("criterion")
        require(
            isinstance(criterion, dict)
            and criterion.get("status") == "passed"
            and criterion.get("methodology") == "median-of-three-paired"
            and criterion.get("policy", {}).get("maximum_relative_regression_pct") == 10
            and criterion.get("policy", {}).get("minimum_absolute_delta_ns") == 250
            and criterion.get("policy", {}).get("paired_repetitions", 3) == 3
            and criterion.get("policy", {}).get("execution_order_strategy", CRITERION_ORDER_STRATEGY) == CRITERION_ORDER_STRATEGY
            and isinstance(criterion.get("comparisons"), list)
            and bool(criterion["comparisons"]),
            "recovery acceptance is missing the approved Criterion evidence contract",
        )
        # Reconcile Criterion execution shards with the qualification plan (not required_shards).
        planned_shards = release_qualification_plan.get_suite_shards("criterion-regression")
        required_criterion_shards = {item["shard_id"] for item in planned_shards}
        planned_benches = {item["shard_id"]: list(item["selector"]["benches"]) for item in planned_shards}
        comparisons = criterion["comparisons"]
        comparison_ids = [item.get("shard_id") for item in comparisons if isinstance(item, dict)]
        require(
            required_criterion_shards
            and len(comparison_ids) == len(comparisons)
            and len(comparison_ids) == len(set(comparison_ids))
            and set(comparison_ids) == required_criterion_shards,
            "recovery acceptance Criterion shards differ from the qualification plan",
        )
        stage_dispositions = {
            item["stage_id"]: item["disposition"]
            for item in acceptance.get("stage_dispositions", [])
            if isinstance(item, dict) and isinstance(item.get("stage_id"), str)
        }
        recovered_by_stage = {item["stage_id"]: item for item in recovered}
        for comparison in comparisons:
            raw_records = comparison.get("raw_evidence") if isinstance(comparison, dict) else None
            comp_benches = comparison.get("benches") if isinstance(comparison, dict) else None
            expected_benches = planned_benches.get(comparison.get("shard_id")) if isinstance(comparison, dict) else None
            require(
                isinstance(comparison, dict)
                and comparison.get("status") == "pass"
                and comparison.get("methodology") == "median-of-three-paired"
                and comparison.get("execution_order_strategy") == CRITERION_ORDER_STRATEGY
                and type(comparison.get("execution_order_seed")) is int
                and isinstance(comparison.get("execution_order"), list)
                and len(comparison["execution_order"]) == 6
                and isinstance(comparison.get("provenance"), dict)
                and isinstance(comparison.get("diagnostic_warnings"), list)
                and isinstance(comp_benches, list)
                and comp_benches == expected_benches
                and isinstance(raw_records, list) and len(raw_records) == 1
                and isinstance(raw_records[0], dict)
                and isinstance(raw_records[0].get("path"), str) and bool(raw_records[0]["path"])
                and not PurePosixPath(raw_records[0]["path"]).is_absolute()
                and ".." not in PurePosixPath(raw_records[0]["path"]).parts
                and type(raw_records[0].get("size_bytes")) is int and raw_records[0]["size_bytes"] > 0
                and SHA256_RE.fullmatch(raw_records[0].get("sha256", "")) is not None
                and isinstance(comparison.get("benchmarks"), list)
                and bool(comparison["benchmarks"])
                and all(
                    isinstance(item, dict) and isinstance(item.get("label"), str) and bool(item["label"])
                    and _valid_aggregate_criterion_benchmark(item)
                    for item in comparison["benchmarks"]
                ),
                "recovery acceptance Criterion comparison is malformed or incomplete",
            )
            raw_ref = raw_records[0]
            candidates = []
            for archive_map in (qualification_raw_files or {}, recovery_raw_files or {}):
                matches = [
                    data for name, data in archive_map.items()
                    if name in {raw_ref["path"], raw_ref["path"].removeprefix("qualification-logs/")}
                    or name.endswith("/" + raw_ref["path"])
                ]
                require(len(matches) <= 1, f"recovery Criterion raw archive is ambiguous: {raw_ref['path']}")
                candidates.extend(matches)
            require(
                bool(candidates) and len({digest(item) for item in candidates}) == 1,
                f"recovery Criterion raw archive is missing or conflicting: {raw_ref['path']}",
            )
            require(
                len(candidates[0]) == raw_ref["size_bytes"] and digest(candidates[0]) == raw_ref["sha256"],
                f"recovery Criterion raw archive size or SHA-256 mismatch: {raw_ref['path']}",
            )
            linux_package_sha = next(
                pin["package_sha256"] for pin in manifest["packages"] if pin["platform"] == "linux-amd64"
            )
            _verify_criterion_measurement(
                {
                    "status": "pass",
                    "kind": "criterion",
                    "schema_version": 2,
                    "shard_id": comparison["shard_id"],
                    "candidate_commit": manifest["runtime_candidate_commit"],
                    "baseline_version": comparison["provenance"]["baseline"]["release_version"],
                    "artifact_digest": linux_package_sha,
                    "paired_repetitions": 3,
                    "threshold_fraction": 0.10,
                    "minimum_absolute_delta_ns": 250,
                    "execution_order_strategy": comparison["execution_order_strategy"],
                    "execution_order_seed": comparison["execution_order_seed"],
                    "execution_order": comparison["execution_order"],
                    "samples": _criterion_samples_from_archive(candidates[0], comparison),
                    "criterion_settings": {
                        "sample_size": 100,
                        "measurement_time_seconds": 5,
                        "warm_up_seconds": 1,
                        "execution_context": "shared-per-shard-binary-working-directory-and-preload-path",
                    },
                    "provenance": comparison["provenance"],
                    "benches": list(comp_benches),
                    "compared_benchmarks": len(comparison["benchmarks"]),
                    "benchmarks": comparison["benchmarks"],
                    "candidate_only_benchmarks": list(comparison.get("candidate_only_benchmarks", [])),
                    "diagnostic_warnings": comparison["diagnostic_warnings"],
                    "raw_evidence": raw_records,
                    "raw_evidence_files": [raw_ref["path"]],
                },
                expected_shard_id=comparison["shard_id"],
                source_run=(
                    rec_run
                    if recovered_by_stage.get(comparison["shard_id"], {}).get("action") == "rerun"
                    and stage_dispositions.get(comparison["shard_id"]) == "rerun"
                    else source
                ),
                runtime_commit=manifest["runtime_candidate_commit"],
                qualification_contract=qualification_contract or {},
                linux_package_sha256=linux_package_sha,
                raw_files={raw_ref["path"]: candidates[0]},
            )

    # Verify ASan evidence whenever recovered or recorded on the acceptance record.
    asan_authorized = "unsafe-asan" in allowed_stages and allowed_stages["unsafe-asan"].get("action") == "rerun"
    if asan_authorized or acceptance.get("unsafe_asan") is not None:
        asan = acceptance.get("unsafe_asan")
        require(
            isinstance(asan, dict)
            and asan.get("status") == "passed"
            and asan.get("lane") == "unsafe-asan"
            and asan.get("job_id") == "unsafe-asan"
            and asan.get("candidate_commit") == manifest["runtime_candidate_commit"]
            and asan.get("instrumented") is True
            and isinstance(asan.get("features"), list)
            and all(f in asan["features"] for f in qualification_recovery.ASAN_REQUIRED_FEATURES)
            and asan.get("dockerfile") == qualification_recovery.ASAN_DOCKERFILE
            and isinstance(asan.get("image_id"), str) and re.fullmatch(r"sha256:[0-9a-f]{64}", asan["image_id"]) is not None
            and isinstance(asan.get("workloads_log_sha256"), str) and SHA256_RE.fullmatch(asan["workloads_log_sha256"]) is not None
            and isinstance(asan.get("image_build_log_sha256"), str) and SHA256_RE.fullmatch(asan["image_build_log_sha256"]) is not None
            and asan.get("exit_code") == 0
            and asan.get("sanitizer_findings") == 0
            and isinstance(asan.get("passed_cases"), list) and bool(asan["passed_cases"])
            and not asan.get("missing_cases"),
            "recovery acceptance unsafe-asan evidence is missing, uninstrumented, incomplete, or has sanitizer findings",
        )

    accepted_packages = acceptance.get("packages")
    require(isinstance(accepted_packages, list), "recovery acceptance package records are missing")
    accepted_by_platform = {item.get("platform"): item for item in accepted_packages if isinstance(item, dict)}
    missing_in_recovery = set(recovery_contract.get("missing_platforms", []))
    pinned_in_recovery = {item["platform"] for item in recovery_contract.get("packages", [])}
    require(
        set(accepted_by_platform) == {item["platform"] for item in manifest["packages"]},
        "recovery acceptance package platforms differ from publication pins",
    )
    for pin in manifest["packages"]:
        plat = pin["platform"]
        acc_pkg = accepted_by_platform[plat]
        require(
            acc_pkg.get("artifact_id") == pin["id"]
            and acc_pkg.get("artifact_name") == pin["name"]
            and acc_pkg.get("artifact_sha256") == pin["artifact_sha256"]
            and acc_pkg.get("package_sha256") == pin["package_sha256"],
            f"recovery acceptance package identity for {plat} differs from publication pin",
        )
        if pin.get("origin") == "recovered":
            require(
                plat in missing_in_recovery
                and plat not in pinned_in_recovery
                and acc_pkg.get("origin") == "recovered"
                and acc_pkg.get("source_run_id") == rec_run["run_id"]
                and acc_pkg.get("source_run_attempt") == rec_run["run_attempt"]
                and pin.get("run_id") == rec_run["run_id"]
                and pin.get("run_attempt") == rec_run["run_attempt"],
                f"recovered package {plat} provenance does not match authorized recovery run",
            )
        elif plat in missing_in_recovery:
            raise ValueError(f"missing platform {plat} must be marked origin='recovered' in publication pins")


def _verify_direct_criterion_evidence(
    manifest: dict,
    qual_contract: dict,
    ev_doc: dict,
    shard_reports: dict[str, dict],
    raw_files: dict[str, bytes],
) -> tuple[set[str], int]:
    criterion_suite = [
        item for item in ev_doc["executed_suites"]
        if isinstance(item.get("measurement"), dict) and item["measurement"].get("kind") == "criterion"
    ]
    require(len(criterion_suite) == 1 and criterion_suite[0].get("status") == "passed",
            "accepted qualification must contain one passing Criterion evidence suite")
    criterion = criterion_suite[0]["measurement"]
    budget_result = [b for b in ev_doc.get("performance_budgets", []) if isinstance(b, dict) and b.get("id") == "criterion-regression"]
    require(
        len(budget_result) == 1
        and budget_result[0].get("threshold") == 10
        and budget_result[0].get("minimum_absolute_delta_ns") == 250
        and budget_result[0].get("verdict") == "passed"
        and criterion.get("status") == "pass"
        and criterion.get("threshold_fraction") == 0.10
        and criterion.get("minimum_absolute_delta_ns") == 250
        and criterion.get("candidate_commit") == manifest["runtime_candidate_commit"]
        and criterion.get("artifact_digest") == next(p["package_sha256"] for p in manifest["packages"] if p["platform"] == "linux-amd64")
        and criterion.get("paired_repetitions") == 3
        and criterion.get("compared_benchmarks", 0) > 0,
        "accepted Criterion result is failed, incomplete, or mismatched",
    )
    benchmarks = criterion.get("benchmarks")
    require(
        isinstance(benchmarks, list)
        and len(benchmarks) == criterion.get("compared_benchmarks")
        and all(_valid_aggregate_criterion_benchmark(item) for item in benchmarks)
        and isinstance(criterion.get("diagnostic_warnings"), list)
        and all(
            isinstance(item, dict)
            and item.get("code") == "material_pair_outliers_below_median_gate"
            and isinstance(item.get("benchmark"), str) and bool(item["benchmark"])
            and isinstance(item.get("pairs"), list) and bool(item["pairs"])
            and all(type(pair) is int and pair in {1, 2, 3} for pair in item["pairs"])
            for item in criterion["diagnostic_warnings"]
        )
        and isinstance(criterion.get("raw_evidence_files"), list)
        and bool(criterion["raw_evidence_files"])
        and all(isinstance(path, str) and bool(path) for path in criterion["raw_evidence_files"])
        and len(criterion["raw_evidence_files"]) == len(set(criterion["raw_evidence_files"]))
        and isinstance(criterion.get("provenance_by_shard"), list),
        "Criterion report does not retain three passing pairs for every benchmark",
    )
    # required_shards tracks case coverage. Criterion execution shards live in the plan.
    planned = release_qualification_plan.get_suite_shards("criterion-regression")
    expected_criterion_shards = {item["shard_id"] for item in planned}
    require(
        expected_criterion_shards
        and len(criterion["provenance_by_shard"]) == len(expected_criterion_shards)
        and all(
            isinstance(item, dict)
            and isinstance(item.get("baseline"), dict)
            and isinstance(item.get("candidate"), dict)
            and isinstance(item.get("environment"), dict)
            for item in criterion["provenance_by_shard"]
        ),
        "qualification contract contains no Criterion shards or aggregate provenance is incomplete",
    )
    require(set(shard_reports) == expected_criterion_shards,
            "retained Criterion shard reports differ from the qualification contract")
    linux_sha = next(p["package_sha256"] for p in manifest["packages"] if p["platform"] == "linux-amd64")
    for shard in planned:
        shard_id = shard["shard_id"]
        require(shard_reports[shard_id].get("benches") == shard["selector"]["benches"],
                f"Criterion shard {shard_id} does not cover its planned binary")
        _verify_criterion_measurement(
            shard_reports[shard_id],
            expected_shard_id=shard_id,
            source_run=manifest["qualification"]["run"],
            runtime_commit=manifest["runtime_candidate_commit"],
            qualification_contract=qual_contract,
            linux_package_sha256=linux_sha,
            raw_files=raw_files,
        )
        release_qualification_plan.validate_criterion_count(qual_contract, shard_id, len(shard_reports[shard_id]["benchmarks"]))
    reported = [item for report in shard_reports.values() for item in report["benchmarks"]]
    warnings = [{"shard_id": shard["shard_id"], **warning} for shard in planned
                for warning in shard_reports[shard["shard_id"]]["diagnostic_warnings"]]
    require(benchmarks == sorted(reported, key=lambda item: item["label"])
            and len({item["label"] for item in reported}) == len(reported)
            and criterion["diagnostic_warnings"] == warnings
            and criterion["provenance_by_shard"] == [shard_reports[s["shard_id"]]["provenance"] for s in planned],
            "aggregate Criterion comparisons or provenance differ from verified shards")
    return expected_criterion_shards, len(benchmarks)


def verify_evidence_v2(
    manifest: dict,
    source_run: dict,
    source_artifact_index: dict,
    evidence_zip: Path | None,
    recovery_inputs: list[dict],
    output_dir: Path,
) -> dict:
    require(manifest["schema_version"] == 2, "verify-evidence-v2 requires publication contract schema v2")
    verify_qualification_run(manifest, source_run)
    evidence_pin = manifest["qualification"]["evidence"]
    evidence_unavailable = evidence_pin.get("status") == "unavailable"
    is_recovery_acceptance = manifest["final_acceptance"]["kind"] == "recovery"
    qual_path = (ROOT / manifest["qualification"]["contract"]["path"]).resolve()
    require(qual_path.is_relative_to(ROOT.resolve()) and qual_path.is_file(), "qualification contract is missing")
    require(file_digest(qual_path) == manifest["qualification"]["contract"]["sha256"],
            "qualification contract SHA-256 mismatch")
    qual_contract = read_json(qual_path)
    required_suite_records = [s for s in qual_contract.get("required_suites", []) if s.get("required", True)]
    expected_suite_ids = {s["id"] for s in required_suite_records}
    required_shards = qual_contract.get("required_shards", [])
    expected_cases = set(qual_contract.get("required_cases", []))
    criterion_budget = next((b for b in qual_contract.get("performance_budgets", []) if b.get("id") == "criterion-regression"), None)
    require(
        isinstance(criterion_budget, dict)
        and criterion_budget.get("threshold") == 10
        and criterion_budget.get("minimum_absolute_delta_ns") == 250,
        "qualification contract Criterion thresholds differ from the approved 10% / 250 ns policy",
    )

    raw_ev: bytes | None = None
    qualification_raw_files: dict[str, bytes] = {}
    if evidence_unavailable:
        require(is_recovery_acceptance, "unavailable original evidence requires recovery acceptance")
        require(evidence_zip is None, "must not supply an evidence ZIP when original evidence is declared unavailable")
        planned_crit = release_qualification_plan.get_suite_shards("criterion-regression")
        expected_criterion_shards = {item["shard_id"] for item in planned_crit}
        criterion_benchmark_count = 0
    else:
        require(evidence_zip is not None, "qualification evidence ZIP is required when original evidence is pinned")
        evidence_artifact = _artifact_by_id(source_artifact_index, evidence_pin["artifact_id"], source_run, "qualification evidence")
        require(
            evidence_artifact.get("name") == evidence_pin["artifact_name"]
            and evidence_artifact.get("digest") == f"sha256:{evidence_pin['artifact_sha256']}",
            "qualification evidence artifact identity or checksum mismatch",
        )
        verify_zip(evidence_zip, evidence_pin["artifact_sha256"])
        raw_ev, ev_doc = _zip_json(
            evidence_zip, evidence_pin["file_name"], "RELEASE-EVIDENCE.json", max_bytes=80 * 1024 * 1024,
        )
        require(digest(raw_ev) == evidence_pin["file_sha256"], "RELEASE-EVIDENCE.json SHA-256 mismatch")
        qualification_shard_reports, qualification_raw_files = _criterion_shard_measurements(evidence_zip)
        executed_suites = ev_doc.get("executed_suites")
        executed_ids = [item.get("suite_id") for item in executed_suites if isinstance(item, dict)] if isinstance(executed_suites, list) else []
        require(
            ev_doc.get("status") in ({"passed", "failed"} if is_recovery_acceptance else {"passed"})
            and ev_doc.get("release_version") == manifest["release_version"]
            and ev_doc.get("candidate_commit") == manifest["runtime_candidate_commit"]
            and isinstance(executed_suites, list)
            and len(executed_ids) == len(executed_suites)
            and len(executed_ids) == len(set(executed_ids))
            and set(executed_ids) <= expected_suite_ids
            and all(item.get("status") in ({"passed", "failed"} if is_recovery_acceptance else {"passed"}) for item in executed_suites)
            and isinstance(ev_doc.get("required_suites"), list)
            and set(ev_doc["required_suites"]) == expected_suite_ids
            and (is_recovery_acceptance or (
                not ev_doc.get("missing_required_suites")
                and not ev_doc.get("incomplete_required_suites")
                and set(executed_ids) == expected_suite_ids
            )),
            "original RELEASE-EVIDENCE.json identity or direct qualification result is invalid",
        )
        ev_shards = ev_doc.get("required_shards", [])
        if required_shards:
            expected_ids = {s["id"] if isinstance(s, dict) else s for s in required_shards}
            require(set(ev_shards) == expected_ids, "RELEASE-EVIDENCE.json shards differ from the pinned qualification contract")
        require(isinstance(ev_doc.get("required_cases"), list) and set(ev_doc["required_cases"]) == expected_cases,
                "RELEASE-EVIDENCE.json cases differ from the pinned qualification contract")
        if is_recovery_acceptance:
            planned_crit = release_qualification_plan.get_suite_shards("criterion-regression")
            expected_criterion_shards = {item["shard_id"] for item in planned_crit}
            criterion_benchmark_count = 0
        else:
            expected_criterion_shards, criterion_benchmark_count = _verify_direct_criterion_evidence(
                manifest, qual_contract, ev_doc, qualification_shard_reports, qualification_raw_files
            )

    rec_inputs = {item.get("run_id"): item for item in recovery_inputs if isinstance(item, dict)}
    recovery_records = manifest.get("recovery_records", [])
    require(set(rec_inputs) == {item["recovery_workflow"]["run_id"] for item in recovery_records},
            "recovery run inputs do not match authorized recovery records")
    verified_recoveries = []
    final_recovery_doc = None
    for recovery in recovery_records:
        rec_contract_path = (ROOT / recovery["recovery_contract_path"]).resolve()
        require(
            rec_contract_path.is_relative_to(ROOT.resolve())
            and rec_contract_path.is_file(),
            "approved recovery contract file is missing or escapes the repository",
        )
        rec_contract_doc = qualification_recovery.load_recovery_contract(rec_contract_path)
        require(
            rec_contract_doc.get("schema_version") == 2
            and rec_contract_doc.get("authorization", {}).get("contract_sha256") == recovery["recovery_contract_sha256"]
            and approval_contract_sha256(rec_contract_doc) == recovery["recovery_contract_sha256"],
            "approved recovery contract content differs from its authorized identity",
        )
        require(
            rec_contract_doc.get("release_version") == manifest["release_version"]
            and rec_contract_doc.get("runtime_candidate_commit") == manifest["runtime_candidate_commit"]
            and rec_contract_doc.get("intended_release_commit") == manifest["accepted_release_commit"]
            and rec_contract_doc.get("qualification_contract") == manifest["qualification"]["contract"],
            "approved recovery contract does not bind the authorized release and qualification identities",
        )
        expected_run = recovery["recovery_workflow"]
        pin = recovery["result_artifact"]
        actual_input = rec_inputs[expected_run["run_id"]]
        rec_run, rec_index, rec_zip = actual_input["run"], actual_input["artifact_index"], Path(actual_input["artifact_zip"])
        for actual_key, expected_key in (("id", "run_id"), ("run_attempt", "run_attempt"), ("path", "workflow_path"), ("event", "event"), ("conclusion", "conclusion"), ("head_sha", "head_sha")):
            require(rec_run.get(actual_key) == expected_run.get(expected_key), f"recovery run {actual_key} identity mismatch")
        require(
            rec_run.get("status", "completed") == "completed"
            and rec_run.get("conclusion") == "success",
            f"recovery run must be completed with conclusion='success' (got status={rec_run.get('status')!r}, conclusion={rec_run.get('conclusion')!r})",
        )
        require(
            isinstance(rec_run.get("repository"), dict)
            and rec_run["repository"].get("full_name") == expected_run["repository"]
            and isinstance(rec_run.get("head_repository"), dict)
            and rec_run["head_repository"].get("full_name") == expected_run["repository"]
            and rec_run.get("head_branch") == "main",
            "recovery run repository identity mismatch",
        )
        rec_artifact = _artifact_by_id(rec_index, pin["id"], rec_run, "recovery result")
        require(rec_artifact.get("name") == pin["name"] and rec_artifact.get("digest") == f"sha256:{pin['sha256']}",
                "recovery result artifact identity or checksum mismatch")
        verify_zip(rec_zip, pin["sha256"])
        _, recovery_raw_files = _criterion_shard_measurements(rec_zip)
        raw_rec, rec_doc = _zip_json(rec_zip, "QUALIFICATION-RECOVERY-ACCEPTANCE.json", "qualification recovery result")
        verify_recovery_authorization(
            recovery, rec_contract_doc, actual_input["approval_comment"], actual_input["permission"]
        )
        orig_rec = rec_doc.get("original_qualification", {})
        orig_rec_art = orig_rec.get("qualification_result_artifact")
        if evidence_unavailable:
            ev_rec_ok = (
                rec_doc.get("original_evidence_state") == "incomplete"
                and orig_rec_art is None
                and isinstance(orig_rec.get("incomplete_evidence"), dict)
            )
        else:
            ev_rec_ok = (
                isinstance(orig_rec_art, dict)
                and orig_rec_art.get("id") == evidence_pin["artifact_id"]
                and orig_rec_art.get("sha256") == evidence_pin["artifact_sha256"]
                and orig_rec_art.get("release_evidence_sha256") == evidence_pin["file_sha256"]
            )
        require(
            rec_doc.get("schema_version") == 2
            and rec_doc.get("status") == "passed"
            and rec_doc.get("overall_verdict") == "accepted"
            and rec_doc.get("original_workflow_conclusion_preserved") is True
            and rec_doc.get("publication_performed") is False
            and rec_doc.get("artifact_publication_performed") is False
            and rec_doc.get("intended_release_commit") == manifest["accepted_release_commit"]
            and rec_doc.get("runtime_candidate_commit") == manifest["runtime_candidate_commit"]
            and orig_rec.get("run_id") == manifest["qualification"]["run"]["run_id"]
            and orig_rec.get("run_attempt") == manifest["qualification"]["run"]["run_attempt"]
            and orig_rec.get("conclusion") == manifest["qualification"]["run"]["conclusion"]
            and orig_rec.get("candidate_commit") == manifest["runtime_candidate_commit"]
            and ev_rec_ok
            and rec_doc.get("qualification_contract", {}).get("path") == manifest["qualification"]["contract"]["path"]
            and rec_doc.get("qualification_contract", {}).get("sha256") == manifest["qualification"]["contract"]["sha256"]
            and rec_doc.get("recovery_execution", {}).get("run_id") == expected_run["run_id"]
            and rec_doc.get("recovery_execution", {}).get("run_attempt") == expected_run["run_attempt"]
            and rec_doc.get("recovery_execution", {}).get("head_sha") == expected_run["head_sha"]
            and rec_doc.get("recovery_authorization", {}).get("contract_sha256") == recovery["recovery_contract_sha256"]
            and rec_doc.get("recovery_authorization", {}).get("comment_id") == recovery["approval"]["comment_id"]
            and _recovery_record_artifact_matches(rec_doc, pin),
            "recovery result does not preserve the original accepted qualification identity and evidence",
        )
        _verify_recovery_acceptance(
            rec_doc, manifest, recovery, rec_contract_doc,
            qualification_contract=qual_contract,
            qualification_raw_files=qualification_raw_files,
            recovery_raw_files=recovery_raw_files,
        )
        if rec_doc.get("recovery_execution", {}).get("run_id") == manifest["final_acceptance"]["run_id"]:
            final_recovery_doc = rec_doc
        verified_recoveries.append({"run_id": expected_run["run_id"], "artifact_id": pin["id"], "artifact_sha256": pin["sha256"]})

    final = manifest["final_acceptance"]
    require(
        final["status"] == "passed"
        and (final["kind"] == "qualification" or any(r["run_id"] == final["run_id"] and r["artifact_id"] == final["artifact_id"] and r["artifact_sha256"] == final["artifact_sha256"] for r in verified_recoveries)),
        "final acceptance result was not verified against the original qualification or authorized recovery",
    )
    if is_recovery_acceptance:
        require(final_recovery_doc is not None, "final recovery acceptance record was not retrieved")
        criterion_benchmark_count = sum(
            len(comparison.get("benchmarks", []))
            for comparison in final_recovery_doc.get("criterion", {}).get("comparisons", [])
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    if raw_ev is not None:
        (output_dir / "RELEASE-EVIDENCE.json").write_bytes(raw_ev)
    summary = {
        "status": "passed",
        "original_evidence_state": "incomplete" if evidence_unavailable else "complete",
        "release_version": manifest["release_version"],
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "qualification_run": manifest["qualification"]["run"],
        "qualification_contract": manifest["qualification"]["contract"],
        "release_evidence_sha256": None if evidence_unavailable else evidence_pin["file_sha256"],
        "criterion_shards": sorted(expected_criterion_shards),
        "criterion_benchmarks": criterion_benchmark_count,
        "criterion_policy": {"maximum_relative_regression_pct": 10, "minimum_absolute_delta_ns": 250},
        "recovery_records": verified_recoveries,
        "final_acceptance": final,
        "qualification_reexecuted": False,
        "criterion_reexecuted": bool(
            final_recovery_doc
            and any(
                d.get("stage_id") in qualification_recovery.CRITERION_SHARDS
                and d.get("disposition") == "rerun"
                for d in final_recovery_doc.get("stage_dispositions", [])
            )
        ),
    }
    (output_dir / "EVIDENCE-SUMMARY.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def verify_packages(
    manifest: dict,
    source_run: dict,
    artifact_index: dict,
    input_dir: Path,
    output_dir: Path,
    related_runs: list[dict] | None = None,
) -> dict:
    src = _source_run(manifest)
    entries = artifact_index.get("artifacts")
    require(isinstance(entries, list) and artifact_index.get("total_count") == len(entries),
            "source artifact index is missing or incomplete")
    entry_ids = [item.get("id") for item in entries if isinstance(item, dict)]
    require(len(entry_ids) == len(entries) and len(entry_ids) == len(set(entry_ids)),
            "source artifact index contains malformed or duplicate artifact ids")
    by_id = {item["id"]: item for item in entries}
    runs_by_id = {source_run.get("id"): source_run}
    runs_by_id.update({run.get("id"): run for run in (related_runs or []) if isinstance(run, dict)})

    output_dir.mkdir(parents=True, exist_ok=True)
    records = {}
    for pin in manifest["packages"]:
        plat = pin["platform"]
        art = by_id.get(pin["id"])
        require(art is not None, f"original package artifact {pin['id']} ({plat}) is missing")
        run_id = pin.get("run_id", src["run_id"])
        package_run = runs_by_id.get(run_id)
        require(package_run is not None, f"package artifact {pin['id']} ({plat}) has no verified source run")
        require(
            pin.get("run_attempt", src["run_attempt"] if run_id == src["run_id"] else package_run.get("run_attempt"))
            == package_run.get("run_attempt"),
            f"package artifact {pin['id']} ({plat}) source run attempt mismatch",
        )
        art_run = art.get("workflow_run", {})
        require(
            art.get("name") == pin["name"]
            and art.get("digest") == f"sha256:{pin['artifact_sha256']}"
            and art.get("expired") is False
            and art_run.get("id") == run_id
            and art_run.get("head_sha") == package_run.get("head_sha", package_run.get("candidate_commit"))
            and art_run.get("head_branch") == package_run.get("head_branch", "main")
            and art_run.get("repository_id") == package_run.get("repository", {}).get("id", src["repository_id"])
            and art_run.get("head_repository_id") == package_run.get("repository", {}).get("id", src["repository_id"]),
            f"package artifact {pin['id']} ({plat}) metadata or provenance mismatch",
        )
        wrapper = input_dir / f"{pin['id']}.zip"
        verify_zip(wrapper, pin["artifact_sha256"])
        extract_dir = output_dir / plat
        if extract_dir.exists():
            shutil.rmtree(extract_dir)
        extracted = extract_zip(wrapper, extract_dir)
        if pin.get("origin") == "recovered":
            require(
                len(extracted) == 2 and sorted(p.name for p in extracted) == sorted([pin["filename"], "recovered-package.json"]),
                f"recovered package wrapper {pin['id']} did not contain expected {pin['filename']} and recovered-package.json",
            )
            pkg_path = extract_dir / pin["filename"]
            rec_meta = json.loads((extract_dir / "recovered-package.json").read_text(encoding="utf-8"))
            require(
                rec_meta.get("platform") == plat
                and rec_meta.get("candidate_commit") == manifest["runtime_candidate_commit"]
                and rec_meta.get("package") == pin["filename"]
                and rec_meta.get("package_sha256") == pin["package_sha256"]
                and rec_meta.get("recovery_run_id") == run_id
                and rec_meta.get("recovery_run_attempt") == package_run.get("run_attempt"),
                f"recovered package wrapper {pin['id']} embedded provenance mismatch",
            )
        else:
            require(len(extracted) == 1 and extracted[0].name == pin["filename"],
                    f"package wrapper {pin['id']} did not contain expected {pin['filename']}")
            pkg_path = extracted[0]
        require(file_digest(pkg_path) == pin["package_sha256"],
                f"package {pin['filename']} SHA-256 mismatch")

        # Verify embedded release-candidate.json and absence of deferred migrations
        identity = _read_package_identity(pkg_path, plat)
        require(
            identity.get("candidate_commit") == manifest["runtime_candidate_commit"]
            and identity.get("build_kind") == "exact-release"
            and identity.get("feature_scope") == "default-release",
            f"package {pin['filename']} embedded candidate identity mismatch: {identity}",
        )
        payload = release_evidence.archive_payload_manifest(pkg_path)
        if plat.startswith("linux-"):
            cnpg_files = [
                f for f in payload["files"]
                if f["path"].startswith(("usr/lib/postgresql/18/lib/", "usr/share/postgresql/18/extension/"))
            ]
            require(
                len(cnpg_files) == manifest["expected_evidence"]["expected_cnpg_payload_files"],
                f"{plat} package has {len(cnpg_files)} CNPG payload files (expected "
                f"{manifest['expected_evidence']['expected_cnpg_payload_files']})",
            )
        records[plat] = {
            "platform": plat,
            "artifact_id": pin["id"],
            "artifact_name": pin["name"],
            "artifact_sha256": pin["artifact_sha256"],
            "filename": pin["filename"],
            "package_sha256": pin["package_sha256"],
            "bytes": pkg_path.stat().st_size,
            "package_path": str(pkg_path),
            "candidate_identity": identity,
            "payload_manifest": payload,
            "verified_api_run_id": art["workflow_run"]["id"],
            "verified_api_run_attempt": package_run.get("run_attempt"),
        }
    return {"status": "passed", "packages": records}


def _read_package_identity(pkg_path: Path, platform: str) -> dict:
    if pkg_path.name.endswith(".tar.gz"):
        with tarfile.open(pkg_path, "r:gz") as tf:
            members = tf.getmembers()
            for m in members:
                require("deferred" not in m.name, f"deferred file leaked into {platform} package: {m.name}")
            ident_members = [m for m in members if m.name.endswith("/release-candidate.json")]
            require(len(ident_members) == 1, f"{platform} package must contain exactly one release-candidate.json")
            fh = tf.extractfile(ident_members[0])
            require(fh is not None, f"cannot read release-candidate.json from {platform} package")
            return json.loads(fh.read().decode("utf-8"))
    with zipfile.ZipFile(pkg_path) as zf:
        names = zf.namelist()
        for name in names:
            require("deferred" not in name, f"deferred file leaked into {platform} package: {name}")
        ident_names = [n for n in names if n.endswith("/release-candidate.json")]
        require(len(ident_names) == 1, f"{platform} package must contain exactly one release-candidate.json")
        return json.loads(zf.read(ident_names[0]).decode("utf-8"))


def verify_pgxn_archive(manifest: dict, archive_path: Path) -> dict:
    pin = manifest["pgxn_archive"]
    require(archive_path.is_file() and archive_path.name == pin["filename"],
            f"PGXN archive missing or unexpected filename: {archive_path}")
    size = archive_path.stat().st_size
    actual_sha = file_digest(archive_path)
    require(size == pin["bytes"], f"PGXN archive byte size {size} != expected {pin['bytes']}")
    require(actual_sha == pin["sha256"], f"PGXN archive SHA-256 {actual_sha} != expected {pin['sha256']}")

    with zipfile.ZipFile(archive_path) as zf:
        require(zf.testzip() is None, "PGXN archive failed ZIP integrity test")
        require(
            zf.comment.decode("ascii", errors="strict") == pin["source_commit"],
            "PGXN archive zip comment does not match runtime candidate commit",
        )
        names = zf.namelist()
        prefix = f"pg_trickle-{manifest['release_version']}/"
        require(all(n.startswith(prefix) for n in names), "PGXN archive contains entries outside root prefix")
        vendor_prefix = pin.get("expected_vendor_prefix", "vendor/pgrx-pg-sys/")
        vendor_files = [n for n in names if n.startswith(prefix + vendor_prefix)]
        require(len(vendor_files) > 0, f"PGXN archive missing {vendor_prefix}")
        deferred = [n for n in names if "deferred" in n]
        require(not deferred, f"PGXN archive contains deferred files: {deferred}")
        require(prefix + "Makefile" in names, "PGXN archive missing Makefile")
        require(prefix + "META.json" in names, "PGXN archive missing META.json")
        meta = json.loads(zf.read(prefix + "META.json").decode("utf-8"))
        require(
            meta.get("name") == "pg_trickle"
            and meta.get("version") == manifest["release_version"]
            and meta.get("provides", {}).get("pg_trickle", {}).get("version") == manifest["release_version"],
            "PGXN META.json version mismatch",
        )
        with tempfile.TemporaryDirectory(prefix="pgxn-boundary-") as tmp_dir:
            sql_dir = Path(tmp_dir)
            for name in names:
                rel = name[len(prefix):]
                if rel.startswith("sql/") and rel.count("/") == 1 and rel.endswith(".sql"):
                    (sql_dir / PurePosixPath(rel).name).write_bytes(zf.read(name))
            # Check no future migration SQL exceeds release version
            current = check_upgrade_boundary.version(manifest["release_version"])
            for sql_file in sql_dir.iterdir():
                edge = check_upgrade_boundary.EDGE.fullmatch(sql_file.name)
                if edge:
                    require(
                        check_upgrade_boundary.version(edge[2]) <= current,
                        f"PGXN archive contains future migration {sql_file.name}",
                    )

    return {
        "status": "passed",
        "filename": pin["filename"],
        "bytes": size,
        "sha256": actual_sha,
        "source_commit": pin["source_commit"],
        "vendor_pgrx_pg_sys_files": len(vendor_files),
        "total_files": len(names),
    }


def check_routing(
    tag: str,
    accepted_manifest_path: Path,
    route: str,
    publication_manifest_path: Path | None = None,
    comment: dict | None = None,
    permission: dict | None = None,
    event_head_sha: str | None = None,
) -> dict:
    require(route in {"release", "publication-only"}, f"unsupported route: {route!r}")
    try:
        doc = read_json(accepted_manifest_path)
        require(isinstance(doc, dict) and isinstance(doc.get("accepted_releases"), list),
                "accepted release registry is malformed")
        entries = [item for item in doc.get("accepted_releases", []) if isinstance(item, dict)]
        matches = [item for item in entries if item.get("release_tag") == tag]
        require(len(matches) == 1, f"tag {tag} is missing or duplicated in the publication registry")
        entry = matches[0]
        path_value = entry.get("publication_contract")
        require(isinstance(path_value, str), "accepted release contract path is missing")
        contract_path = publication_manifest_path or (ROOT / path_value)
        require(contract_path.resolve().is_relative_to(ROOT.resolve()), "publication contract must be inside the repository")
        manifest = load_publication_manifest(contract_path)
        require(
            manifest["release_tag"] == tag
            and manifest["release_version"] == entry.get("release_version")
            and manifest["accepted_release_commit"] == entry.get("accepted_release_commit")
            and manifest["runtime_candidate_commit"] == entry.get("runtime_candidate_commit")
            and entry.get("publication_workflow") == PUBLICATION_WORKFLOW
            and entry.get("publication_contract_sha256") == file_digest(contract_path),
            "accepted publication contract does not match the exact registered release identity",
        )
        require(comment is not None and permission is not None,
                "live maintainer authorization metadata is missing")
        verify_publication_authorization(manifest, comment, permission)
        if manifest["schema_version"] == 2:
            check_release_revision_equivalence(manifest, ROOT)
            verify_publication_tooling(manifest, ROOT)
        artifact_preflight = verify_routing_artifacts(manifest, event_head_sha=event_head_sha)
        result = {"tag": tag, "route": "publication-only", "accepted": True,
                  "entry": entry, "artifact_preflight": artifact_preflight}
    except Exception as err:
        if route == "publication-only":
            raise ValueError(f"publication-only route rejected: {err}") from err
        return {"tag": tag, "route": "normal-qualification", "accepted": False, "reason": str(err)}
    if route == "publication-only":
        return result
    return result


def verify_upstream_release_route(run: dict, artifact: dict, artifact_zip: Path) -> dict:
    """Verify the Release workflow's fail-closed route marker before channel workflows skip legacy publication."""
    require(
        isinstance(run, dict)
        and isinstance(run.get("repository"), dict)
        and isinstance(run.get("head_repository"), dict)
        and _is_pos_int(run.get("id"))
        and _is_pos_int(run.get("run_attempt"))
        and run.get("event") == "push"
        and run.get("path") == ".github/workflows/release.yml"
        and run.get("conclusion") == "success"
        and run.get("repository", {}).get("full_name") == "trickle-labs/pg-trickle"
        and run.get("head_repository", {}).get("full_name") == "trickle-labs/pg-trickle"
        and isinstance(run.get("head_branch"), str)
        and re.fullmatch(r"v\d+\.\d+\.\d+", run["head_branch"]) is not None,
        "upstream run is not a successful trusted tag Release workflow",
    )
    require(isinstance(artifact, dict), "upstream route artifact metadata is malformed")
    expected_name = f"release-publication-route-{run['id']}-{run['run_attempt']}"
    _artifact_by_id({"total_count": 1, "artifacts": [artifact]}, artifact.get("id"), run, "release route")
    require(
        artifact.get("name") == expected_name
        and isinstance(artifact.get("digest"), str)
        and artifact["digest"].startswith("sha256:")
        and re.fullmatch(r"sha256:[0-9a-f]{64}", artifact["digest"]) is not None,
        "upstream route marker artifact identity or checksum is invalid",
    )
    verify_zip(artifact_zip, artifact["digest"][len("sha256:"):])
    raw, marker = _zip_json(artifact_zip, "RELEASE-PUBLICATION-ROUTE.json", "upstream release route")
    del raw
    require(
        marker.get("schema_version") == 1
        and marker.get("workflow_run_id") == run["id"]
        and marker.get("run_attempt") == run["run_attempt"]
        and marker.get("release_tag") == run["head_branch"]
        and marker.get("release_head_sha") == run["head_sha"]
        and marker.get("route") in {"normal-qualification", "publication-only"},
        "upstream route marker does not match the completed Release workflow",
    )
    contract_sha = marker.get("publication_contract_sha256")
    require(
        (marker["route"] == "publication-only" and SHA256_RE.fullmatch(contract_sha or "") is not None)
        or (marker["route"] == "normal-qualification" and contract_sha is None),
        "upstream route marker has an invalid publication contract binding",
    )
    return {
        "status": "passed",
        "route": marker["route"],
        "publication_only": marker["route"] == "publication-only",
        "publication_contract_sha256": contract_sha,
        "release_tag": marker["release_tag"],
        "release_head_sha": marker["release_head_sha"],
    }


def verify_image_payload(
    manifest: dict,
    platform: str,
    packages_doc: dict,
    image_inspect_path: Path,
    image_payload_dir: Path,
) -> dict:
    pkg_key = platform.replace("linux/", "linux-")
    package = packages_doc["packages"][pkg_key]
    image = read_docker_image_inspection(image_inspect_path)
    labels = (image.get("Config") or {}).get("Labels") or {}
    require(
        f"{image.get('Os')}/{image.get('Architecture')}" == platform
        and re.fullmatch(r"sha256:[0-9a-f]{64}", image.get("Id", "")) is not None
        and labels.get("org.opencontainers.image.version") == manifest["release_version"]
        and labels.get("org.opencontainers.image.source") == "https://github.com/trickle-labs/pg-trickle",
        f"image platform, ID, or OCI labels invalid for {platform}",
    )
    expected: dict[str, str] = {}
    for item in package["payload_manifest"]["files"]:
        path = item["path"]
        if path.startswith("usr/lib/postgresql/18/lib/"):
            target = "lib/" + path.rsplit("/", 1)[1]
        elif path.startswith("usr/share/postgresql/18/extension/"):
            target = "extension/" + path.rsplit("/", 1)[1]
        else:
            continue
        expected[target] = item["sha256"]
    expected_count = _expected_cnpg_payload_files(manifest)
    require(len(expected) == expected_count,
            f"expected {expected_count} payload files for {platform}, package has {len(expected)}")
    observed = {}
    for relative in sorted(expected):
        fp = image_payload_dir / relative
        require(fp.is_file(), f"image missing payload file {relative}")
        observed[relative] = file_digest(fp)
    actual_files = sorted(
        p.relative_to(image_payload_dir).as_posix() for p in image_payload_dir.rglob("*") if p.is_file()
    )
    require(actual_files == sorted(expected) and observed == expected,
            f"image payload for {platform} differs from original qualified package")
    return {
        "status": "passed",
        "platform": platform,
        "image_id": image["Id"],
        "payload_files": len(observed),
        "payload_sha256": release_evidence.canonical_digest(observed),
        "package_artifact_id": package["artifact_id"],
        "package_sha256": package["package_sha256"],
    }


def _oci_image_index_platforms(raw: bytes) -> dict[str, str]:
    doc = json.loads(raw)
    require(doc.get("schemaVersion") == 2 and isinstance(doc.get("manifests"), list),
            "existing GHCR tag is not a supported OCI image index")
    found = {}
    for descriptor in doc["manifests"]:
        platform = descriptor.get("platform", {})
        os_name, arch = platform.get("os"), platform.get("architecture")
        if os_name == "linux" and arch in {"amd64", "arm64"}:
            require(f"linux/{arch}" not in found, f"GHCR image index has duplicate linux/{arch} manifests")
            digest_value = descriptor.get("digest", "")
            require(re.fullmatch(r"sha256:[0-9a-f]{64}", digest_value) is not None,
                    f"GHCR image index has an invalid linux/{arch} manifest digest")
            found[f"linux/{arch}"] = digest_value
        else:
            require(
                platform == {"os": "unknown", "architecture": "unknown"}
                and (descriptor.get("annotations") or {}).get("vnd.docker.reference.type") == "attestation-manifest",
                "GHCR image index contains an unsupported platform descriptor",
            )
    require(set(found) == {"linux/amd64", "linux/arm64"}, "GHCR image index must contain amd64 and arm64")
    return found


def _verify_oci_image_index_bytes(raw: bytes, amd64_digest: str, arm64_digest: str) -> dict:
    found = _oci_image_index_platforms(raw)
    expected = {"linux/amd64": amd64_digest, "linux/arm64": arm64_digest}
    require(found == expected, "existing GHCR version tag points to conflicting platform images")
    return {"status": "passed", "manifest_digest": f"sha256:{digest(raw)}", "architectures": found}


def verify_oci_image_index(index_path: Path, amd64_digest: str, arm64_digest: str) -> dict:
    return _verify_oci_image_index_bytes(index_path.read_bytes(), amd64_digest, arm64_digest)


def inspect_oci_image_index(index_path: Path) -> dict:
    raw = index_path.read_bytes()
    return {
        "status": "passed",
        "manifest_digest": f"sha256:{digest(raw)}",
        "architectures": _oci_image_index_platforms(raw),
    }


def plan_floating_image_alias(
    version: str,
    *,
    existing_version: str | None,
    existing_digest: str | None,
    minor_alias: bool = False,
) -> dict:
    require(re.fullmatch(r"\d+\.\d+\.\d+", version) is not None, "candidate image version is malformed")
    if existing_version is None and existing_digest is None:
        return {"publish": True, "reason": "absent"}
    require(
        isinstance(existing_version, str)
        and re.fullmatch(r"\d+\.\d+\.\d+", existing_version) is not None
        and isinstance(existing_digest, str)
        and re.fullmatch(r"sha256:[0-9a-f]{64}", existing_digest) is not None,
        "existing GHCR floating tag has malformed version or manifest digest",
    )
    candidate = tuple(map(int, version.split(".")))
    existing = tuple(map(int, existing_version.split(".")))
    if minor_alias:
        require(existing[:2] == candidate[:2], "existing minor GHCR alias points to another major/minor release")
    if existing > candidate:
        return {"publish": False, "reason": "newer-version-already-published", "version": existing_version, "manifest_digest": existing_digest}
    if existing == candidate:
        return {
            "publish": False,
            "reason": "same-release-requires-payload-verification",
            "version": existing_version,
            "manifest_digest": existing_digest,
        }
    return {"publish": True, "reason": "advance-to-candidate", "version": existing_version, "manifest_digest": existing_digest}


def publish_ghcr_manifest(
    image: str,
    version: str,
    version_tag: str,
    amd64_digest: str,
    arm64_digest: str,
    aliases: list[dict],
    *,
    command_runner=subprocess.run,
) -> dict:
    require(re.fullmatch(r"\d+\.\d+\.\d+", version) is not None and bool(version_tag),
            "GHCR release version or immutable tag is malformed")
    require(isinstance(aliases, list) and all(
        isinstance(alias, dict) and isinstance(alias.get("tag"), str) and bool(alias["tag"])
        and type(alias.get("minor", False)) is bool
        for alias in aliases
    ), "GHCR floating alias list is malformed")
    require(len({alias["tag"] for alias in aliases}) == len(aliases), "GHCR floating aliases must be unique")
    require(re.fullmatch(r"ghcr\.io/[a-z0-9-]+/[a-z0-9._-]+", image) is not None,
            "GHCR image repository is malformed")
    require(version_tag in {version, f"{version}-pg18.6"}, "GHCR immutable version tag is not authorized")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", amd64_digest) is not None
            and re.fullmatch(r"sha256:[0-9a-f]{64}", arm64_digest) is not None,
            "GHCR per-platform image digest is malformed")

    def run(args: list[str], *, text: bool = True):
        return command_runner(args, capture_output=True, text=text, check=False)

    def raw_index(tag: str) -> bytes | None:
        result = run(["docker", "buildx", "imagetools", "inspect", f"{image}:{tag}", "--raw"], text=False)
        if result.returncode == 0:
            return result.stdout
        output = (result.stderr or b"").decode("utf-8", errors="replace") if isinstance(result.stderr, bytes) else (result.stderr or "")
        if re.search(r"not found|manifest unknown|name unknown", output, re.IGNORECASE):
            return None
        raise ValueError(f"GHCR lookup failed for {image}:{tag}: {output}")

    expected_version_index = raw_index(version_tag)
    if expected_version_index is not None:
        version_index_result = _verify_oci_image_index_bytes(expected_version_index, amd64_digest, arm64_digest)
    else:
        version_index_result = None

    planned_aliases = []
    for alias in aliases:
        alias_tag, minor_alias = alias["tag"], alias.get("minor", False)
        raw = raw_index(alias_tag)
        if raw is None:
            planned_aliases.append({"tag": alias_tag, "publish": True, "reason": "absent"})
            continue
        pulled = run(["docker", "pull", "--platform", "linux/amd64", f"{image}:{alias_tag}"])
        require(pulled.returncode == 0, f"cannot pull existing GHCR alias {image}:{alias_tag}: {pulled.stderr}")
        inspected = run([
            "docker", "image", "inspect", f"{image}:{alias_tag}",
            "--format", '{{ index .Config.Labels "org.opencontainers.image.version" }}',
        ])
        require(inspected.returncode == 0, f"cannot read release version label from {image}:{alias_tag}")
        existing_version = inspected.stdout.strip()
        existing_digest = f"sha256:{digest(raw)}"
        plan = plan_floating_image_alias(
            version, existing_version=existing_version, existing_digest=existing_digest, minor_alias=minor_alias,
        )
        if plan["reason"] == "same-release-requires-payload-verification":
            verified = _verify_oci_image_index_bytes(raw, amd64_digest, arm64_digest)
            plan["manifest_digest"] = verified["manifest_digest"]
        elif plan["reason"] == "newer-version-already-published":
            plan["architectures"] = _oci_image_index_platforms(raw)
        planned_aliases.append({"tag": alias_tag, **plan})

    tags_to_publish = []
    if version_index_result is None:
        tags_to_publish.append(version_tag)
    tags_to_publish.extend(alias["tag"] for alias in planned_aliases if alias["publish"])
    if tags_to_publish:
        command = ["docker", "buildx", "imagetools", "create"]
        for tag in tags_to_publish:
            command.extend(("--tag", f"{image}:{tag}"))
        command.extend((amd64_digest, arm64_digest))
        result = run(command)
        require(result.returncode == 0, f"GHCR manifest publication failed: {result.stderr}")

    final_index = raw_index(version_tag)
    require(final_index is not None, "GHCR version manifest is absent after publication")
    final = _verify_oci_image_index_bytes(final_index, amd64_digest, arm64_digest)
    for alias in planned_aliases:
        if alias["publish"]:
            alias_index = raw_index(alias["tag"])
            require(alias_index is not None, f"GHCR alias {alias['tag']} is absent after publication")
            _verify_oci_image_index_bytes(alias_index, amd64_digest, arm64_digest)
    return {
        "repository": image,
        "version_tag": version_tag,
        "manifest_digest": final["manifest_digest"],
        "architectures": final["architectures"],
        "published_tags": tags_to_publish,
        "floating_aliases": planned_aliases,
    }


def preflight_ghcr(
    manifest: dict,
    packages_doc: dict,
    *,
    include_extension: bool = True,
    include_postgres: bool = True,
    command_runner=subprocess.run,
) -> dict:
    """Verify every existing immutable image and alias before any release side effect."""
    version = manifest["release_version"]
    repositories = []
    if include_extension:
        repositories.append(("ghcr.io/trickle-labs/pg_trickle-ext", version, "ext"))
    if include_postgres:
        repositories.append(("ghcr.io/trickle-labs/pg_trickle", f"{version}-pg18.6", "postgres"))

    def run(args: list[str], *, text: bool = True):
        result = command_runner(args, capture_output=True, text=text, check=False)
        if result.returncode != 0:
            stderr = result.stderr.decode("utf-8", errors="replace") if isinstance(result.stderr, bytes) else result.stderr
            if re.search(r"not found|manifest unknown|name unknown", stderr or "", re.IGNORECASE):
                return None
            raise ValueError(f"GHCR preflight command failed ({' '.join(args)}): {stderr}")
        return result

    def raw_ref(image: str, tag: str) -> bytes | None:
        result = run(["docker", "buildx", "imagetools", "inspect", f"{image}:{tag}", "--raw"], text=False)
        return result.stdout if result is not None else None

    def verify_existing_platform(image: str, tag: str, platform: str, image_kind: str) -> str | None:
        raw = raw_ref(image, tag)
        if raw is None:
            return None
        ref = f"{image}:{tag}"
        run(["docker", "pull", "--platform", platform, ref])
        with tempfile.TemporaryDirectory(prefix="release-image-check-") as tmp:
            root = Path(tmp)
            inspect_path = root / "inspect.json"
            inspected = run(["docker", "image", "inspect", ref])
            inspect_path.write_text(inspected.stdout, encoding="utf-8")
            created = run(["docker", "create", ref, "/__pg_trickle_copy_only__" if image_kind == "ext" else "true"])
            container_id = created.stdout.strip()
            require(bool(container_id), f"cannot create temporary container for existing image {ref}")
            payload = root / "payload"
            (payload / "lib").mkdir(parents=True)
            (payload / "extension").mkdir(parents=True)
            try:
                if image_kind == "ext":
                    run(["docker", "cp", f"{container_id}:/lib/.", str(payload / "lib")])
                    run(["docker", "cp", f"{container_id}:/share/extension/.", str(payload / "extension")])
                else:
                    run(["docker", "cp", f"{container_id}:/usr/lib/postgresql/18/lib/pg_trickle.so", str(payload / "lib")])
                    run(["docker", "cp", f"{container_id}:/usr/share/postgresql/18/extension/.", str(payload / "extension")])
                    for path in (payload / "extension").rglob("*"):
                        if path.is_file() and not path.name.startswith("pg_trickle"):
                            path.unlink()
                verify_image_payload(manifest, platform, packages_doc, inspect_path, payload)
            finally:
                command_runner(["docker", "rm", "-f", container_id], capture_output=True, text=True, check=False)
        return f"sha256:{digest(raw)}"

    results = []
    for image, version_tag, kind in repositories:
        platform_suffixes = {"linux/amd64": "amd64", "linux/arm64": "arm64"}
        if kind == "ext":
            arch_tags = {platform: f"{version}-{suffix}" for platform, suffix in platform_suffixes.items()}
            aliases = [("latest", False), (".".join(version.split(".")[:2]), True)]
        else:
            arch_tags = {platform: f"{version}-pg18.6-{suffix}" for platform, suffix in platform_suffixes.items()}
            aliases = [("latest", False), ("pg18", False)]
        platform_digests = {}
        for platform, tag in arch_tags.items():
            platform_digests[platform] = verify_existing_platform(
                image, tag, platform, kind,
            )
        version_index = raw_ref(image, version_tag)
        if version_index is not None:
            require(all(platform_digests.values()),
                    f"existing immutable GHCR index {image}:{version_tag} has missing platform tags")
            _verify_oci_image_index_bytes(version_index, platform_digests["linux/amd64"], platform_digests["linux/arm64"])
        alias_results = []
        for alias_tag, minor_alias in aliases:
            alias_index = raw_ref(image, alias_tag)
            if alias_index is None:
                alias_results.append({"tag": alias_tag, "state": "absent"})
                continue
            run(["docker", "pull", "--platform", "linux/amd64", f"{image}:{alias_tag}"])
            label = run([
                "docker", "image", "inspect", f"{image}:{alias_tag}",
                "--format", '{{ index .Config.Labels "org.opencontainers.image.version" }}',
            ]).stdout.strip()
            plan = plan_floating_image_alias(
                version, existing_version=label, existing_digest=f"sha256:{digest(alias_index)}", minor_alias=minor_alias,
            )
            if plan["reason"] == "same-release-requires-payload-verification":
                require(all(platform_digests.values()),
                        f"same-release GHCR alias {image}:{alias_tag} has missing platform package tags")
                _verify_oci_image_index_bytes(alias_index, platform_digests["linux/amd64"], platform_digests["linux/arm64"])
            elif plan["reason"] == "newer-version-already-published":
                _oci_image_index_platforms(alias_index)
            alias_results.append({"tag": alias_tag, **plan})
        results.append({
            "repository": image,
            "version_tag": version_tag,
            "platform_digests": platform_digests,
            "version_index_present": version_index is not None,
            "aliases": alias_results,
        })
    return {"status": "passed", "repositories": results, "side_effects_performed": False}


def verify_tag_state(manifest: dict, ref_json_path: Path | None) -> dict:
    expected_sha = manifest["accepted_release_commit"]
    tag = manifest["release_tag"]
    if ref_json_path is None or not ref_json_path.is_file():
        return {"tag": tag, "state": "absent", "expected_sha": expected_sha}
    ref = read_json(ref_json_path)
    obj = ref.get("object", {})
    # Annotated tag resolves via tag object -> commit; lightweight resolves directly.
    target_sha = obj.get("resolved_commit") or obj.get("sha")
    if obj.get("type") == "tag" and not obj.get("resolved_commit"):
        raise ValueError(f"annotated tag {tag} requires resolved_commit to verify target")
    require(
        target_sha == expected_sha,
        f"existing tag {tag} conflicts: resolves to {target_sha}, expected {expected_sha}",
    )
    return {"tag": tag, "state": "matches-accepted", "resolved_sha": target_sha}


def _release_file_checksums(path: Path) -> dict[str, str]:
    checksums: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        match = re.fullmatch(r"([0-9a-f]{64})  ([A-Za-z0-9][A-Za-z0-9._+-]*)", line)
        require(match is not None, f"malformed release checksum entry in {path.name}")
        sha, name = match.groups()
        require(name not in checksums, f"duplicate release checksum entry for {name}")
        checksums[name] = sha
    require(bool(checksums), f"release checksum file {path.name} is empty")
    return checksums


def _verify_evidence_archive(archive_path: Path, evidence_zip: Path) -> None:
    expected: dict[str, tuple[int, str]] = {}
    with zipfile.ZipFile(evidence_zip) as archive:
        require(archive.testzip() is None, "qualification evidence ZIP failed integrity check")
        for item in archive.infolist():
            relative = PurePosixPath(item.filename)
            require(not relative.is_absolute() and ".." not in relative.parts and "\\" not in item.filename,
                    f"unsafe path in qualification evidence ZIP: {item.filename!r}")
            if item.is_dir():
                continue
            require(item.filename not in expected, f"duplicate qualification evidence file {item.filename!r}")
            with archive.open(item) as source:
                digest_state = hashlib.sha256()
                size = 0
                for block in iter(lambda: source.read(1024 * 1024), b""):
                    digest_state.update(block)
                    size += len(block)
            expected[item.filename] = (size, digest_state.hexdigest())

    actual: dict[str, tuple[int, str]] = {}
    with tarfile.open(archive_path, "r:gz") as archive:
        for item in archive.getmembers():
            relative = PurePosixPath(item.name)
            require(not relative.is_absolute() and ".." not in relative.parts and "\\" not in item.name,
                    f"unsafe path in published qualification evidence archive: {item.name!r}")
            if item.isdir():
                require(relative.parts and relative.parts[0] == "qualification-logs",
                        "published qualification evidence has an unexpected root")
                continue
            require(item.isfile() and len(relative.parts) > 1 and relative.parts[0] == "qualification-logs",
                    "published qualification evidence contains an unexpected member")
            name = PurePosixPath(*relative.parts[1:]).as_posix()
            source = archive.extractfile(item)
            require(source is not None and name not in actual,
                    f"published qualification evidence has a missing or duplicate file {name!r}")
            with source:
                digest_state = hashlib.sha256()
                size = 0
                for block in iter(lambda: source.read(1024 * 1024), b""):
                    digest_state.update(block)
                    size += len(block)
            actual[name] = (size, digest_state.hexdigest())
    require(actual == expected, "published qualification evidence contents conflict with the qualified artifact")


def _verify_existing_publication_provenance(
    manifest: dict,
    existing: dict,
    staged: dict,
    run_doc: dict | None,
    run_jobs_doc: dict | None,
    repo_root: Path = ROOT,
) -> None:
    require(existing.get("schema_version") == manifest["schema_version"],
            "existing publication provenance uses an unexpected contract schema")
    dynamic = {"publication_run"}
    if manifest["schema_version"] == 1:
        dynamic.add("publication_tooling_commit")
    else:
        historical_tooling = existing.get("publication_tooling_commit")
        historical_authorization = existing.get("publication_authorization")
        staged_authorization = staged.get("publication_authorization")
        current_authorization = manifest["authorization"]
        require(
            staged.get("publication_tooling_commit") == manifest["publication_tooling_commit"]
            and isinstance(staged_authorization, dict)
            and staged_authorization.get("issue") == current_authorization["issue"]
            and staged_authorization.get("comment_id") == current_authorization["approval_comment_id"]
            and staged_authorization.get("approved_by") == current_authorization["approved_by"]
            and staged_authorization.get("approved_permission") == "admin"
            and staged_authorization.get("contract_sha256") == current_authorization["contract_sha256"]
            and isinstance(staged_authorization.get("created_at"), str)
            and SHA256_RE.fullmatch(staged_authorization.get("body_sha256", "")) is not None,
            "staged publication provenance does not match the current authorized tooling and approval",
        )
        require(
            isinstance(historical_tooling, str) and SHA40_RE.fullmatch(historical_tooling) is not None
            and isinstance(historical_authorization, dict)
            and historical_authorization.get("issue") == manifest["authorization"]["issue"]
            and _is_pos_int(historical_authorization.get("comment_id"))
            and isinstance(historical_authorization.get("approved_by"), str)
            and historical_authorization.get("approved_permission") == "admin"
            and SHA256_RE.fullmatch(historical_authorization.get("contract_sha256", "")) is not None
            and isinstance(historical_authorization.get("created_at"), str)
            and SHA256_RE.fullmatch(historical_authorization.get("body_sha256", "")) is not None,
            "existing publication provenance has malformed historical tooling or authorization",
        )
        dynamic.update({"publication_tooling_commit", "publication_authorization"})
    require(
        {key: value for key, value in existing.items() if key not in dynamic}
        == {key: value for key, value in staged.items() if key not in dynamic},
        "existing publication provenance conflicts with the authorized release identity",
    )
    publication_run = existing.get("publication_run")
    require(
        isinstance(publication_run, dict)
        and _is_pos_int(publication_run.get("id"))
        and _is_pos_int(publication_run.get("run_attempt"))
        and publication_run.get("workflow_path") == PUBLICATION_WORKFLOW
        and isinstance(publication_run.get("head_sha"), str)
        and SHA40_RE.fullmatch(publication_run["head_sha"]) is not None
        and (manifest["schema_version"] == 2 or existing.get("publication_tooling_commit") == publication_run["head_sha"])
        and isinstance(run_doc, dict)
        and run_doc.get("id") == publication_run["id"]
        and run_doc.get("run_attempt") == publication_run["run_attempt"]
        and run_doc.get("path") == PUBLICATION_WORKFLOW
        and run_doc.get("head_sha") == publication_run["head_sha"]
        and run_doc.get("event") == "workflow_dispatch"
        and run_doc.get("status") == "completed"
        and run_doc.get("conclusion") in {"success", "failure", "cancelled", "timed_out"}
        and run_doc.get("head_branch") == "main"
        and isinstance(run_doc.get("repository"), dict)
        and run_doc["repository"].get("full_name") == "trickle-labs/pg-trickle"
        and isinstance(run_jobs_doc, dict)
        and isinstance(run_jobs_doc.get("jobs"), list),
        "existing publication provenance is not bound to an official main-branch workflow attempt",
    )
    if manifest["schema_version"] == 2:
        ancestry = subprocess.run(
            ["git", "merge-base", "--is-ancestor", historical_tooling, manifest["publication_tooling_commit"]],
            cwd=repo_root, capture_output=True,
        )
        require(ancestry.returncode == 0,
                "existing publication provenance tooling is not an ancestor of the authorized tooling revision")
    validate_jobs = [
        job for job in run_jobs_doc["jobs"]
        if isinstance(job, dict) and job.get("name") == PUBLICATION_VALIDATE_JOB
    ]
    release_jobs = [
        job for job in run_jobs_doc["jobs"]
        if isinstance(job, dict) and job.get("name") == PUBLICATION_RELEASE_JOB
    ]
    require(
        len(validate_jobs) == 1
        and validate_jobs[0].get("run_id") == publication_run["id"]
        and validate_jobs[0].get("run_attempt") == publication_run["run_attempt"]
        and validate_jobs[0].get("head_sha") == publication_run["head_sha"]
        and validate_jobs[0].get("status") == "completed"
        and validate_jobs[0].get("conclusion") == "success",
        "existing publication provenance has no successful validation job for its exact workflow attempt",
    )
    require(
        len(release_jobs) == 1
        and release_jobs[0].get("run_id") == publication_run["id"]
        and release_jobs[0].get("run_attempt") == publication_run["run_attempt"]
        and release_jobs[0].get("head_sha") == publication_run["head_sha"]
        and release_jobs[0].get("status") == "completed"
        and release_jobs[0].get("conclusion") in {"success", "failure", "cancelled", "timed_out"},
        "existing publication provenance has no completed GitHub Release stage for its exact workflow attempt",
    )
    if manifest["schema_version"] == 2:
        historical_manifest = {**manifest, "publication_tooling_commit": existing["publication_tooling_commit"]}
        verify_publication_tooling_revision(historical_manifest, publication_run["head_sha"], repo_root)


def verify_publication_tooling_revision(manifest: dict, revision: str, repo_root: Path = ROOT) -> None:
    require(manifest["schema_version"] == 2, "trusted tooling revision requires publication contract schema v2")
    trusted = manifest["publication_tooling_commit"]
    require(revision == "HEAD" or SHA40_RE.fullmatch(revision) is not None,
            "published tooling revision is malformed")
    subprocess.run(["git", "cat-file", "-e", f"{revision}^{{commit}}"], cwd=repo_root, check=True, capture_output=True)
    subprocess.run(["git", "merge-base", "--is-ancestor", trusted, revision], cwd=repo_root, check=True, capture_output=True)
    changed = subprocess.run(
        ["git", "diff", "--name-only", trusted, revision, "--", *_PUBLICATION_TOOLING_PATHS],
        cwd=repo_root, text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    require(not changed, f"published tooling differs from authorized trusted revision: {changed}")


def prepare_existing_github_release(
    manifest: dict,
    release_doc: dict,
    staged_dir: Path,
    existing_dir: Path,
    evidence_zip: Path,
    publication_run_json: Path | None,
    publication_run_jobs_json: Path | None,
    repo_root: Path = ROOT,
) -> dict:
    require(
        release_doc.get("tagName") == manifest["release_tag"] and release_doc.get("isDraft") is False,
        "existing GitHub release has unexpected tag or draft state",
    )
    staged_files = {path.name: path for path in staged_dir.iterdir() if path.is_file()}
    require(len(staged_files) == len(list(staged_dir.iterdir())), "release staging directory contains non-file entries")
    actual_assets = release_doc.get("assets", [])
    require(isinstance(actual_assets, list), "existing GitHub release asset list is malformed")
    actual_by_name: dict[str, dict] = {}
    for asset in actual_assets:
        require(isinstance(asset, dict), "existing GitHub release asset entry is malformed")
        name = asset.get("name")
        require(isinstance(name, str) and Path(name).name == name and "\\" not in name,
                "existing GitHub release contains an unsafe asset name")
        require(name not in actual_by_name, f"existing GitHub release has duplicate asset {name}")
        require(name in staged_files, f"existing GitHub release contains an unapproved asset: {name}")
        actual_by_name[name] = asset
        downloaded = existing_dir / name
        require(downloaded.is_file(), f"existing GitHub release asset {name} was not downloaded")
        require(asset.get("digest") == f"sha256:{file_digest(downloaded)}",
                f"downloaded GitHub release asset {name} does not match its published digest")

    run_doc = read_json(publication_run_json) if publication_run_json is not None else None
    run_jobs_doc = read_json(publication_run_jobs_json) if publication_run_jobs_json is not None else None
    provenance_name = "PUBLICATION-PROVENANCE.json"
    if provenance_name in actual_by_name:
        require(
            publication_run_json is not None and publication_run_jobs_json is not None,
            "existing publication provenance has no verified workflow attempt and validation jobs",
        )
        _verify_existing_publication_provenance(
            manifest, read_json(existing_dir / provenance_name), read_json(staged_files[provenance_name]),
            run_doc, run_jobs_doc, repo_root,
        )
        shutil.copy2(existing_dir / provenance_name, staged_files[provenance_name])

    evidence_name = "qualification-evidence.tar.gz"
    if evidence_name in actual_by_name:
        if manifest["schema_version"] == 1:
            pin_sha = manifest["expected_evidence"]["release_evidence_artifact_sha256"]
        else:
            ev_pin = manifest["qualification"]["evidence"]
            require(
                ev_pin.get("status") != "unavailable" and evidence_zip is not None,
                "existing GitHub release contains qualification-evidence.tar.gz but contract declares original evidence unavailable",
            )
            pin_sha = ev_pin["artifact_sha256"]
        verify_zip(evidence_zip, pin_sha)
        _verify_evidence_archive(existing_dir / evidence_name, evidence_zip)
        shutil.copy2(existing_dir / evidence_name, staged_files[evidence_name])

    for name, asset in actual_by_name.items():
        if name in {provenance_name, evidence_name, "SHA256SUMS.txt"}:
            continue
        require(file_digest(staged_files[name]) == asset["digest"].removeprefix("sha256:"),
                f"existing GitHub release asset {name} conflicts with the authorized checksum")

    checksum_path = staged_files.get("SHA256SUMS.txt")
    require(checksum_path is not None, "staged GitHub Release is missing SHA256SUMS.txt")
    staged_payload_names = set(staged_files) - {"SHA256SUMS.txt"}
    expected = {name: file_digest(staged_files[name]) for name in staged_payload_names}
    expected_text = "".join(f"{expected[name]}  {name}\n" for name in sorted(expected))
    checksum_path.write_text(expected_text, encoding="utf-8")
    if "SHA256SUMS.txt" in actual_by_name:
        existing_sums = existing_dir / "SHA256SUMS.txt"
        require(_release_file_checksums(existing_sums) == expected,
                "existing GitHub release checksum file conflicts with the authorized asset set")
        require(file_digest(existing_sums) == actual_by_name["SHA256SUMS.txt"].get("digest", "").removeprefix("sha256:"),
                "existing GitHub release checksum asset digest is invalid")

    expected_assets = {name: file_digest(path) for name, path in staged_files.items()}
    return check_github_release_conflict(manifest, release_doc, expected_assets)


def check_github_release_conflict(manifest: dict, release_doc: dict | None, expected_assets: dict[str, str] | None = None) -> dict:
    if release_doc is None:
        return {"state": "absent"}
    require(
        release_doc.get("tagName") == manifest["release_tag"]
        and release_doc.get("isDraft") is False,
        "existing GitHub release has unexpected tag or draft state",
    )
    missing = []
    if expected_assets is not None:
        release_assets = release_doc.get("assets", [])
        require(isinstance(release_assets, list), "existing GitHub release asset list is malformed")
        actual = {}
        for asset in release_assets:
            require(isinstance(asset, dict), "existing GitHub release asset entry is malformed")
            name = asset.get("name")
            sha = asset.get("digest", "")
            require(isinstance(name, str) and name not in actual,
                    "existing GitHub release contains an invalid or duplicate asset")
            require(isinstance(sha, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", sha) is not None,
                    f"existing GitHub release asset {name} digest is missing or malformed")
            actual[name] = sha.removeprefix("sha256:")
        for name, sha in expected_assets.items():
            if name not in actual:
                missing.append(name)
            else:
                require(actual[name] == sha, f"existing GitHub release asset {name} digest is missing or conflicts")
        unexpected = set(actual) - set(expected_assets)
        require(not unexpected, f"existing GitHub release contains unapproved assets: {sorted(unexpected)}")
    return {
        "state": "matches-existing",
        "tag": release_doc.get("tagName"),
        "url": release_doc.get("url"),
        "missing_assets": sorted(missing),
        "matching_assets": sorted(set(expected_assets or {}) - set(missing)),
    }


def build_release_notes(manifest: dict, changelog_text: str, auth_record: dict, pub_commit: str) -> str:
    notes = extract_release_notes.extract_release_notes(changelog_text, manifest["release_version"])
    if manifest["schema_version"] == 2:
        qualification = manifest["qualification"]
        has_recoveries = bool(manifest.get("recovery_records"))
        evidence_unavailable = qualification["evidence"].get("status") == "unavailable"
        intro = (
            "This release publishes verified platform packages and the verified PGXN archive using authorized targeted recovery; no unverified original aggregate evidence was fabricated."
            if evidence_unavailable
            else (
                "This release publishes verified platform packages and the verified PGXN archive with authorized targeted qualification recovery recorded below."
                if has_recoveries
                else "This release publishes the original qualified platform packages and verified PGXN archive without rebuilding the extension, rerunning release qualification, or rerunning Criterion."
            )
        )
        lines = [
            "", "---", "", "## Qualification & Provenance", "",
            intro,
            "", "| Identity | Value |", "| --- | --- |",
            f"| Runtime candidate | `{manifest['runtime_candidate_commit']}` |",
            f"| Accepted release revision / tag | `{manifest['accepted_release_commit']}` (`{manifest['release_tag']}`) |",
            f"| Qualification contract SHA-256 | `{qualification['contract']['sha256']}` |",
            f"| Original qualification run | `{qualification['run']['run_id']}` attempt `{qualification['run']['run_attempt']}` |",
            f"| Final acceptance | `{manifest['final_acceptance']['kind']}` run `{manifest['final_acceptance']['run_id']}` attempt `{manifest['final_acceptance']['run_attempt']}` |",
            f"| Trusted publication tooling revision | `{manifest['publication_tooling_commit']}` |",
            f"| Publication workflow revision | `{pub_commit}` |",
            f"| Publication approval | Issue #{auth_record['issue']} comment `{auth_record['comment_id']}` (`{auth_record['approved_by']}`, contract SHA-256 `{auth_record['contract_sha256']}`) |",
            f"| PGXN archive | `{manifest['pgxn_archive']['filename']}` (`{manifest['pgxn_archive']['bytes']}` bytes, SHA-256 `{manifest['pgxn_archive']['sha256']}`) |",
            "", "Official package tiers: Linux AMD64, Linux ARM64, macOS Apple Silicon (ARM64), and Windows AMD64.",
        ]
        for package in manifest["packages"]:
            origin_note = (
                f" (recovered in run `{package['run_id']}` attempt `{package['run_attempt']}`)"
                if package.get("origin") == "recovered"
                else ""
            )
            lines.append(f"- `{package['platform']}`: `{package['filename']}` SHA-256 `{package['package_sha256']}`{origin_note}")
        for recovery in manifest.get("recovery_records", []):
            lines.append(
                f"- Approved recovery run `{recovery['recovery_workflow']['run_id']}` attempt `{recovery['recovery_workflow']['run_attempt']}`: "
                f"record artifact SHA-256 `{recovery['result_artifact']['sha256']}` (source qualification evidence retained)."
            )
        return notes + "\n" + "\n".join(lines) + "\n"
    provenance_section = "\n".join([
        "",
        "---",
        "",
        "## Qualification & Provenance",
        "",
        "The official platform packages and PGXN source archive published in this release were built and qualified from the original runtime candidate and accepted without rebuilding:",
        "",
        "| Role | Identity |",
        "| --- | --- |",
        f"| Accepted release / tag commit | `{manifest['accepted_release_commit']}` (PR #1773 copy-only CNPG verification fix; zero runtime or packaging input changes) |",
        f"| Original qualified runtime candidate | `{manifest['runtime_candidate_commit']}` |",
        f"| Original qualification run | Run `{manifest['source_run']['run_id']}` attempt `{manifest['source_run']['run_attempt']}` (`conclusion: {manifest['source_run']['conclusion']}` preserved; failed solely in non-publishing CNPG scratch-image inspection) |",
        f"| Hosted CNPG recovery run | Run `{manifest['recovery_run']['run_id']}` attempt `{manifest['recovery_run']['run_attempt']}` (`conclusion: {manifest['recovery_run']['conclusion']}`, artifact `{manifest['expected_evidence']['recovery_record_artifact_id']}`) |",
        f"| Recovery contract approval | Issue #{manifest['authorization']['issue']} comment `{manifest['recovery_contract']['approval_comment_id']}` (contract SHA-256 `{manifest['recovery_contract']['contract_sha256']}`) |",
        f"| Publication authorization | Issue #{auth_record['issue']} comment `{auth_record['comment_id']}` (`{auth_record['approved_by']}`, contract SHA-256 `{auth_record['contract_sha256']}`) |",
        f"| Publication tooling commit | `{pub_commit}` |",
        f"| Original `RELEASE-EVIDENCE.json` SHA-256 | `{manifest['expected_evidence']['release_evidence_sha256']}` |",
        f"| `CNPG-RECOVERY-RECORD.json` SHA-256 | `{manifest['expected_evidence']['cnpg_recovery_record_sha256']}` |",
        f"| `pg_trickle-{manifest['release_version']}.zip` SHA-256 | `{manifest['pgxn_archive']['sha256']}` (`{manifest['pgxn_archive']['bytes']}` bytes) |",
        "",
        "Mandatory qualification summary (preserved, not re-executed): 49/49 mandatory suites, 55/55 required cases, 11/11 required shards, 46/46 Criterion differential operators + 67/67 refresh benchmarks (10% / 250 ns thresholds unchanged), S1 exact-image pass, unsafe-boundary ASan 13/13, PGXN preflight 6/6, exact-package #1761/#1762/#1763 witnesses, and hosted CNPG recovery on `linux/amd64` and `linux/arm64` (158/158 files verified byte-for-byte).",
        "",
        "Official package tiers: Linux AMD64, Linux ARM64, macOS Apple Silicon (ARM64), and Windows AMD64. Intel macOS is outside the official prebuilt support contract. `pg_trickle.full_refresh_strategy` defaults to `locked`, Shadow FULL remains contained, and the minimum supported upgrade source remains `v0.106.1`.",
    ])
    return notes + "\n" + provenance_section + "\n"


def stage_recovery_evidence_archive(recovery: dict, recovery_input: dict, output_dir: Path) -> dict:
    pin = recovery["result_artifact"]
    archive = Path(recovery_input["artifact_zip"])
    verify_zip(archive, pin["sha256"])
    filename = f"QUALIFICATION-RECOVERY-EVIDENCE-{recovery['recovery_workflow']['run_id']}.zip"
    target = output_dir / filename
    shutil.copy2(archive, target)
    require(file_digest(target) == pin["sha256"], "staged recovery evidence archive checksum mismatch")
    return {"filename": filename, "sha256": pin["sha256"]}


def stage_github_release_v2(
    manifest: dict,
    packages_doc: dict,
    pgxn_archive: Path,
    evidence_zip: Path | None,
    recovery_inputs: list[dict],
    changelog: Path,
    auth_record: dict,
    pub_commit: str,
    pub_run: dict,
    output_dir: Path,
    notes_output: Path,
) -> dict:
    if output_dir.exists():
        require(not any(output_dir.iterdir()), "release staging directory must be empty")
    output_dir.mkdir(parents=True, exist_ok=True)
    for pin in manifest["packages"]:
        package = packages_doc["packages"][pin["platform"]]
        source = Path(package["package_path"])
        require(source.is_file() and file_digest(source) == pin["package_sha256"],
                f"staged package {pin['filename']} missing or digest mismatch")
        shutil.copy2(source, output_dir / pin["filename"])
    require(pgxn_archive.is_file() and file_digest(pgxn_archive) == manifest["pgxn_archive"]["sha256"],
            "PGXN archive digest mismatch during staging")
    shutil.copy2(pgxn_archive, output_dir / manifest["pgxn_archive"]["filename"])

    evidence_pin = manifest["qualification"]["evidence"]
    evidence_unavailable = evidence_pin.get("status") == "unavailable"
    if evidence_unavailable:
        require(evidence_zip is None, "must not stage fabricated RELEASE-EVIDENCE.json when original evidence is unavailable")
        release_evidence_staged = False
    else:
        require(evidence_zip is not None, "evidence ZIP is required when original evidence is pinned")
        raw_ev, _ = _zip_json(
            evidence_zip, evidence_pin["file_name"], "RELEASE-EVIDENCE.json", max_bytes=80 * 1024 * 1024,
        )
        require(digest(raw_ev) == evidence_pin["file_sha256"], "RELEASE-EVIDENCE.json digest mismatch")
        (output_dir / "RELEASE-EVIDENCE.json").write_bytes(raw_ev)
        with tempfile.TemporaryDirectory(prefix="qual-ev-") as ev_tmp:
            extract_zip(evidence_zip, Path(ev_tmp))
            with tarfile.open(output_dir / "qualification-evidence.tar.gz", "w:gz") as tf:
                tf.add(Path(ev_tmp), arcname="qualification-logs")
        release_evidence_staged = True

    recovery_provenance = []
    for recovery in manifest.get("recovery_records", []):
        item = next(i for i in recovery_inputs if i["run_id"] == recovery["recovery_workflow"]["run_id"])
        pin = recovery["result_artifact"]
        recovery_zip = Path(item["artifact_zip"])
        archive_record = stage_recovery_evidence_archive(recovery, item, output_dir)
        raw, acceptance = _zip_json(recovery_zip, "QUALIFICATION-RECOVERY-ACCEPTANCE.json", "qualification recovery result")
        filename = f"QUALIFICATION-RECOVERY-{recovery['recovery_workflow']['run_id']}.json"
        (output_dir / filename).write_bytes(raw)
        criterion = acceptance.get("criterion")
        comparisons = criterion.get("comparisons", []) if isinstance(criterion, dict) else []
        recovered_criterion_shards = sorted(
            comparison.get("shard_id")
            for comparison in comparisons
            if isinstance(comparison, dict)
            and str(comparison.get("provenance", {}).get("environment", {}).get("workflow", {}).get("run_id"))
            == str(recovery["recovery_workflow"]["run_id"])
        )
        recovery_provenance.append({
            "recovery_contract_path": recovery["recovery_contract_path"],
            "recovery_contract_sha256": recovery["recovery_contract_sha256"],
            "approval": recovery["approval"],
            "recovery_workflow": recovery["recovery_workflow"],
            "result_artifact": pin,
            "filename": filename,
            "file_sha256": digest(raw),
            "evidence_archive_filename": archive_record["filename"],
            "evidence_archive_sha256": archive_record["sha256"],
            "criterion_rerun_shards": recovered_criterion_shards,
        })
    provenance = {
        "schema_version": 2,
        "release_version": manifest["release_version"],
        "release_tag": manifest["release_tag"],
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "qualification": manifest["qualification"],
        "recovery_records": recovery_provenance,
        "final_acceptance": manifest["final_acceptance"],
        "publication_tooling_commit": manifest["publication_tooling_commit"],
        "publication_run": {
            "id": pub_run.get("id"), "run_attempt": pub_run.get("run_attempt"),
            "workflow_path": PUBLICATION_WORKFLOW, "head_sha": pub_commit,
        },
        "publication_authorization": auth_record,
        "packages": [
            {"platform": p["platform"], "artifact_id": p["id"], "filename": p["filename"],
             "artifact_sha256": p["artifact_sha256"], "package_sha256": p["package_sha256"]}
            for p in manifest["packages"]
        ],
        "pgxn_archive": manifest["pgxn_archive"],
        "extension_rebuilt": False,
        "original_evidence_state": "incomplete" if evidence_unavailable else "complete",
        "release_evidence_staged": release_evidence_staged,
        "qualification_reexecuted_by_publication": False,
        "criterion_reexecuted_by_publication": False,
        "criterion_reexecuted_by_recovery": any(
            bool(record["criterion_rerun_shards"]) for record in recovery_provenance
        ),
    }
    (output_dir / "PUBLICATION-PROVENANCE.json").write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")
    lines = [f"{file_digest(path)}  {path.name}" for path in sorted(output_dir.iterdir()) if path.is_file()]
    (output_dir / "SHA256SUMS.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    notes = build_release_notes(manifest, changelog.read_text(encoding="utf-8"), auth_record, pub_commit)
    notes_output.parent.mkdir(parents=True, exist_ok=True)
    notes_output.write_text(notes, encoding="utf-8")
    return {"status": "passed", "files": sorted(p.name for p in output_dir.iterdir()), "notes_path": str(notes_output)}


def stage_github_release(
    manifest: dict,
    packages_doc: dict,
    pgxn_archive: Path,
    evidence_zip: Path,
    recovery_zip: Path,
    revalidation_json: Path,
    changelog: Path,
    auth_record: dict,
    pub_commit: str,
    pub_run: dict,
    output_dir: Path,
    notes_output: Path,
) -> dict:
    if output_dir.exists():
        require(not any(output_dir.iterdir()), "release staging directory must be empty")
    output_dir.mkdir(parents=True, exist_ok=True)

    # Copy exact verified original platform packages
    for pin in manifest["packages"]:
        pkg = packages_doc["packages"][pin["platform"]]
        src = Path(pkg["package_path"])
        require(src.is_file() and file_digest(src) == pin["package_sha256"],
                f"staged package {pin['filename']} missing or digest mismatch")
        shutil.copy2(src, output_dir / pin["filename"])

    # Copy exact verified PGXN archive
    pgxn_pin = manifest["pgxn_archive"]
    require(pgxn_archive.is_file() and file_digest(pgxn_archive) == pgxn_pin["sha256"],
            "PGXN archive missing or digest mismatch during staging")
    shutil.copy2(pgxn_archive, output_dir / pgxn_pin["filename"])

    # Extract exact original evidence files
    exp = manifest["expected_evidence"]
    with zipfile.ZipFile(evidence_zip) as zf:
        raw_ev = zf.read("RELEASE-EVIDENCE.json")
    require(digest(raw_ev) == exp["release_evidence_sha256"], "RELEASE-EVIDENCE.json digest mismatch")
    (output_dir / "RELEASE-EVIDENCE.json").write_bytes(raw_ev)

    with zipfile.ZipFile(recovery_zip) as zf:
        raw_rec = zf.read("CNPG-RECOVERY-RECORD.json")
    require(digest(raw_rec) == exp["cnpg_recovery_record_sha256"], "CNPG-RECOVERY-RECORD.json digest mismatch")
    (output_dir / "CNPG-RECOVERY-RECORD.json").write_bytes(raw_rec)

    require(revalidation_json.is_file() and file_digest(revalidation_json) == exp["cnpg_recovery_revalidation_sha256"],
            "CNPG-RECOVERY-REVALIDATION.json digest mismatch")
    shutil.copy2(revalidation_json, output_dir / "CNPG-RECOVERY-REVALIDATION.json")

    # Package full qualification-logs directory into qualification-evidence.tar.gz
    verify_zip(evidence_zip, exp["release_evidence_artifact_sha256"])
    verify_zip(recovery_zip, exp["recovery_record_artifact_sha256"])
    with tempfile.TemporaryDirectory(prefix="qual-ev-") as ev_tmp:
        ev_extract = Path(ev_tmp)
        extract_zip(evidence_zip, ev_extract)
        with tarfile.open(output_dir / "qualification-evidence.tar.gz", "w:gz") as tf:
            tf.add(ev_extract, arcname="qualification-logs")

    # Write publication provenance manifest
    provenance = {
        "schema_version": 1,
        "release_version": manifest["release_version"],
        "release_tag": manifest["release_tag"],
        "accepted_release_commit": manifest["accepted_release_commit"],
        "runtime_candidate_commit": manifest["runtime_candidate_commit"],
        "recovery_implementation_commit": manifest["recovery_implementation_commit"],
        "publication_tooling_commit": pub_commit,
        "source_run": manifest["source_run"],
        "recovery_run": manifest["recovery_run"],
        "publication_run": {
            "id": pub_run.get("id"),
            "run_attempt": pub_run.get("run_attempt"),
            "workflow_path": PUBLICATION_WORKFLOW,
            "head_sha": pub_commit,
        },
        "recovery_authorization": manifest["recovery_contract"],
        "publication_authorization": auth_record,
        "packages": [
            {
                "platform": pin["platform"],
                "artifact_id": pin["id"],
                "filename": pin["filename"],
                "artifact_sha256": pin["artifact_sha256"],
                "package_sha256": pin["package_sha256"],
            }
            for pin in manifest["packages"]
        ],
        "pgxn_archive": pgxn_pin,
        "runtime_and_packaging_inputs_unchanged": True,
        "extension_rebuilt": False,
        "qualification_reexecuted": False,
        "criterion_reexecuted": False,
    }
    (output_dir / "PUBLICATION-PROVENANCE.json").write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")

    # Generate SHA256SUMS.txt covering every staged asset
    lines = []
    for item in sorted(output_dir.iterdir()):
        if item.is_file() and item.name != "SHA256SUMS.txt":
            lines.append(f"{file_digest(item)}  {item.name}")
    (output_dir / "SHA256SUMS.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")

    notes = build_release_notes(manifest, changelog.read_text(encoding="utf-8"), auth_record, pub_commit)
    notes_output.parent.mkdir(parents=True, exist_ok=True)
    notes_output.write_text(notes, encoding="utf-8")

    return {"status": "passed", "files": sorted(p.name for p in output_dir.iterdir()), "notes_path": str(notes_output)}


def write_final_record(
    manifest: dict,
    auth_record: dict,
    evidence_summary: dict,
    packages_doc: dict,
    pgxn_doc: dict,
    pub_run: dict,
    pub_commit: str,
    release_doc: dict,
    ghcr_ext_doc: dict,
    ghcr_pg_doc: dict,
    pgxn_public_sha256: str,
) -> dict:
    if manifest["schema_version"] == 2:
        return write_final_record_v2(
            manifest, auth_record, evidence_summary, packages_doc, pgxn_doc, pub_run,
            pub_commit, release_doc, ghcr_ext_doc, ghcr_pg_doc, pgxn_public_sha256,
        )
    require(pgxn_public_sha256 == manifest["pgxn_archive"]["sha256"],
            "published PGXN SHA-256 differs from original verified archive")
    require(release_doc.get("tagName") == manifest["release_tag"]
            and release_doc.get("isDraft") is False,
            "published GitHub release tag or draft state mismatch")
    for label, doc in (("pg_trickle-ext", ghcr_ext_doc), ("pg_trickle", ghcr_pg_doc)):
        md = doc.get("manifest_digest", "")
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", md) is not None,
                f"GHCR {label} manifest digest is missing or malformed: {md!r}")
    return {
        "schema_version": 1,
        "status": "RELEASED",
        "release_version": manifest["release_version"],
        "release_tag": manifest["release_tag"],
        "accepted_release_sha": manifest["accepted_release_commit"],
        "runtime_candidate_sha": manifest["runtime_candidate_commit"],
        "recovery_implementation_sha": manifest["recovery_implementation_commit"],
        "publication_tooling_sha": pub_commit,
        "source_run": manifest["source_run"],
        "recovery_run": manifest["recovery_run"],
        "publication_run": {
            "id": pub_run.get("id"),
            "run_attempt": pub_run.get("run_attempt"),
            "html_url": pub_run.get("html_url"),
            "workflow_path": PUBLICATION_WORKFLOW,
        },
        "authorization": auth_record,
        "evidence_summary": evidence_summary,
        "original_package_checksums": {
            p["platform"]: p["package_sha256"] for p in manifest["packages"]
        },
        "published_github_release": {
            "url": release_doc.get("url"),
            "tag": release_doc.get("tagName"),
            "assets": release_doc.get("assets", []),
        },
        "published_ghcr_images": {
            "pg_trickle_ext": ghcr_ext_doc,
            "pg_trickle": ghcr_pg_doc,
        },
        "published_pgxn": {
            "url": f"https://pgxn.org/dist/pg_trickle/{manifest['release_version']}/",
            "filename": pgxn_doc["filename"],
            "bytes": pgxn_doc["bytes"],
            "original_sha256": manifest["pgxn_archive"]["sha256"],
            "published_sha256": pgxn_public_sha256,
        },
        "qualification_reexecuted": False,
        "criterion_reexecuted": False,
        "extension_rebuilt": False,
    }


def write_final_record_v2(
    manifest: dict,
    auth_record: dict,
    evidence_summary: dict,
    packages_doc: dict,
    pgxn_doc: dict,
    pub_run: dict,
    pub_commit: str,
    release_doc: dict,
    ghcr_ext_doc: dict,
    ghcr_pg_doc: dict,
    pgxn_public_sha256: str,
) -> dict:
    require(pgxn_public_sha256 == manifest["pgxn_archive"]["sha256"],
            "published PGXN SHA-256 differs from the authorized archive")
    require(release_doc.get("tagName") == manifest["release_tag"] and release_doc.get("isDraft") is False,
            "published GitHub release tag or draft state mismatch")
    for label, doc in (("pg_trickle-ext", ghcr_ext_doc), ("pg_trickle", ghcr_pg_doc)):
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", doc.get("manifest_digest", "")) is not None,
                f"GHCR {label} manifest digest is missing or malformed")
    return {
        "schema_version": 2,
        "status": "RELEASED",
        "release_version": manifest["release_version"],
        "release_tag": manifest["release_tag"],
        "runtime_candidate_sha": manifest["runtime_candidate_commit"],
        "accepted_release_sha": manifest["accepted_release_commit"],
        "qualification": manifest["qualification"],
        "recovery_records": manifest.get("recovery_records", []),
        "final_acceptance": manifest["final_acceptance"],
        "publication_tooling_sha": manifest["publication_tooling_commit"],
        "publication_run": {
            "id": pub_run.get("id"), "run_attempt": pub_run.get("run_attempt"),
            "html_url": pub_run.get("html_url"), "workflow_path": PUBLICATION_WORKFLOW, "head_sha": pub_commit,
        },
        "authorization": auth_record,
        "evidence_summary": evidence_summary,
        "original_package_checksums": {p["platform"]: p["package_sha256"] for p in manifest["packages"]},
        "published_github_release": {"url": release_doc.get("url"), "tag": release_doc.get("tagName"), "assets": release_doc.get("assets", [])},
        "published_ghcr_images": {"pg_trickle_ext": ghcr_ext_doc, "pg_trickle": ghcr_pg_doc},
        "published_pgxn": {
            "url": f"https://pgxn.org/dist/pg_trickle/{manifest['release_version']}/",
            "filename": pgxn_doc["filename"], "bytes": pgxn_doc["bytes"],
            "original_sha256": manifest["pgxn_archive"]["sha256"], "published_sha256": pgxn_public_sha256,
        },
        "qualification_reexecuted": False,
        "criterion_reexecuted": False,
        "extension_rebuilt": False,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate-contract")
    p_val.add_argument("--manifest", type=Path, required=True)
    p_val.add_argument("--recovery-manifest", type=Path)
    p_val.add_argument("--expected-tag")

    p_plan = sub.add_parser("publication-plan")
    p_plan.add_argument("--manifest", type=Path, required=True)
    p_plan.add_argument("--output", type=Path)

    p_auth = sub.add_parser("verify-authorization")
    p_auth.add_argument("--manifest", type=Path, required=True)
    p_auth.add_argument("--comment-json", type=Path, required=True)
    p_auth.add_argument("--permission-json", type=Path, required=True)
    p_auth.add_argument("--output", type=Path)

    p_diff = sub.add_parser("check-diff-equivalence")
    p_diff.add_argument("--manifest", type=Path, required=True)
    p_diff.add_argument("--repo-root", type=Path, default=ROOT)

    p_tool = sub.add_parser("verify-tooling")
    p_tool.add_argument("--manifest", type=Path, required=True)
    p_tool.add_argument("--repo-root", type=Path, default=ROOT)

    p_ev = sub.add_parser("verify-evidence")
    p_ev.add_argument("--manifest", type=Path, required=True)
    p_ev.add_argument("--source-run-json", type=Path, required=True)
    p_ev.add_argument("--recovery-run-json", type=Path, required=True)
    p_ev.add_argument("--recovery-artifact-zip", type=Path, required=True)
    p_ev.add_argument("--release-evidence-zip", type=Path, required=True)
    p_ev.add_argument("--output-dir", type=Path, required=True)

    p_ev2 = sub.add_parser("verify-evidence-v2")
    p_ev2.add_argument("--manifest", type=Path, required=True)
    p_ev2.add_argument("--source-run-json", type=Path, required=True)
    p_ev2.add_argument("--source-artifacts-json", type=Path, required=True)
    p_ev2.add_argument("--evidence-zip", type=Path)
    p_ev2.add_argument("--recovery-inputs-json", type=Path, required=True)
    p_ev2.add_argument("--output-dir", type=Path, required=True)

    p_pkg = sub.add_parser("verify-packages")
    p_pkg.add_argument("--manifest", type=Path, required=True)
    p_pkg.add_argument("--source-run-json", type=Path, required=True)
    p_pkg.add_argument("--source-artifacts-json", type=Path, required=True)
    p_pkg.add_argument("--related-runs-json", type=Path)
    p_pkg.add_argument("--input-dir", type=Path, required=True)
    p_pkg.add_argument("--output-dir", type=Path, required=True)
    p_pkg.add_argument("--output", type=Path, required=True)

    p_pgxn = sub.add_parser("verify-pgxn")
    p_pgxn.add_argument("--manifest", type=Path, required=True)
    p_pgxn.add_argument("--archive", type=Path, required=True)
    p_pgxn.add_argument("--output", type=Path)


    p_route = sub.add_parser("check-routing")
    p_route.add_argument("--tag", required=True)
    p_route.add_argument("--accepted-manifest", type=Path, required=True)
    p_route.add_argument("--route", choices=("release", "publication-only"), required=True)
    p_route.add_argument("--publication-manifest", type=Path)
    p_route.add_argument("--comment-json", type=Path)
    p_route.add_argument("--permission-json", type=Path)
    p_route.add_argument("--head-sha")

    p_upstream_route = sub.add_parser("verify-upstream-route")
    p_upstream_route.add_argument("--run-json", type=Path, required=True)
    p_upstream_route.add_argument("--artifact-json", type=Path, required=True)
    p_upstream_route.add_argument("--artifact-zip", type=Path, required=True)

    p_img = sub.add_parser("verify-image-payload")
    p_img.add_argument("--manifest", type=Path, required=True)
    p_img.add_argument("--platform", choices=("linux/amd64", "linux/arm64"), required=True)
    p_img.add_argument("--packages-json", type=Path, required=True)
    p_img.add_argument("--image-inspect", type=Path, required=True)
    p_img.add_argument("--image-payload", type=Path, required=True)
    p_img.add_argument("--output", type=Path, required=True)

    p_index = sub.add_parser("verify-image-index")
    p_index.add_argument("--index", type=Path, required=True)
    p_index.add_argument("--amd64-digest", required=True)
    p_index.add_argument("--arm64-digest", required=True)
    p_index.add_argument("--output", type=Path)

    p_inspect_index = sub.add_parser("inspect-image-index")
    p_inspect_index.add_argument("--index", type=Path, required=True)
    p_inspect_index.add_argument("--output", type=Path, required=True)

    p_alias = sub.add_parser("plan-image-alias")
    p_alias.add_argument("--version", required=True)
    p_alias.add_argument("--existing-version")
    p_alias.add_argument("--existing-digest")
    p_alias.add_argument("--minor-alias", action="store_true")
    p_alias.add_argument("--output", type=Path)

    p_publish_index = sub.add_parser("publish-ghcr-manifest")
    p_publish_index.add_argument("--image", required=True)
    p_publish_index.add_argument("--version", required=True)
    p_publish_index.add_argument("--version-tag", required=True)
    p_publish_index.add_argument("--amd64-digest", required=True)
    p_publish_index.add_argument("--arm64-digest", required=True)
    p_publish_index.add_argument("--aliases-json", type=Path, required=True)
    p_publish_index.add_argument("--output", type=Path, required=True)

    p_preflight = sub.add_parser("preflight-ghcr")
    p_preflight.add_argument("--manifest", type=Path, required=True)
    p_preflight.add_argument("--packages-json", type=Path, required=True)
    p_preflight.add_argument("--extension", action="store_true")
    p_preflight.add_argument("--postgres", action="store_true")
    p_preflight.add_argument("--output", type=Path, required=True)

    p_stage = sub.add_parser("stage-github-release")
    p_stage.add_argument("--manifest", type=Path, required=True)
    p_stage.add_argument("--packages-json", type=Path, required=True)
    p_stage.add_argument("--pgxn-archive", type=Path, required=True)
    p_stage.add_argument("--evidence-zip", type=Path, required=True)
    p_stage.add_argument("--recovery-zip", type=Path, required=True)
    p_stage.add_argument("--revalidation-json", type=Path, required=True)
    p_stage.add_argument("--changelog", type=Path, required=True)
    p_stage.add_argument("--authorization-json", type=Path, required=True)
    p_stage.add_argument("--publication-commit", required=True)
    p_stage.add_argument("--publication-run-json", type=Path, required=True)
    p_stage.add_argument("--output-dir", type=Path, required=True)
    p_stage.add_argument("--notes-output", type=Path, required=True)

    p_stage2 = sub.add_parser("stage-github-release-v2")
    p_stage2.add_argument("--manifest", type=Path, required=True)
    p_stage2.add_argument("--packages-json", type=Path, required=True)
    p_stage2.add_argument("--pgxn-archive", type=Path, required=True)
    p_stage2.add_argument("--evidence-zip", type=Path)
    p_stage2.add_argument("--recovery-inputs-json", type=Path, required=True)
    p_stage2.add_argument("--changelog", type=Path, required=True)
    p_stage2.add_argument("--authorization-json", type=Path, required=True)
    p_stage2.add_argument("--publication-commit", required=True)
    p_stage2.add_argument("--publication-run-json", type=Path, required=True)
    p_stage2.add_argument("--output-dir", type=Path, required=True)
    p_stage2.add_argument("--notes-output", type=Path, required=True)

    p_rel = sub.add_parser("check-github-release-conflict")
    p_rel.add_argument("--manifest", type=Path, required=True)
    p_rel.add_argument("--release-json", type=Path, required=True)
    p_rel.add_argument("--sums-file", type=Path, required=True)
    p_rel.add_argument("--existing-assets-dir", type=Path)
    p_rel.add_argument("--evidence-zip", type=Path)
    p_rel.add_argument("--publication-run-json", type=Path)
    p_rel.add_argument("--publication-run-jobs-json", type=Path)
    p_rel.add_argument("--output", type=Path)

    p_tag = sub.add_parser("verify-tag-state")
    p_tag.add_argument("--manifest", type=Path, required=True)
    p_tag.add_argument("--ref-json", type=Path)

    p_final = sub.add_parser("write-final-record")
    p_final.add_argument("--manifest", type=Path, required=True)
    p_final.add_argument("--authorization-json", type=Path, required=True)
    p_final.add_argument("--evidence-summary-json", type=Path, required=True)
    p_final.add_argument("--packages-json", type=Path, required=True)
    p_final.add_argument("--pgxn-json", type=Path, required=True)
    p_final.add_argument("--publication-run-json", type=Path, required=True)
    p_final.add_argument("--publication-commit", required=True)
    p_final.add_argument("--release-json", type=Path, required=True)
    p_final.add_argument("--ghcr-ext-json", type=Path, required=True)
    p_final.add_argument("--ghcr-pg-json", type=Path, required=True)
    p_final.add_argument("--pgxn-public-sha256", required=True)
    p_final.add_argument("--output", type=Path, required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "validate-contract":
            manifest = load_publication_manifest(args.manifest)
            if args.expected_tag:
                require(manifest["release_tag"] == args.expected_tag,
                        f"contract release tag {manifest['release_tag']} differs from requested {args.expected_tag}")
            if args.recovery_manifest:
                verify_frozen_recovery_contract(manifest, args.recovery_manifest)
            res = {"status": "passed", "contract_sha256": manifest["authorization"]["contract_sha256"]}
        elif args.command == "publication-plan":
            res = publication_plan(load_publication_manifest(args.manifest))
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "verify-authorization":
            manifest = load_publication_manifest(args.manifest)
            res = verify_publication_authorization(
                manifest, read_json(args.comment_json), read_json(args.permission_json)
            )
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "check-diff-equivalence":
            manifest = load_publication_manifest(args.manifest)
            res = check_diff_equivalence(manifest, args.repo_root)
        elif args.command == "verify-tooling":
            res = verify_publication_tooling(load_publication_manifest(args.manifest), args.repo_root)
        elif args.command == "verify-evidence":
            manifest = load_publication_manifest(args.manifest)
            res = verify_evidence(
                manifest,
                read_json(args.source_run_json),
                read_json(args.recovery_run_json),
                args.recovery_artifact_zip,
                args.release_evidence_zip,
                args.output_dir,
            )
        elif args.command == "verify-evidence-v2":
            manifest = load_publication_manifest(args.manifest)
            recovery_inputs = json.loads(args.recovery_inputs_json.read_text(encoding="utf-8"))
            require(isinstance(recovery_inputs, list), "recovery inputs must be an array")
            res = verify_evidence_v2(
                manifest,
                read_json(args.source_run_json),
                read_json(args.source_artifacts_json),
                args.evidence_zip,
                recovery_inputs,
                args.output_dir,
            )
        elif args.command == "verify-packages":
            manifest = load_publication_manifest(args.manifest)
            res = verify_packages(
                manifest,
                read_json(args.source_run_json),
                read_json(args.source_artifacts_json),
                args.input_dir,
                args.output_dir,
                read_json_array(args.related_runs_json, "related runs") if args.related_runs_json else None,
            )
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "verify-pgxn":
            manifest = load_publication_manifest(args.manifest)
            res = verify_pgxn_archive(manifest, args.archive)
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "check-routing":
            comment = read_json(args.comment_json) if args.comment_json else None
            permission = read_json(args.permission_json) if args.permission_json else None
            res = check_routing(
                args.tag, args.accepted_manifest, args.route,
                args.publication_manifest, comment, permission, args.head_sha,
            )
        elif args.command == "verify-upstream-route":
            res = verify_upstream_release_route(
                read_json(args.run_json), read_json(args.artifact_json), args.artifact_zip,
            )
        elif args.command == "verify-image-payload":
            manifest = load_publication_manifest(args.manifest)
            res = verify_image_payload(
                manifest,
                args.platform,
                read_json(args.packages_json),
                args.image_inspect,
                args.image_payload,
            )
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "verify-image-index":
            res = verify_oci_image_index(args.index, args.amd64_digest, args.arm64_digest)
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "inspect-image-index":
            res = inspect_oci_image_index(args.index)
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "plan-image-alias":
            res = plan_floating_image_alias(
                args.version,
                existing_version=args.existing_version,
                existing_digest=args.existing_digest,
                minor_alias=args.minor_alias,
            )
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "publish-ghcr-manifest":
            res = publish_ghcr_manifest(
                args.image, args.version, args.version_tag, args.amd64_digest, args.arm64_digest,
                read_json_array(args.aliases_json, "GHCR floating alias list"),
            )
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "preflight-ghcr":
            require(args.extension or args.postgres, "select at least one GHCR image family to preflight")
            res = preflight_ghcr(
                load_publication_manifest(args.manifest), read_json(args.packages_json),
                include_extension=args.extension, include_postgres=args.postgres,
            )
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "stage-github-release":
            manifest = load_publication_manifest(args.manifest)
            res = stage_github_release(
                manifest,
                read_json(args.packages_json),
                args.pgxn_archive,
                args.evidence_zip,
                args.recovery_zip,
                args.revalidation_json,
                args.changelog,
                read_json(args.authorization_json),
                args.publication_commit,
                read_json(args.publication_run_json),
                args.output_dir,
                args.notes_output,
            )
        elif args.command == "stage-github-release-v2":
            manifest = load_publication_manifest(args.manifest)
            res = stage_github_release_v2(
                manifest,
                read_json(args.packages_json),
                args.pgxn_archive,
                args.evidence_zip,
                read_json_array(args.recovery_inputs_json, "recovery inputs"),
                args.changelog,
                read_json(args.authorization_json),
                args.publication_commit,
                read_json(args.publication_run_json),
                args.output_dir,
                args.notes_output,
            )
        elif args.command == "check-github-release-conflict":
            manifest = load_publication_manifest(args.manifest)
            release_doc = read_json(args.release_json)
            if args.existing_assets_dir is not None:
                require(args.sums_file is not None and args.evidence_zip is not None,
                        "existing release verification requires staged checksums and the original evidence ZIP")
                res = prepare_existing_github_release(
                    manifest, release_doc, args.sums_file.parent, args.existing_assets_dir,
                    args.evidence_zip, args.publication_run_json, args.publication_run_jobs_json,
                )
            else:
                require(args.sums_file.is_file(), "staged GitHub Release checksum file is missing")
                expected_assets = _release_file_checksums(args.sums_file)
                expected_assets[args.sums_file.name] = file_digest(args.sums_file)
                res = check_github_release_conflict(manifest, release_doc, expected_assets)
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "verify-tag-state":
            manifest = load_publication_manifest(args.manifest)
            res = verify_tag_state(manifest, args.ref_json)
        else:
            manifest = load_publication_manifest(args.manifest)
            res = write_final_record(
                manifest,
                read_json(args.authorization_json),
                read_json(args.evidence_summary_json),
                read_json(args.packages_json),
                read_json(args.pgxn_json),
                read_json(args.publication_run_json),
                args.publication_commit,
                read_json(args.release_json),
                read_json(args.ghcr_ext_json),
                read_json(args.ghcr_pg_json),
                args.pgxn_public_sha256,
            )
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(res, indent=2))
        return 0
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, tarfile.TarError, json.JSONDecodeError, subprocess.CalledProcessError) as err:
        print(f"publish_qualified_release: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
