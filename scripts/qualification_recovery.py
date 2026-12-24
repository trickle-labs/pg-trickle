#!/usr/bin/env python3
"""Version-independent targeted release qualification recovery framework (#1785).

Supports two distinct, maintainer-authorized, non-publishing recovery operations:
  1. Evidence replay: deterministically reprocess retained, checksum-verified
     evidence (for example, reconstructing execution counts from genuine
     machine-readable logs) without re-executing tests or benchmarks.
  2. Targeted stage rerun: execute only explicitly authorized stages whose
     underlying execution did not complete or whose evidence is unavailable,
     reusing verified evidence from unaffected stages and preserving original
     provenance separately.

Historical v0.110.0 contracts (schema_version == 1) remain readable through a
compatibility adapter that delegates to the frozen v0.110.0 validators without
altering historical contracts, scripts, workflows, or evidence.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import shutil
import stat
import statistics
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path, PurePosixPath
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
_SCRIPTS_DIR = str(Path(__file__).resolve().parent)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

if __package__:
    from . import recover_v0_110_0_cnpg as v0110_cnpg
    from . import recover_v0_110_0_release as v0110_evidence
    from . import release_evidence
    from . import release_qualification_plan as plan_mod
    from .run_release_suite import executed_test_count, machine_case_attempts
else:
    import recover_v0_110_0_cnpg as v0110_cnpg
    import recover_v0_110_0_release as v0110_evidence
    import release_evidence
    import release_qualification_plan as plan_mod
    from run_release_suite import executed_test_count, machine_case_attempts


RECOVERY_WORKFLOW = ".github/workflows/release-qualification-recovery.yml"
ORDINARY_RELEASE_WORKFLOW = ".github/workflows/release.yml"
REPOSITORY_NAME = "trickle-labs/pg-trickle"

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
SEMVER_RE = re.compile(r"^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$")
GITHUB_LOGIN_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$")

ALLOWED_SOURCE_CONCLUSIONS = frozenset({"failure", "cancelled", "timed_out", "startup_failure"})
ALLOWED_SOURCE_EVENTS = frozenset({"workflow_dispatch", "push"})
OFFICIAL_PLATFORMS = ("linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64")
CNPG_PLATFORMS = ("linux/amd64", "linux/arm64")

# Approved Criterion methodology constants (PR #1797 / issue #1785 comment 7988235223).
CRITERION_THRESHOLD_PCT = 10
CRITERION_THRESHOLD_FRACTION = 0.10
CRITERION_MIN_DELTA_NS = 250
CRITERION_PAIRED_REPETITIONS = 3
CRITERION_ORDER_STRATEGY = "seeded-balanced-pair-orientation-sha256-v2"
CRITERION_EXECUTION_CONTEXT = "shared-per-shard-binary-working-directory-and-preload-path"

MAX_ALLOWED_RECOVERY_ATTEMPTS = 3
MAX_ALLOWED_STAGE_RUNS = 32

# Explicit allowlist of failure classifications and their required treatment.
FAILURE_CATEGORIES: dict[str, dict[str, Any]] = {
    "evidence_aggregation_or_parsing_defect": {
        "recoverable": True,
        "action": "replay",
        "treatment": "Replay verified original evidence",
    },
    "execution_count_extraction_defect": {
        "recoverable": True,
        "action": "replay",
        "treatment": "Reconstruct counts from genuine machine-readable results",
    },
    "runner_cancellation_or_infra_interruption": {
        "recoverable": True,
        "action": "rerun",
        "treatment": "Rerun only affected stages",
    },
    "packaging_verification_tooling_failure": {
        "recoverable": True,
        "action": "rerun",
        "treatment": "Correct tooling and rerun affected verification stages",
    },
    "cnpg_build_or_payload_verification_interruption": {
        "recoverable": True,
        "action": "rerun",
        "treatment": "Recover only affected platform stages",
    },
    "missing_or_expired_evidence": {
        "recoverable": True,
        "action": "rerun",
        "treatment": "Rerun affected stages if safely authorized",
    },
    "correctness_failure": {
        "recoverable": False,
        "action": "block",
        "treatment": "Remain blocked",
    },
    "durability_failure": {
        "recoverable": False,
        "action": "block",
        "treatment": "Remain blocked",
    },
    "security_failure": {
        "recoverable": False,
        "action": "block",
        "treatment": "Remain blocked",
    },
    "performance_regression": {
        "recoverable": False,
        "action": "block",
        "treatment": "Remain blocked",
    },
    "unknown_or_ambiguous_failure": {
        "recoverable": False,
        "action": "block",
        "treatment": "Remain blocked pending investigation",
    },
}

# Paths whose modification changes compiled runtime outputs or package build inputs.
# A candidate-to-intended diff touching any of these CANNOT be treated as
# evidence-equivalent; it requires explicit allows_package_rebuild=True and
# invalidates every package-dependent stage.
BUILD_INPUT_PREFIXES = (
    "src/",
    "sql/",
    "vendor/",
    "benches/",
    "cnpg/Dockerfile",
    "Dockerfile.ghcr",
    "docker/",
    ".cargo/",
)
BUILD_INPUT_FILES = frozenset(
    {
        "Cargo.toml",
        "Cargo.lock",
        "build.rs",
        "Makefile",
        "rust-toolchain.toml",
        "pg_trickle.control",
        "META.json",
        "scripts/stage_package_sql.py",
        "scripts/gen_test_schema.py",
        "scripts/pg_stub.c",
    }
)

# Package-dependent stage prefixes / IDs invalidated when packages are rebuilt.
PACKAGE_STAGE_PREFIX = "package-"
CNPG_STAGE_MAP = {
    "cnpg-linux-amd64": "linux/amd64",
    "cnpg-linux-arm64": "linux/arm64",
}
CRITERION_SHARDS = frozenset({"criterion-diff-operators", "criterion-refresh-bench"})

# Reuse safe helpers from the frozen v0.110.0 implementation without modifying it.
require = v0110_evidence.require
read_json = v0110_evidence.read_json
digest = v0110_evidence.digest
file_digest = v0110_evidence.file_digest
approval_contract_sha256 = v0110_evidence.approval_contract_sha256
verify_zip = v0110_evidence.verify_zip
extract_zip = v0110_evidence.extract_zip
verify_source_metadata = v0110_evidence.verify_source_metadata
read_docker_image_inspection = v0110_evidence.read_docker_image_inspection


def _is_pos_int(value: Any) -> bool:
    return type(value) is int and value > 0


def _is_safe_relpath(value: Any) -> bool:
    if not isinstance(value, str) or not value or value.startswith("/") or "\\" in value:
        return False
    if any(ch in value for ch in ("*", "?", "[", "]")):
        return False
    pure = PurePosixPath(value)
    return ".." not in pure.parts and str(pure) != "."


def is_build_input_path(path: str) -> bool:
    """Return True if a repo-relative path can affect compiled runtime or package inputs."""
    normalized = PurePosixPath(path).as_posix()
    if normalized in BUILD_INPUT_FILES:
        return True
    return any(normalized.startswith(prefix) for prefix in BUILD_INPUT_PREFIXES)


def classify_failure_category(category: str) -> dict[str, Any]:
    """Classify a failure category against the explicit recovery allowlist (fail closed)."""
    if not isinstance(category, str) or category not in FAILURE_CATEGORIES:
        return dict(FAILURE_CATEGORIES["unknown_or_ambiguous_failure"], category=str(category))
    return dict(FAILURE_CATEGORIES[category], category=category)


def require_recoverable_category(category: str, action: str) -> dict[str, Any]:
    info = classify_failure_category(category)
    require(
        info["recoverable"] is True,
        f"failure category {category!r} is non-recoverable: {info['treatment']}",
    )
    require(
        info["action"] == action,
        f"failure category {category!r} requires action {info['action']!r}, got {action!r}",
    )
    return info


def paired_order_seed(run_id: str | None, shard_id: str) -> int:
    """Match PR #1797 SHA-256 execution-order seed derivation."""
    identity = f"pg-trickle-criterion-order-v1\0{run_id or 'local'}\0{shard_id}".encode("utf-8")
    return int.from_bytes(hashlib.sha256(identity).digest()[:8], "big")


def paired_order_for_seed(seed: int) -> tuple[str, ...]:
    """Match PR #1797 balanced 3-pair orientation selection."""
    require(
        type(seed) is int and 0 <= seed < 2**64,
        "Criterion execution-order seed must be an unsigned 64-bit integer",
    )
    orientations = ((0, 0, 1), (0, 1, 0), (1, 0, 0), (1, 1, 0), (1, 0, 1), (0, 1, 1))
    return tuple(
        side
        for candidate_first in orientations[seed % len(orientations)]
        for side in (("candidate", "baseline") if candidate_first else ("baseline", "candidate"))
    )


def _validate_criterion_policy(policy: dict[str, Any], *, allow_legacy_v0110: bool = False) -> None:
    require(isinstance(policy, dict), "criterion_policy must be an object")
    require(
        isinstance(policy.get("baseline_version"), str)
        and SEMVER_RE.fullmatch(policy["baseline_version"]) is not None,
        "criterion_policy.baseline_version is invalid",
    )
    require(
        isinstance(policy.get("baseline_commit"), str)
        and SHA40_RE.fullmatch(policy["baseline_commit"]) is not None,
        "criterion_policy.baseline_commit must be a full 40-hex commit SHA",
    )
    require(
        policy.get("maximum_relative_regression_pct") == CRITERION_THRESHOLD_PCT
        and type(policy.get("maximum_relative_regression_pct")) is int,
        "Criterion relative regression threshold must remain 10%",
    )
    require(
        policy.get("minimum_absolute_delta_ns") == CRITERION_MIN_DELTA_NS
        and type(policy.get("minimum_absolute_delta_ns")) is int,
        "Criterion minimum absolute delta threshold must remain 250 ns",
    )
    methodology = policy.get("methodology")
    allowed = {"median-of-three-paired"}
    if allow_legacy_v0110:
        allowed.add("legacy-v0.110-single")
    require(
        methodology in allowed,
        f"unsupported criterion_policy.methodology {methodology!r}; expected one of {sorted(allowed)}",
    )
    if methodology == "median-of-three-paired":
        if "paired_repetitions" in policy:
            require(
                policy["paired_repetitions"] == CRITERION_PAIRED_REPETITIONS,
                "criterion_policy.paired_repetitions must be 3",
            )
        if "execution_order_strategy" in policy:
            require(
                policy["execution_order_strategy"] == CRITERION_ORDER_STRATEGY,
                f"criterion_policy.execution_order_strategy must be {CRITERION_ORDER_STRATEGY!r}",
            )


def _validate_packages(packages: Any) -> list[dict[str, Any]]:
    require(isinstance(packages, list) and packages, "recovery contract packages must be a non-empty list")
    seen_platforms: set[str] = set()
    seen_ids: set[int] = set()
    for pkg in packages:
        require(isinstance(pkg, dict), "each package entry must be an object")
        platform = pkg.get("platform")
        artifact_id = pkg.get("artifact_id")
        require(
            platform in OFFICIAL_PLATFORMS and platform not in seen_platforms,
            f"invalid or duplicate package platform {platform!r}",
        )
        require(
            _is_pos_int(artifact_id) and artifact_id not in seen_ids,
            f"invalid or duplicate package artifact_id {artifact_id!r}",
        )
        require(
            isinstance(pkg.get("artifact_name"), str) and bool(pkg["artifact_name"]),
            f"package {platform!r} is missing artifact_name",
        )
        require(
            isinstance(pkg.get("artifact_sha256"), str)
            and SHA256_RE.fullmatch(pkg["artifact_sha256"]) is not None
            and isinstance(pkg.get("package_sha256"), str)
            and SHA256_RE.fullmatch(pkg["package_sha256"]) is not None,
            f"package {platform!r} has malformed artifact_sha256 or package_sha256",
        )
        seen_platforms.add(platform)
        seen_ids.add(artifact_id)
    require("linux-amd64" in seen_platforms, "recovery contract must pin the linux-amd64 release package")
    return packages


def _validate_evidence_artifacts(artifacts: Any, package_ids: set[int]) -> list[dict[str, Any]]:
    require(
        isinstance(artifacts, list) and artifacts,
        "recovery contract evidence_artifacts must be a non-empty list",
    )
    seen_ids: set[int] = set()
    for item in artifacts:
        require(isinstance(item, dict), "each evidence_artifacts entry must be an object")
        art_id = item.get("id")
        require(
            _is_pos_int(art_id) and art_id not in seen_ids and art_id not in package_ids,
            f"evidence artifact id is missing, malformed, or duplicated: {art_id!r}",
        )
        require(
            isinstance(item.get("role"), str) and bool(item["role"])
            and isinstance(item.get("name"), str) and bool(item["name"])
            and isinstance(item.get("sha256"), str)
            and SHA256_RE.fullmatch(item["sha256"]) is not None,
            f"evidence artifact {art_id!r} role, name, or sha256 is malformed",
        )
        for sha_field in ("release_evidence_sha256", "raw_sha256", "result_sha256", "measurement_sha256", "log_sha256", "pgxn_archive_sha256"):
            if sha_field in item:
                require(
                    isinstance(item[sha_field], str) and SHA256_RE.fullmatch(item[sha_field]) is not None,
                    f"evidence artifact {art_id!r} has malformed {sha_field}",
                )
        for int_field in ("raw_size_bytes", "compared_benchmarks", "pgxn_archive_bytes"):
            if int_field in item:
                require(
                    _is_pos_int(item[int_field]),
                    f"evidence artifact {art_id!r} has invalid {int_field}",
                )
        seen_ids.add(art_id)
    return artifacts


def load_recovery_contract(path: Path) -> dict[str, Any]:
    """Load and fail-closed validate a v2 version-independent recovery contract."""
    doc = read_json(path)
    require(doc.get("schema_version") == 2, f"unsupported recovery contract schema_version: {doc.get('schema_version')!r}")
    require(
        "parent_recovery_run_id" not in doc and "parent_recovery_contract" not in doc,
        "recursive recovery chaining is forbidden; recover directly from the original qualification run",
    )
    allowed_top = {
        "schema_version",
        "release_version",
        "runtime_candidate_commit",
        "intended_release_commit",
        "recovery_tooling_commit",
        "source_run",
        "qualification_contract",
        "authorization",
        "permitted_diff",
        "packages",
        "missing_platforms",
        "evidence_artifacts",
        "allowed_stages",
        "criterion_policy",
        "cnpg_platforms",
        "expected_cnpg_payload_files",
    }
    unknown_top = set(doc) - allowed_top
    require(not unknown_top, f"recovery contract contains unknown top-level keys: {sorted(unknown_top)}")

    version = doc.get("release_version")
    require(
        isinstance(version, str) and SEMVER_RE.fullmatch(version) is not None,
        f"invalid release_version: {version!r}",
    )
    for field in ("runtime_candidate_commit", "intended_release_commit", "recovery_tooling_commit"):
        require(
            isinstance(doc.get(field), str) and SHA40_RE.fullmatch(doc[field]) is not None,
            f"{field} must be a full 40-hex commit SHA",
        )

    source = doc.get("source_run")
    require(isinstance(source, dict), "source_run must be an object")
    require(
        source.get("repository") == REPOSITORY_NAME
        and _is_pos_int(source.get("repository_id"))
        and _is_pos_int(source.get("workflow_id"))
        and source.get("workflow_path") == ORDINARY_RELEASE_WORKFLOW
        and _is_pos_int(source.get("run_id"))
        and _is_pos_int(source.get("run_attempt"))
        and source.get("event") in ALLOWED_SOURCE_EVENTS
        and source.get("conclusion") in ALLOWED_SOURCE_CONCLUSIONS
        and source.get("candidate_commit") == doc["runtime_candidate_commit"],
        "source_run identity is invalid, recursive, or rewrites the original non-success conclusion",
    )

    qual = doc.get("qualification_contract")
    require(
        isinstance(qual, dict)
        and _is_safe_relpath(qual.get("path"))
        and isinstance(qual.get("sha256"), str)
        and SHA256_RE.fullmatch(qual["sha256"]) is not None,
        "qualification_contract path or sha256 is missing or invalid",
    )

    auth = doc.get("authorization")
    require(isinstance(auth, dict), "authorization must be an object")
    require(
        _is_pos_int(auth.get("issue"))
        and _is_pos_int(auth.get("approval_comment_id"))
        and isinstance(auth.get("approved_by"), str)
        and GITHUB_LOGIN_RE.fullmatch(auth["approved_by"]) is not None
        and auth.get("approved_permission") == "admin"
        and isinstance(auth.get("scope"), str) and len(auth["scope"].strip()) >= 10
        and auth.get("preserves_runtime_candidate") is True
        and auth.get("allows_publication") is False
        and type(auth.get("allows_new_test_execution")) is bool
        and type(auth.get("allows_criterion_reexecution")) is bool
        and type(auth.get("allows_package_rebuild")) is bool
        and _is_pos_int(auth.get("max_recovery_attempts"))
        and auth["max_recovery_attempts"] <= MAX_ALLOWED_RECOVERY_ATTEMPTS
        and _is_pos_int(auth.get("max_total_stage_runs"))
        and auth["max_total_stage_runs"] <= MAX_ALLOWED_STAGE_RUNS,
        "authorization is missing, malformed, non-admin, unbounded, or authorizes publication",
    )
    require(
        auth.get("contract_sha256") == approval_contract_sha256(doc),
        "authorization.contract_sha256 does not match the canonical recovery contract digest",
    )

    diff = doc.get("permitted_diff")
    require(isinstance(diff, dict), "permitted_diff must be an object")
    paths = diff.get("paths")
    tooling_paths = diff.get("tooling_paths")
    require(
        isinstance(paths, list) and len(paths) == len(set(paths)) and all(_is_safe_relpath(p) for p in paths)
        and isinstance(tooling_paths, list) and len(tooling_paths) == len(set(tooling_paths))
        and all(_is_safe_relpath(p) for p in tooling_paths)
        and isinstance(diff.get("justification"), str),
        "permitted_diff paths, tooling_paths, or justification are invalid",
    )
    if (paths or tooling_paths) and not diff["justification"].strip():
        raise ValueError("permitted_diff.justification is required when source or tooling differences are permitted")
    build_input_diffs = [p for p in paths if is_build_input_path(p)]
    if build_input_diffs and not auth["allows_package_rebuild"]:
        raise ValueError(
            f"permitted_diff includes build-input paths without allows_package_rebuild=true: {sorted(build_input_diffs)}"
        )
    if auth["allows_package_rebuild"] and not build_input_diffs:
        raise ValueError(
            "authorization.allows_package_rebuild=true requires explicit build-input paths in permitted_diff.paths"
        )
    if doc["runtime_candidate_commit"] != doc["intended_release_commit"] and not paths:
        raise ValueError(
            "intended_release_commit differs from runtime_candidate_commit without permitted_diff.paths"
        )

    packages = _validate_packages(doc.get("packages"))
    missing = doc.get("missing_platforms", [])
    require(
        isinstance(missing, list)
        and all(p in ("macos-arm64", "windows-amd64") for p in missing)
        and len(set(missing)) == len(missing)
        and not set(missing) & {p["platform"] for p in packages},
        "missing_platforms must identify unique, unpinned non-Linux platforms",
    )
    require(not missing or not auth["allows_package_rebuild"],
            "missing platform recovery cannot be combined with a build-input change")
    package_ids = {pkg["artifact_id"] for pkg in packages}
    _validate_evidence_artifacts(doc.get("evidence_artifacts"), package_ids)

    stages = doc.get("allowed_stages")
    require(isinstance(stages, list) and stages, "allowed_stages must be a non-empty list")
    seen_stage_ids: set[str] = set()
    has_rerun = False
    has_criterion_rerun = False
    for entry in stages:
        require(isinstance(entry, dict), "each allowed_stages entry must be an object")
        stage_id = entry.get("stage_id")
        action = entry.get("action")
        category = entry.get("failure_category")
        reason = entry.get("reason")
        require(isinstance(stage_id, str) and bool(stage_id.strip()), "allowed_stages.stage_id is missing")
        require(stage_id not in seen_stage_ids, f"duplicate stage_id in allowed_stages: {stage_id!r}")
        require(action in {"replay", "rerun"}, f"invalid recovery action {action!r} for stage {stage_id!r}")
        require_recoverable_category(category, action)
        require(
            isinstance(reason, str) and len(reason.strip()) >= 10,
            f"allowed_stages entry for {stage_id!r} must include a factual reason",
        )
        if action == "rerun":
            has_rerun = True
            if stage_id in CRITERION_SHARDS:
                has_criterion_rerun = True
        seen_stage_ids.add(stage_id)

    for platform in missing:
        stage = next((e for e in stages if e["stage_id"] == f"package-{platform}"), {})
        require(
            stage.get("action") == "rerun"
            and stage.get("failure_category") == "runner_cancellation_or_infra_interruption",
            f"missing {platform} requires explicit authorization for an interrupted native package build",
        )
    if has_rerun:
        rerun_non_cnpg = any(
            e["action"] == "rerun" and e["stage_id"] not in CNPG_STAGE_MAP for e in stages
        )
        if rerun_non_cnpg:
            require(
                auth["allows_new_test_execution"] is True,
                "rerunning test or qualification stages requires authorization.allows_new_test_execution=true",
            )
    if has_criterion_rerun:
        require(
            auth["allows_criterion_reexecution"] is True,
            "rerunning Criterion stages requires authorization.allows_criterion_reexecution=true",
        )
    if not has_criterion_rerun and auth["allows_criterion_reexecution"] is True:
        raise ValueError(
            "authorization.allows_criterion_reexecution=true is out of scope when no Criterion stage is authorized"
        )
    rerun_count = sum(1 for e in stages if e["action"] == "rerun")
    require(
        rerun_count <= auth["max_total_stage_runs"],
        f"authorized rerun count ({rerun_count}) exceeds execution budget max_total_stage_runs ({auth['max_total_stage_runs']})",
    )

    if "criterion_policy" in doc:
        _validate_criterion_policy(doc["criterion_policy"], allow_legacy_v0110=False)
    elif any(e["stage_id"] in CRITERION_SHARDS for e in stages):
        raise ValueError("criterion_policy is required when Criterion stages are in allowed_stages")

    cnpg_plats: list[str] = []
    if "cnpg_platforms" in doc:
        cnpg_plats = doc["cnpg_platforms"]
        require(
            isinstance(cnpg_plats, list)
            and len(cnpg_plats) == len(set(cnpg_plats))
            and all(p in CNPG_PLATFORMS for p in cnpg_plats),
            "cnpg_platforms must be a unique subset of linux/amd64 and linux/arm64",
        )
    if cnpg_plats:
        require(
            _is_pos_int(doc.get("expected_cnpg_payload_files")),
            "expected_cnpg_payload_files must be a positive integer when cnpg_platforms is set",
        )
        pkg_platforms = {p["platform"] for p in packages}
        for plat in cnpg_plats:
            needed = plat.replace("linux/", "linux-")
            require(
                needed in pkg_platforms,
                f"cnpg_platforms includes {plat!r} but packages does not pin {needed!r}",
            )
    elif "expected_cnpg_payload_files" in doc:
        require(
            _is_pos_int(doc["expected_cnpg_payload_files"]),
            "expected_cnpg_payload_files must be a positive integer",
        )
    for entry in stages:
        if entry["stage_id"] in CNPG_STAGE_MAP:
            plat = CNPG_STAGE_MAP[entry["stage_id"]]
            require(
                plat in cnpg_plats,
                f"allowed_stages includes {entry['stage_id']!r} but {plat!r} is missing from cnpg_platforms",
            )
    return doc


def load_any_recovery_contract(path: Path) -> dict[str, Any]:
    """Load either a v2 contract or a frozen historical v0.110.0 v1 contract (read-only adapter)."""
    raw = read_json(path)
    version = raw.get("schema_version")
    if version == 2:
        return load_recovery_contract(path)
    if version == 1 and raw.get("release_version") == "0.110.0":
        if "recovery_tooling_commit" in raw:
            validated = v0110_cnpg.recovery_manifest(path)
            return adapt_v0110_contract(validated, kind="cnpg")
        validated = v0110_evidence.recovery_manifest(path)
        return adapt_v0110_contract(validated, kind="evidence")
    raise ValueError(f"unsupported recovery contract schema_version={version!r} release_version={raw.get('release_version')!r}")


def adapt_v0110_contract(manifest: dict[str, Any], *, kind: str) -> dict[str, Any]:
    """Adapt a validated frozen v0.110.0 contract into the normalized v2 view without modifying it."""
    source = manifest["source_run"]
    auth = manifest["authorization"]
    packages = []
    evidence_artifacts = []
    for item in manifest["artifacts"]:
        if item.get("role") == "release-package":
            packages.append(
                {
                    "platform": item["platform"],
                    "artifact_id": item["id"],
                    "artifact_name": item["name"],
                    "artifact_sha256": item["sha256"],
                    "package_sha256": item["package_sha256"],
                }
            )
        else:
            evidence_artifacts.append(dict(item))
    if kind == "cnpg":
        allowed_stages = [
            {
                "stage_id": f"cnpg-{p.replace('/', '-')}",
                "action": "rerun",
                "failure_category": "cnpg_build_or_payload_verification_interruption",
                "reason": "Historical v0.110.0 targeted CNPG recovery (PR #1780, run 50907643810).",
            }
            for p in manifest["cnpg_platforms"]
        ]
        tooling_commit = manifest["recovery_tooling_commit"]
        intended_commit = manifest["intended_release_commit"]
        permitted_paths = [".github/workflows/release.yml", "scripts/test_release_qualification_parallel.py", "scripts/v0_110_0_release_gate.py"]
    else:
        allowed_stages = [
            {
                "stage_id": "window-partition-matching",
                "action": "replay",
                "failure_category": "execution_count_extraction_defect",
                "reason": "Historical v0.110.0 execution-count replay (run 50818231721).",
            },
            *[
                {
                    "stage_id": f"cnpg-{p.replace('/', '-')}",
                    "action": "rerun",
                    "failure_category": "cnpg_build_or_payload_verification_interruption",
                    "reason": "Historical v0.110.0 non-publishing CNPG build recovery (run 50818231721).",
                }
                for p in manifest["cnpg_platforms"]
            ],
        ]
        tooling_commit = source["candidate_commit"]
        intended_commit = source["candidate_commit"]
        permitted_paths = []
    crit = manifest["criterion_policy"]
    return {
        "schema_version": 2,
        "adapted_from_schema_version": 1,
        "historical_kind": f"v0.110.0-{kind}",
        "release_version": manifest["release_version"],
        "runtime_candidate_commit": source["candidate_commit"],
        "intended_release_commit": intended_commit,
        "recovery_tooling_commit": tooling_commit,
        "source_run": dict(source),
        "qualification_contract": {
            "path": "tests/release/v0.110.0-qualification.json",
            "sha256": file_digest(ROOT / "tests/release/v0.110.0-qualification.json"),
        },
        "authorization": {
            "issue": auth["issue"],
            "approval_comment_id": auth["approval_comment_id"],
            "approved_by": auth["approved_by"],
            "approved_permission": auth["approved_permission"],
            "scope": auth["scope"],
            "preserves_runtime_candidate": auth["preserves_runtime_candidate"],
            "allows_publication": False,
            "allows_new_test_execution": bool(auth.get("allows_new_test_execution", False)),
            "allows_criterion_reexecution": bool(auth.get("allows_criterion_reexecution", False)),
            "allows_package_rebuild": False,
            "max_recovery_attempts": 1,
            "max_total_stage_runs": len(allowed_stages),
            "contract_sha256": auth["contract_sha256"],
        },
        "permitted_diff": {
            "paths": permitted_paths,
            "tooling_paths": [],
            "justification": "Frozen historical v0.110.0 recovery contract.",
        },
        "packages": packages,
        "evidence_artifacts": evidence_artifacts,
        "allowed_stages": allowed_stages,
        "criterion_policy": {
            "baseline_version": crit["baseline_version"],
            "baseline_commit": crit["baseline_commit"],
            "maximum_relative_regression_pct": crit["maximum_relative_regression_pct"],
            "minimum_absolute_delta_ns": crit["minimum_absolute_delta_ns"],
            "methodology": "legacy-v0.110-single",
        },
        "cnpg_platforms": list(manifest["cnpg_platforms"]),
        "expected_cnpg_payload_files": manifest.get("expected_cnpg_payload_files", 158),
    }


def _to_v0110_source_manifest(contract: dict[str, Any]) -> dict[str, Any]:
    """Build the artifact manifest shape accepted by verify_source_metadata."""
    artifacts = [dict(item) for item in contract["evidence_artifacts"]]
    for pkg in contract["packages"]:
        artifacts.append(
            {
                "role": "release-package",
                "platform": pkg["platform"],
                "id": pkg["artifact_id"],
                "name": pkg["artifact_name"],
                "sha256": pkg["artifact_sha256"],
                "package_sha256": pkg["package_sha256"],
            }
        )
    return {"source_run": contract["source_run"], "artifacts": artifacts}


def verify_contract_source_metadata(
    contract: dict[str, Any],
    source_run: dict[str, Any],
    artifact_index: dict[str, Any],
) -> dict[int, dict[str, Any]]:
    verified = verify_source_metadata(_to_v0110_source_manifest(contract), source_run, artifact_index)
    for platform in contract.get("missing_platforms", []):
        require(not any(a.get("name") == f"release-{platform}" for a in verified.values()),
                f"original run already has a {platform} artifact; missing-platform recovery refused")
    return verified



def verify_missing_native_jobs(contract: dict[str, Any], job_index: dict[str, Any]) -> None:
    """Only an actually cancelled, never-started native job is eligible here."""
    jobs = job_index.get("jobs")
    require(isinstance(jobs, list) and job_index.get("total_count") == len(jobs),
            "source attempt jobs metadata is missing or incomplete")
    source = contract["source_run"]
    for platform in contract.get("missing_platforms", []):
        matches = [j for j in jobs if j.get("name") == f"Build ({platform})"]
        require(len(matches) == 1, f"source attempt has no unique build job for {platform}")
        job = matches[0]
        require(
            job.get("run_id") == source["run_id"]
            and job.get("run_attempt") == source["run_attempt"]
            and job.get("head_sha") == source["candidate_commit"]
            and job.get("conclusion") == "cancelled"
            and job.get("steps") == [],
            f"{platform} original build is not a cancelled, never-started job",
        )

def verify_maintainer_approval(
    contract: dict[str, Any],
    comment: dict[str, Any],
    permission: dict[str, Any],
    *,
    contract_path: str | None = None,
) -> dict[str, Any]:
    """Verify explicit admin maintainer approval bound to this exact v2 recovery contract."""
    auth = contract["authorization"]
    comment_user = comment.get("user")
    perm_user = permission.get("user")
    require(
        isinstance(comment_user, dict) and isinstance(perm_user, dict),
        "maintainer approval comment or permission metadata is missing",
    )
    body = comment.get("body", "")
    contract_sha = auth["contract_sha256"]
    expected_issue_url = f"https://api.github.com/repos/{contract['source_run']['repository']}/issues/{auth['issue']}"
    require(
        comment.get("id") == auth["approval_comment_id"]
        and comment.get("issue_url") == expected_issue_url
        and comment_user.get("login") == auth["approved_by"]
        and perm_user.get("login") == auth["approved_by"]
        and permission.get("permission") == "admin",
        "maintainer approval comment identity or admin permission check failed",
    )
    require(isinstance(body, str) and "explicitly approved" in body, "approval comment lacks explicit approval phrase")
    require(
        re.search(r"\bnot\s+explicitly\s+approved\b|\bdo\s+not\s+approve\b", body, flags=re.IGNORECASE) is None,
        "approval comment negates authorization",
    )
    require(
        re.search(rf"(?<![0-9A-Za-z.]){re.escape(contract['release_version'])}(?![0-9A-Za-z.])", body) is not None
        and re.search(rf"\b{contract['source_run']['run_id']}\b", body) is not None
        and re.search(rf"\battempt\s+`?{contract['source_run']['run_attempt']}`?\b", body) is not None
        and re.search(rf"\b{contract['runtime_candidate_commit']}\b", body) is not None
        and re.search(rf"\b{contract['intended_release_commit']}\b", body) is not None
        and re.search(rf"\b{contract['recovery_tooling_commit']}\b", body) is not None
        and f"Recovery contract SHA-256: `{contract_sha}`" in body
        and ("does not authorize any release tag" in body or "does not authorize publication" in body),
        "maintainer approval comment does not bind the exact version, run, attempt, commits, contract hash, and non-publication scope",
    )
    for stage in contract["allowed_stages"]:
        require(
            re.search(rf"(?<![0-9A-Za-z_-]){re.escape(stage['stage_id'])}(?![0-9A-Za-z_-])", body) is not None,
            f"maintainer approval comment does not authorize stage {stage['stage_id']!r}",
        )
    return {
        "contract_path": contract_path,
        "contract_sha256": contract_sha,
        "issue": auth["issue"],
        "comment_id": comment["id"],
        "approved_by": comment_user["login"],
        "approved_permission": permission["permission"],
        "created_at": comment.get("created_at"),
        "body_sha256": digest(body.encode("utf-8")),
    }


def verify_recovery_run(
    contract: dict[str, Any],
    run: dict[str, Any],
    commit: str,
    *,
    workflow_path: str = RECOVERY_WORKFLOW,
    require_in_progress: bool = True,
) -> dict[str, Any]:
    """Verify the recovery workflow execution metadata is distinct, bounded, and on main."""
    require(SHA40_RE.fullmatch(commit) is not None, "recovery commit must be a full 40-hex SHA")
    source = contract["source_run"]
    repository = run.get("repository")
    head_repository = run.get("head_repository")
    require(
        isinstance(repository, dict)
        and isinstance(head_repository, dict)
        and run.get("id") != source["run_id"]
        and _is_pos_int(run.get("id"))
        and run.get("path") == workflow_path
        and run.get("event") == "workflow_dispatch"
        and run.get("head_sha") == commit
        and run.get("head_branch") == "main"
        and repository.get("full_name") == source["repository"]
        and head_repository.get("full_name") == source["repository"]
        and repository.get("id") == source["repository_id"],
        "recovery execution metadata is invalid or not running from main in the release repository",
    )
    if require_in_progress:
        require(
            run.get("status") == "in_progress" and run.get("conclusion") is None,
            "recovery run must be in_progress with no premature conclusion",
        )
    else:
        status = run.get("status")
        conclusion = run.get("conclusion")
        require(
            (status == "in_progress" and conclusion is None)
            or (status == "completed" and conclusion == "success"),
            f"recovery run has unacceptable status={status!r} conclusion={conclusion!r}",
        )
    attempt = run.get("run_attempt")
    require(_is_pos_int(attempt), "recovery workflow run_attempt must be a positive integer")
    require(
        attempt <= contract["authorization"]["max_recovery_attempts"],
        f"recovery attempt {attempt} exceeds authorization.max_recovery_attempts ({contract['authorization']['max_recovery_attempts']})",
    )
    return {
        "repository": source["repository"],
        "workflow_path": workflow_path,
        "run_id": run["id"],
        "run_attempt": attempt,
        "event": run["event"],
        "head_sha": commit,
        "conclusion": run.get("conclusion"),
    }


def _git_diff_names(rev_a: str, rev_b: str, *, repo_root: Path = ROOT) -> list[str]:
    if rev_a == rev_b:
        return []
    result = subprocess.run(
        ["git", "diff", "--name-only", rev_a, rev_b],
        cwd=repo_root,
        text=True,
        capture_output=True,
        check=True,
    )
    return sorted(line.strip() for line in result.stdout.splitlines() if line.strip())


def _is_ancestor(ancestor: str, descendant: str, *, repo_root: Path = ROOT) -> bool:
    if ancestor == descendant:
        return True
    return (
        subprocess.run(
            ["git", "merge-base", "--is-ancestor", ancestor, descendant],
            cwd=repo_root,
            check=False,
        ).returncode
        == 0
    )


def verify_source_equivalence(
    contract: dict[str, Any],
    recovery_head_sha: str,
    *,
    repo_root: Path = ROOT,
    candidate_to_intended_paths: list[str] | None = None,
    intended_to_tooling_paths: list[str] | None = None,
    tooling_to_head_paths: list[str] | None = None,
    check_ancestry: bool = True,
) -> dict[str, Any]:
    """Verify source and build-input equivalence under the authorized recovery contract."""
    candidate = contract["runtime_candidate_commit"]
    intended = contract["intended_release_commit"]
    tooling = contract["recovery_tooling_commit"]
    permitted = set(contract["permitted_diff"]["paths"])
    permitted_tooling = set(contract["permitted_diff"]["tooling_paths"])
    qual_path = contract["qualification_contract"]["path"]

    using_git = (
        candidate_to_intended_paths is None
        and intended_to_tooling_paths is None
        and tooling_to_head_paths is None
    )
    if using_git and check_ancestry:
        require(
            _is_ancestor(candidate, intended, repo_root=repo_root),
            "intended_release_commit does not descend from runtime_candidate_commit",
        )
        require(
            _is_ancestor(tooling, recovery_head_sha, repo_root=repo_root),
            "recovery_head_sha does not descend from recovery_tooling_commit",
        )

    if candidate_to_intended_paths is None:
        candidate_to_intended_paths = _git_diff_names(candidate, intended, repo_root=repo_root)
    if intended_to_tooling_paths is None:
        intended_to_tooling_paths = _git_diff_names(intended, tooling, repo_root=repo_root)
    if tooling_to_head_paths is None:
        tooling_to_head_paths = _git_diff_names(tooling, recovery_head_sha, repo_root=repo_root)

    require(
        qual_path not in candidate_to_intended_paths,
        f"qualification contract {qual_path!r} changed between runtime candidate and intended release commit",
    )
    unexpected_source = sorted(set(candidate_to_intended_paths) - permitted)
    require(
        not unexpected_source,
        f"unapproved source changes between runtime candidate and intended release: {unexpected_source}",
    )

    all_tooling_diff = sorted(set(intended_to_tooling_paths) | set(tooling_to_head_paths))
    require(
        qual_path not in all_tooling_diff,
        f"qualification contract {qual_path!r} changed in recovery tooling revision",
    )
    unexpected_tooling = sorted(set(all_tooling_diff) - permitted_tooling)
    require(
        not unexpected_tooling,
        f"unapproved tooling changes in recovery revision: {unexpected_tooling}",
    )

    build_inputs_changed = sorted(p for p in candidate_to_intended_paths if is_build_input_path(p))
    tooling_build_inputs = sorted(p for p in all_tooling_diff if is_build_input_path(p))
    require(
        not tooling_build_inputs,
        f"recovery tooling revision modifies runtime or build-input paths: {tooling_build_inputs}",
    )
    if build_inputs_changed:
        require(
            contract["authorization"]["allows_package_rebuild"] is True,
            f"build-input changes require allows_package_rebuild=true: {build_inputs_changed}",
        )

    invalidated: list[str] = []
    if build_inputs_changed:
        invalidated = sorted(
            [
                *(f"{PACKAGE_STAGE_PREFIX}{pkg['platform']}" for pkg in contract["packages"]),
                *CNPG_STAGE_MAP.keys(),
                *CRITERION_SHARDS,
                "criterion-regression",
                "s1-release",
            ]
        )
    return {
        "candidate_to_intended_paths": sorted(candidate_to_intended_paths),
        "tooling_paths": all_tooling_diff,
        "build_input_paths_changed": build_inputs_changed,
        "runtime_and_build_inputs_unchanged": not build_inputs_changed,
        "package_rebuild_required": bool(build_inputs_changed),
        "invalidated_package_dependents": invalidated,
    }


def plan_recovery(
    contract: dict[str, Any],
    qualification_contract: dict[str, Any],
    stage_statuses: dict[str, dict[str, Any]],
    *,
    package_rebuild_required: bool = False,
    assume_unaffected_passed: bool = False,
) -> dict[str, Any]:
    """Compute a deterministic non-executing recovery plan.

    Every stage receives exactly one disposition: reused, replayed, rerun, or blocked.
    Unaffected passing stages (including successful Criterion shards) are always reused.
    By default, stages missing from stage_statuses fail closed as 'unknown' unless
    assume_unaffected_passed=True is explicitly requested for preview-only planning.
    """
    plan = plan_mod.build_plan(qualification_contract)
    job_ids = {job["id"] for job in plan["jobs"]}
    suite_ids = {suite["id"] for suite in qualification_contract.get("required_suites", [])}
    cnpg_stages = {
        f"cnpg-{p.replace('/', '-')}" for p in contract.get("cnpg_platforms", list(CNPG_PLATFORMS))
    }
    package_stages = {f"{PACKAGE_STAGE_PREFIX}{pkg['platform']}" for pkg in contract["packages"]}
    missing_package_stages = {f"package-{p}" for p in contract.get("missing_platforms", [])}
    required_package_stages = {
        f"package-{a['platform']}" for a in qualification_contract.get("artifacts", [])
        if a.get("required", True)
    }
    package_stages |= missing_package_stages | required_package_stages
    known_stages = job_ids | suite_ids | cnpg_stages | package_stages | {"s1-release"}

    allowed_by_id: dict[str, dict[str, Any]] = {}
    for entry in contract["allowed_stages"]:
        sid = entry["stage_id"]
        require(
            sid in known_stages,
            f"allowed_stages references unknown stage {sid!r} for release {contract['release_version']}",
        )
        allowed_by_id[sid] = entry

    all_stages = sorted(job_ids | cnpg_stages | package_stages | {"s1-release"} | set(allowed_by_id) | set(stage_statuses))
    rerun_budget_used = 0
    max_runs = contract["authorization"]["max_total_stage_runs"]
    default_status = {"status": "passed"} if assume_unaffected_passed else {"status": "unknown"}

    dispositions: list[dict[str, Any]] = []
    blocked_reasons: list[str] = []

    for sid in all_stages:
        observed = stage_statuses.get(sid, default_status)
        obs_status = observed.get("status", "unknown")
        obs_category = observed.get("failure_category")
        allowed = allowed_by_id.get(sid)
        is_pkg_dependent = (
            sid in package_stages
            or sid in cnpg_stages
            or sid in job_ids
            or sid in suite_ids
            or sid == "s1-release"
        )

        if sid in missing_package_stages and (
            obs_status not in {"cancelled", "failed", "skipped", "missing", "unavailable"}
            or obs_category != "runner_cancellation_or_infra_interruption"
        ):
            dispositions.append({"stage_id": sid, "disposition": "blocked", "status": "blocked",
                                 "reason": "missing native package requires recorded infrastructure interruption"})
            blocked_reasons.append(f"{sid}: missing native package lacks an observed infrastructure interruption")
            continue
        if sid in required_package_stages and sid not in missing_package_stages and sid not in {
            f"package-{p['platform']}" for p in contract["packages"]
        }:
            dispositions.append({"stage_id": sid, "disposition": "blocked", "status": "blocked",
                                 "reason": "mandatory package has neither an original pin nor authorized recovery"})
            blocked_reasons.append(f"{sid}: mandatory package missing")
            continue

        # Case 1: explicit authorization in recovery contract
        if allowed is not None:
            action = allowed["action"]
            cat = allowed["failure_category"]
            if obs_category is not None:
                obs_info = classify_failure_category(obs_category)
                if not obs_info["recoverable"]:
                    dispositions.append(
                        {
                            "stage_id": sid,
                            "disposition": "blocked",
                            "status": "blocked",
                            "failure_category": obs_category,
                            "reason": f"observed non-recoverable failure ({obs_info['treatment']}) overrides authorization",
                        }
                    )
                    blocked_reasons.append(f"{sid}: observed non-recoverable failure {obs_category!r}")
                    continue
            if action == "replay":
                if package_rebuild_required and is_pkg_dependent:
                    dispositions.append(
                        {
                            "stage_id": sid,
                            "disposition": "blocked",
                            "status": "blocked",
                            "failure_category": "missing_or_expired_evidence",
                            "reason": f"cannot replay package-dependent stage {sid!r} after package rebuild",
                        }
                    )
                    blocked_reasons.append(f"{sid}: replay invalidated by package rebuild")
                    continue
                if obs_status in {"passed", "defect_in_aggregation"}:
                    dispositions.append(
                        {
                            "stage_id": sid,
                            "disposition": "replayed",
                            "status": "planned",
                            "failure_category": cat,
                            "reason": allowed["reason"],
                        }
                    )
                else:
                    dispositions.append(
                        {
                            "stage_id": sid,
                            "disposition": "blocked",
                            "status": "blocked",
                            "failure_category": obs_category or "unknown_or_ambiguous_failure",
                            "reason": f"cannot replay stage {sid!r} with observed status {obs_status!r}; underlying execution did not pass",
                        }
                    )
                    blocked_reasons.append(f"{sid}: replay requested for non-passing execution ({obs_status})")
                continue

            # action == "rerun"
            if rerun_budget_used >= max_runs:
                dispositions.append(
                    {
                        "stage_id": sid,
                        "disposition": "blocked",
                        "status": "blocked",
                        "failure_category": cat,
                        "reason": f"rerun exceeds max_total_stage_runs ({max_runs})",
                    }
                )
                blocked_reasons.append(f"{sid}: execution budget exceeded")
                continue
            rerun_budget_used += 1
            dispositions.append(
                {
                    "stage_id": sid,
                    "disposition": "rerun",
                    "status": "planned",
                    "failure_category": cat,
                    "reason": allowed["reason"],
                }
            )
            continue

        # Case 2: invalidated by an authorized package rebuild without explicit stage authorization
        if package_rebuild_required and is_pkg_dependent:
            dispositions.append(
                {
                    "stage_id": sid,
                    "disposition": "blocked",
                    "status": "blocked",
                    "failure_category": "missing_or_expired_evidence",
                    "reason": "invalidated by package rebuild; stage must be explicitly authorized for rerun",
                }
            )
            blocked_reasons.append(f"{sid}: invalidated by package rebuild without explicit authorization")
            continue

        # Case 3: unaffected passing stage (reuse — never rerun successful Criterion or runtime suites!)
        if obs_status == "passed":
            dispositions.append(
                {
                    "stage_id": sid,
                    "disposition": "reused",
                    "status": "passed",
                    "failure_category": None,
                    "reason": "original execution passed and evidence is unaffected by authorized recovery",
                }
            )
            continue

        # Case 4: failed, missing, or unknown stage NOT covered by authorization -> blocked
        dispositions.append(
            {
                "stage_id": sid,
                "disposition": "blocked",
                "status": "blocked",
                "failure_category": obs_category or "unknown_or_ambiguous_failure",
                "reason": f"stage status is {obs_status!r} and stage is not authorized in allowed_stages",
            }
        )
        blocked_reasons.append(f"{sid}: unauthorized or non-recoverable ({obs_status})")

    summary = {
        "reused": sorted(d["stage_id"] for d in dispositions if d["disposition"] == "reused"),
        "replayed": sorted(d["stage_id"] for d in dispositions if d["disposition"] == "replayed"),
        "rerun": sorted(d["stage_id"] for d in dispositions if d["disposition"] == "rerun"),
        "blocked": sorted(d["stage_id"] for d in dispositions if d["disposition"] == "blocked"),
    }
    cnpg_reruns = sorted(
        CNPG_STAGE_MAP[sid] for sid in summary["rerun"] if sid in CNPG_STAGE_MAP
    )
    shard_reruns = sorted(
        [
            {"lane": job["lane"], "job_id": job["id"]}
            for job in plan["jobs"]
            if job["id"] in summary["rerun"]
        ],
        key=lambda item: (item["lane"], item["job_id"]),
    )
    return {
        "schema_version": 2,
        "mode": "plan",
        "release_version": contract["release_version"],
        "runtime_candidate_commit": contract["runtime_candidate_commit"],
        "intended_release_commit": contract["intended_release_commit"],
        "source_run_id": contract["source_run"]["run_id"],
        "source_run_attempt": contract["source_run"]["run_attempt"],
        "recovery_contract_sha256": contract["authorization"]["contract_sha256"],
        "package_rebuild_required": package_rebuild_required,
        "rerun_budget_used": rerun_budget_used,
        "rerun_budget_limit": max_runs,
        "can_proceed": not blocked_reasons,
        "blocked_reasons": blocked_reasons,
        "summary": summary,
        "cnpg_rerun_platforms": cnpg_reruns,
        "native_package_reruns": sorted(p for p in contract.get("missing_platforms", [])
                                        if f"package-{p}" in summary["rerun"]),
        "shard_reruns": shard_reruns,
        "has_replay": bool(summary["replayed"]),
        "dispositions": dispositions,
    }


def _criterion_archive_json(archive: tarfile.TarFile, members: dict[str, tarfile.TarInfo], name: str) -> Any:
    member = members.get(name)
    require(
        member is not None and member.isfile() and member.size <= 8 * 1024 * 1024,
        f"Criterion raw archive is missing or has an invalid JSON member: {name}",
    )
    stream = archive.extractfile(member)
    require(stream is not None, f"Criterion raw archive member is unreadable: {name}")
    try:
        return json.loads(stream.read())
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"Criterion raw archive has malformed JSON: {name}") from error


def _recompute_paired_criterion(
    samples: list[dict[str, Any]],
    *,
    execution_order: tuple[str, ...],
) -> dict[str, Any]:
    """Recompute median-of-three paired comparisons per PR #1797 / #1785 comment 7988235223."""
    require(
        len(execution_order) == 6
        and all(execution_order[i] != execution_order[i + 1] for i in (0, 2, 4)),
        "Criterion execution order must contain three adjacent baseline/candidate pairs",
    )
    require(len(samples) == 6, f"expected 6 ordered Criterion measurements, got {len(samples)}")
    for idx, (sample, side) in enumerate(zip(samples, execution_order, strict=True), start=1):
        require(
            isinstance(sample, dict) and sample.get("side") == side and sample.get("order") == idx,
            f"Criterion sample {idx} does not match expected side={side!r} order={idx}",
        )
        estimates = sample.get("estimates")
        require(isinstance(estimates, dict) and bool(estimates), f"Criterion sample {idx} has no estimates")
        for label, value in estimates.items():
            require(
                isinstance(label, str)
                and bool(label)
                and not isinstance(value, bool)
                and isinstance(value, (int, float))
                and math.isfinite(float(value))
                and float(value) > 0,
                f"Criterion sample {idx} has invalid estimate for {label!r}",
            )
    baseline_samples = [s["estimates"] for s in samples if s["side"] == "baseline"]
    candidate_samples = [s["estimates"] for s in samples if s["side"] == "candidate"]
    base_labels = set(baseline_samples[0])
    cand_labels = set(candidate_samples[0])
    require(all(set(s) == base_labels for s in baseline_samples[1:]), "baseline benchmark inventory drifted across pairs")
    require(all(set(s) == cand_labels for s in candidate_samples[1:]), "candidate benchmark inventory drifted across pairs")
    require(base_labels <= cand_labels, f"candidate omitted baseline benchmarks: {sorted(base_labels - cand_labels)}")

    benchmarks = []
    warnings = []
    for label in sorted(base_labels):
        pairs = []
        for pair_num, pair_start in enumerate((0, 2, 4), start=1):
            pair_sides = execution_order[pair_start : pair_start + 2]
            cand_pos = pair_start + pair_sides.index("candidate")
            base_pos = pair_start + pair_sides.index("baseline")
            cand_ns = float(samples[cand_pos]["estimates"][label])
            base_ns = float(samples[base_pos]["estimates"][label])
            delta_ns = cand_ns - base_ns
            regression_pct = (delta_ns / base_ns) * 100.0
            require(math.isfinite(delta_ns) and math.isfinite(regression_pct), f"overflow in Criterion comparison for {label!r}")
            material = delta_ns >= CRITERION_MIN_DELTA_NS and regression_pct > CRITERION_THRESHOLD_PCT
            pairs.append(
                {
                    "pair": pair_num,
                    "baseline_order": base_pos + 1,
                    "candidate_order": cand_pos + 1,
                    "baseline_ns": base_ns,
                    "candidate_ns": cand_ns,
                    "delta_ns": delta_ns,
                    "regression_pct": regression_pct,
                    "material_regression": material,
                }
            )
        median_delta = statistics.median(p["delta_ns"] for p in pairs)
        median_pct = statistics.median(p["regression_pct"] for p in pairs)
        material_pairs = sum(1 for p in pairs if p["material_regression"])
        status = "regression" if (median_delta >= CRITERION_MIN_DELTA_NS and median_pct > CRITERION_THRESHOLD_PCT) else "pass"
        if material_pairs and status == "pass":
            warnings.append(
                {
                    "code": "material_pair_outliers_below_median_gate",
                    "benchmark": label,
                    "pairs": [p["pair"] for p in pairs if p["material_regression"]],
                }
            )
        benchmarks.append(
            {
                "label": label,
                "status": status,
                "baseline_ns": statistics.median(p["baseline_ns"] for p in pairs),
                "candidate_ns": statistics.median(p["candidate_ns"] for p in pairs),
                "delta_ns": median_delta,
                "regression_pct": median_pct,
                "median_delta_ns": median_delta,
                "median_regression_pct": median_pct,
                "material_regression_pairs": material_pairs,
                "pairs": pairs,
            }
        )
    overall = "regression" if any(b["status"] == "regression" for b in benchmarks) else "pass"
    return {
        "status": overall,
        "compared_benchmarks": len(benchmarks),
        "benchmarks": benchmarks,
        "diagnostic_warnings": warnings,
        "candidate_only_benchmarks": sorted(cand_labels - base_labels),
    }


def verify_criterion_paired_report(
    measurement: dict[str, Any],
    *,
    expected_candidate_commit: str,
    expected_baseline_version: str,
    expected_baseline_commit: str,
    expected_shard_id: str,
    expected_source_run_id: str | None = None,
    raw_archive_path: Path | None = None,
    expected_raw_sha256: str | None = None,
    expected_raw_size_bytes: int | None = None,
    require_raw_archive: bool = True,
) -> dict[str, Any]:
    """Validate and preserve an approved PR #1797 median-of-three Criterion shard report.

    Preserves all original provenance, runner/CPU/topology metadata, individual pairs,
    diagnostic warnings, and raw archive identity verbatim. Rejects regressions,
    incomplete pairs, altered provenance, or missing warnings.
    """
    require(isinstance(measurement, dict), "Criterion measurement must be an object")
    require(
        measurement.get("status") == "pass",
        f"Criterion shard {expected_shard_id!r} status is {measurement.get('status')!r}; only 'pass' is accepted",
    )
    require(measurement.get("schema_version") == 2, "expected Criterion v2 paired measurement schema")
    require(measurement.get("shard_id") == expected_shard_id, "Criterion shard_id mismatch")
    require(measurement.get("candidate_commit") == expected_candidate_commit, "Criterion candidate_commit mismatch")
    require(measurement.get("baseline_version") == expected_baseline_version, "Criterion baseline_version mismatch")
    require(
        measurement.get("paired_repetitions") == CRITERION_PAIRED_REPETITIONS
        and measurement.get("threshold_fraction") == CRITERION_THRESHOLD_FRACTION
        and float(measurement.get("minimum_absolute_delta_ns", -1)) == CRITERION_MIN_DELTA_NS,
        "Criterion thresholds or paired repetition count drifted from approved policy (3 pairs, >10%, >=250 ns)",
    )
    settings = measurement.get("criterion_settings")
    require(
        isinstance(settings, dict)
        and settings.get("execution_context") == CRITERION_EXECUTION_CONTEXT,
        f"Criterion execution_context must be {CRITERION_EXECUTION_CONTEXT!r}",
    )
    provenance = measurement.get("provenance")
    require(isinstance(provenance, dict) and provenance.get("schema_version") == 1, "Criterion provenance is missing")
    baseline = provenance.get("baseline")
    candidate = provenance.get("candidate")
    environment = provenance.get("environment")
    require(
        isinstance(baseline, dict)
        and baseline.get("release_version") == expected_baseline_version
        and baseline.get("commit") == expected_baseline_commit
        and baseline.get("ref") == f"v{expected_baseline_version}"
        and isinstance(candidate, dict)
        and candidate.get("commit") == expected_candidate_commit
        and isinstance(environment, dict)
        and all(isinstance(environment.get(k), dict) for k in ("runner", "host", "toolchain", "build", "workflow")),
        "Criterion provenance identities are incomplete or mismatched",
    )
    topology = environment["host"].get("topology")
    require(isinstance(topology, dict), "Criterion host topology is missing")
    cpu_id = topology.get("measurement_cpu_id")
    avail_cpus = topology.get("available_cpu_ids")
    require(
        type(cpu_id) is int
        and cpu_id >= 0
        and isinstance(avail_cpus, list)
        and any(type(c) is int and c == cpu_id for c in avail_cpus),
        "Criterion measurement_cpu_id affinity is missing or invalid",
    )
    for side_name, side_obj in (("baseline", baseline), ("candidate", candidate)):
        builds = side_obj.get("builds")
        require(isinstance(builds, dict) and isinstance(builds.get("binaries"), dict), f"Criterion {side_name} builds missing")
        preload = builds.get("preload_library")
        require(
            isinstance(preload, dict)
            and isinstance(preload.get("path"), str) and bool(preload["path"])
            and _is_pos_int(preload.get("size_bytes"))
            and isinstance(preload.get("sha256"), str)
            and SHA256_RE.fullmatch(preload["sha256"]) is not None,
            f"Criterion {side_name} preload_library identity is missing or malformed",
        )
    require(
        baseline["builds"]["preload_library"]["size_bytes"] == candidate["builds"]["preload_library"]["size_bytes"]
        and baseline["builds"]["preload_library"]["sha256"] == candidate["builds"]["preload_library"]["sha256"],
        "Criterion baseline and candidate preload libraries differ",
    )
    require(
        measurement.get("execution_order_strategy") == CRITERION_ORDER_STRATEGY,
        "Criterion execution_order_strategy mismatch",
    )
    run_id = environment["workflow"].get("run_id")
    if expected_source_run_id is not None:
        require(
            str(run_id) == str(expected_source_run_id),
            f"Criterion workflow run_id {run_id!r} differs from expected source run {expected_source_run_id!r}",
        )
    expected_seed = paired_order_seed(str(run_id) if run_id is not None else None, expected_shard_id)
    expected_order = list(paired_order_for_seed(expected_seed))
    require(
        measurement.get("execution_order_seed") == expected_seed
        and measurement.get("execution_order") == expected_order,
        "Criterion execution_order_seed or execution_order does not match workflow/shard derivation",
    )

    samples = measurement.get("samples")
    require(isinstance(samples, list) and len(samples) == 6, "Criterion must retain all 6 ordered samples")
    for sample, side in zip(samples, expected_order, strict=True):
        require(
            isinstance(sample, dict)
            and sample.get("measurement_cpu_id") == cpu_id
            and sample.get("source_commit") == (expected_candidate_commit if side == "candidate" else expected_baseline_commit),
            "Criterion sample CPU affinity or source commit mismatch",
        )

    recomputed = _recompute_paired_criterion(samples, execution_order=tuple(expected_order))
    require(
        recomputed["status"] == "pass",
        f"Criterion shard {expected_shard_id!r} recomputed as {recomputed['status']!r}; genuine regression remains blocking",
    )
    require(
        measurement.get("compared_benchmarks") == recomputed["compared_benchmarks"],
        "Criterion compared_benchmarks mismatch",
    )
    reported_benchmarks = measurement.get("benchmarks")
    require(
        isinstance(reported_benchmarks, list)
        and len(reported_benchmarks) == len(recomputed["benchmarks"])
        and [b.get("label") for b in reported_benchmarks] == [b["label"] for b in recomputed["benchmarks"]],
        "Criterion benchmark inventory mismatch",
    )
    for reported, expected in zip(reported_benchmarks, recomputed["benchmarks"], strict=True):
        require(
            reported.get("status") == "pass"
            and len(reported.get("pairs", [])) == 3
            and math.isclose(float(reported["baseline_ns"]), expected["baseline_ns"], rel_tol=1e-9, abs_tol=1e-6)
            and math.isclose(float(reported["candidate_ns"]), expected["candidate_ns"], rel_tol=1e-9, abs_tol=1e-6)
            and math.isclose(float(reported["delta_ns"]), expected["delta_ns"], rel_tol=1e-9, abs_tol=1e-6)
            and math.isclose(float(reported["regression_pct"]), expected["regression_pct"], rel_tol=1e-9, abs_tol=1e-6)
            and math.isclose(float(reported["median_delta_ns"]), expected["median_delta_ns"], rel_tol=1e-9, abs_tol=1e-6)
            and math.isclose(float(reported["median_regression_pct"]), expected["median_regression_pct"], rel_tol=1e-9, abs_tol=1e-6)
            and reported.get("material_regression_pairs") == expected["material_regression_pairs"],
            f"Criterion benchmark {expected['label']!r} metrics or pair count tampered/incomplete",
        )
        for rep_pair, exp_pair in zip(reported["pairs"], expected["pairs"], strict=True):
            for k in ("pair", "baseline_order", "candidate_order", "baseline_ns", "candidate_ns", "delta_ns", "regression_pct"):
                require(
                    math.isclose(float(rep_pair[k]), float(exp_pair[k]), rel_tol=1e-9, abs_tol=1e-6),
                    f"Criterion benchmark {expected['label']!r} pair {exp_pair['pair']} field {k} mismatch",
                )
            require(
                rep_pair.get("material_regression") == exp_pair["material_regression"],
                f"Criterion benchmark {expected['label']!r} pair {exp_pair['pair']} material flag mismatch",
            )
    require(
        measurement.get("diagnostic_warnings") == recomputed["diagnostic_warnings"],
        "Criterion diagnostic_warnings were altered, omitted, or fabricated",
    )

    raw_evidence = measurement.get("raw_evidence")
    require(isinstance(raw_evidence, list) and len(raw_evidence) == 1, "Criterion raw_evidence must pin one archive")
    raw_ref = raw_evidence[0]
    require(
        isinstance(raw_ref, dict)
        and _is_safe_relpath(raw_ref.get("path"))
        and _is_pos_int(raw_ref.get("size_bytes"))
        and isinstance(raw_ref.get("sha256"), str)
        and SHA256_RE.fullmatch(raw_ref["sha256"]) is not None,
        "Criterion raw_evidence entry is malformed",
    )
    if expected_raw_sha256 is not None:
        require(raw_ref["sha256"] == expected_raw_sha256, "Criterion raw_evidence sha256 mismatch")
    if expected_raw_size_bytes is not None:
        require(raw_ref["size_bytes"] == expected_raw_size_bytes, "Criterion raw_evidence size_bytes mismatch")
    if require_raw_archive:
        require(raw_archive_path is not None, "Criterion raw archive is required for verification")

    if raw_archive_path is not None:
        require(raw_archive_path.is_file(), f"Criterion raw archive missing: {raw_archive_path}")
        require(
            raw_archive_path.stat().st_size == raw_ref["size_bytes"]
            and file_digest(raw_archive_path) == raw_ref["sha256"],
            "Criterion raw archive size or SHA-256 differs from measurement provenance",
        )
        try:
            with tarfile.open(raw_archive_path, "r:gz") as archive:
                archive_members = archive.getmembers()
                names = [m.name for m in archive_members]
                require(
                    len(names) == len(set(names))
                    and all(not n.startswith("/") and ".." not in PurePosixPath(n).parts for n in names),
                    "Criterion raw archive has duplicate or unsafe member paths",
                )
                members = {m.name: m for m in archive_members}
                require(
                    _criterion_archive_json(archive, members, "environment.json") == environment,
                    "Criterion raw archive environment.json differs from provenance",
                )
                expected_builds = {"baseline": baseline["builds"], "candidate": candidate["builds"]}
                require(
                    _criterion_archive_json(archive, members, "builds.json") == expected_builds,
                    "Criterion raw archive builds.json differs from provenance",
                )
                for sample in samples:
                    order = sample["order"]
                    side = sample["side"]
                    prefix = f"runs/{order:02d}-{side}/criterion/"
                    estimates: dict[str, float] = {}
                    for name in members:
                        if not name.startswith(prefix) or not name.endswith("/new/estimates.json"):
                            continue
                        label = "/".join(name[len(prefix) :].split("/")[:-2])
                        data = _criterion_archive_json(archive, members, name)
                        mean = data.get("mean") if isinstance(data, dict) else None
                        val = mean.get("estimate", mean.get("point_estimate")) if isinstance(mean, dict) else None
                        require(
                            bool(label) and not isinstance(val, bool) and isinstance(val, (int, float))
                            and math.isfinite(float(val)) and float(val) > 0,
                            f"Criterion raw archive has invalid estimate at {name}",
                        )
                        estimates[label] = float(val)
                    require(
                        bool(estimates) and estimates == sample["estimates"],
                        f"Criterion raw archive estimates disagree with sample {order}",
                    )
                    run_meta = _criterion_archive_json(archive, members, f"runs/{order:02d}-{side}/run.json")
                    sample_meta = {k: v for k, v in sample.items() if k != "estimates"}
                    side_build = baseline["builds"] if side == "baseline" else candidate["builds"]
                    require(
                        run_meta == sample_meta
                        and _criterion_archive_json(archive, members, f"runs/{order:02d}-{side}/build.json") == side_build,
                        f"Criterion raw archive metadata disagrees with sample {order}",
                    )
        except (OSError, tarfile.TarError) as error:
            raise ValueError("Criterion raw evidence is not a readable gzip tar archive") from error

    return {
        "shard_id": expected_shard_id,
        "methodology": "median-of-three-paired",
        "status": "pass",
        "compared_benchmarks": recomputed["compared_benchmarks"],
        "execution_order_strategy": measurement["execution_order_strategy"],
        "execution_order_seed": measurement["execution_order_seed"],
        "execution_order": measurement["execution_order"],
        "provenance": provenance,
        "raw_evidence": raw_evidence,
        "diagnostic_warnings": measurement["diagnostic_warnings"],
        "benchmarks": measurement["benchmarks"],
        "reexecuted": False,
    }


def replay_machine_case_count(
    *,
    suite_spec: dict[str, Any],
    result_bytes: bytes,
    log_bytes: bytes,
    measurement_bytes: bytes | None,
    expected_candidate_commit: str,
    expected_package_sha256: str,
    expected_result_sha256: str | None = None,
    expected_log_sha256: str | None = None,
    expected_measurement_sha256: str | None = None,
) -> dict[str, Any]:
    """Deterministically reconstruct execution count from verified machine-readable logs.

    Never invents counts, test outcomes, timestamps, or measurements. Preserves
    the original result bytes digest alongside the derived result digest.
    """
    if expected_result_sha256 is not None:
        require(digest(result_bytes) == expected_result_sha256, "original result checksum mismatch")
    if expected_log_sha256 is not None:
        require(digest(log_bytes) == expected_log_sha256, "original runner log checksum mismatch")
    if expected_measurement_sha256 is not None:
        require(measurement_bytes is not None, "original raw measurement is required when measurement_sha256 is pinned")
        require(digest(measurement_bytes) == expected_measurement_sha256, "original raw measurement checksum mismatch")

    result = json.loads(result_bytes)
    require(isinstance(result, dict), "suite result must be a JSON object")
    log_meta = result.get("log")
    if isinstance(log_meta, dict):
        if "sha256" in log_meta:
            require(digest(log_bytes) == log_meta["sha256"], "retained runner log SHA-256 differs from suite result")
        if "bytes" in log_meta:
            require(len(log_bytes) == log_meta["bytes"], "retained runner log byte size differs from suite result")
    required = suite_spec.get("required_cases", [])
    require(bool(required), f"suite {suite_spec.get('id')!r} declares no required_cases")
    require(
        result.get("suite_id") == suite_spec["id"]
        and result.get("candidate_commit") == expected_candidate_commit
        and result.get("artifact_digest") == expected_package_sha256,
        "suite result belongs to another suite, candidate, or package",
    )
    require(
        result.get("status") == "passed"
        and result.get("retry_count") == 0
        and result.get("skipped_tests") == 0,
        "cannot replay a failed, skipped, or retried suite as passing",
    )
    require(
        result.get("selected_cases") == required,
        "suite selected_cases differs from the qualification contract",
    )
    observed = result.get("observed_cases")
    require(
        isinstance(observed, list)
        and [c.get("id") for c in observed if isinstance(c, dict)] == required
        and all(isinstance(c, dict) and c.get("status") == "passed" for c in observed),
        "suite observed_cases has missing, duplicate, reordered, or non-passing cases",
    )
    attempts = result.get("attempts")
    require(
        isinstance(attempts, list)
        and len(attempts) == 1
        and attempts[0].get("status") == "passed"
        and attempts[0].get("exit_code") == 0
        and attempts[0].get("cases") == observed,
        "suite attempts contain retries, failures, or inconsistent case outcomes",
    )
    measurement = json.loads(measurement_bytes) if measurement_bytes is not None else result.get("measurement")
    if measurement_bytes is not None:
        require(measurement == result.get("measurement"), "suite result and raw measurement disagree")

    log_text = log_bytes.decode("utf-8")
    require(
        machine_case_attempts(log_text, required) == [observed],
        "retained machine-readable log disagrees with structured case outcomes",
    )
    count = executed_test_count(
        log_text,
        suite_spec.get("kind", ""),
        measurement,
        True,
        suite_spec.get("required_case_source", "machine"),
    )
    require(count > 0 and count == len(required), "runner log does not prove every required case executed")

    derived = dict(result)
    derived["executed_tests"] = count
    derived_bytes = (json.dumps(derived, indent=2) + "\n").encode("utf-8")
    return {
        "suite_id": suite_spec["id"],
        "original_result_sha256": digest(result_bytes),
        "derived_result_sha256": digest(derived_bytes),
        "original_executed_tests": result.get("executed_tests"),
        "recovered_executed_tests": count,
        "required_case_count": len(required),
        "runner_log_sha256": digest(log_bytes),
        "raw_measurement_sha256": digest(measurement_bytes) if measurement_bytes is not None else None,
        "reexecuted": False,
        "derived_result": derived,
        "derived_result_bytes": derived_bytes,
    }


def _verify_package_contract_identity(contract: dict[str, Any], identity: dict[str, Any], platform: str) -> None:
    qual_path = ROOT / contract["qualification_contract"]["path"]
    require(qual_path.is_file(), f"qualification contract missing: {qual_path}")
    require(
        file_digest(qual_path) == contract["qualification_contract"]["sha256"],
        "qualification contract SHA-256 differs from recovery contract pin",
    )
    qual_doc = read_json(qual_path)
    for field in ("build_kind", "feature_scope", "build_provenance"):
        if field in qual_doc:
            require(
                identity.get(field) == qual_doc[field],
                f"{platform} package {field} differs from qualification contract",
            )


def verify_cnpg_payload_record(
    contract: dict[str, Any],
    *,
    platform: str,
    package_wrapper: Path,
    image_inspect_path: Path,
    image_payload_dir: Path,
    recovery_execution: dict[str, Any],
    local_tag: str,
    output_dir: Path,
) -> dict[str, Any]:
    """Verify a non-publishing CNPG recovery image build against its pinned Linux package."""
    require(platform in CNPG_PLATFORMS, f"unsupported CNPG platform {platform!r}")
    stage_id = f"cnpg-{platform.replace('/', '-')}"
    allowed = {e["stage_id"]: e for e in contract["allowed_stages"]}
    require(
        stage_id in allowed and allowed[stage_id]["action"] == "rerun",
        f"CNPG platform stage {stage_id!r} is not authorized for rerun",
    )
    pkg_platform = platform.replace("linux/", "linux-")
    pkg_spec = next((p for p in contract["packages"] if p["platform"] == pkg_platform), None)
    require(pkg_spec is not None, f"recovery contract does not pin package for {pkg_platform}")
    verify_zip(package_wrapper, pkg_spec["artifact_sha256"])

    with zipfile.ZipFile(package_wrapper) as archive:
        names = [n for n in archive.namelist() if n.endswith(".tar.gz") and not n.endswith("/")]
        require(len(names) == 1, f"{pkg_platform} artifact must contain exactly one tar.gz package")
        data = archive.read(names[0])
    require(digest(data) == pkg_spec["package_sha256"], f"{pkg_platform} release package checksum mismatch")
    output_dir.mkdir(parents=True, exist_ok=True)
    package_path = output_dir / Path(names[0]).name
    package_path.write_bytes(data)
    identity = release_evidence.archive_identity(package_path)
    require(
        isinstance(identity, dict)
        and identity.get("candidate_commit") == contract["runtime_candidate_commit"],
        f"{pkg_platform} package candidate_commit does not match frozen runtime candidate",
    )
    _verify_package_contract_identity(contract, identity, pkg_platform)
    payload_manifest = release_evidence.archive_payload_manifest(package_path)
    leaked = [
        item["path"]
        for item in payload_manifest["files"]
        if "deferred" in item["path"].lower() or item["path"].endswith(".orig")
    ]
    require(not leaked, f"{pkg_platform} package contains unexpected leaked files: {leaked}")

    image = read_docker_image_inspection(image_inspect_path)
    labels = (image.get("Config") or {}).get("Labels") or {}
    expected_source_url = f"https://github.com/{contract['source_run']['repository']}"
    require(
        f"{image.get('Os')}/{image.get('Architecture')}" == platform
        and re.fullmatch(r"sha256:[0-9a-f]{64}", image.get("Id", "")) is not None
        and labels.get("org.opencontainers.image.version") == contract["release_version"]
        and labels.get("org.opencontainers.image.source") == expected_source_url,
        "CNPG image platform, immutable ID, or OCI labels are invalid",
    )
    expected: dict[str, str] = {}
    for item in payload_manifest["files"]:
        rel = item["path"]
        if rel.startswith("usr/lib/postgresql/18/lib/"):
            target = "lib/" + rel.rsplit("/", 1)[1]
        elif rel.startswith("usr/share/postgresql/18/extension/"):
            target = "extension/" + rel.rsplit("/", 1)[1]
        else:
            continue
        expected[target] = item["sha256"]
    expected_count = contract.get("expected_cnpg_payload_files")
    require(_is_pos_int(expected_count), "expected_cnpg_payload_files must be pinned for CNPG verification")
    require(len(expected) == expected_count, f"expected {expected_count} CNPG payload files, got {len(expected)}")
    observed = {}
    for relative in sorted(expected):
        target_path = image_payload_dir / relative
        require(target_path.is_file(), f"CNPG image is missing package payload {relative}")
        observed[relative] = file_digest(target_path)
    actual_files = sorted(
        p.relative_to(image_payload_dir).as_posix() for p in image_payload_dir.rglob("*") if p.is_file()
    )
    require(actual_files == sorted(expected) and observed == expected, "CNPG image payload differs from verified package")
    return {
        "schema_version": 2,
        "status": "passed",
        "stage_id": stage_id,
        "platform": platform,
        "runtime_candidate_commit": contract["runtime_candidate_commit"],
        "intended_release_commit": contract["intended_release_commit"],
        "recovery_tooling_commit": contract["recovery_tooling_commit"],
        "recovery_contract_sha256": contract["authorization"]["contract_sha256"],
        "source_run_id": contract["source_run"]["run_id"],
        "source_run_attempt": contract["source_run"]["run_attempt"],
        "recovery_execution": recovery_execution,
        "package": {
            "platform": pkg_platform,
            "artifact_id": pkg_spec["artifact_id"],
            "artifact_name": pkg_spec["artifact_name"],
            "artifact_sha256": pkg_spec["artifact_sha256"],
            "package_sha256": pkg_spec["package_sha256"],
            "candidate_identity": identity,
        },
        "image": {
            "id": image["Id"],
            "platform": platform,
            "local_tag": local_tag,
            "published": False,
            "push_performed": False,
            "payload_sha256": release_evidence.canonical_digest(observed),
            "payload_files": len(observed),
            "labels": labels,
        },
    }


def finalize_acceptance(
    *,
    contract: dict[str, Any],
    contract_path: str,
    qualification_contract: dict[str, Any],
    approval: dict[str, Any],
    recovery_execution: dict[str, Any],
    source_equivalence: dict[str, Any],
    qualification_result_artifact: dict[str, Any],
    packages: list[dict[str, Any]],
    suite_results: dict[str, dict[str, Any]],
    stage_dispositions: list[dict[str, Any]],
    criterion: dict[str, Any] | None = None,
    cnpg_records: list[dict[str, Any]] | None = None,
    recovery_record_artifact_name: str = "qualification-recovery-acceptance",
) -> dict[str, Any]:
    """Assemble and fail-closed validate the v2 final qualification recovery acceptance record.

    Preserves original_qualification.conclusion unchanged and emits the exact field
    contract coordinated with #1784 (publication-only delivery) and #1783 (Criterion).
    """
    source = contract["source_run"]
    required_suites = [s["id"] for s in qualification_contract.get("required_suites", []) if s.get("required", True)]
    required_cases = list(qualification_contract.get("required_cases", []))

    seen_suites = list(suite_results.keys())
    missing_suites = sorted(set(required_suites) - set(seen_suites))
    duplicate_suites = sorted(
        sid for sid in set(seen_suites) if sum(1 for k in seen_suites if k == sid) > 1
    )
    failed_suites = sorted(
        sid for sid, rec in suite_results.items() if rec.get("status") != "passed"
    )
    passed_suites = sorted(
        sid for sid in required_suites if suite_results.get(sid, {}).get("status") == "passed"
    )

    observed_case_counts: dict[str, int] = {}
    for sid in required_suites:
        rec = suite_results.get(sid, {})
        for case in rec.get("observed_cases", []):
            if isinstance(case, dict) and isinstance(case.get("id"), str):
                observed_case_counts[case["id"]] = observed_case_counts.get(case["id"], 0) + 1
    passed_case_ids: set[str] = set()
    for sid in required_suites:
        rec = suite_results.get(sid, {})
        for case in rec.get("observed_cases", []):
            if isinstance(case, dict) and isinstance(case.get("id"), str) and case.get("status") == "passed":
                passed_case_ids.add(case["id"])
    missing_cases = sorted(c for c in required_cases if c not in passed_case_ids)
    duplicate_cases = sorted(c for c in required_cases if observed_case_counts.get(c, 0) > 1)

    # Reject duplicate platforms, CNPG records, or stage dispositions before dict indexing.
    pkg_plats_seen = [p.get("platform") for p in packages if isinstance(p, dict)]
    require(len(pkg_plats_seen) == len(packages) == len(set(pkg_plats_seen)), "duplicate or malformed package entries")
    cnpg_list = cnpg_records or []
    cnpg_plats_seen = [r.get("platform") for r in cnpg_list if isinstance(r, dict)]
    require(len(cnpg_plats_seen) == len(cnpg_list) == len(set(cnpg_plats_seen)), "duplicate or malformed CNPG records")
    disp_ids_seen = [d.get("stage_id") for d in stage_dispositions if isinstance(d, dict)]
    require(len(disp_ids_seen) == len(stage_dispositions) == len(set(disp_ids_seen)), "duplicate or malformed stage_dispositions")

    blocked_dispositions = [d for d in stage_dispositions if d.get("disposition") == "blocked" or d.get("status") != "passed"]

    requirements: list[dict[str, Any]] = []
    # Package requirements
    pinned_platforms = {p["platform"]: p for p in contract["packages"]}
    observed_platforms = {p["platform"]: p for p in packages}
    required_platforms = {a["platform"] for a in qualification_contract.get("artifacts", [])
                          if a.get("required", True)}
    for platform in sorted(required_platforms - set(pinned_platforms)):
        requirements.append({"id": f"package:{platform}", "status": "blocked",
                             "disposition": "blocked", "evidence_sha256": None})
    for platform, pinned in sorted(pinned_platforms.items()):
        obs = observed_platforms.get(platform)
        ok = (
            obs is not None
            and obs.get("artifact_id") == pinned["artifact_id"]
            and obs.get("artifact_sha256") == pinned["artifact_sha256"]
            and obs.get("package_sha256") == pinned["package_sha256"]
        )
        requirements.append(
            {
                "id": f"package:{platform}",
                "status": "passed" if ok else "blocked",
                "disposition": "reused" if ok else "blocked",
                "evidence_sha256": pinned["package_sha256"] if ok else None,
            }
        )

    # CNPG platform requirements
    cnpg_by_platform = {r["platform"]: r for r in cnpg_list}
    expected_payload_files = contract.get("expected_cnpg_payload_files")
    for platform in sorted(contract.get("cnpg_platforms", [])):
        rec = cnpg_by_platform.get(platform)
        pkg_plat = platform.replace("linux/", "linux-")
        pinned_pkg = pinned_platforms.get(pkg_plat, {})
        rec_pkg = (rec or {}).get("package", {}) if isinstance(rec, dict) else {}
        rec_img = (rec or {}).get("image", {}) if isinstance(rec, dict) else {}
        ok = (
            rec is not None
            and rec.get("status") == "passed"
            and rec_img.get("published") is False
            and rec_img.get("push_performed") is False
            and re.fullmatch(r"sha256:[0-9a-f]{64}", rec_img.get("id", "")) is not None
            and (expected_payload_files is None or rec_img.get("payload_files") == expected_payload_files)
            and rec.get("runtime_candidate_commit") == contract["runtime_candidate_commit"]
            and rec.get("source_run_id") == source["run_id"]
            and rec.get("source_run_attempt") == source["run_attempt"]
            and rec.get("recovery_contract_sha256") == contract["authorization"]["contract_sha256"]
            and rec_pkg.get("artifact_id") == pinned_pkg.get("artifact_id")
            and rec_pkg.get("artifact_sha256") == pinned_pkg.get("artifact_sha256")
            and rec_pkg.get("package_sha256") == pinned_pkg.get("package_sha256")
        )
        disp = "rerun" if ok and rec.get("recovery_execution") == recovery_execution else ("reused" if ok else "blocked")
        requirements.append(
            {
                "id": f"cnpg:{platform}",
                "status": "passed" if ok else "blocked",
                "disposition": disp,
                "evidence_sha256": rec_img.get("payload_sha256") if ok else None,
            }
        )

    # Suite requirements
    disp_by_stage = {d["stage_id"]: d for d in stage_dispositions}
    for sid in sorted(required_suites):
        rec = suite_results.get(sid)
        ok = rec is not None and rec.get("status") == "passed"
        d_entry = disp_by_stage.get(sid, {})
        disp = d_entry.get("disposition", "reused") if ok else "blocked"
        requirements.append(
            {
                "id": f"suite:{sid}",
                "status": "passed" if ok else "blocked",
                "disposition": disp,
                "evidence_sha256": rec.get("sha256") if isinstance(rec, dict) else None,
            }
        )

    # Criterion requirement
    if "criterion-regression" in required_suites or criterion is not None:
        comparisons = criterion.get("comparisons", []) if isinstance(criterion, dict) else []
        crit_ok = (
            criterion is not None
            and criterion.get("status") == "passed"
            and bool(comparisons)
            and criterion.get("policy", {}).get("maximum_relative_regression_pct") == CRITERION_THRESHOLD_PCT
            and criterion.get("policy", {}).get("minimum_absolute_delta_ns") == CRITERION_MIN_DELTA_NS
            and criterion.get("methodology") == "median-of-three-paired"
            and all(
                c.get("status") == "pass"
                and isinstance(c.get("provenance"), dict)
                and isinstance(c.get("raw_evidence"), list) and bool(c["raw_evidence"])
                and isinstance(c.get("diagnostic_warnings"), list)
                for c in comparisons
            )
        )
        crit_disp = "rerun" if criterion and criterion.get("reexecuted") is True else ("reused" if crit_ok else "blocked")
        requirements.append(
            {
                "id": "criterion-regression",
                "status": "passed" if crit_ok else "blocked",
                "disposition": crit_disp,
                "evidence_sha256": criterion.get("evidence_sha256") if isinstance(criterion, dict) else None,
            }
        )

    approval_ok = (
        approval.get("issue") == contract["authorization"]["issue"]
        and approval.get("comment_id") == contract["authorization"]["approval_comment_id"]
        and approval.get("approved_by") == contract["authorization"]["approved_by"]
        and approval.get("approved_permission") == "admin"
        and approval.get("contract_sha256") == contract["authorization"]["contract_sha256"]
        and isinstance(approval.get("body_sha256"), str)
        and SHA256_RE.fullmatch(approval["body_sha256"]) is not None
    )
    original_aggregate_pinned = any(
        a.get("role") == "aggregate-evidence"
        and a.get("id") == qualification_result_artifact.get("id")
        and a.get("name") == qualification_result_artifact.get("name")
        and a.get("sha256") == qualification_result_artifact.get("sha256")
        and isinstance(a.get("release_evidence_sha256"), str)
        and a["release_evidence_sha256"] == qualification_result_artifact.get("release_evidence_sha256")
        for a in contract["evidence_artifacts"]
    )
    all_ok = (
        original_aggregate_pinned
        and not contract.get("missing_platforms")
        and not missing_suites
        and not duplicate_suites
        and not failed_suites
        and not missing_cases
        and not duplicate_cases
        and not blocked_dispositions
        and all(r["status"] == "passed" for r in requirements)
        and approval_ok
        and recovery_execution.get("run_id") != source["run_id"]
    )
    recovered_stages = [
        {
            "stage_id": e["stage_id"],
            "action": e["action"],
            "failure_category": e["failure_category"],
            "status": "passed" if disp_by_stage.get(e["stage_id"], {}).get("disposition") in {"replayed", "rerun"} and disp_by_stage.get(e["stage_id"], {}).get("status") == "passed" else "blocked",
        }
        for e in contract["allowed_stages"]
    ]
    if any(rs["status"] == "blocked" for rs in recovered_stages):
        all_ok = False

    if all_ok:
        status = "passed"
        verdict = "accepted"
        disposition_text = (
            f"GO — {contract['release_version']} is qualified via original run "
            f"{source['run_id']} attempt {source['run_attempt']} (conclusion={source['conclusion']}) "
            f"and authorized recovery run {recovery_execution['run_id']} attempt {recovery_execution['run_attempt']}"
        )
    else:
        status = "blocked"
        verdict = "rejected"
        disposition_text = (
            f"NO-GO — {contract['release_version']} remains unqualified; "
            f"original run {source['run_id']} attempt {source['run_attempt']} is preserved as {source['conclusion']}"
        )

    return {
        "schema_version": 2,
        "status": status,
        "overall_verdict": verdict,
        "release_disposition": disposition_text,
        "release_version": contract["release_version"],
        "runtime_candidate_commit": contract["runtime_candidate_commit"],
        "intended_release_commit": contract["intended_release_commit"],
        "recovery_tooling_commit": contract["recovery_tooling_commit"],
        "recovery_implementation_commit": recovery_execution["head_sha"],
        "qualification_contract": dict(contract["qualification_contract"]),
        "original_qualification": {
            **source,
            "qualification_result_artifact": qualification_result_artifact,
        },
        "recovery_authorization": {
            **approval,
            "contract_path": contract_path,
            "contract_sha256": contract["authorization"]["contract_sha256"],
        },
        "recovery_execution": recovery_execution,
        "recovery_record_artifact": {
            "id": None,
            "name": recovery_record_artifact_name,
            "sha256": None,
        },
        "recovered_stages": recovered_stages,
        "stage_dispositions": stage_dispositions,
        "source_equivalence": source_equivalence,
        "packages": packages,
        "criterion": criterion,
        "suite_accounting": {
            "required_suites": required_suites,
            "passed_suites": passed_suites,
            "missing_suites": missing_suites,
            "duplicate_suites": duplicate_suites,
            "failed_suites": failed_suites,
            "required_cases": required_cases,
            "missing_cases": missing_cases,
            "duplicate_cases": duplicate_cases,
        },
        "requirements": requirements,
        "evidence_summary": (
            f"Original qualification run {source['run_id']} attempt {source['run_attempt']} "
            f"({source['conclusion']}) preserved unchanged; authorized recovery run "
            f"{recovery_execution['run_id']} attempt {recovery_execution['run_attempt']} "
            f"recovered {len(recovered_stages)} stage(s) "
            f"(replayed={sum(1 for s in recovered_stages if s['action']=='replay')}, "
            f"rerun={sum(1 for s in recovered_stages if s['action']=='rerun')})."
        ),
        "original_workflow_conclusion_preserved": True,
        "publication_performed": False,
        "artifact_publication_performed": False,
    }


def validate_acceptance_record(
    record: dict[str, Any],
    *,
    expected_release_version: str | None = None,
    expected_runtime_candidate: str | None = None,
    expected_intended_commit: str | None = None,
    expected_source_run_id: int | None = None,
    expected_source_run_attempt: int | None = None,
    expected_qualification_evidence_sha256: str | None = None,
    expected_recovery_contract_sha256: str | None = None,
) -> dict[str, Any]:
    """Validate a v2 acceptance record for #1784 publication-only consumption."""
    require(isinstance(record, dict), "acceptance record must be a JSON object")
    require(record.get("schema_version") == 2, "acceptance record schema_version must be 2")
    require(
        record.get("status") == "passed" and record.get("overall_verdict") == "accepted",
        f"acceptance record is not accepted (status={record.get('status')!r}, verdict={record.get('overall_verdict')!r})",
    )
    require(
        record.get("original_workflow_conclusion_preserved") is True
        and record.get("publication_performed") is False
        and record.get("artifact_publication_performed") is False,
        "acceptance record flags violate non-publication or conclusion-preservation invariants",
    )
    require(
        isinstance(record.get("release_version"), str) and SEMVER_RE.fullmatch(record["release_version"]) is not None,
        "acceptance record release_version is invalid",
    )
    for sha_field in (
        "runtime_candidate_commit",
        "intended_release_commit",
        "recovery_tooling_commit",
        "recovery_implementation_commit",
    ):
        require(
            isinstance(record.get(sha_field), str) and SHA40_RE.fullmatch(record[sha_field]) is not None,
            f"acceptance record {sha_field} must be a 40-hex commit SHA",
        )
    orig = record.get("original_qualification", {})
    require(
        orig.get("workflow_path") == ORDINARY_RELEASE_WORKFLOW
        and orig.get("repository") == REPOSITORY_NAME
        and _is_pos_int(orig.get("repository_id"))
        and _is_pos_int(orig.get("workflow_id"))
        and _is_pos_int(orig.get("run_id"))
        and _is_pos_int(orig.get("run_attempt"))
        and orig.get("event") in ALLOWED_SOURCE_EVENTS
        and orig.get("conclusion") in ALLOWED_SOURCE_CONCLUSIONS
        and orig.get("candidate_commit") == record.get("runtime_candidate_commit"),
        "acceptance record original_qualification identity is invalid or rewritten",
    )
    qual_art = orig.get("qualification_result_artifact", {})
    require(
        _is_pos_int(qual_art.get("id"))
        and isinstance(qual_art.get("name"), str) and bool(qual_art["name"])
        and isinstance(qual_art.get("sha256"), str) and SHA256_RE.fullmatch(qual_art["sha256"]) is not None
        and isinstance(qual_art.get("release_evidence_sha256"), str)
        and SHA256_RE.fullmatch(qual_art["release_evidence_sha256"]) is not None,
        "acceptance record qualification_result_artifact identity is incomplete",
    )
    auth = record.get("recovery_authorization", {})
    require(
        _is_safe_relpath(auth.get("contract_path"))
        and isinstance(auth.get("contract_sha256"), str) and SHA256_RE.fullmatch(auth["contract_sha256"]) is not None
        and _is_pos_int(auth.get("issue"))
        and _is_pos_int(auth.get("comment_id"))
        and isinstance(auth.get("approved_by"), str)
        and GITHUB_LOGIN_RE.fullmatch(auth["approved_by"]) is not None
        and auth.get("approved_permission") == "admin"
        and isinstance(auth.get("body_sha256"), str) and SHA256_RE.fullmatch(auth["body_sha256"]) is not None,
        "acceptance record recovery_authorization is incomplete or unauthorized",
    )
    rec_exec = record.get("recovery_execution", {})
    require(
        _is_pos_int(rec_exec.get("run_id"))
        and rec_exec.get("run_id") != orig.get("run_id")
        and _is_pos_int(rec_exec.get("run_attempt"))
        and rec_exec.get("repository") == orig.get("repository")
        and rec_exec.get("event") == "workflow_dispatch"
        and rec_exec.get("conclusion") in {None, "success"}
        and isinstance(rec_exec.get("workflow_path"), str) and bool(rec_exec["workflow_path"])
        and isinstance(rec_exec.get("head_sha"), str) and SHA40_RE.fullmatch(rec_exec["head_sha"]) is not None,
        "acceptance record recovery_execution is missing, malformed, or aliases source_run",
    )
    _validate_packages(record.get("packages"))
    eq = record.get("source_equivalence")
    require(
        isinstance(eq, dict) and type(eq.get("runtime_and_build_inputs_unchanged")) is bool
        and type(eq.get("package_rebuild_required")) is bool,
        "acceptance record source_equivalence is missing or malformed",
    )
    stage_disps = record.get("stage_dispositions", [])
    require(isinstance(stage_disps, list) and bool(stage_disps), "acceptance record stage_dispositions missing")
    disp_ids = [d.get("stage_id") for d in stage_disps if isinstance(d, dict)]
    require(len(disp_ids) == len(stage_disps) == len(set(disp_ids)), "acceptance record has duplicate stage_dispositions")
    require(
        all(d.get("disposition") in {"reused", "replayed", "rerun"} and d.get("status") == "passed" for d in stage_disps),
        "acceptance record contains blocked or non-passing stage_dispositions",
    )
    if eq["package_rebuild_required"]:
        deps = eq.get("invalidated_package_dependents")
        require(isinstance(deps, list) and bool(deps), "package_rebuild_required=true must list invalidated_package_dependents")
        disp_map = {d["stage_id"]: d for d in stage_disps}
        for dep in deps:
            require(
                disp_map.get(dep, {}).get("disposition") == "rerun",
                f"package rebuild dependent {dep!r} was not rerun",
            )
    recovered_stages = record.get("recovered_stages", [])
    require(
        isinstance(recovered_stages, list) and bool(recovered_stages)
        and all(isinstance(s, dict) and s.get("status") == "passed" for s in recovered_stages),
        "acceptance record recovered_stages is empty or contains non-passing entries",
    )
    sa = record.get("suite_accounting", {})
    require(
        not sa.get("missing_suites")
        and not sa.get("duplicate_suites")
        and not sa.get("failed_suites")
        and not sa.get("missing_cases")
        and not sa.get("duplicate_cases")
        and set(sa.get("passed_suites", [])) == set(sa.get("required_suites", [])),
        "acceptance record suite_accounting is incomplete or contains failures/duplicates",
    )
    reqs = record.get("requirements", [])
    require(
        isinstance(reqs, list) and bool(reqs) and all(r.get("status") == "passed" for r in reqs),
        "acceptance record has missing or non-passing mandatory requirements",
    )
    crit = record.get("criterion")
    if "criterion-regression" in sa.get("required_suites", []):
        require(crit is not None, "acceptance record is missing mandatory Criterion evidence")
    if crit is not None:
        policy = crit.get("policy", {})
        comparisons = crit.get("comparisons", [])
        require(
            policy.get("maximum_relative_regression_pct") == CRITERION_THRESHOLD_PCT
            and policy.get("minimum_absolute_delta_ns") == CRITERION_MIN_DELTA_NS
            and crit.get("status") == "passed"
            and isinstance(comparisons, list) and bool(comparisons),
            "acceptance record Criterion policy, comparisons, or verdict is invalid",
        )
        if crit.get("methodology") == "median-of-three-paired":
            require(
                policy.get("paired_repetitions", CRITERION_PAIRED_REPETITIONS) == CRITERION_PAIRED_REPETITIONS
                and policy.get("execution_order_strategy", CRITERION_ORDER_STRATEGY) == CRITERION_ORDER_STRATEGY,
                "acceptance record Criterion policy drifted from approved median-of-three protocol",
            )
        for comp in comparisons:
            require(comp.get("status") == "pass", "acceptance record contains non-passing Criterion comparison")
            raw_list = comp.get("raw_evidence")
            require(
                isinstance(raw_list, list) and len(raw_list) == 1
                and _is_safe_relpath(raw_list[0].get("path"))
                and _is_pos_int(raw_list[0].get("size_bytes"))
                and isinstance(raw_list[0].get("sha256"), str)
                and SHA256_RE.fullmatch(raw_list[0]["sha256"]) is not None,
                "acceptance record Criterion comparison has missing or malformed raw_evidence",
            )
            if crit.get("methodology") == "median-of-three-paired":
                require(isinstance(comp.get("provenance"), dict), "Criterion comparison missing provenance")
                require(isinstance(comp.get("diagnostic_warnings"), list), "Criterion comparison missing diagnostic_warnings")
                require(
                    comp.get("execution_order_strategy") == CRITERION_ORDER_STRATEGY
                    and type(comp.get("execution_order_seed")) is int
                    and isinstance(comp.get("execution_order"), list)
                    and len(comp["execution_order"]) == 6,
                    "Criterion comparison missing execution order metadata",
                )
                for bench in comp.get("benchmarks", []):
                    require(
                        isinstance(bench, dict) and bench.get("status") == "pass" and len(bench.get("pairs", [])) == 3,
                        f"Criterion benchmark {bench.get('label')!r} has non-passing or incomplete pairs",
                    )
                    med_delta = float(bench["median_delta_ns"])
                    med_pct = float(bench["median_regression_pct"])
                    require(
                        math.isfinite(med_delta)
                        and math.isfinite(med_pct)
                        and not (med_delta >= CRITERION_MIN_DELTA_NS and med_pct > CRITERION_THRESHOLD_PCT),
                        f"Criterion benchmark {bench.get('label')!r} exceeds regression gate or has non-finite median despite status='pass'",
                    )
    if expected_release_version is not None:
        require(record.get("release_version") == expected_release_version, "release_version mismatch")
    if expected_runtime_candidate is not None:
        require(record.get("runtime_candidate_commit") == expected_runtime_candidate, "runtime_candidate_commit mismatch")
    if expected_intended_commit is not None:
        require(record.get("intended_release_commit") == expected_intended_commit, "intended_release_commit mismatch")
    if expected_source_run_id is not None:
        require(orig.get("run_id") == expected_source_run_id, "source run_id mismatch")
    if expected_source_run_attempt is not None:
        require(orig.get("run_attempt") == expected_source_run_attempt, "source run_attempt mismatch")
    if expected_qualification_evidence_sha256 is not None:
        require(
            qual_art.get("release_evidence_sha256") == expected_qualification_evidence_sha256,
            "unchanged qualification evidence checksum mismatch",
        )
    if expected_recovery_contract_sha256 is not None:
        require(
            auth.get("contract_sha256") == expected_recovery_contract_sha256,
            "recovery contract SHA-256 mismatch",
        )
    return record


def build_publication_recovery_entry(
    acceptance: dict[str, Any],
    *,
    result_artifact_id: int | None = None,
    result_artifact_sha256: str | None = None,
) -> dict[str, Any]:
    """Emit the exact recovery_records[] entry consumed by #1784 publication-only v2 contracts."""
    validate_acceptance_record(acceptance)
    orig = acceptance["original_qualification"]
    auth = acceptance["recovery_authorization"]
    rec_exec = acceptance["recovery_execution"]
    art = acceptance["recovery_record_artifact"]
    resolved_sha = result_artifact_sha256 or art.get("sha256")
    resolved_id = result_artifact_id if result_artifact_id is not None else art.get("id")
    require(
        _is_pos_int(resolved_id),
        "result_artifact_id must be a positive integer for publication-ready recovery entries",
    )
    require(
        isinstance(resolved_sha, str) and SHA256_RE.fullmatch(resolved_sha) is not None,
        "result_artifact_sha256 must be a 64-hex SHA-256 for publication-ready recovery entries",
    )
    require(
        rec_exec.get("conclusion") == "success",
        f"cannot emit publication recovery entry for non-success recovery conclusion: {rec_exec.get('conclusion')!r}",
    )
    return {
        "recovery_contract_path": auth["contract_path"],
        "recovery_contract_sha256": auth["contract_sha256"],
        "approval": {
            "issue": auth["issue"],
            "comment_id": auth["comment_id"],
            "approved_by": auth["approved_by"],
            "approved_permission": auth["approved_permission"],
            "body_sha256": auth["body_sha256"],
        },
        "recovery_workflow": {
            "repository": rec_exec["repository"],
            "workflow_path": rec_exec["workflow_path"],
            "run_id": rec_exec["run_id"],
            "run_attempt": rec_exec["run_attempt"],
            "head_sha": rec_exec["head_sha"],
            "conclusion": "success",
        },
        "result_artifact": {
            "id": resolved_id,
            "name": art["name"],
            "sha256": resolved_sha,
        },
        "binds_to": {
            "source_run_id": orig["run_id"],
            "source_run_attempt": orig["run_attempt"],
            "original_workflow_conclusion": orig["conclusion"],
            "runtime_candidate_commit": acceptance["runtime_candidate_commit"],
            "intended_release_commit": acceptance["intended_release_commit"],
            "qualification_contract_path": acceptance["qualification_contract"]["path"],
            "qualification_contract_sha256": acceptance["qualification_contract"]["sha256"],
            "qualification_result_artifact_id": orig["qualification_result_artifact"]["id"],
            "unchanged_qualification_evidence_sha256": orig["qualification_result_artifact"]["release_evidence_sha256"],
        },
        "recovered_stage_ids": [s["stage_id"] for s in acceptance["recovered_stages"]],
    }


def _cmd_validate_contract(args: argparse.Namespace) -> dict[str, Any]:
    doc = load_any_recovery_contract(args.contract)
    return {
        "status": "valid",
        "schema_version": doc["schema_version"],
        "release_version": doc["release_version"],
        "contract_sha256": doc["authorization"]["contract_sha256"],
        "allowed_stages": [s["stage_id"] for s in doc["allowed_stages"]],
    }


def _cmd_plan(args: argparse.Namespace) -> dict[str, Any]:
    contract = load_any_recovery_contract(args.contract)
    qual_path = args.qualification_contract or (ROOT / contract["qualification_contract"]["path"])
    if "adapted_from_schema_version" not in contract:
        require(
            file_digest(qual_path) == contract["qualification_contract"]["sha256"],
            "qualification contract SHA-256 differs from recovery contract pin",
        )
    qual_doc = read_json(qual_path)
    statuses = read_json(args.stage_statuses) if args.stage_statuses else {}
    pkg_rebuild = False
    if args.verify_git:
        eq = verify_source_equivalence(contract, args.recovery_commit or contract["recovery_tooling_commit"])
        pkg_rebuild = eq["package_rebuild_required"]
    result = plan_recovery(
        contract,
        qual_doc,
        statuses,
        package_rebuild_required=pkg_rebuild,
        assume_unaffected_passed=args.assume_unaffected_passed,
    )
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def _cmd_verify_cnpg(args: argparse.Namespace) -> dict[str, Any]:
    contract = load_recovery_contract(args.contract)
    execution = verify_recovery_run(
        contract, read_json(args.recovery_run_json), args.recovery_commit, require_in_progress=False
    )
    record = verify_cnpg_payload_record(
        contract,
        platform=args.platform,
        package_wrapper=args.package_wrapper,
        image_inspect_path=args.image_inspect,
        image_payload_dir=args.image_payload,
        recovery_execution=execution,
        local_tag=args.local_tag,
        output_dir=args.output_dir,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def _cmd_validate_acceptance(args: argparse.Namespace) -> dict[str, Any]:
    record = read_json(args.acceptance)
    validate_acceptance_record(
        record,
        expected_release_version=args.expected_version,
        expected_runtime_candidate=args.expected_candidate,
        expected_intended_commit=args.expected_intended,
        expected_source_run_id=args.expected_source_run_id,
        expected_source_run_attempt=args.expected_source_run_attempt,
        expected_qualification_evidence_sha256=args.expected_evidence_sha256,
        expected_recovery_contract_sha256=args.expected_recovery_contract_sha256,
    )
    entry = build_publication_recovery_entry(
        record,
        result_artifact_id=args.result_artifact_id,
        result_artifact_sha256=args.result_artifact_sha256,
    )
    if args.output_entry:
        args.output_entry.parent.mkdir(parents=True, exist_ok=True)
        args.output_entry.write_text(json.dumps(entry, indent=2) + "\n", encoding="utf-8")
    return {"status": "accepted", "publication_recovery_entry": entry}


def _cmd_verify_approval(args: argparse.Namespace) -> dict[str, Any]:
    contract = load_recovery_contract(args.contract)
    qual_path = ROOT / contract["qualification_contract"]["path"]
    require(
        file_digest(qual_path) == contract["qualification_contract"]["sha256"],
        "qualification contract SHA-256 differs from recovery contract pin",
    )
    source_run = read_json(args.source_run_json)
    source_artifacts = read_json(args.source_artifacts_json)
    verified = verify_contract_source_metadata(contract, source_run, source_artifacts)
    if contract.get("missing_platforms"):
        require(args.source_jobs_json is not None, "missing native package recovery requires source attempt jobs")
        verify_missing_native_jobs(contract, read_json(args.source_jobs_json))
    approval = verify_maintainer_approval(
        contract,
        read_json(args.approval_comment_json),
        read_json(args.approval_permission_json),
        contract_path=str(args.contract),
    )
    execution = verify_recovery_run(
        contract, read_json(args.recovery_run_json), args.recovery_commit, require_in_progress=False
    )
    eq = verify_source_equivalence(contract, args.recovery_commit)
    result = {
        "status": "validated",
        "authorization": approval,
        "recovery_execution": execution,
        "source_equivalence": eq,
        "verified_artifact_ids": sorted(verified),
    }
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def _cmd_replay(args: argparse.Namespace) -> dict[str, Any]:
    contract = load_recovery_contract(args.contract)
    qual_path = args.qualification_contract or (ROOT / contract["qualification_contract"]["path"])
    require(
        file_digest(qual_path) == contract["qualification_contract"]["sha256"],
        "qualification contract SHA-256 differs from recovery contract pin",
    )
    qual_doc = read_json(qual_path)
    suites_by_id = {s["id"]: s for s in qual_doc.get("required_suites", [])}
    require(args.suite_id in suites_by_id, f"unknown suite_id {args.suite_id!r}")
    allowed = {e["stage_id"]: e for e in contract["allowed_stages"]}
    require(
        args.suite_id in allowed and allowed[args.suite_id]["action"] == "replay",
        f"suite {args.suite_id!r} is not authorized for replay",
    )
    pinned = next(
        (item for item in contract["evidence_artifacts"] if item.get("stage_id") == args.suite_id),
        {},
    )
    expected_result_sha = args.expected_result_sha256 or pinned.get("result_sha256")
    expected_log_sha = args.expected_log_sha256 or pinned.get("log_sha256")
    expected_meas_sha = args.expected_measurement_sha256 or pinned.get("measurement_sha256")
    linux_pkg = next(p for p in contract["packages"] if p["platform"] == "linux-amd64")
    replay = replay_machine_case_count(
        suite_spec=suites_by_id[args.suite_id],
        result_bytes=args.result_file.read_bytes(),
        log_bytes=args.log_file.read_bytes(),
        measurement_bytes=args.measurement_file.read_bytes() if args.measurement_file else None,
        expected_candidate_commit=contract["runtime_candidate_commit"],
        expected_package_sha256=linux_pkg["package_sha256"],
        expected_result_sha256=expected_result_sha,
        expected_log_sha256=expected_log_sha,
        expected_measurement_sha256=expected_meas_sha,
    )
    args.output_dir.mkdir(parents=True, exist_ok=True)
    # Preserve original untouched; store derived evidence separately.
    (args.output_dir / "original-result.json").write_bytes(args.result_file.read_bytes())
    (args.output_dir / "derived-result.json").write_bytes(replay["derived_result_bytes"])
    record = {k: v for k, v in replay.items() if k not in {"derived_result", "derived_result_bytes"}}
    record["recovery_tooling_commit"] = contract["recovery_tooling_commit"]
    record["derived_result_path"] = "derived-result.json"
    record["original_result_path"] = "original-result.json"
    (args.output_dir / "replay-record.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def _cmd_finalize(args: argparse.Namespace) -> dict[str, Any]:
    contract = load_recovery_contract(args.contract)
    qual_path = args.qualification_contract or (ROOT / contract["qualification_contract"]["path"])
    require(
        file_digest(qual_path) == contract["qualification_contract"]["sha256"],
        "qualification contract SHA-256 differs from recovery contract pin",
    )
    qual_doc = read_json(qual_path)
    validation = read_json(args.validation_record)
    plan = read_json(args.plan_record)
    cnpg_records = [read_json(p) for p in (args.cnpg_record or [])]
    inputs = read_json(args.inputs_json)
    record = finalize_acceptance(
        contract=contract,
        contract_path=str(args.contract),
        qualification_contract=qual_doc,
        approval=validation["authorization"],
        recovery_execution=validation["recovery_execution"],
        source_equivalence=validation["source_equivalence"],
        qualification_result_artifact=inputs["qualification_result_artifact"],
        packages=inputs["packages"],
        suite_results=inputs["suite_results"],
        stage_dispositions=plan["dispositions"],
        criterion=inputs.get("criterion"),
        cnpg_records=cnpg_records,
        recovery_record_artifact_name=args.artifact_name,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    require(record["overall_verdict"] == "accepted", record["release_disposition"])
    validate_acceptance_record(record)
    return record


def _cmd_extract_package(args: argparse.Namespace) -> dict[str, Any]:
    contract = load_recovery_contract(args.contract)
    pkg_spec = next((p for p in contract["packages"] if p["platform"] == args.platform), None)
    require(pkg_spec is not None, f"recovery contract does not pin package for {args.platform}")
    verify_zip(args.package_wrapper, pkg_spec["artifact_sha256"])
    suffix = ".zip" if args.platform == "windows-amd64" else ".tar.gz"
    with zipfile.ZipFile(args.package_wrapper) as archive:
        names = [n for n in archive.namelist() if n.endswith(suffix) and not n.endswith("/")]
        require(len(names) == 1, f"{args.platform} artifact must contain exactly one {suffix} package")
        data = archive.read(names[0])
    require(digest(data) == pkg_spec["package_sha256"], f"{args.platform} release package checksum mismatch")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    package_path = args.output_dir / Path(names[0]).name
    package_path.write_bytes(data)
    identity = release_evidence.archive_identity(package_path)
    require(
        isinstance(identity, dict)
        and identity.get("candidate_commit") == contract["runtime_candidate_commit"],
        f"{args.platform} package candidate_commit does not match frozen runtime candidate",
    )
    _verify_package_contract_identity(contract, identity, args.platform)
    payload_manifest = release_evidence.archive_payload_manifest(package_path)
    leaked = [
        item["path"]
        for item in payload_manifest["files"]
        if "deferred" in item["path"].lower() or item["path"].endswith(".orig")
    ]
    require(not leaked, f"{args.platform} package contains unexpected leaked files: {leaked}")
    return {
        "status": "verified",
        "platform": args.platform,
        "package_path": str(package_path),
        "artifact_sha256": pkg_spec["artifact_sha256"],
        "package_sha256": pkg_spec["package_sha256"],
        "candidate_commit": identity["candidate_commit"],
    }


def _cmd_contract_hash(args: argparse.Namespace) -> dict[str, Any]:
    doc = read_json(args.contract)
    return {"contract_sha256": approval_contract_sha256(doc)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_hash = sub.add_parser("contract-hash", help="Compute canonical approval contract SHA-256")
    p_hash.add_argument("--contract", type=Path, required=True)

    p_val = sub.add_parser("validate-contract", help="Validate a v2 or historical v0.110.0 recovery contract")
    p_val.add_argument("--contract", type=Path, required=True)

    p_plan = sub.add_parser("plan", help="Compute a non-executing recovery plan (dry-run)")
    p_plan.add_argument("--contract", type=Path, required=True)
    p_plan.add_argument("--qualification-contract", type=Path)
    p_plan.add_argument("--stage-statuses", type=Path)
    p_plan.add_argument("--recovery-commit")
    p_plan.add_argument("--verify-git", action="store_true")
    p_plan.add_argument("--assume-unaffected-passed", action="store_true", help="Preview-only: treat stages absent from --stage-statuses as passed")
    p_plan.add_argument("--output", type=Path)

    p_pkg = sub.add_parser("extract-package", help="Verify and extract a pinned original release package")
    p_pkg.add_argument("--contract", type=Path, required=True)
    p_pkg.add_argument("--platform", choices=OFFICIAL_PLATFORMS, required=True)
    p_pkg.add_argument("--package-wrapper", type=Path, required=True)
    p_pkg.add_argument("--output-dir", type=Path, required=True)

    p_cnpg = sub.add_parser("verify-cnpg", help="Verify a non-publishing CNPG recovery image build")
    p_cnpg.add_argument("--contract", type=Path, required=True)
    p_cnpg.add_argument("--platform", choices=CNPG_PLATFORMS, required=True)
    p_cnpg.add_argument("--package-wrapper", type=Path, required=True)
    p_cnpg.add_argument("--image-inspect", type=Path, required=True)
    p_cnpg.add_argument("--image-payload", type=Path, required=True)
    p_cnpg.add_argument("--recovery-run-json", type=Path, required=True)
    p_cnpg.add_argument("--recovery-commit", required=True)
    p_cnpg.add_argument("--local-tag", required=True)
    p_cnpg.add_argument("--output-dir", type=Path, required=True)
    p_cnpg.add_argument("--output", type=Path, required=True)

    p_val_app = sub.add_parser("verify-approval", help="Verify source run, artifacts, admin approval, and equivalence")
    p_val_app.add_argument("--contract", type=Path, required=True)
    p_val_app.add_argument("--source-run-json", type=Path, required=True)
    p_val_app.add_argument("--source-artifacts-json", type=Path, required=True)
    p_val_app.add_argument("--source-jobs-json", type=Path)
    p_val_app.add_argument("--approval-comment-json", type=Path, required=True)
    p_val_app.add_argument("--approval-permission-json", type=Path, required=True)
    p_val_app.add_argument("--recovery-run-json", type=Path, required=True)
    p_val_app.add_argument("--recovery-commit", required=True)
    p_val_app.add_argument("--output", type=Path)

    p_replay = sub.add_parser("replay", help="Deterministically replay machine-readable execution count")
    p_replay.add_argument("--contract", type=Path, required=True)
    p_replay.add_argument("--qualification-contract", type=Path)
    p_replay.add_argument("--suite-id", required=True)
    p_replay.add_argument("--result-file", type=Path, required=True)
    p_replay.add_argument("--log-file", type=Path, required=True)
    p_replay.add_argument("--measurement-file", type=Path)
    p_replay.add_argument("--expected-result-sha256")
    p_replay.add_argument("--expected-log-sha256")
    p_replay.add_argument("--expected-measurement-sha256")
    p_replay.add_argument("--output-dir", type=Path, required=True)

    p_fin = sub.add_parser("finalize", help="Emit v2 final acceptance record")
    p_fin.add_argument("--contract", type=Path, required=True)
    p_fin.add_argument("--qualification-contract", type=Path)
    p_fin.add_argument("--validation-record", type=Path, required=True)
    p_fin.add_argument("--plan-record", type=Path, required=True)
    p_fin.add_argument("--inputs-json", type=Path, required=True)
    p_fin.add_argument("--cnpg-record", type=Path, action="append")
    p_fin.add_argument("--artifact-name", default="qualification-recovery-acceptance")
    p_fin.add_argument("--output", type=Path, required=True)

    p_acc = sub.add_parser("validate-acceptance", help="Validate a v2 acceptance record for #1784 publication")
    p_acc.add_argument("--acceptance", type=Path, required=True)
    p_acc.add_argument("--expected-version")
    p_acc.add_argument("--expected-candidate")
    p_acc.add_argument("--expected-intended")
    p_acc.add_argument("--expected-source-run-id", type=int)
    p_acc.add_argument("--expected-source-run-attempt", type=int)
    p_acc.add_argument("--expected-evidence-sha256")
    p_acc.add_argument("--expected-recovery-contract-sha256")
    p_acc.add_argument("--result-artifact-id", type=int)
    p_acc.add_argument("--result-artifact-sha256")
    p_acc.add_argument("--output-entry", type=Path)

    args = parser.parse_args(argv)
    try:
        if args.command == "contract-hash":
            out = _cmd_contract_hash(args)
        elif args.command == "validate-contract":
            out = _cmd_validate_contract(args)
        elif args.command == "plan":
            out = _cmd_plan(args)
        elif args.command == "extract-package":
            out = _cmd_extract_package(args)
        elif args.command == "verify-cnpg":
            out = _cmd_verify_cnpg(args)
        elif args.command == "verify-approval":
            out = _cmd_verify_approval(args)
        elif args.command == "replay":
            out = _cmd_replay(args)
        elif args.command == "finalize":
            out = _cmd_finalize(args)
        else:
            out = _cmd_validate_acceptance(args)
        print(json.dumps(out, indent=2))
        return 0
    except (OSError, ValueError, KeyError, json.JSONDecodeError, zipfile.BadZipFile, tarfile.TarError, subprocess.CalledProcessError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
