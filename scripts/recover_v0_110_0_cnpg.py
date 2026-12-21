#!/usr/bin/env python3
"""Targeted CNPG qualification recovery for v0.110.0 run 50874873675 attempt 1.

Reuses the verified 49-suite runtime qualification, 113 Criterion comparisons,
S1, PGXN preflight, ASan, and platform packages from run 50874873675 without
rerunning any runtime tests or benchmarks, and executes only the two missing
non-publishing hosted CNPG AMD64/ARM64 payload-verification builds using the
#1773 copy-only inspection fix.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

if __package__:
    from . import recover_v0_110_0_release as prior
    from . import release_evidence
    from . import v0_108_3_release_gate as shared_gate
else:
    import recover_v0_110_0_release as prior
    import release_evidence
    import v0_108_3_release_gate as shared_gate


ROOT = Path(__file__).resolve().parents[1]
RECOVERY_WORKFLOW = ".github/workflows/v0-110-0-cnpg-recovery.yml"
SOURCE_RUN_ID = 50874873675
SOURCE_RUN_ATTEMPT = 1
SOURCE_CANDIDATE_COMMIT = "e8ca5818536b8e9de1c01625ba126c7cdf77432d"
APPROVAL_COMMENT_ID = 7927350773
RECOVERY_TOOLING_COMMIT = "9262c298980e30fe3abf99a56c7276223cf11062"
INTENDED_RELEASE_COMMIT = "9262c298980e30fe3abf99a56c7276223cf11062"
# Intervening non-runtime main commit (Dependabot #1779: action-gh-release 3.0.5 -> 3.0.6).
RECOVERY_BASE_COMMIT = "9c6cfdc57dd2f08666d25a8bca1dc9e406fccc33"
APPROVED_INTERVENING_PATHS = {".github/workflows/release.yml"}
EXPECTED_RELEASE_EVIDENCE_SHA256 = "5296fbb011058deac6af554045d05d31b98d1afe361af010f7f46ea9a1b22a48"
EXPECTED_CNPG_PAYLOAD_FILES = 158
EXPECTED_PGXN_ARCHIVE_SHA256 = "b4d06da3eb3e962faaac9f2eaf67d54492c690d14b9721b2a6e56eedd2ff7e2a"
EXPECTED_PGXN_ARCHIVE_BYTES = 23053660
EXPECTED_SUITE_COUNT = 49
EXPECTED_CRITERION_COUNT = 113
EXPECTED_PGXN_CASES = (
    "archive-build-and-verification",
    "source-build",
    "fresh-install-smoke",
    "published-v0.109.0-upgrade",
    "supported-upgrade-matrix",
    "unsupported-source-and-overlay-containment",
)
ERROR_ASAN_CASES = {
    "e2e_unsafe_boundary_tests::test_worker_error_recovery_clears_postgres_error_stack",
}
APPROVED_CNPG_FIX_PATHS = {
    ".github/workflows/release.yml",
    "scripts/test_release_qualification_parallel.py",
    "scripts/v0_110_0_release_gate.py",
}
APPROVED_CNPG_RECOVERY_PATHS = {
    ".github/workflows/v0-110-0-cnpg-recovery.yml",
    "scripts/recover_v0_110_0_cnpg.py",
    "scripts/test_recover_v0_110_0_cnpg.py",
    "scripts/v0_110_0_release_gate.py",
    "tests/release/v0.110.0-cnpg-recovery.json",
}
REQUIRED_ROLES = (
    "aggregate-evidence",
    "criterion-diff-operators",
    "criterion-refresh-bench",
    "s1-release-evidence",
    "pgxn-source-preflight",
    "unsafe-asan",
    "window-suite",
    "polling-suite",
)

require = prior.require
read_json = prior.read_json
digest = prior.digest
file_digest = prior.file_digest
approval_contract_sha256 = prior.approval_contract_sha256
artifact_for = prior.artifact_for
package_spec = prior.package_spec
verify_zip = prior.verify_zip
extract_zip = prior.extract_zip
extract_package = prior.extract_package
verify_source_metadata = prior.verify_source_metadata
read_docker_image_inspection = prior.read_docker_image_inspection


def recovery_manifest(path: Path) -> dict:
    value = read_json(path)
    source = value.get("source_run", {})
    require(value.get("schema_version") == 1 and value.get("release_version") == "0.110.0",
            "unsupported CNPG recovery contract")
    require(source.get("repository") == "trickle-labs/pg-trickle"
            and source.get("repository_id") == 1164857056
            and source.get("workflow_id") == 237646172
            and source.get("workflow_path") == ".github/workflows/release.yml"
            and source.get("run_id") == SOURCE_RUN_ID
            and source.get("run_attempt") == SOURCE_RUN_ATTEMPT
            and source.get("event") == "workflow_dispatch"
            and source.get("conclusion") == "failure"
            and source.get("candidate_commit") == SOURCE_CANDIDATE_COMMIT,
            "CNPG recovery is restricted to run 50874873675 attempt 1 and candidate e8ca5818")
    require(value.get("recovery_tooling_commit") == RECOVERY_TOOLING_COMMIT
            and value.get("intended_release_commit") == INTENDED_RELEASE_COMMIT,
            "recovery tooling or intended release commit is not the approved #1773 revision")
    authorization = value.get("authorization", {})
    require(authorization.get("issue") == 1755
            and authorization.get("approval_comment_id") == APPROVAL_COMMENT_ID
            and type(authorization.get("approval_comment_id")) is int
            and authorization.get("approved_by") == "grove"
            and authorization.get("approved_permission") == "admin"
            and authorization.get("contract_sha256") == approval_contract_sha256(value)
            and authorization.get("preserves_runtime_candidate") is True
            and authorization.get("allows_new_test_execution") is False
            and authorization.get("allows_criterion_reexecution") is False
            and authorization.get("allows_publication") is False,
            "CNPG recovery authorization contract is invalid or broadens scope")
    artifacts = value.get("artifacts")
    require(isinstance(artifacts, list) and artifacts, "recovery artifacts are missing")
    ids = [item.get("id") for item in artifacts if isinstance(item, dict)]
    require(len(ids) == len(artifacts) and len(ids) == len(set(ids)),
            "recovery artifact ids are missing, malformed, or duplicated")
    require(all(isinstance(item.get("name"), str) and item["name"]
                and re.fullmatch(r"[0-9a-f]{64}", item.get("sha256", ""))
                for item in artifacts), "recovery artifact name or digest is malformed")
    roles = [item.get("role") for item in artifacts]
    for role in REQUIRED_ROLES:
        require(roles.count(role) == 1, f"recovery contract must pin exactly one {role} artifact")
    require(roles.count("release-package") == 4,
            "recovery contract must pin all four official platform packages")
    require({item.get("platform") for item in artifacts if item.get("role") == "release-package"}
            == {"linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64"},
            "recovery contract must cover all four official platforms")
    require(artifact_for(value, "aggregate-evidence").get("release_evidence_sha256")
            == EXPECTED_RELEASE_EVIDENCE_SHA256,
            "original RELEASE-EVIDENCE.json pin differs from run 50874873675")
    pgxn_pin = artifact_for(value, "pgxn-source-preflight")
    require(pgxn_pin.get("pgxn_archive_sha256") == EXPECTED_PGXN_ARCHIVE_SHA256
            and pgxn_pin.get("pgxn_archive_bytes") == EXPECTED_PGXN_ARCHIVE_BYTES,
            "PGXN archive pin differs from run 50874873675")
    require(set(value.get("cnpg_platforms", [])) == {"linux/amd64", "linux/arm64"}
            and len(value.get("cnpg_platforms", [])) == 2,
            "both supported CNPG architectures are required")
    require(value.get("expected_cnpg_payload_files") == EXPECTED_CNPG_PAYLOAD_FILES,
            "expected CNPG payload inventory must be 158 files")
    return value


def verify_maintainer_approval(manifest: dict, comment: dict, permission: dict) -> dict:
    authorization = manifest["authorization"]
    comment_id = authorization.get("approval_comment_id")
    require(isinstance(comment_id, int) and not isinstance(comment_id, bool) and comment_id > 0,
            "explicit maintainer approval comment id is not bound in the recovery contract")
    comment_user = comment.get("user")
    require(isinstance(comment_user, dict) and isinstance(permission, dict),
            "maintainer approval comment or permission metadata is missing")
    body = comment.get("body", "")
    user = permission.get("user", {})
    contract_sha256 = authorization["contract_sha256"]
    require(comment.get("id") == comment_id
            and isinstance(comment.get("issue_url"), str)
            and comment["issue_url"].endswith(f"/issues/{authorization['issue']}")
            and comment_user.get("login") == authorization["approved_by"]
            and isinstance(user, dict) and user.get("login") == authorization["approved_by"]
            and permission.get("permission") == "admin"
            and isinstance(body, str)
            and "explicitly approved" in body
            and str(manifest["source_run"]["run_id"]) in body
            and re.search(rf"\battempt\s+`?{manifest['source_run']['run_attempt']}`?\b", body) is not None
            and manifest["source_run"]["candidate_commit"] in body
            and manifest["intended_release_commit"] in body
            and f"Recovery contract SHA-256: `{contract_sha256}`" in body
            and "does not authorize any release tag" in body,
            "the exact maintainer approval for this CNPG recovery contract is missing or inconsistent")
    return {
        "issue": authorization["issue"],
        "comment_id": comment["id"],
        "approved_by": comment_user["login"],
        "approved_permission": permission["permission"],
        "contract_sha256": contract_sha256,
        "created_at": comment["created_at"],
        "body_sha256": digest(body.encode("utf-8")),
    }


def verify_recovery_run(manifest: dict, run: dict, commit: str) -> dict:
    require(re.fullmatch(r"[0-9a-f]{40}", commit) is not None, "recovery commit is not a full SHA")
    repository = run.get("repository")
    head_repository = run.get("head_repository")
    require(isinstance(repository, dict) and isinstance(head_repository, dict)
            and run.get("id") != manifest["source_run"]["run_id"]
            and run.get("path") == RECOVERY_WORKFLOW
            and run.get("event") == "workflow_dispatch"
            and run.get("head_sha") == commit
            and run.get("head_branch") == "main"
            and run.get("status") == "in_progress"
            and run.get("conclusion") is None
            and repository.get("full_name") == manifest["source_run"]["repository"]
            and head_repository.get("full_name") == manifest["source_run"]["repository"]
            and repository.get("id") == manifest["source_run"].get("repository_id"),
            "CNPG recovery is not running from the approved main workflow revision")
    require(isinstance(run.get("run_attempt"), int) and run["run_attempt"] > 0,
            "CNPG recovery workflow attempt is invalid")
    return {
        "repository": manifest["source_run"]["repository"],
        "workflow_path": RECOVERY_WORKFLOW,
        "run_id": run["id"],
        "run_attempt": run["run_attempt"],
        "event": run["event"],
        "implementation_commit": commit,
    }


def verify_tooling_only_revision(candidate: str, tooling_commit: str, recovery_commit: str) -> dict:
    fix_changed = subprocess.run(
        ["git", "diff", "--name-only", candidate, tooling_commit], cwd=ROOT,
        text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    require(set(fix_changed) == APPROVED_CNPG_FIX_PATHS,
            f"PR #1773 diff contains unexpected or missing changes: {sorted(set(fix_changed) ^ APPROVED_CNPG_FIX_PATHS)}")
    intervening_changed = subprocess.run(
        ["git", "diff", "--name-only", tooling_commit, RECOVERY_BASE_COMMIT], cwd=ROOT,
        text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    require(set(intervening_changed) == APPROVED_INTERVENING_PATHS,
            f"intervening main commit #1779 diff unexpected: {sorted(set(intervening_changed) ^ APPROVED_INTERVENING_PATHS)}")
    is_ancestor = subprocess.run(
        ["git", "merge-base", "--is-ancestor", RECOVERY_BASE_COMMIT, recovery_commit], cwd=ROOT,
        check=False,
    ).returncode == 0
    require(is_ancestor, "recovery implementation commit does not descend from recovery base commit")
    recovery_changed = subprocess.run(
        ["git", "diff", "--name-only", RECOVERY_BASE_COMMIT, recovery_commit], cwd=ROOT,
        text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    unexpected = set(recovery_changed) - APPROVED_CNPG_RECOVERY_PATHS
    require(not unexpected,
            f"recovery revision modifies unapproved runtime or build-input paths: {sorted(unexpected)}")
    return {
        "candidate_to_tooling_paths": sorted(fix_changed),
        "intervening_main_commit": RECOVERY_BASE_COMMIT,
        "intervening_main_paths": sorted(intervening_changed),
        "base_to_recovery_paths": sorted(recovery_changed),
        "runtime_and_packaging_inputs_unchanged": True,
    }


def verify_pgxn_preflight(manifest: dict, archive_path: Path) -> dict:
    spec = artifact_for(manifest, "pgxn-source-preflight")
    verify_zip(archive_path, spec["sha256"])
    with zipfile.ZipFile(archive_path) as z:
        raw = z.read("raw/pgxn-source-preflight.json")
        require(digest(raw) == spec["raw_sha256"], "PGXN preflight raw report checksum mismatch")
        doc = json.loads(raw)
        result_doc = json.loads(z.read("results/pgxn-source-preflight.json"))
    require(doc.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
            and result_doc.get("status") == "passed"
            and result_doc.get("executed_tests") == len(EXPECTED_PGXN_CASES),
            "PGXN preflight belongs to another candidate or did not pass all 6 cases")
    pgxn_archive = doc.get("pgxn_archive", {})
    require(pgxn_archive.get("path") == "pg_trickle-0.110.0.zip"
            and pgxn_archive.get("bytes") == spec["pgxn_archive_bytes"]
            and pgxn_archive.get("sha256") == spec["pgxn_archive_sha256"],
            "PGXN archive identity differs from run 50874873675")
    raw_cases = doc.get("cases", [])
    require(isinstance(raw_cases, list) and len(raw_cases) == len(EXPECTED_PGXN_CASES),
            "PGXN preflight case count differs from expected 6 cases")
    cases: dict[str, str | None] = {}
    for item in raw_cases:
        require(isinstance(item, dict), "PGXN preflight case entry is malformed")
        case_id = item.get("id") or item.get("name")
        require(isinstance(case_id, str) and case_id and case_id not in cases,
                f"PGXN preflight contains missing or duplicate case id: {case_id!r}")
        cases[case_id] = item.get("status")
    require(set(cases) == set(EXPECTED_PGXN_CASES) and all(v == "passed" for v in cases.values()),
            "PGXN preflight is missing or failed required cases")
    payload_files = doc.get("source_install_payload", {}).get("files", [])
    require(len(payload_files) == manifest["expected_cnpg_payload_files"],
            "PGXN source install payload count differs from expected 158 files")
    return {
        "artifact_id": spec["id"],
        "artifact_sha256": spec["sha256"],
        "raw_sha256": spec["raw_sha256"],
        "pgxn_archive": pgxn_archive,
        "cases_passed": len(cases),
        "source_install_payload_files": len(payload_files),
        "reexecuted": False,
    }


def verify_unsafe_asan(manifest: dict, archive_path: Path) -> dict:
    spec = artifact_for(manifest, "unsafe-asan")
    verify_zip(archive_path, spec["sha256"])
    with zipfile.ZipFile(archive_path) as z:
        log = z.read("unsafe-asan/workloads.log").decode("utf-8", errors="replace")
    qual108 = read_json(ROOT / "tests/release/v0.108.0-qualification.json")
    required = set(qual108["instrumented_qualification"]["required_cases"]) | ERROR_ASAN_CASES
    missing = shared_gate.unsafe_asan.missing_unsafe_asan_cases(log, required)
    require(not missing, f"unsafe-boundary ASan cases missing or not passed: {missing}")
    summaries = re.findall(r"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored;", log)
    require(bool(summaries)
            and all(outcome == "ok" and int(failed) == 0 and int(ignored) == 0
                    for outcome, _, failed, ignored in summaries)
            and int(summaries[-1][1]) == 13,
            "unsafe-boundary ASan log does not confirm 13 passed, 0 failed, 0 ignored with no failures")
    return {
        "artifact_id": spec["id"],
        "artifact_sha256": spec["sha256"],
        "required_cases": len(required),
        "passed_tests": int(summaries[-1][1]),
        "failed_tests": 0,
        "reexecuted": False,
    }


def verify_original_release_evidence(manifest: dict, qlogs: Path) -> dict:
    spec = artifact_for(manifest, "aggregate-evidence")
    evidence_path = qlogs / "RELEASE-EVIDENCE.json"
    require(evidence_path.is_file()
            and file_digest(evidence_path) == spec["release_evidence_sha256"],
            "original RELEASE-EVIDENCE.json is missing or has a mismatched checksum")
    doc = read_json(evidence_path)
    source = manifest["source_run"]
    require(doc.get("status") == "passed"
            and doc.get("candidate_commit") == source["candidate_commit"]
            and not doc.get("missing_required_suites")
            and not doc.get("incomplete_required_suites"),
            "original RELEASE-EVIDENCE.json did not pass cleanly for candidate e8ca5818")
    contract = read_json(ROOT / "tests/release/v0.110.0-qualification.json")
    expected_ids = {item["id"] for item in contract["required_suites"]}
    executed = doc.get("executed_suites", [])
    require(len(doc.get("required_suites", [])) == EXPECTED_SUITE_COUNT
            and set(doc["required_suites"]) == expected_ids
            and len(executed) == EXPECTED_SUITE_COUNT
            and {item.get("suite_id") for item in executed if isinstance(item, dict)} == expected_ids
            and all(isinstance(item, dict) and item.get("status") == "passed" for item in executed),
            "original RELEASE-EVIDENCE.json does not contain passing results for all 49 required suites")
    expected_pkgs = {
        item["platform"]: item["package_sha256"]
        for item in manifest["artifacts"] if item.get("role") == "release-package"
    }
    actual_pkgs = {
        item.get("artifact_id"): item.get("sha256")
        for item in doc.get("artifacts", []) if isinstance(item, dict)
    }
    require(actual_pkgs == expected_pkgs,
            "original RELEASE-EVIDENCE.json package digests differ from the pinned packages")
    timings_dir = qlogs / "timings"
    timing_paths = sorted(timings_dir.glob("*.json")) if timings_dir.is_dir() else []
    require(bool(timing_paths), "aggregate timing directory is missing or empty")
    for timing_path in timing_paths:
        timing = read_json(timing_path)
        require(timing.get("candidate_commit") == source["candidate_commit"],
                f"aggregate timing {timing_path.name} belongs to another candidate")
        if timing.get("github_run_id") is not None:
            require(str(timing["github_run_id"]) == str(source["run_id"])
                    and str(timing.get("github_run_attempt")) == str(source["run_attempt"]),
                    f"aggregate timing {timing_path.name} belongs to another run attempt")
        else:
            require(timing_path.name in {"field--field-regressions.json", "unsafe-asan--unsafe-asan.json"},
                    f"aggregate timing {timing_path.name} lacks run provenance")
    suite_dispositions = [{
        "suite_id": item["suite_id"],
        "status": item["status"],
        "executed_tests": item.get("executed_tests"),
        "selected_case_count": len(item.get("selected_cases", [])),
    } for item in sorted(executed, key=lambda entry: entry["suite_id"])]
    return {
        "status": doc["status"],
        "path": "qualification-logs/RELEASE-EVIDENCE.json",
        "sha256": file_digest(evidence_path),
        "candidate_commit": doc["candidate_commit"],
        "required_suite_count": len(doc["required_suites"]),
        "executed_suite_count": len(executed),
        "suite_dispositions": suite_dispositions,
        "performance_budgets": doc.get("performance_budgets"),
    }


def run_revalidation(args: argparse.Namespace) -> dict:
    require(sys.version_info >= (3, 12), "recovery requires Python 3.12 or newer")
    manifest = recovery_manifest(args.manifest)
    source_run = read_json(args.source_run_json)
    artifact_index = read_json(args.source_artifacts_json)
    verified = verify_source_metadata(manifest, source_run, artifact_index)
    if args.local_preview:
        require(args.recovery_run_json is None, "local preview cannot claim a GitHub workflow run")
        approval = {
            "mode": "local-preview",
            "issue": manifest["authorization"]["issue"],
            "contract_sha256": manifest["authorization"]["contract_sha256"],
            "approval_comment_id": manifest["authorization"].get("approval_comment_id"),
        }
        execution = {"mode": "local-preview", "base_commit": args.recovery_commit,
                     "run_id": None, "run_attempt": None}
    else:
        require(args.recovery_run_json is not None, "hosted recovery requires current workflow metadata")
        require(args.approval_comment_json is not None and args.approval_permission_json is not None,
                "hosted recovery requires exact maintainer approval comment and permission metadata")
        approval = verify_maintainer_approval(
            manifest, read_json(args.approval_comment_json), read_json(args.approval_permission_json)
        )
        approval["comment_response_sha256"] = file_digest(args.approval_comment_json)
        approval["permission_response_sha256"] = file_digest(args.approval_permission_json)
        execution = verify_recovery_run(manifest, read_json(args.recovery_run_json), args.recovery_commit)

    sources: dict[str, Path] = {}
    for spec in manifest["artifacts"]:
        path = args.input_dir / f"{spec['id']}.zip"
        verify_zip(path, spec["sha256"])
        key = spec["platform"] if spec.get("role") == "release-package" else spec["role"]
        sources[key] = path

    output = args.output_dir.resolve()
    require(not output.exists() or not any(output.iterdir()), "recovery output directory must be empty")
    output.mkdir(parents=True, exist_ok=True)
    source_dir = output / "source"
    for spec in manifest["artifacts"]:
        key = spec["platform"] if spec.get("role") == "release-package" else spec["role"]
        target = source_dir / f"{spec['id']}.zip"
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(sources[key], target)

    qlogs = output / "qualification-logs"
    extract_zip(sources["aggregate-evidence"], qlogs)
    release_manifest = verify_original_release_evidence(manifest, qlogs)
    package_dir = output / "release-artifacts"
    packages = [extract_package(manifest, platform, sources[platform], package_dir)
                for platform in ("linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64")]
    criterion = prior.verify_criterion(manifest, sources, sources["aggregate-evidence"], qlogs)
    require(sum(item["compared_benchmarks"] for item in criterion) == EXPECTED_CRITERION_COUNT,
            "preserved Criterion comparisons must total 113")
    s1 = prior.verify_s1(manifest, sources["s1-release-evidence"], output / "s1-checked")
    pgxn = verify_pgxn_preflight(manifest, sources["pgxn-source-preflight"])
    asan = verify_unsafe_asan(manifest, sources["unsafe-asan"])
    diff_audit = verify_tooling_only_revision(
        manifest["source_run"]["candidate_commit"],
        manifest["recovery_tooling_commit"],
        args.recovery_commit,
    )
    package_records = [
        {**item, "package_path": Path(item["package_path"]).relative_to(output).as_posix()}
        for item in packages
    ]
    for name, src in (("source-run.json", args.source_run_json),
                      ("source-artifacts.json", args.source_artifacts_json),
                      ("approval-comment.json", args.approval_comment_json),
                      ("approval-permission.json", args.approval_permission_json),
                      ("recovery-run.json", args.recovery_run_json)):
        if src is not None:
            (output / name).write_bytes(src.read_bytes())

    record = {
        "schema_version": 1,
        "status": "passed",
        "local_preview": args.local_preview,
        "execution_type": "targeted-cnpg-recovery-revalidation",
        "new_runtime_tests_executed": False,
        "authorization": approval,
        "source_run": manifest["source_run"],
        "recovery_tooling_commit": manifest["recovery_tooling_commit"],
        "intended_release_commit": manifest["intended_release_commit"],
        "recovery_execution": execution,
        "recovery_contract_sha256": file_digest(args.manifest),
        "diff_audit": diff_audit,
        "source_artifacts": [
            {"id": item["id"], "name": item["name"], "sha256": item["sha256"],
             "verified_api_run_id": verified[item["id"]]["workflow_run"]["id"]}
            for item in manifest["artifacts"]
        ],
        "criterion": {"policy": manifest["criterion_policy"], "comparisons": criterion, "reexecuted": False},
        "s1": s1,
        "pgxn_preflight": pgxn,
        "unsafe_asan": asan,
        "packages": package_records,
        "release_evidence": release_manifest,
    }
    (output / "CNPG-RECOVERY-REVALIDATION.json").write_text(
        json.dumps(record, indent=2) + "\n", encoding="utf-8"
    )
    return record


def verify_package_command(args: argparse.Namespace) -> dict:
    manifest = recovery_manifest(args.manifest)
    verified = verify_source_metadata(manifest, read_json(args.source_run_json), read_json(args.source_artifacts_json))
    package = extract_package(manifest, args.platform, args.package_wrapper, args.output_dir)
    package["status"] = "passed"
    package["verified_api_run_id"] = verified[package["artifact_id"]]["workflow_run"]["id"]
    package["package_path"] = str(package["package_path"])
    args.output.write_text(json.dumps(package, indent=2) + "\n", encoding="utf-8")
    return package


def verify_cnpg(args: argparse.Namespace) -> dict:
    manifest = recovery_manifest(args.manifest)
    verified = verify_source_metadata(manifest, read_json(args.source_run_json), read_json(args.source_artifacts_json))
    package_platform = args.platform.replace("linux/", "linux-")
    package = extract_package(manifest, package_platform, args.package_wrapper, args.output_dir / "package")
    image = read_docker_image_inspection(args.image_inspect)
    labels = (image.get("Config") or {}).get("Labels") or {}
    require(f"{image.get('Os')}/{image.get('Architecture')}" == args.platform
            and re.fullmatch(r"sha256:[0-9a-f]{64}", image.get("Id", "")) is not None
            and labels.get("org.opencontainers.image.version") == "0.110.0"
            and labels.get("org.opencontainers.image.source") == "https://github.com/trickle-labs/pg-trickle",
            "CNPG image platform, immutable identity, or labels are invalid")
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
    require(len(expected) == manifest["expected_cnpg_payload_files"],
            f"expected {manifest['expected_cnpg_payload_files']} CNPG payload files, package has {len(expected)}")
    observed = {}
    for relative in sorted(expected):
        path = args.image_payload / relative
        require(path.is_file(), f"CNPG image is missing package payload {relative}")
        observed[relative] = file_digest(path)
    actual_files = sorted(path.relative_to(args.image_payload).as_posix()
                          for path in args.image_payload.rglob("*") if path.is_file())
    require(actual_files == sorted(expected) and observed == expected,
            "CNPG image payload differs from the original release package")
    execution = verify_recovery_run(manifest, read_json(args.recovery_run_json), args.recovery_commit)
    record = {
        "schema_version": 1,
        "status": "passed",
        "platform": args.platform,
        "candidate_commit": manifest["source_run"]["candidate_commit"],
        "recovery_tooling_commit": manifest["recovery_tooling_commit"],
        "intended_release_commit": manifest["intended_release_commit"],
        "recovery_execution": execution,
        "package": {
            "artifact_id": package["artifact_id"],
            "artifact_name": package["artifact_name"],
            "artifact_sha256": package["artifact_sha256"],
            "package_sha256": package["package_sha256"],
            "candidate_identity": package["candidate_identity"],
            "verified_api_run_id": verified[package["artifact_id"]]["workflow_run"]["id"],
        },
        "image": {
            "id": image["Id"],
            "platform": args.platform,
            "local_tag": args.local_tag,
            "published": False,
            "push_performed": False,
            "payload_sha256": release_evidence.canonical_digest(observed),
            "payload_files": len(observed),
            "dockerfile_sha256": file_digest(ROOT / "cnpg/Dockerfile.ext"),
            "labels": labels,
        },
    }
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def finalize(args: argparse.Namespace) -> dict:
    manifest = recovery_manifest(args.manifest)
    revalidation = read_json(args.revalidation_record)
    execution = verify_recovery_run(manifest, read_json(args.recovery_run_json), args.recovery_commit)
    require(revalidation.get("status") == "passed"
            and revalidation.get("local_preview") is False
            and revalidation.get("new_runtime_tests_executed") is False
            and revalidation.get("source_run") == manifest["source_run"]
            and revalidation.get("recovery_execution") == execution
            and revalidation.get("recovery_contract_sha256") == file_digest(args.manifest)
            and revalidation.get("recovery_tooling_commit") == manifest["recovery_tooling_commit"]
            and revalidation.get("intended_release_commit") == manifest["intended_release_commit"],
            "revalidation is not bound to this hosted CNPG recovery run and contract")
    approval = revalidation.get("authorization", {})
    comment_id = approval.get("comment_id")
    require(approval.get("issue") == manifest["authorization"]["issue"]
            and comment_id == manifest["authorization"]["approval_comment_id"]
            and isinstance(comment_id, int) and not isinstance(comment_id, bool) and comment_id > 0
            and approval.get("approved_by") == manifest["authorization"]["approved_by"]
            and approval.get("approved_permission") == "admin"
            and approval.get("contract_sha256") == approval_contract_sha256(manifest)
            and re.fullmatch(r"[0-9a-f]{64}", approval.get("body_sha256", "")) is not None,
            "revalidation does not carry the approved maintainer authorization")
    cnpg = [read_json(path) for path in args.cnpg_record]
    require(len(cnpg) == len(manifest["cnpg_platforms"])
            and {item.get("platform") for item in cnpg} == set(manifest["cnpg_platforms"]),
            "CNPG AMD64 and ARM64 results are incomplete or duplicated")
    packages = {item["platform"]: item for item in revalidation["packages"]}
    for item in cnpg:
        image_info = item.get("image", {})
        require(item.get("status") == "passed"
                and item.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
                and item.get("recovery_tooling_commit") == manifest["recovery_tooling_commit"]
                and item.get("intended_release_commit") == manifest["intended_release_commit"]
                and item.get("recovery_execution") == execution
                and image_info.get("published") is False
                and image_info.get("push_performed") is False
                and image_info.get("platform") == item.get("platform")
                and re.fullmatch(r"sha256:[0-9a-f]{64}", image_info.get("id", "")) is not None
                and re.fullmatch(r"[0-9a-f]{64}", image_info.get("payload_sha256", "")) is not None
                and image_info.get("payload_files") == manifest["expected_cnpg_payload_files"],
                "CNPG evidence failed, pushed, lost payload files, or belongs to another recovery")
        package = packages[item["platform"].replace("linux/", "linux-")]
        require(item.get("package", {}).get("artifact_id") == package["artifact_id"]
                and item.get("package", {}).get("artifact_sha256") == package["artifact_sha256"]
                and item.get("package", {}).get("package_sha256") == package["package_sha256"],
                "CNPG image was not built from its verified original package")
    require(revalidation["release_evidence"]["status"] == "passed"
            and revalidation["release_evidence"]["sha256"] == EXPECTED_RELEASE_EVIDENCE_SHA256
            and revalidation["release_evidence"]["candidate_commit"] == manifest["source_run"]["candidate_commit"]
            and revalidation["release_evidence"]["required_suite_count"] == EXPECTED_SUITE_COUNT
            and revalidation["release_evidence"]["executed_suite_count"] == EXPECTED_SUITE_COUNT
            and sum(x["compared_benchmarks"] for x in revalidation["criterion"]["comparisons"]) == EXPECTED_CRITERION_COUNT
            and revalidation["criterion"]["reexecuted"] is False
            and revalidation["s1"].get("s1_result") in {"PASS", "PASS_OWNER_APPROVED_FLOOR"}
            and revalidation["s1"].get("reexecuted") is False
            and revalidation["pgxn_preflight"]["cases_passed"] == len(EXPECTED_PGXN_CASES)
            and revalidation["pgxn_preflight"].get("source_install_payload_files") == manifest["expected_cnpg_payload_files"]
            and revalidation["pgxn_preflight"].get("reexecuted") is False
            and revalidation["unsafe_asan"]["passed_tests"] == 13
            and revalidation["unsafe_asan"]["failed_tests"] == 0
            and revalidation["unsafe_asan"].get("reexecuted") is False,
            "original runtime, Criterion, S1, PGXN, or ASan evidence is incomplete")
    diff_audit = verify_tooling_only_revision(
        manifest["source_run"]["candidate_commit"],
        manifest["recovery_tooling_commit"],
        args.recovery_commit,
    )
    record = {
        "schema_version": 1,
        "status": "passed",
        "release_disposition": "GO — v0.110.0 is qualified and ready to publish",
        "intended_release_sha": manifest["intended_release_commit"],
        "runtime_candidate_sha": manifest["source_run"]["candidate_commit"],
        "recovery_tooling_sha": manifest["recovery_tooling_commit"],
        "recovery_implementation_sha": args.recovery_commit,
        "original_workflow_conclusion": manifest["source_run"]["conclusion"],
        "source_run": manifest["source_run"],
        "recovery_execution": execution,
        "authorization": approval,
        "revalidation_record": {
            "path": args.revalidation_record.name,
            "sha256": file_digest(args.revalidation_record),
        },
        "release_evidence": revalidation["release_evidence"],
        "packages": revalidation["packages"],
        "criterion": revalidation["criterion"],
        "s1": revalidation["s1"],
        "pgxn_preflight": revalidation["pgxn_preflight"],
        "unsafe_asan": revalidation["unsafe_asan"],
        "cnpg_build_only": sorted(cnpg, key=lambda x: x["platform"]),
        "diff_audit": diff_audit,
        "runtime_and_packaging_inputs_unchanged": True,
        "publication_performed": False,
        "artifact_publication_performed": False,
    }
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    recover = sub.add_parser("revalidate")
    recover.add_argument("--manifest", type=Path, required=True)
    recover.add_argument("--source-run-json", type=Path, required=True)
    recover.add_argument("--source-artifacts-json", type=Path, required=True)
    recover.add_argument("--approval-comment-json", type=Path)
    recover.add_argument("--approval-permission-json", type=Path)
    recover.add_argument("--recovery-run-json", type=Path)
    recover.add_argument("--recovery-commit", required=True)
    recover.add_argument("--input-dir", type=Path, required=True)
    recover.add_argument("--output-dir", type=Path, required=True)
    recover.add_argument("--local-preview", action="store_true")
    verify = sub.add_parser("verify-package")
    verify.add_argument("--manifest", type=Path, required=True)
    verify.add_argument("--platform", choices=("linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64"), required=True)
    verify.add_argument("--package-wrapper", type=Path, required=True)
    verify.add_argument("--source-run-json", type=Path, required=True)
    verify.add_argument("--source-artifacts-json", type=Path, required=True)
    verify.add_argument("--output-dir", type=Path, required=True)
    verify.add_argument("--output", type=Path, required=True)
    cnpg = sub.add_parser("cnpg")
    cnpg.add_argument("--manifest", type=Path, required=True)
    cnpg.add_argument("--platform", choices=("linux/amd64", "linux/arm64"), required=True)
    cnpg.add_argument("--package-wrapper", type=Path, required=True)
    cnpg.add_argument("--output-dir", type=Path, required=True)
    cnpg.add_argument("--image-inspect", type=Path, required=True)
    cnpg.add_argument("--image-payload", type=Path, required=True)
    cnpg.add_argument("--source-run-json", type=Path, required=True)
    cnpg.add_argument("--source-artifacts-json", type=Path, required=True)
    cnpg.add_argument("--recovery-run-json", type=Path, required=True)
    cnpg.add_argument("--recovery-commit", required=True)
    cnpg.add_argument("--local-tag", required=True)
    cnpg.add_argument("--output", type=Path, required=True)
    finish = sub.add_parser("finalize")
    finish.add_argument("--manifest", type=Path, required=True)
    finish.add_argument("--revalidation-record", type=Path, required=True)
    finish.add_argument("--recovery-run-json", type=Path, required=True)
    finish.add_argument("--recovery-commit", required=True)
    finish.add_argument("--cnpg-record", type=Path, action="append", required=True)
    finish.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "revalidate":
            result = run_revalidation(args)
            output_path = args.output_dir / "CNPG-RECOVERY-REVALIDATION.json"
        elif args.command == "verify-package":
            result = verify_package_command(args)
            output_path = args.output
        elif args.command == "cnpg":
            result = verify_cnpg(args)
            output_path = args.output
        else:
            result = finalize(args)
            output_path = args.output
        print(json.dumps({"status": result["status"], "record": str(output_path)}))
    except (OSError, ValueError, zipfile.BadZipFile, json.JSONDecodeError, KeyError, subprocess.CalledProcessError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
