#!/usr/bin/env python3
"""Revalidate one approved v0.110.0 run without rerunning its runtime tests."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import shutil
import stat
import subprocess
import sys
import zipfile
from pathlib import Path, PurePosixPath

if __package__:
    from . import release_evidence
    from .run_release_suite import executed_test_count, machine_case_attempts
else:
    import release_evidence
    from run_release_suite import executed_test_count, machine_case_attempts


ROOT = Path(__file__).resolve().parents[1]
RECOVERY_WORKFLOW = ".github/workflows/v0-110-0-evidence-recovery.yml"
APPROVED_EVIDENCE_PATHS = {
    ".github/workflows/v0-110-0-evidence-recovery.yml",
    "scripts/recover_v0_110_0_release.py",
    "scripts/release_evidence.py",
    "scripts/run_release_suite.py",
    "scripts/test_recover_v0_110_0_release.py",
    "scripts/test_release_evidence.py",
    "scripts/v0_110_0_release_gate.py",
    "tests/fixtures/release-evidence/window-partition-matching-50746760657.json",
    "tests/fixtures/release-evidence/window-partition-matching-50746760657.zip",
    "tests/release/v0.110.0-evidence-recovery.json",
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def read_json(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(value, dict), f"{path} must contain a JSON object")
    return value


def read_docker_image_inspection(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict),
            "Docker inspection must contain exactly one image object")
    return value[0]


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def file_digest(path: Path) -> str:
    return digest(path.read_bytes())


def approval_contract_sha256(manifest: dict) -> str:
    authorization = manifest.get("authorization", {})
    payload = {key: value for key, value in manifest.items() if key != "authorization"}
    payload["authorization"] = {
        key: value for key, value in authorization.items()
        if key not in {"approval_comment_id", "approved_by", "approved_permission", "contract_sha256"}
    }
    return digest(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))


def recovery_manifest(path: Path) -> dict:
    value = read_json(path)
    source = value.get("source_run", {})
    require(value.get("schema_version") == 1 and value.get("release_version") == "0.110.0",
            "unsupported evidence recovery contract")
    require(source.get("repository") == "trickle-labs/pg-trickle"
            and source.get("workflow_id") == 237646172
            and source.get("workflow_path") == ".github/workflows/release.yml"
            and source.get("run_id") == 50746760657
            and source.get("run_attempt") == 1
            and source.get("event") == "workflow_dispatch"
            and source.get("conclusion") == "failure"
            and source.get("candidate_commit") == "7743e873ee94d4fdb40b2c6c8463133b234f8742",
            "recovery is restricted to the approved original run, attempt, and candidate")
    authorization = value.get("authorization", {})
    require(authorization.get("issue") == 1755
            and authorization.get("approval_comment_id") == 7911547004
            and authorization.get("approved_by") == "grove"
            and authorization.get("approved_permission") == "admin"
            and authorization.get("contract_sha256") == approval_contract_sha256(value)
            and authorization.get("allows_new_test_execution") is False,
            "recovery is not authorized for historical evidence only")
    artifacts = value.get("artifacts")
    require(isinstance(artifacts, list) and artifacts, "recovery artifacts are missing")
    ids = [item.get("id") for item in artifacts if isinstance(item, dict)]
    require(len(ids) == len(artifacts) and len(ids) == len(set(ids)),
            "recovery artifact ids are missing, malformed, or duplicated")
    require(all(isinstance(item.get("name"), str) and item["name"]
                and re.fullmatch(r"[0-9a-f]{64}", item.get("sha256", ""))
                for item in artifacts), "recovery artifact name or digest is malformed")
    roles = [item.get("role") for item in artifacts]
    require(roles.count("aggregate-evidence") == 1 and roles.count("window-suite") == 1
            and roles.count("criterion-diff-operators") == 1
            and roles.count("criterion-refresh-bench") == 1
            and roles.count("s1-release-evidence") == 1
            and roles.count("release-package") == 4,
            "recovery artifact roles do not cover the exact required evidence")
    require(set(value.get("cnpg_platforms", [])) == {"linux/amd64", "linux/arm64"},
            "both supported CNPG architectures are required")
    return value


def verify_source_metadata(manifest: dict, run: dict, artifact_index: dict) -> dict[int, dict]:
    source = manifest["source_run"]
    for actual_key, expected_key in {
        "id": "run_id", "run_attempt": "run_attempt", "workflow_id": "workflow_id",
        "path": "workflow_path", "event": "event", "conclusion": "conclusion",
        "head_sha": "candidate_commit",
    }.items():
        require(run.get(actual_key) == source.get(expected_key),
                f"original workflow metadata {actual_key} differs from the recovery contract")
    head_repository = run.get("head_repository")
    repository = run.get("repository")
    require(isinstance(head_repository, dict) and isinstance(repository, dict)
            and run.get("head_branch") == "main"
            and head_repository.get("full_name") == source["repository"],
            "original qualification was not run from main in the release repository")
    entries = artifact_index.get("artifacts")
    require(isinstance(entries, list) and artifact_index.get("total_count") == len(entries),
            "GitHub artifact metadata is missing or incomplete")
    entry_ids = [item.get("id") for item in entries if isinstance(item, dict)]
    require(len(entry_ids) == len(entries) and len(entry_ids) == len(set(entry_ids)),
            "GitHub artifact metadata contains malformed or duplicate artifact ids")
    by_id = {item["id"]: item for item in entries}
    for expected in manifest["artifacts"]:
        actual = by_id.get(expected["id"])
        require(actual is not None, f"original artifact {expected['id']} is missing")
        require(actual.get("name") == expected["name"]
                and actual.get("digest") == f"sha256:{expected['sha256']}"
                and actual.get("expired") is False,
                f"original artifact {expected['id']} metadata differs from its pin")
        artifact_run = actual.get("workflow_run", {})
        require(artifact_run.get("id") == source["run_id"]
                and artifact_run.get("head_sha") == source["candidate_commit"]
                and artifact_run.get("head_branch") == "main"
                and artifact_run.get("repository_id") == repository.get("id")
                and artifact_run.get("head_repository_id") == repository.get("id"),
                f"original artifact {expected['id']} has substituted run or candidate provenance")
    return by_id


def verify_maintainer_approval(manifest: dict, comment: dict, permission: dict) -> dict:
    authorization = manifest["authorization"]
    comment_user = comment.get("user")
    require(isinstance(comment_user, dict) and isinstance(permission, dict),
            "the exact maintainer approval for this recovery contract is missing or inconsistent")
    body = comment.get("body", "")
    user = permission.get("user", {})
    contract_sha256 = authorization["contract_sha256"]
    require(comment.get("id") == authorization["approval_comment_id"]
            and isinstance(comment.get("issue_url"), str)
            and comment["issue_url"].endswith(f"/issues/{authorization['issue']}")
            and comment_user.get("login") == authorization["approved_by"]
            and isinstance(user, dict) and user.get("login") == authorization["approved_by"]
            and permission.get("permission") == "admin"
            and isinstance(body, str)
            and "explicitly approved a narrowly scoped, auditable recovery contract" in body
            and str(manifest["source_run"]["run_id"]) in body
            and manifest["source_run"]["candidate_commit"] in body
            and f"Recovery contract SHA-256: `{contract_sha256}`" in body
            and "It does not authorize any release tag" in body,
            "the exact maintainer approval for this recovery contract is missing or inconsistent")
    return {
        "issue": authorization["issue"], "comment_id": comment["id"],
        "approved_by": comment_user["login"],
        "approved_permission": permission["permission"],
        "contract_sha256": contract_sha256,
        "created_at": comment["created_at"], "body_sha256": digest(body.encode("utf-8")),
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
            "recovery is not running from the approved main workflow revision")
    require(isinstance(run.get("run_attempt"), int) and run["run_attempt"] > 0,
            "recovery workflow attempt is invalid")
    return {
        "repository": manifest["source_run"]["repository"],
        "workflow_path": RECOVERY_WORKFLOW,
        "run_id": run["id"],
        "run_attempt": run["run_attempt"],
        "event": run["event"],
        "implementation_commit": commit,
    }


def verify_evidence_only_revision(candidate: str, recovery_commit: str) -> list[str]:
    changed = subprocess.run(
        ["git", "diff", "--name-only", candidate, recovery_commit], cwd=ROOT,
        text=True, capture_output=True, check=True,
    ).stdout.splitlines()
    require(set(changed) == APPROVED_EVIDENCE_PATHS,
            f"recovery revision contains unexpected or missing changes: {sorted(set(changed) ^ APPROVED_EVIDENCE_PATHS)}")
    return sorted(changed)


def verify_zip(path: Path, expected_sha: str) -> None:
    require(path.is_file() and file_digest(path) == expected_sha,
            f"original artifact {path.name} is missing or has a mismatched checksum")
    try:
        with zipfile.ZipFile(path) as archive:
            require(archive.testzip() is None, f"original artifact {path.name} failed ZIP integrity")
    except zipfile.BadZipFile as error:
        raise ValueError(f"original artifact {path.name} is not a valid ZIP") from error


def extract_zip(path: Path, destination: Path) -> list[Path]:
    destination.mkdir(parents=True, exist_ok=True)
    extracted: list[Path] = []
    seen: set[str] = set()
    with zipfile.ZipFile(path) as archive:
        require(archive.testzip() is None, f"{path.name} failed ZIP integrity")
        for item in archive.infolist():
            relative = PurePosixPath(item.filename)
            require(not relative.is_absolute() and ".." not in relative.parts and "\\" not in item.filename,
                    f"unsafe path in {path.name}: {item.filename!r}")
            require(item.filename not in seen, f"duplicate path in {path.name}: {item.filename!r}")
            seen.add(item.filename)
            require(stat.S_IFMT(item.external_attr >> 16) != stat.S_IFLNK,
                    f"symlink in {path.name}: {item.filename!r}")
            target = destination.joinpath(*relative.parts)
            if item.is_dir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.read(item))
                extracted.append(target)
    return extracted


def artifact_for(manifest: dict, role: str, platform: str | None = None) -> dict:
    items = [item for item in manifest["artifacts"]
             if item.get("role") == role and (platform is None or item.get("platform") == platform)]
    require(len(items) == 1, f"recovery contract does not uniquely pin {role} {platform or ''}")
    return items[0]


def package_spec(manifest: dict, platform: str) -> dict:
    return artifact_for(manifest, "release-package", platform)


def extract_package(manifest: dict, platform: str, wrapper: Path, destination: Path) -> dict:
    spec = package_spec(manifest, platform)
    verify_zip(wrapper, spec["sha256"])
    suffix = ".zip" if platform == "windows-amd64" else ".tar.gz"
    with zipfile.ZipFile(wrapper) as archive:
        names = [name for name in archive.namelist() if name.endswith(suffix) and not name.endswith("/")]
        require(len(names) == 1, f"{platform} artifact does not contain exactly one release package")
        data = archive.read(names[0])
    require(digest(data) == spec["package_sha256"], f"{platform} release package checksum mismatch")
    destination.mkdir(parents=True, exist_ok=True)
    package_path = destination / Path(names[0]).name
    package_path.write_bytes(data)
    identity = release_evidence.archive_identity(package_path)
    qualification = read_json(ROOT / "tests/release/v0.110.0-qualification.json")
    require(isinstance(identity, dict)
            and identity.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
            and identity.get("build_kind") == qualification["build_kind"]
            and identity.get("feature_scope") == qualification["feature_scope"]
            and identity.get("build_provenance") == qualification["build_provenance"],
            f"{platform} release package identity differs from the frozen contract")
    return {
        "artifact_id": spec["id"], "artifact_name": spec["name"],
        "artifact_sha256": spec["sha256"], "platform": platform,
        "package_path": package_path, "package_sha256": spec["package_sha256"],
        "candidate_identity": identity,
        "payload_manifest": release_evidence.archive_payload_manifest(package_path),
    }


def derive_window_result(manifest: dict, suite: dict, result_bytes: bytes,
                         log_bytes: bytes, measurement_bytes: bytes) -> tuple[dict, int]:
    spec = artifact_for(manifest, "window-suite")
    require(digest(result_bytes) == spec["result_sha256"]
            and digest(log_bytes) == spec["log_sha256"]
            and digest(measurement_bytes) == spec["measurement_sha256"],
            "original window result, log, or measurement checksum mismatch")
    result = json.loads(result_bytes)
    required = suite.get("required_cases", [])
    require(result.get("suite_id") == suite["id"]
            and result.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
            and result.get("artifact_digest") == package_spec(manifest, "linux-amd64")["package_sha256"],
            "window record belongs to another suite, candidate, or package")
    require(result.get("executed_tests") == 0 and result.get("status") == "passed"
            and result.get("retry_count") == 0 and result.get("skipped_tests") == 0,
            "window record is not the pinned zero-count passing result")
    require(result.get("selected_cases") == required, "window selected case set differs from the contract")
    observed = result.get("observed_cases")
    require(isinstance(observed, list) and [case.get("id") for case in observed] == required
            and all(case.get("status") == "passed" for case in observed),
            "window result has missing or non-passing required cases")
    attempts = result.get("attempts")
    require(isinstance(attempts, list) and len(attempts) == 1
            and attempts[0].get("status") == "passed" and attempts[0].get("exit_code") == 0
            and attempts[0].get("cases") == observed,
            "window result contains retries or failed, skipped, duplicate, or incomplete attempts")
    measurement = json.loads(measurement_bytes)
    require(measurement == result.get("measurement"), "window result and raw measurement disagree")
    log_text = log_bytes.decode("utf-8")
    require(machine_case_attempts(log_text, required) == [observed],
            "window structured outcomes differ from the retained machine-readable log")
    count = executed_test_count(log_text, suite.get("kind", ""), measurement, True,
                                suite.get("required_case_source", "machine"))
    require(count > 0 and count == len(required), "window log does not prove every required test executed")
    recovered = dict(result)
    recovered["executed_tests"] = count
    return recovered, count


def verify_criterion(manifest: dict, paths: dict[str, Path], aggregate: Path, qlogs: Path) -> list[dict]:
    policy = manifest["criterion_policy"]
    qualification = read_json(ROOT / "tests/release/v0.110.0-qualification.json")
    baseline = qualification["performance_baseline"]
    budget = next(item for item in qualification["performance_budgets"] if item["id"] == "criterion-regression")
    require(policy["baseline_version"] == baseline["release_version"]
            and policy["baseline_commit"] == baseline["release_source_commit"]
            and policy["maximum_relative_regression_pct"] == budget["threshold"]
            and policy["minimum_absolute_delta_ns"] == budget["minimum_absolute_delta_ns"],
            "recovery Criterion baseline or acceptance policy differs from the release contract")
    reports = []
    all_benchmarks: dict[str, dict] = {}
    with zipfile.ZipFile(aggregate) as merged:
        for role in ("criterion-diff-operators", "criterion-refresh-bench"):
            spec = artifact_for(manifest, role)
            report_name = f"raw/criterion--{role}.json"
            with zipfile.ZipFile(paths[role]) as original:
                require(report_name in original.namelist(), f"{role} raw report is missing")
                raw = original.read(report_name)
            require(report_name in merged.namelist() and merged.read(report_name) == raw
                    and digest(raw) == spec["raw_sha256"], f"{role} raw evidence was substituted")
            report = json.loads(raw)
            require(report.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
                    and report.get("baseline_version") == policy["baseline_version"]
                    and report.get("compared_benchmarks") == spec["compared_benchmarks"]
                    and report.get("minimum_absolute_delta_ns") == policy["minimum_absolute_delta_ns"],
                    f"{role} raw evidence has the wrong candidate, baseline, count, or materiality floor")
            benchmarks = report.get("benchmarks")
            require(isinstance(benchmarks, list) and len(benchmarks) == spec["compared_benchmarks"],
                    f"{role} raw evidence does not contain every declared comparison")
            material_regressions = []
            raw_regressions = []
            for item in benchmarks:
                require(isinstance(item, dict) and isinstance(item.get("label"), str)
                        and item["label"] and item["label"] not in all_benchmarks,
                        f"{role} raw evidence contains malformed or duplicate benchmark labels")
                for key in ("baseline_ns", "candidate_ns", "delta_ns", "regression_pct"):
                    require(isinstance(item.get(key), (int, float)) and math.isfinite(item[key]),
                            f"{role} raw evidence has invalid {key} for {item.get('label')!r}")
                require(item["baseline_ns"] > 0
                        and math.isclose(item["candidate_ns"] - item["baseline_ns"], item["delta_ns"], rel_tol=1e-9, abs_tol=1e-6)
                        and math.isclose((item["candidate_ns"] / item["baseline_ns"] - 1) * 100,
                                         item["regression_pct"], rel_tol=1e-9, abs_tol=1e-6),
                        f"{role} raw evidence has inconsistent benchmark arithmetic")
                raw_regressions.append(item["regression_pct"])
                if item["delta_ns"] >= policy["minimum_absolute_delta_ns"]:
                    material_regressions.append(item["regression_pct"])
                    require(item["regression_pct"] <= policy["maximum_relative_regression_pct"],
                            f"{role} contains a material Criterion regression")
                all_benchmarks[item["label"]] = item
            regression = report.get("maximum_mean_regression_pct")
            raw_regression = report.get("maximum_raw_mean_regression_pct")
            require(isinstance(regression, (int, float))
                    and math.isclose(regression, max([0.0, *material_regressions]), rel_tol=1e-9, abs_tol=1e-6)
                    and regression <= policy["maximum_relative_regression_pct"]
                    and isinstance(raw_regression, (int, float))
                    and math.isclose(raw_regression, max([0.0, *raw_regressions]), rel_tol=1e-9, abs_tol=1e-6),
                    f"{role} performance evidence is invalid or over budget")
            reports.append({
                "suite": role, "artifact_id": spec["id"], "artifact_sha256": spec["sha256"],
                "raw_sha256": spec["raw_sha256"], "compared_benchmarks": spec["compared_benchmarks"],
                "maximum_mean_regression_pct": regression, "baseline_version": policy["baseline_version"],
                "baseline_commit": policy["baseline_commit"], "reexecuted": False,
            })
    merged_result = read_json(qlogs / "results/criterion-regression.json")
    merged = merged_result.get("measurement")
    require(merged_result.get("status") == "passed" and isinstance(merged, dict)
            and merged.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
            and merged.get("artifact_digest") == package_spec(manifest, "linux-amd64")["package_sha256"]
            and merged.get("baseline_version") == policy["baseline_version"]
            and merged.get("minimum_absolute_delta_ns") == policy["minimum_absolute_delta_ns"]
            and merged.get("compared_benchmarks") == len(all_benchmarks),
            "merged Criterion result differs from the pinned shard comparisons")
    merged_benchmarks = merged.get("benchmarks")
    require(isinstance(merged_benchmarks, list)
            and all(isinstance(item, dict) and isinstance(item.get("label"), str) for item in merged_benchmarks)
            and {item.get("label") for item in merged_benchmarks if isinstance(item, dict)} == set(all_benchmarks)
            and len(merged_benchmarks) == len(all_benchmarks),
            "merged Criterion benchmarks differ from the pinned shard comparisons")
    for item in merged_benchmarks:
        require(all_benchmarks[item["label"]] == item,
                f"merged Criterion metrics differ for {item.get('label')!r}")
    return reports


def verify_s1(manifest: dict, archive_path: Path, destination: Path) -> dict:
    spec = artifact_for(manifest, "s1-release-evidence")
    verify_zip(archive_path, spec["sha256"])
    extracted = destination / "s1"
    extract_zip(archive_path, extracted)
    checksum_file = extracted / "_s1/evidence/SHA256SUMS"
    require(checksum_file.is_file(), "S1 checksum manifest is missing")
    checked = 0
    for line in checksum_file.read_text(encoding="utf-8").splitlines():
        value, separator, name = line.partition("  ")
        relative = PurePosixPath(name)
        require(separator and re.fullmatch(r"[0-9a-f]{64}", value) is not None
                and not relative.is_absolute() and ".." not in relative.parts,
                "S1 checksum manifest is malformed")
        path = extracted.joinpath(*relative.parts)
        require(path.is_file() and file_digest(path) == value, f"S1 checksum mismatch: {name}")
        checked += 1
    require(checked > 0, "S1 checksum manifest is empty")
    candidate = manifest["source_run"]["candidate_commit"]
    require((extracted / "_s1/evidence/candidate-commit.txt").read_text().strip() == candidate
            and (extracted / "_s1/evidence/qualification-mode.txt").read_text().strip() == "release",
            "S1 artifact belongs to a different candidate or qualification mode")
    profile = read_json(extracted / "_s1/evidence/profile-gate.json")
    summary = read_json(extracted / "benchmarks/s1/qualification/candidate-300/summary.json")
    require(profile.get("result") == "QUALIFIED_PROFILE" and profile.get("docker_cpus", 0) >= 4
            and summary.get("qualification_scope") == "release"
            and summary.get("s1_result") in {"PASS", "PASS_OWNER_APPROVED_FLOOR"},
            "S1 release evidence did not qualify")
    checker = subprocess.run(
        [sys.executable, str(ROOT / "benchmarks/s1/check_result.py"),
         str(extracted / "benchmarks/s1/qualification/candidate-300"), "--scope", "release"],
        cwd=ROOT, text=True, capture_output=True,
    )
    require(checker.returncode == 0, f"S1 retained evidence failed revalidation: {checker.stderr.strip()}")
    return {
        "artifact_id": spec["id"], "artifact_name": spec["name"], "artifact_sha256": spec["sha256"],
        "candidate_commit": candidate, "mode": "release", "profile": profile,
        "cases_per_minute": summary["cases_per_minute"], "s1_result": summary["s1_result"],
        "checker": "benchmarks/s1/check_result.py --scope release", "checksum_files_verified": checked,
        "reexecuted": False,
    }


def normalize_machine_case_count(result: dict, suite: dict, log: str) -> tuple[dict, int | None]:
    if not suite.get("required_cases") or suite.get("required_case_source", "machine") != "machine":
        return result, None
    release_evidence.validate_case_evidence(result, suite)
    release_evidence.validate_case_log(result, suite, log)
    count = executed_test_count(log, suite.get("kind", ""), result.get("measurement"), True, "machine")
    require(count > 0, f"suite {suite['id']!r} has no executed required test events")
    if result.get("executed_tests") == count:
        return result, None
    recovered = dict(result)
    recovered["executed_tests"] = count
    return recovered, count


def run_revalidation(args: argparse.Namespace) -> dict:
    require(sys.version_info >= (3, 12), "recovery requires Python 3.12 or newer")
    manifest = recovery_manifest(args.manifest)
    source_run = read_json(args.source_run_json)
    artifact_index = read_json(args.source_artifacts_json)
    approval = verify_maintainer_approval(
        manifest, read_json(args.approval_comment_json), read_json(args.approval_permission_json)
    )
    verified = verify_source_metadata(manifest, source_run, artifact_index)
    sources: dict[str, Path] = {}
    for spec in manifest["artifacts"]:
        path = args.input_dir / f"{spec['id']}.zip"
        verify_zip(path, spec["sha256"])
        key = spec["platform"] if spec.get("role") == "release-package" else spec["role"]
        sources[key] = path
    if args.local_preview:
        require(args.recovery_run_json is None, "local preview cannot claim a GitHub workflow run")
        execution = {"mode": "local-preview", "base_commit": args.recovery_commit,
                     "run_id": None, "run_attempt": None}
    else:
        require(args.recovery_run_json is not None, "hosted recovery requires current workflow metadata")
        execution = verify_recovery_run(manifest, read_json(args.recovery_run_json), args.recovery_commit)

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
    window_source = output / "source/window-shard"
    extract_zip(sources["window-suite"], window_source)
    relative_files = [
        "results/window-partition-matching.json", "logs/window-partition-matching.log",
        "raw/window-partition-matching.json", "timings/regular--window-partition-matching.json",
    ]
    for relative in relative_files:
        a, b = window_source / relative, qlogs / relative
        require(a.is_file() and b.is_file() and a.read_bytes() == b.read_bytes(),
                f"window shard and aggregate evidence disagree at {relative}")
    result_path = qlogs / relative_files[0]
    original = result_path.read_bytes()
    contract = read_json(ROOT / "tests/release/v0.110.0-qualification.json")
    suite = next(item for item in contract["required_suites"] if item["id"] == "window-partition-matching")
    log = (qlogs / relative_files[1]).read_bytes()
    measurement = (qlogs / relative_files[2]).read_bytes()
    recovered, count = derive_window_result(manifest, suite, original, log, measurement)
    original_copy = output / "original-window-result.json"
    original_copy.write_bytes(original)
    result_bytes = (json.dumps(recovered, indent=2) + "\n").encode()
    result_path.write_bytes(result_bytes)
    count_corrections = [{
        "suite_id": suite["id"], "result_file": result_path.name,
        "source_artifact_ids": [artifact_for(manifest, "aggregate-evidence")["id"],
                                artifact_for(manifest, "window-suite")["id"]],
        "original_result_sha256": digest(original),
        "recovered_result_sha256": digest(result_bytes), "original_executed_tests": 0,
        "recovered_executed_tests": count, "required_case_count": len(suite["required_cases"]),
        "runner_log_sha256": artifact_for(manifest, "window-suite")["log_sha256"],
        "raw_measurement_sha256": artifact_for(manifest, "window-suite")["measurement_sha256"],
        "reexecuted": False,
    }]
    suite_specs = {item["id"]: item for item in contract["required_suites"]}
    original_results = output / "original-suite-results"
    for path in sorted((qlogs / "results").glob("*.json")):
        if path.name.endswith(".installation.json") or path == result_path:
            continue
        result = read_json(path)
        spec = suite_specs.get(result.get("suite_id"))
        if not spec or not spec.get("required_cases") or spec.get("required_case_source", "machine") != "machine":
            continue
        log_record = result.get("log", {})
        log_path = (output / log_record.get("path", "")).resolve()
        require(log_path.is_relative_to(output) and log_path.is_file(),
                f"suite {spec['id']!r} retained runner log is missing or outside the recovery output")
        log_bytes = log_path.read_bytes()
        require(len(log_bytes) == log_record.get("bytes")
                and digest(log_bytes) == log_record.get("sha256"),
                f"suite {spec['id']!r} retained runner log checksum differs")
        original_bytes = path.read_bytes()
        normalized, recovered_count = normalize_machine_case_count(
            result, spec, log_bytes.decode("utf-8", errors="replace")
        )
        if recovered_count is None:
            continue
        recovered_bytes = (json.dumps(normalized, indent=2) + "\n").encode()
        original_results.mkdir(exist_ok=True)
        (original_results / path.name).write_bytes(original_bytes)
        path.write_bytes(recovered_bytes)
        count_corrections.append({
            "suite_id": spec["id"], "result_file": path.name,
            "source_artifact_ids": [artifact_for(manifest, "aggregate-evidence")["id"]],
            "original_result_sha256": digest(original_bytes),
            "recovered_result_sha256": digest(recovered_bytes),
            "original_executed_tests": result.get("executed_tests"),
            "recovered_executed_tests": recovered_count,
            "required_case_count": len(spec["required_cases"]),
            "runner_log_sha256": log_record["sha256"], "reexecuted": False,
            "measurement_sha256": (result.get("measurement_evidence") or {}).get("sha256"),
        })
    timing = read_json(window_source / relative_files[3])
    source = manifest["source_run"]
    require(str(timing.get("github_run_id")) == str(source["run_id"])
            and str(timing.get("github_run_attempt")) == str(source["run_attempt"])
            and timing.get("candidate_commit") == source["candidate_commit"]
            and timing.get("status") == "passed", "window timing provenance is invalid")
    for path in (qlogs / "timings").glob("*.json"):
        timing_record = read_json(path)
        require(timing_record.get("candidate_commit") == source["candidate_commit"],
                f"aggregate timing {path.name} belongs to another candidate")
        if timing_record.get("github_run_id") is not None:
            require(str(timing_record["github_run_id"]) == str(source["run_id"])
                    and str(timing_record.get("github_run_attempt")) == str(source["run_attempt"]),
                    f"aggregate timing {path.name} belongs to another run attempt")
        else:
            require(path.name in {"field--field-regressions.json", "unsafe-asan--unsafe-asan.json"},
                    f"aggregate timing {path.name} lacks run provenance")

    package_dir = output / "release-artifacts"
    packages = [extract_package(manifest, platform, sources[platform], package_dir)
                for platform in ("linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64")]
    criterion = verify_criterion(manifest, sources, sources["aggregate-evidence"], qlogs)
    s1 = verify_s1(manifest, sources["s1-release-evidence"], output / "s1-checked")
    suite_results = [path for path in (qlogs / "results").glob("*.json")
                     if not path.name.endswith(".installation.json")]
    evidence_path = qlogs / "RELEASE-EVIDENCE.json"
    command = [sys.executable, str(ROOT / "scripts/release_evidence.py"),
               "--output", str(evidence_path), "--version", "0.110.0",
               "--candidate-commit", source["candidate_commit"],
               "--qualification", str(ROOT / "tests/release/v0.110.0-qualification.json"),
               "--capability-manifest", str(ROOT / "docs/capability-manifest.json"),
               "--artifact", *[str(item["package_path"]) for item in packages]]
    for path in suite_results:
        command.extend(("--suite-result", str(path)))
    check = subprocess.run(command, cwd=output, text=True, capture_output=True)
    require(check.returncode == 0, f"full release evidence validation failed: {check.stderr.strip()}")
    release_manifest = read_json(evidence_path)
    require(release_manifest.get("status") == "passed"
            and release_manifest.get("candidate_commit") == source["candidate_commit"]
            and not release_manifest.get("missing_required_suites")
            and not release_manifest.get("incomplete_required_suites"),
            "full release evidence did not pass for the frozen candidate")
    suite_results = release_manifest.get("executed_suites")
    required_suites = release_manifest.get("required_suites")
    require(isinstance(suite_results, list) and isinstance(required_suites, list)
            and len(suite_results) == len(required_suites)
            and {item.get("suite_id") for item in suite_results if isinstance(item, dict)} == set(required_suites)
            and all(isinstance(item, dict) and item.get("status") == "passed" for item in suite_results),
            "full release evidence does not contain a passing result for every required suite")
    suite_dispositions = [{
        "suite_id": item["suite_id"], "status": item["status"],
        "executed_tests": item.get("executed_tests"),
        "selected_case_count": len(item.get("selected_cases", [])),
    } for item in sorted(suite_results, key=lambda entry: entry["suite_id"])]
    package_records = [
        {**item, "package_path": Path(item["package_path"]).relative_to(output).as_posix()}
        for item in packages
    ]
    for path, data in (("source-run.json", args.source_run_json.read_bytes()),
                       ("source-artifacts.json", args.source_artifacts_json.read_bytes()),
                       ("approval-comment.json", args.approval_comment_json.read_bytes()),
                       ("approval-permission.json", args.approval_permission_json.read_bytes())):
        (output / path).write_bytes(data)
    if args.recovery_run_json is not None:
        (output / "recovery-run.json").write_bytes(args.recovery_run_json.read_bytes())
    approval["comment_response_sha256"] = file_digest(args.approval_comment_json)
    approval["permission_response_sha256"] = file_digest(args.approval_permission_json)
    record = {
        "schema_version": 1, "status": "passed", "local_preview": args.local_preview,
        "execution_type": "historical-evidence-revalidation", "new_runtime_tests_executed": False,
        "authorization": approval,
        "source_run": source, "recovery_execution": execution,
        "recovery_contract_sha256": file_digest(args.manifest),
        "source_artifacts": [
            {"id": item["id"], "name": item["name"], "sha256": item["sha256"],
             "verified_api_run_id": verified[item["id"]]["workflow_run"]["id"]}
            for item in manifest["artifacts"]
        ],
        "suite_count_corrections": count_corrections,
        "window_suite": next(item for item in count_corrections if item["suite_id"] == suite["id"]),
        "criterion": {"policy": manifest["criterion_policy"], "comparisons": criterion, "reexecuted": False},
        "s1": s1, "packages": package_records,
        "release_evidence": {
            "status": release_manifest["status"], "path": "qualification-logs/RELEASE-EVIDENCE.json",
            "sha256": file_digest(evidence_path), "candidate_commit": release_manifest["candidate_commit"],
            "required_suite_count": len(release_manifest["required_suites"]),
            "executed_suite_count": len(release_manifest["executed_suites"]),
            "suite_dispositions": suite_dispositions,
            "performance_budgets": release_manifest["performance_budgets"],
        },
    }
    (output / "RECOVERY-REVALIDATION.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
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
    labels = image.get("Config", {}).get("Labels", {})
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
        "schema_version": 1, "status": "passed", "platform": args.platform,
        "candidate_commit": manifest["source_run"]["candidate_commit"], "recovery_execution": execution,
        "package": {"artifact_id": package["artifact_id"], "artifact_name": package["artifact_name"],
                    "artifact_sha256": package["artifact_sha256"], "package_sha256": package["package_sha256"],
                    "candidate_identity": package["candidate_identity"],
                    "verified_api_run_id": verified[package["artifact_id"]]["workflow_run"]["id"]},
        "image": {"id": image["Id"], "platform": args.platform, "local_tag": args.local_tag,
                  "published": False, "push_performed": False,
                  "payload_sha256": release_evidence.canonical_digest(observed),
                  "payload_files": len(observed), "dockerfile_sha256": file_digest(ROOT / "cnpg/Dockerfile.ext"),
                  "labels": labels},
    }
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def finalize(args: argparse.Namespace) -> dict:
    manifest = recovery_manifest(args.manifest)
    revalidation = read_json(args.revalidation_record)
    execution = verify_recovery_run(manifest, read_json(args.recovery_run_json), args.recovery_commit)
    require(revalidation.get("status") == "passed" and revalidation.get("local_preview") is False
            and revalidation.get("recovery_execution") == execution,
            "revalidation is not bound to this hosted recovery run")
    approval = revalidation.get("authorization", {})
    require(approval.get("issue") == manifest["authorization"]["issue"]
            and approval.get("comment_id") == manifest["authorization"]["approval_comment_id"]
            and approval.get("approved_by") == manifest["authorization"]["approved_by"]
            and approval.get("approved_permission") == "admin"
            and approval.get("contract_sha256") == approval_contract_sha256(manifest)
            and re.fullmatch(r"[0-9a-f]{64}", approval.get("body_sha256", "")) is not None,
            "revalidation does not carry the approved maintainer authorization")
    corrections = revalidation.get("suite_count_corrections", [])
    required_counts = {
        item["suite_id"]: item["selected_case_count"]
        for item in revalidation["release_evidence"].get("suite_dispositions", [])
    }
    require(isinstance(corrections, list)
            and any(item.get("suite_id") == "window-partition-matching" for item in corrections)
            and len({item.get("suite_id") for item in corrections}) == len(corrections)
            and all(item.get("reexecuted") is False
                    and item.get("recovered_executed_tests") == required_counts.get(item.get("suite_id"))
                    and item.get("required_case_count") == required_counts.get(item.get("suite_id"))
                    for item in corrections),
            "suite count replay records are missing, duplicated, or claim new test execution")
    cnpg = [read_json(path) for path in args.cnpg_record]
    require(len(cnpg) == len(manifest["cnpg_platforms"])
            and {item.get("platform") for item in cnpg} == set(manifest["cnpg_platforms"]),
            "CNPG AMD64 and ARM64 results are incomplete or duplicated")
    packages = {item["platform"]: item for item in revalidation["packages"]}
    for item in cnpg:
        require(item.get("status") == "passed" and item.get("candidate_commit") == manifest["source_run"]["candidate_commit"]
                and item.get("recovery_execution") == execution
                and item.get("image", {}).get("published") is False
                and item.get("image", {}).get("push_performed") is False,
                "CNPG evidence failed or belongs to a different recovery")
        package = packages[item["platform"].replace("linux/", "linux-")]
        require(item.get("package", {}).get("artifact_id") == package["artifact_id"]
                and item.get("package", {}).get("package_sha256") == package["package_sha256"],
                "CNPG image was not built from its verified original package")
    contract = read_json(ROOT / "tests/release/v0.110.0-qualification.json")
    require(revalidation.get("recovery_contract_sha256") == file_digest(args.manifest)
            and revalidation["release_evidence"]["required_suite_count"] == len(contract["required_suites"])
            and revalidation["release_evidence"]["executed_suite_count"] == len(contract["required_suites"])
            and revalidation["release_evidence"]["status"] == "passed"
            and sum(x["compared_benchmarks"] for x in revalidation["criterion"]["comparisons"])
            == sum(item["compared_benchmarks"] for item in manifest["artifacts"] if "compared_benchmarks" in item)
            and revalidation["criterion"]["reexecuted"] is False,
            "full release evidence or preserved Criterion evidence is incomplete")
    changed = verify_evidence_only_revision(manifest["source_run"]["candidate_commit"], args.recovery_commit)
    record = {
        "schema_version": 1, "status": "passed",
        "release_disposition": "GO — v0.110.0 is qualified and ready to publish",
        "intended_release_sha": manifest["source_run"]["candidate_commit"],
        "runtime_candidate_sha": manifest["source_run"]["candidate_commit"],
        "recovery_implementation_sha": args.recovery_commit,
        "source_run": manifest["source_run"], "recovery_execution": execution,
        "revalidation_record": {"path": args.revalidation_record.name,
                                "sha256": file_digest(args.revalidation_record)},
        "release_evidence": revalidation["release_evidence"], "packages": revalidation["packages"],
        "criterion": revalidation["criterion"],
        "window_suite": revalidation["window_suite"], "s1": revalidation["s1"],
        "suite_count_corrections": corrections,
        "cnpg_build_only": sorted(cnpg, key=lambda x: x["platform"]),
        "runtime_and_packaging_inputs_unchanged": True, "approved_evidence_only_paths": changed,
        "publication_performed": False, "artifact_publication_performed": False,
    }
    args.output.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    recover = sub.add_parser("revalidate")
    recover.add_argument("--manifest", type=Path, required=True)
    recover.add_argument("--source-run-json", type=Path, required=True)
    recover.add_argument("--source-artifacts-json", type=Path, required=True)
    recover.add_argument("--approval-comment-json", type=Path, required=True)
    recover.add_argument("--approval-permission-json", type=Path, required=True)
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
            output_path = args.output_dir / "RECOVERY-REVALIDATION.json"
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
