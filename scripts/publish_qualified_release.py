#!/usr/bin/env python3
"""Fail-closed validation, staging, routing, and provenance for qualified releases.

Publishes an already qualified release (starting with v0.110.0) without
rerunning runtime qualification, re-executing Criterion benchmarks, or
recompiling the extension packages.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path, PurePosixPath

if __package__:
    from . import check_upgrade_boundary
    from . import extract_release_notes
    from . import recover_v0_110_0_cnpg as cnpg_recovery
    from . import recover_v0_110_0_release as prior
    from . import release_evidence
else:
    import check_upgrade_boundary
    import extract_release_notes
    import recover_v0_110_0_cnpg as cnpg_recovery
    import recover_v0_110_0_release as prior
    import release_evidence


ROOT = Path(__file__).resolve().parents[1]
PUBLICATION_WORKFLOW = ".github/workflows/release-publish-qualified.yml"
APPROVED_EVIDENCE_EQUIVALENCE_PATHS = {
    ".github/workflows/release.yml",
    "scripts/test_release_qualification_parallel.py",
    "scripts/v0_110_0_release_gate.py",
}
REQUIRED_PLATFORMS = ("linux-amd64", "linux-arm64", "macos-arm64", "windows-amd64")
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


def _is_pos_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def load_publication_manifest(path: Path) -> dict:
    doc = read_json(path)
    require(doc.get("schema_version") == 1, "unsupported publication contract schema_version")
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


def verify_publication_authorization(manifest: dict, comment: dict, permission: dict) -> dict:
    auth = manifest["authorization"]
    comment_user = comment.get("user")
    perm_user = permission.get("user")
    body = comment.get("body", "")
    contract_sha = auth["contract_sha256"]
    expected_issue_url = f"https://api.github.com/repos/{manifest['source_run']['repository']}/issues/{auth['issue']}"
    require(isinstance(comment_user, dict) and isinstance(perm_user, dict),
            "maintainer publication approval comment or permission metadata is missing")
    require(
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
        and str(manifest["source_run"]["run_id"]) in body
        and str(manifest["recovery_run"]["run_id"]) in body
        and f"Publication contract SHA-256: `{contract_sha}`" in body,
        "maintainer publication authorization comment is missing, unapproved, or inconsistent",
    )
    return {
        "issue": auth["issue"],
        "comment_id": comment["id"],
        "approved_by": comment_user["login"],
        "approved_permission": permission["permission"],
        "contract_sha256": contract_sha,
        "created_at": comment.get("created_at"),
        "body_sha256": digest(body.encode("utf-8")),
    }


def check_diff_equivalence(manifest: dict, repo_root: Path) -> dict:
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


def verify_source_and_recovery_runs(manifest: dict, source_run: dict, recovery_run: dict) -> None:
    src = manifest["source_run"]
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


def verify_evidence(
    manifest: dict,
    source_run: dict,
    recovery_run: dict,
    recovery_zip: Path,
    release_evidence_zip: Path,
    output_dir: Path,
) -> dict:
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


def verify_packages(
    manifest: dict,
    source_run: dict,
    artifact_index: dict,
    input_dir: Path,
    output_dir: Path,
) -> dict:
    src = manifest["source_run"]
    entries = artifact_index.get("artifacts")
    require(isinstance(entries, list) and artifact_index.get("total_count") == len(entries),
            "source artifact index is missing or incomplete")
    entry_ids = [item.get("id") for item in entries if isinstance(item, dict)]
    require(len(entry_ids) == len(entries) and len(entry_ids) == len(set(entry_ids)),
            "source artifact index contains malformed or duplicate artifact ids")
    by_id = {item["id"]: item for item in entries}

    output_dir.mkdir(parents=True, exist_ok=True)
    records = {}
    for pin in manifest["packages"]:
        plat = pin["platform"]
        art = by_id.get(pin["id"])
        require(art is not None, f"original package artifact {pin['id']} ({plat}) is missing")
        art_run = art.get("workflow_run", {})
        require(
            art.get("name") == pin["name"]
            and art.get("digest") == f"sha256:{pin['artifact_sha256']}"
            and art.get("expired") is False
            and art_run.get("id") == src["run_id"]
            and art_run.get("head_sha") == src["candidate_commit"]
            and art_run.get("head_branch") == source_run.get("head_branch", "main")
            and art_run.get("repository_id") == src["repository_id"]
            and art_run.get("head_repository_id") == src["repository_id"],
            f"package artifact {pin['id']} ({plat}) metadata or provenance mismatch",
        )
        wrapper = input_dir / f"{pin['id']}.zip"
        verify_zip(wrapper, pin["artifact_sha256"])
        extract_dir = output_dir / plat
        if extract_dir.exists():
            shutil.rmtree(extract_dir)
        extracted = extract_zip(wrapper, extract_dir)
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


def check_routing(tag: str, accepted_manifest_path: Path, route: str) -> dict:
    doc = read_json(accepted_manifest_path)
    entries = {item["release_tag"]: item for item in doc.get("accepted_releases", []) if isinstance(item, dict)}
    if route == "release":
        if tag in entries:
            entry = entries[tag]
            raise ValueError(
                f"tag {tag} is an already qualified release accepted at {entry['accepted_release_commit']}; "
                f"route publication through {entry['publication_workflow']} instead of release.yml"
            )
        return {"tag": tag, "route": "normal-qualification", "accepted": False}
    if route == "publication-only":
        require(tag in entries,
                f"tag {tag} is not registered in {accepted_manifest_path}; cannot bypass qualification")
        return {"tag": tag, "route": "publication-only", "accepted": True, "entry": entries[tag]}
    raise ValueError(f"unsupported route: {route!r}")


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
    expected_count = manifest["expected_evidence"]["expected_cnpg_payload_files"]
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


def check_github_release_conflict(manifest: dict, release_doc: dict | None, expected_assets: dict[str, str] | None = None) -> dict:
    if release_doc is None:
        return {"state": "absent"}
    require(
        release_doc.get("tagName") == manifest["release_tag"]
        and release_doc.get("isDraft") is False,
        "existing GitHub release has unexpected tag or draft state",
    )
    if expected_assets is not None:
        actual = {a["name"]: a.get("digest", "").removeprefix("sha256:") for a in release_doc.get("assets", [])}
        for name, sha in expected_assets.items():
            require(name in actual, f"existing GitHub release is missing required asset {name}")
            if actual[name]:
                require(actual[name] == sha, f"existing GitHub release asset {name} digest conflicts")
    return {"state": "matches-existing", "tag": release_doc.get("tagName"), "url": release_doc.get("url")}


def build_release_notes(manifest: dict, changelog_text: str, auth_record: dict, pub_commit: str) -> str:
    notes = extract_release_notes.extract_release_notes(changelog_text, manifest["release_version"])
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate-contract")
    p_val.add_argument("--manifest", type=Path, required=True)
    p_val.add_argument("--recovery-manifest", type=Path)

    p_auth = sub.add_parser("verify-authorization")
    p_auth.add_argument("--manifest", type=Path, required=True)
    p_auth.add_argument("--comment-json", type=Path, required=True)
    p_auth.add_argument("--permission-json", type=Path, required=True)
    p_auth.add_argument("--output", type=Path)

    p_diff = sub.add_parser("check-diff-equivalence")
    p_diff.add_argument("--manifest", type=Path, required=True)
    p_diff.add_argument("--repo-root", type=Path, default=ROOT)

    p_ev = sub.add_parser("verify-evidence")
    p_ev.add_argument("--manifest", type=Path, required=True)
    p_ev.add_argument("--source-run-json", type=Path, required=True)
    p_ev.add_argument("--recovery-run-json", type=Path, required=True)
    p_ev.add_argument("--recovery-artifact-zip", type=Path, required=True)
    p_ev.add_argument("--release-evidence-zip", type=Path, required=True)
    p_ev.add_argument("--output-dir", type=Path, required=True)

    p_pkg = sub.add_parser("verify-packages")
    p_pkg.add_argument("--manifest", type=Path, required=True)
    p_pkg.add_argument("--source-run-json", type=Path, required=True)
    p_pkg.add_argument("--source-artifacts-json", type=Path, required=True)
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

    p_img = sub.add_parser("verify-image-payload")
    p_img.add_argument("--manifest", type=Path, required=True)
    p_img.add_argument("--platform", choices=("linux/amd64", "linux/arm64"), required=True)
    p_img.add_argument("--packages-json", type=Path, required=True)
    p_img.add_argument("--image-inspect", type=Path, required=True)
    p_img.add_argument("--image-payload", type=Path, required=True)
    p_img.add_argument("--output", type=Path, required=True)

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

    p_rel = sub.add_parser("check-github-release-conflict")
    p_rel.add_argument("--manifest", type=Path, required=True)
    p_rel.add_argument("--release-json", type=Path, required=True)
    p_rel.add_argument("--sums-file", type=Path)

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
            if args.recovery_manifest:
                verify_frozen_recovery_contract(manifest, args.recovery_manifest)
            res = {"status": "passed", "contract_sha256": manifest["authorization"]["contract_sha256"]}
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
        elif args.command == "verify-packages":
            manifest = load_publication_manifest(args.manifest)
            res = verify_packages(
                manifest,
                read_json(args.source_run_json),
                read_json(args.source_artifacts_json),
                args.input_dir,
                args.output_dir,
            )
            args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "verify-pgxn":
            manifest = load_publication_manifest(args.manifest)
            res = verify_pgxn_archive(manifest, args.archive)
            if args.output:
                args.output.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        elif args.command == "check-routing":
            res = check_routing(args.tag, args.accepted_manifest, args.route)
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
        elif args.command == "check-github-release-conflict":
            manifest = load_publication_manifest(args.manifest)
            expected_assets = None
            if args.sums_file and args.sums_file.is_file():
                expected_assets = {}
                for line in args.sums_file.read_text(encoding="utf-8").splitlines():
                    if line.strip():
                        sha, name = line.split(None, 1)
                        expected_assets[name.strip()] = sha.strip()
            res = check_github_release_conflict(manifest, read_json(args.release_json), expected_assets)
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
