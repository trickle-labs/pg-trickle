#!/usr/bin/env python3
"""Preserve prior release gates and bind v0.110.0 optimization/package witnesses."""

from __future__ import annotations

import argparse
import copy
import json
import re
import subprocess
import sys
from pathlib import Path

import release_qualification_plan
import v0_108_3_release_gate as shared_gate
import v0_109_0_release_gate as previous_gate
from recover_v0_110_0_release import approval_contract_sha256


ROOT = Path(__file__).resolve().parents[1]
VERSION = "0.110.0"
PREVIOUS_VERSION = "0.109.0"
SOURCE_VERSIONS = ["0.109.0", "0.108.3", "0.106.1"]
POLLING_PERFORMANCE_CASES = {
    "e2e_differential_bound_tests::polling_snapshot_noop_performance_witness",
}
POLLING_CORRECTNESS_CASES = {
    "e2e_differential_bound_tests::polling_rescan_uses_the_captured_matview_image",
    "e2e_differential_bound_tests::polling_snapshot_proof_preserves_numeric_scale_and_replaces_unsupported_types",
    "e2e_differential_bound_tests::polling_snapshot_and_cdc_roll_back_with_failed_differential_refresh",
    "e2e_differential_bound_tests::polling_multiset_preserves_duplicate_and_null_deltas",
    "e2e_polling_baseline_tests::test_polling_full_baseline_does_not_replay_materialized_changes",
    "e2e_scheduler_tests::test_scheduler_fanout_shared_matview_changes_refresh_both_consumers",
}
WINDOW_PERFORMANCE_CASES = {"e2e_window_tests::bench_window_partition_matching_1676"}
WINDOW_CORRECTNESS_CASES = {
    "e2e_window_tests::test_window_differential_1676_nullable_composite_moves_identity_and_downstream",
    "e2e_window_tests::test_window_differential_1676_duplicate_rows_ties_and_aggregate_child",
    "e2e_window_tests::test_window_differential_1676_collated_partition_falls_back_safely",
    "e2e_window_tests::test_window_differential_multiple_partitions_changed",
    "dvm_window_scalar_subquery_tests::test_diff_window_exact_partition_and_identity_checks_survive_forced_hash_collisions",
}
ERROR_TRANSPARENCY_CASES = {
    "e2e_differential_bound_tests::test_issue_1761_native_error_fields_survive_preloaded_hooks",
    "e2e_differential_bound_tests::test_issue_1642_incomplete_window_is_rejected",
    "e2e_differential_bound_tests::test_issue_1642_nested_ordinary",
}
ERROR_ASAN_CASES = {
    "e2e_unsafe_boundary_tests::test_worker_error_recovery_clears_postgres_error_stack",
}
ERROR_LIGHT_CASES = {
    "e2e_error_tests::test_native_constraint_details_survive_loaded_extension",
}
IMMEDIATE_NESTED_JOIN_CASES = {
    "e2e_ivm_tests::test_ivm_issue_1762_union_all_nested_uuid_join_computed_projection",
    "e2e_ivm_tests::test_ivm_issue_1762_custom_equality_operator_and_search_path",
    "e2e_join_tests::test_differential_issue_1762_union_all_nested_uuid_join_and_custom_equality",
}
COVERING_INDEX_MIGRATION_CASES = {
    "e2e_upgrade_tests::test_upgrade_rebuild_row_id_indexes_migration_and_safety",
}
FOCUSED_SUITES = {
    "polling-snapshot-witness": POLLING_PERFORMANCE_CASES | POLLING_CORRECTNESS_CASES,
    "window-partition-matching": WINDOW_PERFORMANCE_CASES | WINDOW_CORRECTNESS_CASES,
    "error-transparency": ERROR_TRANSPARENCY_CASES,
    "immediate-nested-join-1762": IMMEDIATE_NESTED_JOIN_CASES,
    "covering-index-migration-1763": COVERING_INDEX_MIGRATION_CASES,
}
NEW_SUITES = set(FOCUSED_SUITES) | {
    "published-upgrade-1090", "evidence-archive-integrity", "pgxn-source-preflight",
    "error-transparency-pg186",
}
EXPECTED_ARTIFACTS = {
    "linux-amd64": "runtime-qualified",
    "linux-arm64": "build-only",
    "macos-arm64": "build-only",
    "windows-amd64": "best-effort",
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def check_focused_suites(contract: dict) -> None:
    suites = {suite["id"]: suite for suite in contract["required_suites"]}
    for suite_id, cases in FOCUSED_SUITES.items():
        suite = suites.get(suite_id)
        require(suite is not None, f"missing required optimization witness suite {suite_id}")
        require(suite.get("required") is True and set(suite.get("required_cases", [])) == cases,
                f"{suite_id} must select the full focused acceptance case set")
        require(suite.get("e2e_image") == "pg_trickle_release_candidate:local",
                f"{suite_id} must run against the exact candidate package")
        require(suite.get("nextest_retries") == 0, f"{suite_id} must preserve first-attempt evidence")
    require(suites["error-transparency"].get("command_argv") == [
        "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_differential_bound_tests", "-E",
        "test(/^(test_issue_1642_incomplete_window_is_rejected|test_issue_1642_nested_ordinary|test_issue_1761_native_error_fields_survive_preloaded_hooks)$/)",
        "--retries", "0", "--no-fail-fast", "--no-capture", "-j", "1",
    ], "error transparency must execute the native differential and complete-window cases")
    for suite_id in ("immediate-nested-join-1762", "covering-index-migration-1763"):
        suite = suites[suite_id]
        require(suite.get("kind") == "test" and suite.get("artifact_id") == "linux-amd64"
                and suite.get("runtime") is True and suite.get("upgrade") is False
                and suite.get("requires_postgresql") is True,
                f"{suite_id} must be a required Linux/amd64 PostgreSQL runtime test")
    require(suites["immediate-nested-join-1762"].get("command_argv") == [
        "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_ivm_tests", "--test", "e2e_join_tests", "-E",
        "test(/^(test_ivm_issue_1762_union_all_nested_uuid_join_computed_projection|test_ivm_issue_1762_custom_equality_operator_and_search_path|test_differential_issue_1762_union_all_nested_uuid_join_and_custom_equality)$/)",
        "--retries", "0", "--no-fail-fast", "--no-capture", "-j", "1",
    ], "immediate nested join suite must execute the full #1762 IVM and DIFFERENTIAL regression set")
    require(suites["covering-index-migration-1763"].get("command_argv") == [
        "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_upgrade_tests", "-E",
        "test(/^test_upgrade_rebuild_row_id_indexes_migration_and_safety$/)",
        "--retries", "0", "--no-fail-fast", "--no-capture", "-j", "1",
    ], "covering index migration suite must execute the #1763 rollback, preservation, and 32 KiB safety witness")
    light = suites.get("error-transparency-pg186", {})
    require(light.get("required") is True and light.get("kind") == "test"
            and light.get("artifact_id") == "linux-amd64" and light.get("upgrade") is False
            and light.get("runtime") is True and light.get("requires_postgresql") is True
            and light.get("nextest_retries") == 0
            and set(light.get("required_cases", [])) == ERROR_LIGHT_CASES,
            "PostgreSQL 18.6 must run the exact-package error transparency case")
    require(light.get("command_argv") == [
        "bash", "scripts/run_light_e2e_tests.sh", "--test", "e2e_error_tests", "--filter",
        "test_native_constraint_details_survive_loaded_extension", "--no-capture",
    ], "PostgreSQL 18.6 error transparency must use the installed candidate package")
    for suite_id, output in (
        ("polling-snapshot-witness", "qualification-logs/raw/polling-snapshot-witness.json"),
        ("window-partition-matching", "qualification-logs/raw/window-partition-matching.json"),
        ("pgxn-source-preflight", "qualification-logs/raw/pgxn-source-preflight.json"),
    ):
        suite = suites[suite_id]
        require(suite.get("kind") == "measurement" and suite.get("measurement_file") == output,
                f"{suite_id} must retain its structured measurement evidence")
    pgxn = suites["pgxn-source-preflight"]
    require(pgxn.get("runtime_payload_source") == "pgxn-source-build",
            "PGXN preflight must attest the installed source build against its own recorded payload")
    require(pgxn.get("required_case_source") == "measurement",
            "PGXN preflight must validate its required case statuses from the measurement record")
    suite_runner = (ROOT / "scripts/run_release_suite.py").read_text(encoding="utf-8")
    require("measurement_case_attempts(measurement, required_cases)" in suite_runner,
            "PGXN required cases must be assembled from the retained measurement evidence")
    require("executed_test_count(" in suite_runner,
            "measurement rows must not overwrite an observed test-run count")
    require(set(pgxn.get("required_cases", [])) == {
        "archive-build-and-verification", "source-build", "fresh-install-smoke",
        "published-v0.109.0-upgrade", "supported-upgrade-matrix",
        "unsupported-source-and-overlay-containment",
    }, "PGXN preflight must verify archive, build, install, supported upgrades and unsupported-source containment")
    pgxn_runner = (ROOT / "scripts/run_pgxn_preflight.py").read_text(encoding="utf-8")
    require("tests/build_e2e_upgrade_image.sh" in pgxn_runner
            and "tests/test_upgrade_boundary.sh" in pgxn_runner
            and '"make", "install"' in pgxn_runner
            and 'pg_trickle--0.109.0--{VERSION}.sql' in pgxn_runner
            and "stage_candidate_for_smoke(installed" in pgxn_runner
            and '"PGT_EXTENSION_DIR": str(installed)' in pgxn_runner
            and '"source_install_payload": source_install_payload' in pgxn_runner,
            "PGXN preflight must install release migrations and stage the candidate for package and upgrade smoke tests")
    window = suites["window-partition-matching"]
    require(window.get("command_argv") == [
        "bash", "-c",
        "bash scripts/run_e2e_tests.sh --test e2e_window_tests -E 'test(/^(bench_window_partition_matching_1676|test_window_differential_1676_collated_partition_falls_back_safely|test_window_differential_1676_duplicate_rows_ties_and_aggregate_child|test_window_differential_1676_nullable_composite_moves_identity_and_downstream|test_window_differential_multiple_partitions_changed)$/)' --run-ignored all --retries 0 --no-fail-fast --no-capture -j 1 && bash scripts/run_dvm_integration_tests.sh pg18 dvm_window_scalar_subquery_tests -E 'test(/^test_diff_window_exact_partition_and_identity_checks_survive_forced_hash_collisions$/)' --run-ignored all --retries 0 --no-fail-fast --no-capture -j 1",
    ], "window matching must run the complete serial matrix and its exact collision/correctness controls")
    polling = suites["polling-snapshot-witness"]
    require(polling.get("kind") == "measurement" and polling.get("command_argv") == [
        "bash", "scripts/run_e2e_tests.sh", "--test-threads", "1", "--test",
        "e2e_differential_bound_tests", "--test", "e2e_polling_baseline_tests", "--test",
        "e2e_scheduler_tests", "-E",
        "test(/^(polling_multiset_preserves_duplicate_and_null_deltas|polling_rescan_uses_the_captured_matview_image|polling_snapshot_and_cdc_roll_back_with_failed_differential_refresh|polling_snapshot_noop_performance_witness|polling_snapshot_proof_preserves_numeric_scale_and_replaces_unsupported_types|test_polling_full_baseline_does_not_replay_materialized_changes|test_scheduler_fanout_shared_matview_changes_refresh_both_consumers)$/)",
        "--run-ignored", "all", "--retries", "0", "--no-capture",
    ], "polling must run its installed no-op measurement and all scoped correctness witnesses")


def check_upgrade_and_baseline(contract: dict) -> None:
    previous = json.loads((ROOT / "tests/release/v0.109.0-qualification.json").read_text(encoding="utf-8"))
    require(contract.get("source_versions") == SOURCE_VERSIONS, "supported upgrade floor or source matrix drifted")
    baseline = contract.get("performance_baseline", {})
    require(baseline.get("release_version") == PREVIOUS_VERSION
            and baseline.get("release_source_commit") == "572b18dbba6aa612919a00d7d442278c1ed88d8c",
            "the published v0.109.0 package must remain the release performance baseline")
    for key in ("polling_evidence", "window_evidence"):
        require((ROOT / baseline.get(key, "")).is_file(), f"missing retained {key} baseline evidence")
    require(baseline.get("window_pre_optimization_commit") == "3287bfed4234b948c6c32ed30e8bd1576af5d944"
            and "DVM operator code" in baseline.get("window_runtime_baseline", ""),
            "window baseline provenance must bind the measured pre-change package to the v0.109.0 DVM path")
    require(contract.get("performance_budgets") == previous.get("performance_budgets"),
            "performance thresholds changed from v0.109.0")
    require(contract.get("workloads") == previous.get("workloads"),
            "existing database workload bounds changed from v0.109.0")
    current = {suite["id"]: suite for suite in contract["required_suites"]}
    old = {suite["id"]: suite for suite in previous["required_suites"]}
    require(set(old) <= set(current), "v0.109.0 qualification suites were removed")
    for suite_id, old_suite in old.items():
        new_suite = current[suite_id]
        require(new_suite.get("required") is True, f"prior required suite {suite_id} became optional")
        require(new_suite.get("required_cases", []) == old_suite.get("required_cases", []),
                f"prior required cases changed in suite {suite_id}")
        for field in ("kind", "artifact_id", "runtime", "upgrade", "requires_postgresql", "e2e_image", "nextest_retries"):
            if field in old_suite:
                require(new_suite.get(field) == old_suite.get(field),
                        f"prior suite {suite_id} changed {field}")
    require(current["published-upgrade-1090"].get("command_argv") == [
        "bash", "scripts/qualify_live_package_upgrade.sh", "0.109.0", VERSION,
    ], "the published v0.109.0 package upgrade is required")
    require(current["pending-data-upgrade"].get("command_argv", [])[-2:] == ["0.106.1", VERSION],
            "the supported v0.106.1 pending-data upgrade is required")
    require(current["wal-retirement-upgrade"].get("command_argv", [])[-2:] == ["0.108.3", VERSION],
            "the published v0.108.3 upgrade path is required")
    require(current["retention-upgrade-1084"].get("command_argv", [])[-2:] == ["0.108.4", VERSION],
            "the v0.108.4 archived-catalog control is required")
    require(current["row-identity-upgrade"].get("command_argv") == [
        "bash", "scripts/run_release_identity_upgrade.sh",
    ], "row identity upgrade must verify and install its historical package inputs")
    require(current["upgrade-chain"].get("command_argv") == [
        "scripts/check_upgrade_completeness.sh", "0.109.0", VERSION,
    ], "supported intermediate migration completeness is required")
    require("0.106.0" not in contract["source_versions"], "unsupported v0.106.0 became an upgrade source")


def check_evidence_recovery_contract(manifest: dict, workflow: str) -> None:
    source = manifest.get("source_run", {})
    require(manifest.get("schema_version") == 1 and manifest.get("release_version") == VERSION
            and source.get("run_id") == 50746760657 and source.get("run_attempt") == 1
            and source.get("candidate_commit") == "7743e873ee94d4fdb40b2c6c8463133b234f8742"
            and source.get("repository") == "trickle-labs/pg-trickle"
            and source.get("repository_id") == 1164857056
            and manifest.get("authorization", {}).get("issue") == 1755
            and manifest.get("authorization", {}).get("approval_comment_id") == 7911547004
            and manifest.get("authorization", {}).get("approved_by") == "grove"
            and manifest.get("authorization", {}).get("approved_permission") == "admin"
            and manifest.get("authorization", {}).get("contract_sha256") == approval_contract_sha256(manifest)
            and manifest.get("authorization", {}).get("allows_new_test_execution") is False,
            "evidence recovery must remain scoped to the approved original run, candidate, and maintainer decision")
    artifacts = manifest.get("artifacts", [])
    roles = [item.get("role") for item in artifacts if isinstance(item, dict)]
    require(len(roles) == len(artifacts) and roles.count("aggregate-evidence") == 1
            and roles.count("window-suite") == 1 and roles.count("criterion-diff-operators") == 1
            and roles.count("criterion-refresh-bench") == 1 and roles.count("s1-release-evidence") == 1
            and roles.count("release-package") == 4,
            "evidence recovery must pin the aggregate, focused shard, Criterion, S1, and release packages")
    ids = [item.get("id") for item in artifacts]
    require(len(ids) == len(set(ids)), "evidence recovery contains duplicate artifact identities")
    require(manifest.get("criterion_policy") == {
        "baseline_version": "0.109.0", "baseline_commit": "572b18dbba6aa612919a00d7d442278c1ed88d8c",
        "maximum_relative_regression_pct": 10, "minimum_absolute_delta_ns": 250,
    }, "evidence recovery changed the established Criterion baseline or acceptance policy")
    require("on:\n  workflow_dispatch:" in workflow
            and "if: github.ref == 'refs/heads/main' && inputs.source_run == 'run-50746760657-attempt-1'" in workflow,
            "evidence recovery must be a manually dispatched, exact-run main-branch workflow")
    require("permissions:\n  actions: read\n  contents: read" in workflow
            and "packages: write" not in workflow and "id-token: write" not in workflow,
            "evidence recovery must use read-only GitHub permissions")
    require("issues: read" in workflow
            and "issues/comments/7911547004" in workflow
            and "collaborators/grove/permission" in workflow
            and "--approval-comment-json recovery-input/approval-comment.json" in workflow
            and "--approval-permission-json recovery-input/approval-permission.json" in workflow,
            "evidence recovery must retrieve the exact recorded maintainer approval")
    require("scripts/recover_v0_110_0_release.py revalidate" in workflow
            and "scripts/recover_v0_110_0_release.py verify-package" in workflow
            and "scripts/recover_v0_110_0_release.py cnpg" in workflow
            and "scripts/recover_v0_110_0_release.py finalize" in workflow
            and "needs.cnpg-build.result == 'success'" in workflow,
            "evidence recovery is missing its replay, package, CNPG, or final aggregate gate")
    require("docker build --platform" in workflow and "docker push" not in workflow
            and "docker/login-action" not in workflow and "release-please" not in workflow
            and "publish_pgxn.sh" not in workflow and "gh release" not in workflow,
            "evidence recovery may not publish packages, images, PGXN, tags, or releases")
    require('docker create "$image" /__pg_trickle_copy_only__' in workflow,
            "scratch-based CNPG image verification must create a stopped copy-only container")
    require("run_benchmarks.sh" not in workflow and "run_release_criterion.py" not in workflow
            and "criterion_regression_check.py" not in workflow,
            "evidence recovery workflow must not rerun Criterion")


def check_cnpg_recovery_contract(manifest: dict, workflow: str) -> None:
    source = manifest.get("source_run", {})
    require(manifest.get("schema_version") == 1 and manifest.get("release_version") == VERSION
            and source.get("run_id") == 50874873675 and source.get("run_attempt") == 1
            and source.get("workflow_id") == 237646172
            and source.get("workflow_path") == ".github/workflows/release.yml"
            and source.get("event") == "workflow_dispatch"
            and source.get("conclusion") == "failure"
            and source.get("candidate_commit") == "e8ca5818536b8e9de1c01625ba126c7cdf77432d"
            and source.get("repository") == "trickle-labs/pg-trickle"
            and source.get("repository_id") == 1164857056
            and manifest.get("recovery_tooling_commit") == "9262c298980e30fe3abf99a56c7276223cf11062"
            and manifest.get("intended_release_commit") == "9262c298980e30fe3abf99a56c7276223cf11062"
            and manifest.get("authorization", {}).get("issue") == 1755
            and manifest.get("authorization", {}).get("approval_comment_id") == 7927350773
            and type(manifest.get("authorization", {}).get("approval_comment_id")) is int
            and manifest.get("authorization", {}).get("approved_by") == "grove"
            and manifest.get("authorization", {}).get("approved_permission") == "admin"
            and manifest.get("authorization", {}).get("contract_sha256") == approval_contract_sha256(manifest)
            and manifest.get("authorization", {}).get("allows_new_test_execution") is False
            and manifest.get("authorization", {}).get("allows_criterion_reexecution") is False
            and manifest.get("authorization", {}).get("allows_publication") is False,
            "CNPG recovery must remain scoped to run 50874873675, candidate e8ca5818, and tooling 9262c298")
    artifacts = manifest.get("artifacts", [])
    roles = [item.get("role") for item in artifacts if isinstance(item, dict)]
    require(len(roles) == len(artifacts)
            and roles.count("aggregate-evidence") == 1
            and roles.count("criterion-diff-operators") == 1
            and roles.count("criterion-refresh-bench") == 1
            and roles.count("s1-release-evidence") == 1
            and roles.count("pgxn-source-preflight") == 1
            and roles.count("unsafe-asan") == 1
            and roles.count("window-suite") == 1
            and roles.count("polling-suite") == 1
            and roles.count("release-package") == 4,
            "CNPG recovery must pin aggregate, Criterion, S1, PGXN, ASan, window, polling, and four packages")
    ids = [item.get("id") for item in artifacts]
    require(len(ids) == len(set(ids)), "CNPG recovery contains duplicate artifact identities")
    by_role = {item["role"]: item for item in artifacts if item["role"] != "release-package"}
    require(by_role["aggregate-evidence"].get("release_evidence_sha256")
            == "5296fbb011058deac6af554045d05d31b98d1afe361af010f7f46ea9a1b22a48",
            "CNPG recovery must pin the original RELEASE-EVIDENCE.json checksum")
    require(by_role["pgxn-source-preflight"].get("pgxn_archive_sha256")
            == "b4d06da3eb3e962faaac9f2eaf67d54492c690d14b9721b2a6e56eedd2ff7e2a"
            and by_role["pgxn-source-preflight"].get("pgxn_archive_bytes") == 23053660,
            "CNPG recovery must pin the verified PGXN source archive")
    require(manifest.get("criterion_policy") == {
        "baseline_version": "0.109.0", "baseline_commit": "572b18dbba6aa612919a00d7d442278c1ed88d8c",
        "maximum_relative_regression_pct": 10, "minimum_absolute_delta_ns": 250,
    }, "CNPG recovery changed the established Criterion baseline or acceptance policy")
    require(set(manifest.get("cnpg_platforms", [])) == {"linux/amd64", "linux/arm64"}
            and len(manifest.get("cnpg_platforms", [])) == 2,
            "CNPG recovery must require both Linux AMD64 and ARM64")
    require(manifest.get("expected_cnpg_payload_files") == 158,
            "CNPG recovery must expect the 158-file payload inventory")
    require("on:\n  workflow_dispatch:" in workflow
            and "if: github.ref == 'refs/heads/main' && inputs.source_run == 'run-50874873675-attempt-1'" in workflow,
            "CNPG recovery must be a manually dispatched, exact-run main-branch workflow")
    require("permissions:\n  actions: read\n  contents: read" in workflow
            and "packages: write" not in workflow and "id-token: write" not in workflow,
            "CNPG recovery must use read-only GitHub permissions")
    require("issues: read" in workflow
            and "issues/comments/7927350773" in workflow
            and "collaborators/grove/permission" in workflow
            and "--approval-comment-json recovery-input/approval-comment.json" in workflow
            and "--approval-permission-json recovery-input/approval-permission.json" in workflow,
            "CNPG recovery must retrieve and verify explicit maintainer approval")
    require("scripts/recover_v0_110_0_cnpg.py revalidate" in workflow
            and "scripts/recover_v0_110_0_cnpg.py verify-package" in workflow
            and "scripts/recover_v0_110_0_cnpg.py cnpg" in workflow
            and "scripts/recover_v0_110_0_cnpg.py finalize" in workflow
            and "needs.cnpg-build.result == 'success'" in workflow,
            "CNPG recovery is missing its replay, package, CNPG, or final aggregate gate")
    require("docker build --platform" in workflow and "docker push" not in workflow
            and "docker/login-action" not in workflow and "release-please" not in workflow
            and "publish_pgxn.sh" not in workflow and "gh release" not in workflow,
            "CNPG recovery may not publish packages, images, PGXN, tags, or releases")
    require('docker create "$image" /__pg_trickle_copy_only__' in workflow,
            "CNPG recovery image verification must create a stopped copy-only container")
    require("run_benchmarks.sh" not in workflow and "run_release_criterion.py" not in workflow
            and "criterion_regression_check.py" not in workflow,
            "CNPG recovery workflow must not rerun Criterion")


def check_workflow_and_preserved_policy(contract: dict, workflow: str, ghcr_workflow: str | None = None) -> None:
    require("v0.110.0 core-engine and release contract gate" in workflow
            and "python3 scripts/v0_110_0_release_gate.py" in workflow,
            "v0.110.0 release gate is not wired into release preflight")
    require("scripts/v0_110_0_release_gate.py" in workflow,
            "unsafe-boundary ASan evidence is not revalidated by the v0.110.0 gate")
    for job in ("publish-release", "publish-docker"):
        block = release_qualification_plan._job_block(workflow, job)
        require("inputs.qualification_only != true" in block,
                f"qualification-only workflow can reach publication job {job}")
    docker_arch = release_qualification_plan._job_block(workflow, "publish-docker-arch")
    require(not re.search(r"(?m)^    if:", docker_arch)
            and "push: ${{ inputs.qualification_only != true }}" in docker_arch
            and "load: ${{ inputs.qualification_only == true }}" in docker_arch
            and "if: inputs.qualification_only != true" in docker_arch
            and "Verify non-published CNPG image payload" in docker_arch
            and 'ID="$(docker create "$IMAGE" /__pg_trickle_copy_only__)"' in docker_arch,
            "CNPG arch jobs must build for manual publication and qualification, and only push for publication")
    require('"$GITHUB_REF_TYPE" != "branch" || "$GITHUB_REF_NAME" == v*' in workflow,
            "qualification-only mode must reject tag refs and release-named branches")
    ghcr_workflow = ghcr_workflow or (ROOT / ".github/workflows/ghcr.yml").read_text(encoding="utf-8")
    for job in ("preflight", "merge"):
        block = release_qualification_plan._job_block(ghcr_workflow, job)
        require("github.event.workflow_run.event == 'push'" in block
                and "github.event.workflow_run.path == '.github/workflows/release.yml'" in block
                and "github.event.workflow_run.head_repository.full_name == github.repository" in block,
                f"GHCR job {job} must only publish after a successful release-tag push from this repository")
    require('"$CNPG_IMAGES" != "success"' in workflow
            and 'for stage in "$GITHUB_RELEASE" "$CNPG_MANIFEST"' in workflow,
            "qualification-only must require both CNPG image builds while keeping publication skipped")
    require("publish_pgxn.sh" not in workflow,
            "qualification-only release workflow must not publish a PGXN package")
    matrix = release_qualification_plan._job_block(workflow, "build-release")
    artifact_ids = {artifact["id"] for artifact in contract.get("artifacts", [])}
    require(artifact_ids == set(EXPECTED_ARTIFACTS),
            "v0.110.0 artifact contract must match the supported release package matrix")
    require("artifact_suffix: macos-amd64" not in matrix and "os: macos-15-intel" not in matrix,
            "v0.110.0 macOS release matrix must exclude Intel artifacts")
    require("pg-without-icu" not in workflow,
            "release workflow must not retain a special no-ICU package profile")
    setup_action = (ROOT / ".github/actions/setup-pgrx/action.yml").read_text(encoding="utf-8")
    require("pg-without-icu" not in setup_action and "--without-icu" not in setup_action,
            "pgrx setup must use the standard ICU-enabled PostgreSQL configuration")
    require("artifact_suffix: macos-arm64" in matrix and "os: macos-15" in matrix,
            "macOS ARM64 package build is missing")
    s1 = (ROOT / ".github/workflows/s1-qualification.yml").read_text(encoding="utf-8")
    require("fetch_evidence_archive.py" in s1 and "s1-historical-arm64-1191-v1" in s1,
            "release S1 must retrieve and verify its pinned external historical evidence")
    external_doc = (ROOT / "benchmarks/EVIDENCE_ARCHIVE.md").read_text(encoding="utf-8")
    manifest = json.loads((ROOT / "benchmarks/EVIDENCE_MANIFEST.json").read_text(encoding="utf-8"))
    require("evidence-1617-v1" in external_doc and len(manifest.get("archives", [])) >= 2,
            "versioned historical benchmark and S1 evidence must remain available")
    require("fetch_evidence_archive.py" in (ROOT / "scripts/test_fetch_evidence_archive.py").read_text(encoding="utf-8"),
            "external evidence fail-closed tests are missing")
    require("0.106.1" in json.loads((ROOT / "docs/upgrade-support-manifest.json").read_text(encoding="utf-8"))["supported_source_versions"],
            "the published upgrade floor moved above v0.106.1")
    require("would_replace_stream_table_storage" not in
            (ROOT / "sql/archive/pg_trickle--0.110.0.sql").read_text(encoding="utf-8"),
            "deferred SQL API leaked into the v0.110.0 install catalog")
    require("would_replace_stream_table_storage" not in
            (ROOT / "docs/SQL_API_CATALOG.md").read_text(encoding="utf-8"),
            "deferred SQL API leaked into the public SQL API catalog")
    require("max_prepared_transactions = 10" in (ROOT / "tests/Dockerfile.release-e2e").read_text(encoding="utf-8"),
            "release E2E image must enable prepared transactions for test_issue_1642_nested_ordinary")
    require("pgxn-source-preflight" in {suite["id"] for suite in contract["required_suites"]},
            "PGXN source build and install preflight is not required")


def configure() -> None:
    shared_gate.VERSION = VERSION
    shared_gate.PREVIOUS_VERSION = PREVIOUS_VERSION
    shared_gate.SOURCE_VERSIONS = SOURCE_VERSIONS
    shared_gate.GATE_SCRIPT = "v0_110_0_release_gate.py"
    shared_gate.REQUIRED_CASES = (
        shared_gate.REQUIRED_CASES | previous_gate.CASES | previous_gate.PAUSE_CASES
        | POLLING_PERFORMANCE_CASES | POLLING_CORRECTNESS_CASES
        | WINDOW_PERFORMANCE_CASES | WINDOW_CORRECTNESS_CASES
        | ERROR_TRANSPARENCY_CASES | ERROR_LIGHT_CASES
        | IMMEDIATE_NESTED_JOIN_CASES | COVERING_INDEX_MIGRATION_CASES
    )
    shared_gate.REQUIRED_SHARDS = shared_gate.REQUIRED_SHARDS | {
        "wal-retirement", "polling-optimization", "window-optimization", "error-transparency",
        "error-transparency-pg186", "immediate-nested-join-1762", "covering-index-migration-1763",
    }
    shared_gate.EXPECTED_SUITES = previous_gate.prior.EXPECTED_SUITES | {
        "wal-retirement", "wal-retirement-upgrade", "pgvector-0.8.7", "pgvector-1.0.0",
        "timescaledb-2.32.3", "pgvector-catalog-upgrade", "live-rag-100k",
        "subscription-scale-100k", "centroid-cost-matrix", "partition-retention",
        "retention-upgrade-1084", "field-regressions",
    } | NEW_SUITES
    shared_gate.shared.VERSION = VERSION
    shared_gate.shared.PREVIOUS_VERSION = PREVIOUS_VERSION
    shared_gate.shared.EXPECTED_SOURCE_VERSIONS = SOURCE_VERSIONS
    shared_gate.shared.QUALIFICATION = ROOT / "tests/release/v0.110.0-qualification.json"
    shared_gate.shared.GATE_SCRIPT = shared_gate.GATE_SCRIPT
    shared_gate.shared.EXPECTED_SUITES = shared_gate.EXPECTED_SUITES
    shared_gate.shared.EXPECTED_ARTIFACTS = EXPECTED_ARTIFACTS
    shared_gate.criterion.configure_release(VERSION)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--unsafe-asan-log", type=Path)
    args = parser.parse_args()
    try:
        configure()
        contract = json.loads((ROOT / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8"))
        workflow = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        recovery_manifest = json.loads(
            (ROOT / "tests/release/v0.110.0-evidence-recovery.json").read_text(encoding="utf-8")
        )
        recovery_workflow = (ROOT / ".github/workflows/v0-110-0-evidence-recovery.yml").read_text(encoding="utf-8")
        cnpg_recovery_manifest = json.loads(
            (ROOT / "tests/release/v0.110.0-cnpg-recovery.json").read_text(encoding="utf-8")
        )
        cnpg_recovery_workflow = (ROOT / ".github/workflows/v0-110-0-cnpg-recovery.yml").read_text(encoding="utf-8")
        require(contract.get("release_version") == VERSION and contract.get("contract_version") == 3,
                "v0.110.0 contract version or schema drifted")
        require(contract.get("source_versions") == SOURCE_VERSIONS, "supported source versions drifted")
        require({suite["id"] for suite in contract["required_suites"]} == shared_gate.EXPECTED_SUITES,
                "required release suite set is incomplete")
        require(all(suite.get("required") is True and suite.get("suite_version") == VERSION
                    for suite in contract["required_suites"]),
                "all v0.110.0 suites must be required and versioned for this candidate")
        check_focused_suites(contract)
        check_upgrade_and_baseline(contract)
        check_evidence_recovery_contract(recovery_manifest, recovery_workflow)
        check_cnpg_recovery_contract(cnpg_recovery_manifest, cnpg_recovery_workflow)
        check_workflow_and_preserved_policy(contract, workflow)
        release_qualification_plan.validate_workflow_dag(contract, workflow)
        shared_gate.check_support_contract()
        if args.unsafe_asan_log:
            qualification = json.loads((ROOT / "tests/release/v0.108.0-qualification.json").read_text(encoding="utf-8"))
            missing = shared_gate.unsafe_asan.missing_unsafe_asan_cases(
                args.unsafe_asan_log.read_text(encoding="utf-8"),
                set(qualification["instrumented_qualification"]["required_cases"]) | ERROR_ASAN_CASES,
            )
            require(not missing, f"instrumented ASan cases missing or not passed: {missing}")
        subprocess.run([
            sys.executable, "-m", "unittest",
            "scripts.test_release_evidence", "scripts.test_recover_v0_110_0_release",
            "scripts.test_recover_v0_110_0_cnpg",
        ], cwd=ROOT, check=True)
        shared_gate.shared.main()
        return 0
    except (OSError, ValueError, KeyError, json.JSONDecodeError, subprocess.CalledProcessError) as error:
        print(f"v{VERSION} release gate failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
