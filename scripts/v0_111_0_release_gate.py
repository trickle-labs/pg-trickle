#!/usr/bin/env python3
"""Preserve prior release gates and bind v0.111.0 witnesses, Criterion policy, and compatibility."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

import release_qualification_plan
import v0_108_3_release_gate as shared_gate
import v0_109_0_release_gate as v109_gate
import v0_110_0_release_gate as v110_gate


ROOT = Path(__file__).resolve().parents[1]
VERSION = "0.111.0"
PREVIOUS_VERSION = "0.110.0"
SOURCE_VERSIONS = ["0.110.0", "0.109.0", "0.108.3", "0.106.1"]
EXPECTED_RELEASE_TAG_COMMIT = "9262c298980e30fe3abf99a56c7276223cf11062"
EXPECTED_QUALIFIED_RUNTIME_COMMIT = "e8ca5818536b8e9de1c01625ba126c7cdf77432d"

CENTROID_LIMIT_PROBE_CASES = {
    "e2e_pgvector_tests::test_centroid_change_limit_probe_rejects_only_certain_windows",
    "e2e_pgvector_tests::test_centroid_change_limit_probe_handles_key_shapes",
}
SCHEDULER_ELIGIBILITY_CASES = {
    "e2e_bgworker_tests::test_scheduler_idle_catalog_scaling_and_fresh_state",
    "e2e_bgworker_tests::test_scheduler_eligibility_state_change_and_groups",
    "e2e_mixed_mode_dag_tests::test_diamond_convergence_cascades_while_other_branch_is_not_due",
}
BOUNDED_JOIN_REFRESH_CASES = {
    "e2e_differential_bound_tests::test_bounded_join_refresh_probes_affected_keys_without_source_scan",
    "e2e_differential_bound_tests::test_bounded_join_refresh_fallible_condition_ignores_future_rows",
    "e2e_differential_bound_tests::test_bounded_join_refresh_unindexed_key_disables_nested_loops",
    "e2e_differential_bound_tests::test_bounded_exact_join_concurrent_writer_falls_back_only_when_unverified",
    "e2e_differential_bound_tests::test_bounded_exact_join_late_truncate_discards_applied_delta",
    "e2e_differential_bound_tests::test_issue_1642_keyless_inverse_preserves_scale",
    "e2e_differential_bound_tests::test_issue_1642_keyless_aliases",
    "e2e_differential_bound_tests::test_issue_1642_keyless_add_requires_new_generation",
}
FRONTIER_KEY_CASES = {
    "e2e_v104_conformance_tests::test_refresh_source_commit_timestamp_tracks_base_and_stream_dependencies",
}
SHADOW_CONTAINMENT_CASES = {
    "e2e_shadow_full_tests::test_shadow_full_v109_containment_blocks_execution_across_interfaces",
    "e2e_shadow_full_tests::test_shadow_full_v109_persisted_state_recovery_and_reaper_isolation",
}

NEW_FOCUSED_SUITES = {
    "scheduler-eligibility-1681": SCHEDULER_ELIGIBILITY_CASES,
    "bounded-join-refresh-1671": BOUNDED_JOIN_REFRESH_CASES,
    "frontier-keys-1682": FRONTIER_KEY_CASES,
    "shadow-full-containment": SHADOW_CONTAINMENT_CASES,
}
NEW_SUITES = set(NEW_FOCUSED_SUITES) | {"published-upgrade-1100"}
EXPECTED_ARTIFACTS = {
    "linux-amd64": "runtime-qualified",
    "linux-arm64": "build-only",
    "macos-arm64": "build-only",
    "windows-amd64": "best-effort",
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def check_v0111_focused_suites(contract: dict) -> None:
    suites = {suite["id"]: suite for suite in contract["required_suites"]}
    for suite_id, cases in NEW_FOCUSED_SUITES.items():
        suite = suites.get(suite_id)
        require(suite is not None, f"missing required v0.111.0 witness suite {suite_id}")
        require(
            suite.get("required") is True and set(suite.get("required_cases", [])) == cases,
            f"{suite_id} must select the full focused acceptance case set",
        )
        require(
            suite.get("e2e_image") == "pg_trickle_release_candidate:local",
            f"{suite_id} must run against the exact candidate package",
        )
        require(suite.get("nextest_retries") == 0, f"{suite_id} must preserve first-attempt evidence")
        require(
            suite.get("kind") == "test"
            and suite.get("artifact_id") == "linux-amd64"
            and suite.get("runtime") is True
            and suite.get("upgrade") is False
            and suite.get("requires_postgresql") is True,
            f"{suite_id} must be a required Linux/amd64 PostgreSQL runtime test",
        )

    # #1671 / #1791 centroid probes reuse pgvector-0.8.7 and pgvector-1.0.0 without duplicating jobs.
    for suite_id in ("pgvector-0.8.7", "pgvector-1.0.0"):
        pgv_cases = set(suites[suite_id].get("required_cases", []))
        require(
            CENTROID_LIMIT_PROBE_CASES <= pgv_cases,
            f"{suite_id} is missing #1791 centroid limit-probe cases: {sorted(CENTROID_LIMIT_PROBE_CASES - pgv_cases)}",
        )

    # #1789 / #1796 reuses immediate-nested-join-1762 plus the structural cache-key unit regression.
    require(
        "immediate-nested-join-1762" in suites
        and set(suites["immediate-nested-join-1762"].get("required_cases", [])) == v110_gate.IMMEDIATE_NESTED_JOIN_CASES,
        "immediate-nested-join-1762 must remain intact for the #1789/#1796 regression",
    )
    diff_src = (ROOT / "src/dvm/diff.rs").read_text(encoding="utf-8")
    require(
        "fn test_snapshot_cte_cache_reused_address_gets_own_cte" in diff_src,
        "snapshot CTE structural cache-key unit regression (#1789/#1796) is missing",
    )
    version_src = (ROOT / "src/version.rs").read_text(encoding="utf-8")
    require(
        "FrontierSourceKey::BaseRelation(65)" in version_src
        and "FrontierSourceKey::StreamTable(65)" in version_src,
        "frontier namespace collision unit test (#1682/#1787) is missing",
    )

    # Inherited v0.110.0 focused suites remain intact with exact commands and measurements.
    for suite_id, cases in v110_gate.FOCUSED_SUITES.items():
        suite = suites.get(suite_id)
        require(
            suite is not None
            and suite.get("required") is True
            and set(suite.get("required_cases", [])) == cases
            and suite.get("e2e_image") == "pg_trickle_release_candidate:local"
            and suite.get("nextest_retries") == 0,
            f"inherited focused suite {suite_id} drifted or was removed",
        )
    require(
        suites["error-transparency"].get("command_argv") == [
            "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_differential_bound_tests", "-E",
            "test(/^(test_issue_1642_incomplete_window_is_rejected|test_issue_1642_nested_ordinary|test_issue_1761_native_error_fields_survive_preloaded_hooks)$/)",
            "--retries", "0", "--no-fail-fast", "--no-capture", "-j", "1",
        ],
        "error transparency must execute the native differential and complete-window cases",
    )
    for suite_id in ("immediate-nested-join-1762", "covering-index-migration-1763"):
        suite = suites[suite_id]
        require(
            suite.get("kind") == "test" and suite.get("artifact_id") == "linux-amd64"
            and suite.get("runtime") is True and suite.get("upgrade") is False
            and suite.get("requires_postgresql") is True,
            f"{suite_id} must be a required Linux/amd64 PostgreSQL runtime test",
        )
    require(
        suites["immediate-nested-join-1762"].get("command_argv") == [
            "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_ivm_tests", "--test", "e2e_join_tests", "-E",
            "test(/^(test_ivm_issue_1762_union_all_nested_uuid_join_computed_projection|test_ivm_issue_1762_custom_equality_operator_and_search_path|test_differential_issue_1762_union_all_nested_uuid_join_and_custom_equality)$/)",
            "--retries", "0", "--no-fail-fast", "--no-capture", "-j", "1",
        ],
        "immediate nested join suite must execute the full #1762 IVM and DIFFERENTIAL regression set",
    )
    require(
        suites["covering-index-migration-1763"].get("command_argv") == [
            "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_upgrade_tests", "-E",
            "test(/^test_upgrade_rebuild_row_id_indexes_migration_and_safety$/)",
            "--retries", "0", "--no-fail-fast", "--no-capture", "-j", "1",
        ],
        "covering index migration suite must execute the #1763 rollback, preservation, and 32 KiB safety witness",
    )
    light = suites.get("error-transparency-pg186", {})
    require(
        light.get("required") is True and light.get("kind") == "test"
        and light.get("artifact_id") == "linux-amd64" and light.get("upgrade") is False
        and light.get("runtime") is True and light.get("requires_postgresql") is True
        and light.get("nextest_retries") == 0
        and set(light.get("required_cases", [])) == v110_gate.ERROR_LIGHT_CASES
        and light.get("command_argv") == [
            "bash", "scripts/run_light_e2e_tests.sh", "--test", "e2e_error_tests", "--filter",
            "test_native_constraint_details_survive_loaded_extension", "--no-capture",
        ],
        "PostgreSQL 18.6 error transparency case must run against the installed candidate package with zero retries",
    )
    for suite_id, output in (
        ("polling-snapshot-witness", "qualification-logs/raw/polling-snapshot-witness.json"),
        ("window-partition-matching", "qualification-logs/raw/window-partition-matching.json"),
        ("pgxn-source-preflight", "qualification-logs/raw/pgxn-source-preflight.json"),
    ):
        suite = suites[suite_id]
        require(
            suite.get("kind") == "measurement" and suite.get("measurement_file") == output,
            f"{suite_id} must retain its structured measurement evidence",
        )
    require(
        suites["window-partition-matching"].get("command_argv") == [
            "bash", "-c",
            "bash scripts/run_e2e_tests.sh --test e2e_window_tests -E 'test(/^(bench_window_partition_matching_1676|test_window_differential_1676_collated_partition_falls_back_safely|test_window_differential_1676_duplicate_rows_ties_and_aggregate_child|test_window_differential_1676_nullable_composite_moves_identity_and_downstream|test_window_differential_multiple_partitions_changed)$/)' --run-ignored all --retries 0 --no-fail-fast --no-capture -j 1 && bash scripts/run_dvm_integration_tests.sh pg18 dvm_window_scalar_subquery_tests -E 'test(/^test_diff_window_exact_partition_and_identity_checks_survive_forced_hash_collisions$/)' --run-ignored all --retries 0 --no-fail-fast --no-capture -j 1",
        ],
        "window matching must run the complete serial matrix and its exact collision/correctness controls",
    )
    require(
        suites["polling-snapshot-witness"].get("command_argv") == [
            "bash", "scripts/run_e2e_tests.sh", "--test-threads", "1", "--test",
            "e2e_differential_bound_tests", "--test", "e2e_polling_baseline_tests", "--test",
            "e2e_scheduler_tests", "-E",
            "test(/^(polling_multiset_preserves_duplicate_and_null_deltas|polling_rescan_uses_the_captured_matview_image|polling_snapshot_and_cdc_roll_back_with_failed_differential_refresh|polling_snapshot_noop_performance_witness|polling_snapshot_proof_preserves_numeric_scale_and_replaces_unsupported_types|test_polling_full_baseline_does_not_replay_materialized_changes|test_scheduler_fanout_shared_matview_changes_refresh_both_consumers)$/)",
            "--run-ignored", "all", "--retries", "0", "--no-capture",
        ],
        "polling must run its installed no-op measurement and all scoped correctness witnesses",
    )
    require(
        suites["version-sync"].get("command_argv") == [
            "scripts/check_version_sync.sh", "--expected-tag", f"v{VERSION}",
        ],
        f"version-sync must validate --expected-tag v{VERSION}",
    )
    require(
        suites["release-gate"].get("command_argv") == [
            "python3", "scripts/v0_111_0_release_gate.py",
        ],
        "release-gate must invoke scripts/v0_111_0_release_gate.py",
    )
    pgxn = suites["pgxn-source-preflight"]
    require(
        pgxn.get("runtime_payload_source") == "pgxn-source-build"
        and pgxn.get("required_case_source") == "measurement"
        and pgxn.get("command_argv") == ["python3", "scripts/run_pgxn_preflight.py"]
        and set(pgxn.get("required_cases", [])) == {
            "archive-build-and-verification",
            "source-build",
            "fresh-install-smoke",
            "published-v0.110.0-upgrade",
            "supported-upgrade-matrix",
            "unsupported-source-and-overlay-containment",
        },
        "PGXN preflight must verify archive, build, install, published v0.110.0 upgrade, matrix, and unsupported-source containment",
    )


def check_upgrade_baseline_and_criterion(contract: dict) -> None:
    previous = json.loads((ROOT / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8"))
    require(contract.get("source_versions") == SOURCE_VERSIONS, "supported upgrade source matrix drifted")
    require("0.106.0" not in contract["source_versions"], "unsupported v0.106.0 became an upgrade source")
    require(contract.get("performance_budgets") == previous.get("performance_budgets"),
            "performance budgets changed from v0.110.0")
    require(contract.get("workloads") == previous.get("workloads"),
            "existing database workload bounds changed from v0.110.0")
    require(contract.get("database_settings") == previous.get("database_settings"),
            "database durability settings changed from v0.110.0")

    baseline = contract.get("performance_baseline", {})
    require(
        baseline.get("release_version") == PREVIOUS_VERSION
        and baseline.get("release_tag") == "v0.110.0"
        and baseline.get("release_tag_commit") == EXPECTED_RELEASE_TAG_COMMIT
        and baseline.get("qualified_runtime_commit") == EXPECTED_QUALIFIED_RUNTIME_COMMIT,
        "performance baseline must bind published v0.110.0 with distinct tag and qualified-runtime SHAs",
    )
    crit = baseline.get("criterion_methodology", {})
    require(
        crit.get("pr") == 1797
        and crit.get("runner_os") == "ubuntu-24.04"
        and crit.get("platform") == "linux-amd64"
        and crit.get("execution_order_strategy") == "seeded-balanced-pair-orientation-sha256-v2"
        and crit.get("paired_repetitions") == 3
        and crit.get("sample_size") == 100
        and crit.get("measurement_time_seconds") == 5
        and crit.get("warm_up_seconds") == 1
        and crit.get("blocking_gate") == "median_relative_slowdown_gt_10pct_and_median_absolute_slowdown_ge_250ns"
        and crit.get("warning_policy") == "material_pair_outliers_below_median_gate"
        and (ROOT / crit.get("documentation", "")).is_file(),
        "approved PR #1797 Criterion methodology metadata drifted",
    )
    crit_budget = next(
        (item for item in contract.get("performance_budgets", []) if item.get("id") == "criterion-regression"),
        None,
    )
    require(
        crit_budget is not None
        and float(crit_budget.get("threshold", -1)) == 10.0
        and float(crit_budget.get("minimum_absolute_delta_ns", -1)) == 250.0,
        "Criterion blocking gate thresholds must remain 10% relative and 250 ns absolute",
    )
    wall = baseline.get("wall_time_comparison_1669", {})
    require(
        wall.get("issue") == 1669
        and wall.get("v0_110_0_reference_run_id") == 50874873675
        and len(wall.get("required_capture_metrics", [])) >= 7,
        "#1669 wall-time comparison plan is missing or incomplete",
    )

    current = {suite["id"]: suite for suite in contract["required_suites"]}
    old = {suite["id"]: suite for suite in previous["required_suites"]}
    require(set(old) <= set(current), "v0.110.0 qualification suites were removed")
    for suite_id, old_suite in old.items():
        new_suite = current[suite_id]
        require(new_suite.get("required") is True, f"prior required suite {suite_id} became optional")
        if suite_id in ("pgvector-0.8.7", "pgvector-1.0.0"):
            require(
                set(old_suite.get("required_cases", [])) <= set(new_suite.get("required_cases", [])),
                f"prior required cases removed from {suite_id}",
            )
        elif suite_id == "pgxn-source-preflight":
            continue
        else:
            require(
                new_suite.get("required_cases", []) == old_suite.get("required_cases", []),
                f"prior required cases changed in suite {suite_id}",
            )
        for field in (
            "kind", "artifact_id", "runtime", "upgrade", "requires_postgresql",
            "e2e_image", "nextest_retries", "measurement_file",
        ):
            if field in old_suite:
                require(new_suite.get(field) == old_suite.get(field),
                        f"prior suite {suite_id} changed {field}")

    require(current["published-upgrade-1100"].get("command_argv") == [
        "bash", "scripts/qualify_live_package_upgrade.sh", "0.110.0", VERSION,
    ], "published v0.110.0 -> v0.111.0 package upgrade is required")
    require(current["published-upgrade-1090"].get("command_argv") == [
        "bash", "scripts/qualify_live_package_upgrade.sh", "0.109.0", VERSION,
    ], "published v0.109.0 -> v0.111.0 package upgrade is required")
    require(current["pending-data-upgrade"].get("command_argv", [])[-2:] == ["0.106.1", VERSION],
            "supported v0.106.1 pending-data upgrade is required")
    require(current["wal-retirement-upgrade"].get("command_argv", [])[-2:] == ["0.108.3", VERSION],
            "published v0.108.3 upgrade path is required")
    require(current["retention-upgrade-1084"].get("command_argv", [])[-2:] == ["0.108.4", VERSION],
            "v0.108.4 archived-catalog control is required")
    require(current["row-identity-upgrade"].get("command_argv") == [
        "bash", "scripts/run_release_identity_upgrade.sh",
    ], "row identity upgrade must verify and install its historical package inputs")
    require(current["upgrade-chain"].get("command_argv") == [
        "scripts/check_upgrade_completeness.sh", "0.110.0", VERSION,
    ], "v0.110.0 -> v0.111.0 migration completeness check is required")


def check_workflow_and_preserved_policy(contract: dict, workflow: str, ghcr_workflow: str | None = None) -> None:
    require("v0.111.0 release contract gate" in workflow
            and "python3 scripts/v0_111_0_release_gate.py" in workflow,
            "v0.111.0 release gate is not wired into release preflight")
    for job_name in ("qualification-unsafe-asan", "qualification"):
        job_block = release_qualification_plan._job_block(workflow, job_name)
        require(
            "scripts/v0_111_0_release_gate.py" in job_block,
            f"unsafe-boundary ASan evidence in {job_name} is not revalidated by the v0.111.0 gate",
        )
    reg_block = release_qualification_plan._job_block(workflow, "qualification-regular")
    for shard_id in ("criterion-diff-operators", "criterion-refresh-bench"):
        require(
            re.search(rf"- id: {re.escape(shard_id)}\n\s+runner: ubuntu-24\.04", reg_block) is not None,
            f"Criterion shard {shard_id} must run on ubuntu-24.04",
        )
    for job in ("publish-release", "publish-docker"):
        block = release_qualification_plan._job_block(workflow, job)
        require("inputs.qualification_only != true" in block,
                f"qualification-only workflow can reach publication job {job}")
    docker_arch = release_qualification_plan._job_block(workflow, "publish-docker-arch")
    require(
        not re.search(r"(?m)^    if:", docker_arch)
        and "push: ${{ inputs.qualification_only != true }}" in docker_arch
        and "load: ${{ inputs.qualification_only == true }}" in docker_arch
        and "if: inputs.qualification_only != true" in docker_arch
        and "Verify non-published CNPG image payload" in docker_arch
        and 'ID="$(docker create "$IMAGE" /__pg_trickle_copy_only__)"' in docker_arch,
        "CNPG arch jobs must build for manual publication and qualification, and only push for publication",
    )
    require('"$GITHUB_REF_TYPE" != "branch" || "$GITHUB_REF_NAME" == v*' in workflow,
            "qualification-only mode must reject tag refs and release-named branches")
    require('"$CNPG_IMAGES" != "success"' in workflow
            and 'for stage in "$GITHUB_RELEASE" "$CNPG_MANIFEST"' in workflow,
            "qualification-only must require both CNPG image builds while keeping publication skipped")
    require("publish_pgxn.sh" not in workflow,
            "qualification-only release workflow must not publish a PGXN package")
    matrix = release_qualification_plan._job_block(workflow, "build-release")
    artifact_ids = {artifact["id"] for artifact in contract.get("artifacts", [])}
    require(artifact_ids == set(EXPECTED_ARTIFACTS),
            "v0.111.0 artifact contract must match the supported release package matrix")
    require("artifact_suffix: macos-amd64" not in matrix and "os: macos-15-intel" not in matrix,
            "v0.111.0 macOS release matrix must exclude Intel artifacts")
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
    ghcr_workflow = ghcr_workflow or (ROOT / ".github/workflows/ghcr.yml").read_text(encoding="utf-8")
    for job in ("preflight", "merge"):
        block = release_qualification_plan._job_block(ghcr_workflow, job)
        require("github.event.workflow_run.event == 'push'" in block
                and "github.event.workflow_run.path == '.github/workflows/release.yml'" in block
                and "github.event.workflow_run.head_repository.full_name == github.repository" in block,
                f"GHCR job {job} must only publish after a successful release-tag push from this repository")
    require("0.106.1" in json.loads((ROOT / "docs/upgrade-support-manifest.json").read_text(encoding="utf-8"))["supported_source_versions"],
            "the published upgrade floor moved above v0.106.1")
    require("0.110.0" in json.loads((ROOT / "docs/upgrade-support-manifest.json").read_text(encoding="utf-8"))["supported_source_versions"],
            "published v0.110.0 is missing from the upgrade support manifest")
    archive_sql = (ROOT / "sql/archive/pg_trickle--0.111.0.sql").read_text(encoding="utf-8")
    require("would_replace_stream_table_storage" not in archive_sql,
            "deferred SQL API leaked into the v0.111.0 install catalog")
    require("would_replace_stream_table_storage" not in
            (ROOT / "docs/SQL_API_CATALOG.md").read_text(encoding="utf-8"),
            "deferred SQL API leaked into the public SQL API catalog")
    cfg_src = (ROOT / "src/config/scheduler.rs").read_text(encoding="utf-8")
    require('c"pg_trickle.full_refresh_strategy"' in cfg_src and "FullRefreshStrategy::Locked" in cfg_src,
            "pg_trickle.full_refresh_strategy default must remain locked")
    require("max_prepared_transactions = 10" in (ROOT / "tests/Dockerfile.release-e2e").read_text(encoding="utf-8"),
            "release E2E image must enable prepared transactions for test_issue_1642_nested_ordinary")


def configure() -> None:
    shared_gate.VERSION = VERSION
    shared_gate.PREVIOUS_VERSION = PREVIOUS_VERSION
    shared_gate.SOURCE_VERSIONS = SOURCE_VERSIONS
    shared_gate.GATE_SCRIPT = "v0_111_0_release_gate.py"
    shared_gate.REQUIRED_CASES = (
        shared_gate.REQUIRED_CASES | v109_gate.CASES | v109_gate.PAUSE_CASES
        | v110_gate.POLLING_PERFORMANCE_CASES | v110_gate.POLLING_CORRECTNESS_CASES
        | v110_gate.WINDOW_PERFORMANCE_CASES | v110_gate.WINDOW_CORRECTNESS_CASES
        | v110_gate.ERROR_TRANSPARENCY_CASES | v110_gate.ERROR_LIGHT_CASES
        | v110_gate.IMMEDIATE_NESTED_JOIN_CASES | v110_gate.COVERING_INDEX_MIGRATION_CASES
        | SCHEDULER_ELIGIBILITY_CASES | BOUNDED_JOIN_REFRESH_CASES
        | FRONTIER_KEY_CASES | SHADOW_CONTAINMENT_CASES
    )
    shared_gate.REQUIRED_SHARDS = shared_gate.REQUIRED_SHARDS | {
        "wal-retirement", "polling-optimization", "window-optimization", "error-transparency",
        "error-transparency-pg186", "immediate-nested-join-1762", "covering-index-migration-1763",
        *NEW_FOCUSED_SUITES,
    }
    shared_gate.EXPECTED_SUITES = (
        v109_gate.prior.EXPECTED_SUITES
        | {
            "wal-retirement", "wal-retirement-upgrade", "pgvector-0.8.7", "pgvector-1.0.0",
            "timescaledb-2.32.3", "pgvector-catalog-upgrade", "live-rag-100k",
            "subscription-scale-100k", "centroid-cost-matrix", "partition-retention",
            "retention-upgrade-1084", "field-regressions",
        }
        | v110_gate.NEW_SUITES
        | NEW_SUITES
    )
    shared_gate.shared.VERSION = VERSION
    shared_gate.shared.PREVIOUS_VERSION = PREVIOUS_VERSION
    shared_gate.shared.EXPECTED_SOURCE_VERSIONS = SOURCE_VERSIONS
    shared_gate.shared.QUALIFICATION = ROOT / "tests/release/v0.111.0-qualification.json"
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
        contract = json.loads((ROOT / "tests/release/v0.111.0-qualification.json").read_text(encoding="utf-8"))
        workflow = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        require(contract.get("release_version") == VERSION and contract.get("contract_version") == 3,
                "v0.111.0 contract version or schema drifted")
        require(contract.get("source_versions") == SOURCE_VERSIONS, "supported source versions drifted")
        require({suite["id"] for suite in contract["required_suites"]} == shared_gate.EXPECTED_SUITES,
                "required release suite set is incomplete")
        require(all(suite.get("required") is True and suite.get("suite_version") == VERSION
                    for suite in contract["required_suites"]),
                "all v0.111.0 suites must be required and versioned for this candidate")
        check_v0111_focused_suites(contract)
        check_upgrade_baseline_and_criterion(contract)
        check_workflow_and_preserved_policy(contract, workflow)
        release_qualification_plan.validate_workflow_dag(contract, workflow)
        shared_gate.check_support_contract()
        if args.unsafe_asan_log:
            qualification = json.loads((ROOT / "tests/release/v0.108.0-qualification.json").read_text(encoding="utf-8"))
            missing = shared_gate.unsafe_asan.missing_unsafe_asan_cases(
                args.unsafe_asan_log.read_text(encoding="utf-8"),
                set(qualification["instrumented_qualification"]["required_cases"]) | v110_gate.ERROR_ASAN_CASES,
            )
            require(not missing, f"instrumented ASan cases missing or not passed: {missing}")
        subprocess.run([
            sys.executable, "-m", "unittest",
            "scripts.test_release_evidence",
            "scripts.test_criterion_regression_check",
            "scripts.test_run_release_criterion",
            "scripts.test_qualification_recovery",
            "scripts.test_run_pgxn_preflight",
        ], cwd=ROOT, check=True)
        shared_gate.shared.main()
        return 0
    except (OSError, ValueError, KeyError, json.JSONDecodeError, subprocess.CalledProcessError) as error:
        print(f"v{VERSION} release gate failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
