#!/usr/bin/env python3
"""Retain prior release gates and require WAL retirement and partition retention evidence."""

import json
import re

import check_ann_release_payload
import release_qualification_plan
import timescaledb_compatibility
import v0_108_3_release_gate as prior


CASES = {
    "e2e_wal_receipt_recovery_tests::" + name
    for name in (
        "test_last_wal_consumer_drop_rollback_preserves_slot_and_frontier",
        "test_deferred_consumer_registration_rollback_preserves_wal_slot",
        "test_slot_retirement_commits_before_drop_and_recovers_after_drop_crash",
        "test_slot_retirement_keeps_active_stale_and_mismatched_slots",
        "test_dropped_wal_source_retains_retirement_until_last_consumer_commits",
        "test_slot_adoption_rejects_removed_consumer_and_recovers_orphan_after_crash",
        "test_replacement_source_cannot_reassign_pending_slot_retirement",
        "test_slot_retirement_keeps_null_named_reference_across_source_oids",
    )
}


PAUSE_CASES = {
    "e2e_refresh_atomicity_tests::" + name
    for name in (
        "test_scheduler_pause_drain_waits_for_witnessed_inline_refresh",
        "test_scheduler_pause_drain_protects_transitive_immediate_descendant",
        "test_scheduler_pause_rejects_dispatch_queued_after_pause_returns",
        "test_scheduler_repeatable_read_job_rechecks_pause_before_refresh",
    )
}

PGVECTOR_CASES = {
    "e2e_pgvector_tests::" + name
    for name in (
        "test_centroid_randomized_refresh_churn_matches_native_avg",
        "test_centroid_long_running_drift_matches_native_avg",
        "test_centroid_diverse_384_dimensional_drift_matches_native_avg",
        "test_centroid_diverse_768_dimensional_drift_matches_native_avg",
        "test_centroid_diverse_high_dimensional_drift_matches_native_avg",
        "test_centroid_crash_recovers_committed_source_and_rolls_back_refresh",
        "test_centroid_opt_in_applies_and_falls_back_after_corruption",
        "test_centroid_missing_state_rebuilds_or_stays_unbound",
        "test_centroid_repeated_large_rewrites_do_not_rebase_every_refresh",
        "test_centroid_unsafe_rebase_remains_unbound_without_retry_storm",
        "test_centroid_refresh_serializes_concurrent_source_writer",
        "test_centroid_cost_model_accepts_real_refresh_history",
        "test_centroid_source_ahead_fallback_is_reported",
        "test_pgvector_compat_installed_version",
        "test_pgvector_distance_types_and_functions_differential",
        "test_embedding_stream_table_v2_metrics_and_options",
        "test_embedding_stream_table_halfvec_and_sparsevec_indexes",
        "test_distance_subscription_typed_predicates_and_authorization",
        "test_distance_subscription_notifies_only_membership_crossings",
        "test_distance_subscription_duplicate_predicates_with_user_trigger",
        "test_distance_subscription_concurrent_commit_and_rollback",
        "test_distance_subscription_trigger_concurrent_commit_and_rollback",
        "test_ann_worker_allows_reads_and_refresh_during_concurrent_reindex",
        "test_ann_worker_rebuilds_only_the_requested_index",
        "test_ann_worker_rebuilds_only_the_requested_partition_leaf",
        "test_ann_worker_rejects_a_replaced_index",
        "test_ann_worker_revalidates_index_after_claim",
        "test_ann_worker_records_backend_cancellation",
        "test_ann_supervisor_allows_restricted_reads_and_writes_during_reindex",
        "test_ann_worker_records_lock_timeout_and_can_retry",
        "test_ann_worker_retries_after_restart_during_concurrent_reindex",
        "test_ann_request_listing_filters_privileges_and_pages",
        "test_ann_supervisor_processes_authorized_request",
        "test_ann_supervisor_reconnects_after_database_restart",
        "test_ann_supervisor_bounds_repeated_failures",
        "test_ann_supervisor_waits_for_natural_worker_cooldown",
        "test_ann_supervisor_natural_repeated_failure_backoff",
        "test_ann_worker_sustains_reads_and_refresh_during_concurrent_reindex",
        "test_ann_supervisor_sustains_reads_and_refresh_during_concurrent_reindex",
    )
} | {
    "e2e_bench_tests::pgvector_workload::centroid_benchmark_oracle_rejects_missing_components",
    "e2e_pgvector_hybrid_tests::test_tenant_tutorial_sql_runs_with_isolated_reader",
    "e2e_pgvector_revision_tests::test_revision_safe_generation_and_model_rollover",
    "e2e_pgvector_revision_tests::test_live_rag_model_rollover_hides_old_results_until_reconciled",
    "e2e_pgvector_revision_tests::test_live_rag_converges_after_writes_during_maintenance",
    "e2e_pgvector_revision_tests::test_live_rag_converges_after_writes_during_active_maintenance",
    "e2e_pgvector_revision_tests::test_live_rag_recovers_after_maintenance_cancellation",
    "e2e_pgvector_revision_tests::test_live_rag_recovers_after_database_crash_during_maintenance",
    "e2e_pgvector_revision_tests::test_live_rag_paced_writes_and_tenant_reads_during_refresh",
}

PGVECTOR_UPGRADE_CASES = {
    "e2e_upgrade_tests::" + name for name in (
        "test_upgrade_embedding_helpers_from_01083",
        "test_upgrade_preserves_existing_vector_expression_index",
        "test_upgrade_distance_subscriptions_preserves_legacy_rows",
        "test_upgrade_ann_epoch_handles_old_catalog_and_rollback",
    )
}

RETENTION_CASES = {
    "e2e_partition_tests::test_retention_trim_partitioned_stream_storage",
    "e2e_partition_tests::test_retention_concurrent_detach_preserves_retained_history",
}

TIMESCALEDB_CASES = {
    "e2e_hypertable_tests::test_timescaledb_hypertable_wal_admission_blocked_and_conversion_recovers",
    "e2e_hypertable_tests::test_timescaledb_hypertable_immediate_rejected_and_conversion_contained",
    "e2e_timescaledb_tests::test_timescaledb_repro_1656_auto_row_cdc_rebuild_columnstore_and_heap_control",
    "e2e_timescaledb_tests::test_timescaledb_repro_1657_drop_detach_zero_dml_and_detached_write_isolation",
    "e2e_timescaledb_tests::test_timescaledb_scheduled_zero_dml_drop_detach_and_concurrency",
    "e2e_timescaledb_tests::test_timescaledb_chunk_rollover_differential_vs_uncertain_recovery",
    "e2e_timescaledb_tests::test_timescaledb_columnstore_mixed_joins_keyless_bulk_and_cascades",
    "e2e_timescaledb_tests::test_timescaledb_trusted_classification_roles_and_negative_controls",
    "e2e_timescaledb_tests::test_timescaledb_rollback_concurrency_restart_and_extension_order",
    "e2e_timescaledb_tests::test_timescaledb_chunk_rollover_ingest_refresh_smoke",
}


def check_pgvector_contract(contract: dict) -> None:
    suites = {suite["id"]: suite for suite in contract["required_suites"]}
    workflow = (prior.ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    prior.shared.require("pgvector-0.8.1" not in suites, "pgvector 0.8.1 is no longer an active qualification target")
    for version in ("0.8.7", "1.0.0"):
        suite = suites.get(f"pgvector-{version}", {})
        cases = suite.get("required_cases", [])
        expected_cases = PGVECTOR_CASES | ({"e2e_pgvector_upgrade_tests::test_pgvector_upgrade_087_to_100"} if version == "1.0.0" else set())
        prior.shared.require(
            set(cases) == expected_cases and len(cases) == len(expected_cases)
            and suite.get("required") is True and suite.get("kind") == "test"
            and suite.get("command_argv") == ["python3", "scripts/run_release_pgvector_suite.py", version]
            and suite.get("e2e_image") == f"pg_trickle_e2e_pgvector:{version}"
            and suite.get("runtime") is True and suite.get("requires_postgresql") is True
            and suite.get("nextest_retries") == 0,
            f"pgvector {version} must run every required case against the candidate package",
        )
        prior.shared.require(
            f"PGS_E2E_BASE_IMAGE=pg_trickle_release_candidate:local tests/build_e2e_pgvector_image.sh {version}" in workflow
            or (
                "PGS_E2E_BASE_IMAGE=pg_trickle_release_candidate:local tests/build_e2e_pgvector_image.sh" in workflow
                and f'pgvector_version: "{version}"' in workflow
            ),
            f"pgvector {version} image must derive from the candidate package",
        )
    upgrade = suites["pgvector-catalog-upgrade"]
    cases = upgrade.get("required_cases", [])
    prior.shared.require(
        set(cases) == PGVECTOR_UPGRADE_CASES and len(cases) == len(PGVECTOR_UPGRADE_CASES)
        and upgrade.get("command_argv") == ["bash", "scripts/run_release_pgvector_upgrade.sh"]
        and upgrade.get("runtime") is True and upgrade.get("upgrade") is True
        and upgrade.get("requires_postgresql") is True and upgrade.get("nextest_retries") == 0,
        "pgvector catalog upgrade must run every required case against the candidate package",
    )
    centroid_cost = suites.get("centroid-cost-matrix", {})
    prior.shared.require(
        centroid_cost.get("kind") == "measurement"
        and centroid_cost.get("artifact_id") == "linux-amd64"
        and centroid_cost.get("required") is True
        and centroid_cost.get("runtime") is True
        and centroid_cost.get("upgrade") is False
        and centroid_cost.get("requires_postgresql") is True
        and centroid_cost.get("suite_version") == "0.109.0"
        and centroid_cost.get("e2e_image") == "pg_trickle_e2e_pgvector:1.0.0"
        and centroid_cost.get("command_argv") == ["python3", "scripts/run_release_centroid_cost.py"]
        and centroid_cost.get("measurement_file") == "qualification-logs/raw/centroid-cost-matrix.json"
        and centroid_cost.get("nextest_retries") == 0
        and centroid_cost.get("required_modes") == [
            {"cache_mode": "warm", "concurrent_writer": False},
            {"cache_mode": "cold", "concurrent_writer": False},
            {"cache_mode": "warm", "concurrent_writer": True},
        ]
        and centroid_cost.get("measured_rounds_per_case") == 20
        and centroid_cost.get("controlled_writer_hold_ms") == 10,
        "centroid cost qualification must retain the required exact-package matrix",
    )


def check_live_rag_contract(contract: dict) -> None:
    suite = next((item for item in contract["required_suites"] if item["id"] == "live-rag-100k"), None)
    workflow = (prior.ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    runner = (prior.ROOT / "benchmarks/pgvector/run_release_live_rag.py").read_text(encoding="utf-8")
    prior.shared.require(
        suite is not None
        and suite.get("kind") == "measurement"
        and suite.get("artifact_id") == "linux-amd64"
        and suite.get("required") is True
        and suite.get("runtime") is True
        and suite.get("upgrade") is False
        and suite.get("requires_postgresql") is True
        and suite.get("suite_version") == "0.109.0"
        and suite.get("command_argv") == [
            "python3", "benchmarks/pgvector/run_release_live_rag.py",
            "--rows", "10000", "100000", "--dimensions", "384", "768", "1536",
        ]
        and suite.get("measurement_file") == "qualification-logs/raw/live-rag-100k.json"
        and suite.get("e2e_image") == "pg_trickle_e2e_pgvector:1.0.0"
        and not suite.get("required_cases")
        and all(marker in runner for marker in (
            "live-rag-100k-decision-table.md",
            "live-rag-100k-maintenance-p50.svg",
            "live-rag-100k-hybrid-recall.svg",
            '"raw_evidence_files"',
        ))
        and (
            "timeout-minutes: 360" in workflow
            or "timeout-minutes: 180" in prior.shared.job_block(workflow, "qualification-heavy")
        ),
        "release qualification must measure the exact package at 10,000 and 100,000 RAG documents, retain the decision table and plots, and omit a 1M case",
    )


def check_parallel_qualification_dag(contract: dict, workflow: str) -> None:
    try:
        release_qualification_plan.validate_workflow_dag(contract, workflow)
    except ValueError as error:
        prior.shared.require(False, str(error))


def check_pgvector_upgrade_script(script: str) -> None:
    for marker in (
        "pgvector/pgvector:0.8.7-pg18@sha256:c29f30688a9ad961691bdf0ec1650717cc132a5814619d80f80463d6e4c42e47",
        "pgtrickle.embedding_stream_table('upgrade_vector_st'",
        '"$VECTOR_AFTER" == "$VECTOR_BEFORE"',
        "bool_and(pgt_id IS NULL)",
        "SHOW pg_trickle.enable_centroid_state",
        "upgrade_vector_st_embedding_idx",
    ):
        prior.shared.require(marker in script, f"published vector upgrade check is missing {marker}")


def check_ann_packaging_workflow(workflow: str) -> None:
    tar_section = workflow.partition("name: Create archive (tar.gz)")[2].partition("name: Archive full SQL")[0]
    zip_section = workflow.partition("name: Create archive (zip)")[2].partition("name: Verify packaged ANN operator files")[0]
    for path in check_ann_release_payload.FILES:
        name = path.rsplit("/", 1)[-1]
        prior.shared.require(name in tar_section and name in zip_section, f"release archives must include {path}")
    prior.shared.require("run: python scripts/check_ann_release_payload.py" in workflow,
                         "release archives must verify the packaged ANN operator files")
    prior.shared.require(
        'ARCHIVE_SQL="sql/archive/pg_trickle--${VERSION}.sql"' in workflow
        and 'cp "$ARCHIVE_SQL" "$PKG_SQL"' in workflow
        and 'cmp -s "$ARCHIVE_SQL" "$PKG_SQL"' in workflow,
        "release packages must install the checked-in SQL catalog for their version",
    )


def check_retirement_contract(contract: dict) -> None:
    release_gate = next(item for item in contract["required_suites"] if item["id"] == "release-gate")
    prior.shared.require(
        release_gate["command_argv"] == ["python3", "scripts/v0_109_0_release_gate.py"],
        "release qualification must invoke the current retirement gate",
    )
    suite = next(item for item in contract["required_suites"] if item["id"] == "wal-retirement")
    names = sorted(case.split("::", 1)[1] for case in CASES)
    selector = "test(/^(" + "|".join(names) + ")$/)"
    prior.shared.require(
        set(suite["required_cases"]) == CASES and len(suite["required_cases"]) == len(CASES)
        and suite["command_argv"] == [
            "bash", "scripts/run_e2e_tests.sh", "--test-threads", "1", "--test",
            "e2e_wal_receipt_recovery_tests", "-E", selector,
        ]
        and suite["e2e_image"] == "pg_trickle_release_candidate:local",
        "retirement qualification must execute all named cases against the release candidate",
    )
    upgrade = next(item for item in contract["required_suites"] if item["id"] == "wal-retirement-upgrade")
    prior.shared.require(
        upgrade["command_argv"] == ["bash", "scripts/qualify_live_package_upgrade.sh", "0.108.3", "0.109.0"],
        "retirement upgrade must start from the actual published predecessor package",
    )
    recovery = next(item for item in contract["required_suites"] if item["id"] == "recovery")
    args = recovery["command_argv"]
    binaries = {args[index + 1] for index, arg in enumerate(args[:-1]) if arg == "--test"}
    prior.shared.require(
        {case.split("::", 1)[0] for case in recovery["required_cases"]} <= binaries,
        "recovery suite must select every required test binary",
    )
    prior.shared.require("-E" in args and args.index("-E") + 1 < len(args), "recovery suite must select its required cases")
    expression = args[args.index("-E") + 1]
    prior.shared.require(expression.startswith("test(/") and expression.endswith("/)"), "recovery selector must be a test regex")
    pattern = re.compile(expression[6:-2])
    prior.shared.require(
        all(re.fullmatch(pattern, case.split("::", 1)[1]) for case in recovery["required_cases"]),
        "recovery selector must include every required case",
    )


def check_subscription_scale_contract(contract: dict) -> None:
    prior.shared.require(
        not any(suite.get("id") == "subscription-scale-1m" for suite in contract["required_suites"]),
        "the 1M source-row subscription suite is outside v0.109.0 scope",
    )
    suite = next(
        (item for item in contract["required_suites"] if item["id"] == "subscription-scale-100k"),
        None,
    )
    prior.shared.require(suite is not None, "the exact-package subscription matrix through 100,000 rows is required")
    if suite is None:
        return
    prior.shared.require(
        suite.get("kind") == "measurement"
        and suite.get("artifact_id") == "linux-amd64"
        and suite.get("required") is True
        and suite.get("runtime") is True
        and suite.get("upgrade") is False
        and suite.get("requires_postgresql") is True
        and suite.get("suite_version") == "0.109.0"
        and suite.get("command_argv") == ["python3", "scripts/run_release_subscription_scale.py"]
        and suite.get("measurement_file") == "qualification-logs/raw/subscription-scale-100k.json"
        and suite.get("e2e_image") == "pg_trickle_e2e_pgvector:1.0.0"
        and suite.get("nextest_retries") == 0
        and suite.get("workload")
        == "exact-package 384-dimensional 1k/10k/100k source-row subscription matrix plus 100k-row analyzed trigger-free controls at 384/768 dimensions; not a RAG benchmark",
        "subscription scale must measure the exact release package through 100,000 rows separately from RAG",
    )


def check_retention_contract(contract: dict) -> None:
    suite = next(item for item in contract["required_suites"] if item["id"] == "partition-retention")
    names = sorted(case.split("::", 1)[1] for case in RETENTION_CASES)
    selector = "test(/^({})$/)".format("|".join(names))
    prior.shared.require(
        set(suite["required_cases"]) == RETENTION_CASES
        and len(suite["required_cases"]) == len(RETENTION_CASES)
        and suite["command_argv"] == [
            "bash", "scripts/run_e2e_tests.sh", "--test", "e2e_partition_tests",
            "-E", selector,
        ]
        and suite["e2e_image"] == "pg_trickle_release_candidate:local"
        and suite["runtime"] is True
        and suite["upgrade"] is False,
        "partition-retention qualification must execute the TRIM and RETAIN cases against the release candidate",
    )
    script = (prior.ROOT / "scripts/qualify_live_package_upgrade.sh").read_text(encoding="utf-8")
    check_retention_upgrade_script(script)
    upgrade_1084 = next(
        (item for item in contract["required_suites"] if item["id"] == "retention-upgrade-1084"),
        None,
    )
    prior.shared.require(upgrade_1084 is not None, "qualification contract is missing the v0.108.4 retention upgrade")
    assert upgrade_1084 is not None
    prior.shared.require(
        upgrade_1084["command_argv"] == [
            "bash", "scripts/qualify_live_package_upgrade.sh", "0.108.4", "0.109.0"
        ]
        and upgrade_1084["artifact_id"] == "linux-amd64"
        and upgrade_1084["runtime"] is True
        and upgrade_1084["upgrade"] is True
        and upgrade_1084["requires_postgresql"] is True
        and "archived v0.108.4 install catalog" in upgrade_1084["workload"],
        "retention qualification must execute a direct v0.108.4 catalog upgrade against the candidate",
    )
    for version in ("0.108.3", "0.108.4"):
        migration = (prior.ROOT / f"sql/pg_trickle--{version}--0.109.0.sql").read_text(encoding="utf-8")
        for marker in (
            "CREATE OR REPLACE FUNCTION pgtrickle.set_stream_table_partition_retention(",
            "CREATE OR REPLACE FUNCTION pgtrickle.get_stream_table_partition_retention(",
            "CREATE OR REPLACE FUNCTION pgtrickle.create_stream_table_with_retention(",
            "CREATE EVENT TRIGGER pg_trickle_ddl_start_tracker",
            "REVOKE EXECUTE ON FUNCTION pgtrickle.set_stream_table_partition_retention",
            "GRANT EXECUTE ON FUNCTION pgtrickle.set_stream_table_partition_retention",
        ):
            prior.shared.require(marker in migration, f"v{version} upgrade is missing retention marker {marker}")


def check_retention_upgrade_script(script: str) -> None:
    for marker in (
        "to_regprocedure('pgtrickle.set_stream_table_partition_retention(text,text,text,text)')",
        "to_regprocedure('pgtrickle.get_stream_table_partition_retention(text)')",
        "to_regprocedure('pgtrickle.create_stream_table_with_retention(text,text,text,text,text,text)')",
        "evtname='pg_trickle_ddl_start_tracker'",
        "get_stream_table_partition_retention('retention_upgrade_st')->>'enabled'",
        "set_stream_table_partition_retention(\n        'retention_upgrade_st', 'RETAIN', 'd', '2026-01-01')",
        "DETACH PARTITION public.retention_upgrade_old CONCURRENTLY",
        "retention_upgrade_st')->'sealed_ranges'",
        'FROM_VERSION" == "0.108.4"',
        "sql/archive/pg_trickle--0.108.4.sql",
        "SYNTHETIC_BASELINE=true",
        'FROM_VERSION" == "0.108.3" || "$FROM_VERSION" == "0.108.4"',
    ):
        prior.shared.require(marker in script, f"published upgrade runtime check is missing retention marker {marker}")


def main() -> None:
    prior.VERSION = "0.109.0"
    prior.PREVIOUS_VERSION = "0.108.3"
    prior.SOURCE_VERSIONS = ["0.108.3", "0.106.1"]
    prior.GATE_SCRIPT = "v0_109_0_release_gate.py"
    prior.REQUIRED_CASES = prior.REQUIRED_CASES | CASES | PAUSE_CASES
    prior.REQUIRED_SHARDS = prior.REQUIRED_SHARDS | {"wal-retirement"}
    prior.EXPECTED_SUITES = prior.EXPECTED_SUITES | {
        "wal-retirement", "wal-retirement-upgrade", "pgvector-0.8.7", "pgvector-1.0.0",
        "timescaledb-2.32.3", "pgvector-catalog-upgrade", "live-rag-100k",
        "subscription-scale-100k", "centroid-cost-matrix", "partition-retention",
        "retention-upgrade-1084", "field-regressions",
    }
    contract = json.loads((prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
    check_retirement_contract(contract)
    check_retention_contract(contract)
    check_pgvector_contract(contract)
    check_timescaledb_contract(contract)
    check_field_regressions_contract(contract)
    workflow_text = (prior.ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    check_ann_packaging_workflow(workflow_text)
    check_parallel_qualification_dag(contract, workflow_text)
    prior.shared.require(
        "would_replace_stream_table_storage" not in
        (prior.ROOT / "sql/archive/pg_trickle--0.109.0.sql").read_text(encoding="utf-8"),
        "#1474's v0.110.2 API must stay out of the v0.109.0 install catalog",
    )
    prior.shared.require(
        "would_replace_stream_table_storage" not in
        (prior.ROOT / "docs/SQL_REFERENCE.md").read_text(encoding="utf-8"),
        "v0.109.0's installed SQL reference must match its packaged API",
    )
    check_live_rag_contract(contract)
    check_subscription_scale_contract(contract)
    check_pgvector_upgrade_script((prior.ROOT / "scripts/qualify_live_package_upgrade.sh").read_text(encoding="utf-8"))
    prior.main()


FIELD_REGRESSION_CASES = [
    "1488-on",
    "1552-sum",
    "1552-max",
    "1565-adaptive-off",
    "1565-adaptive-on",
    "1486-holdback",
]


def check_field_regressions_contract(contract: dict) -> None:
    suite = next((item for item in contract["required_suites"] if item["id"] == "field-regressions"), None)
    workflow = (prior.ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    prior.shared.require(
        suite is not None
        and suite.get("kind") == "measurement"
        and suite.get("artifact_id") == "linux-amd64"
        and suite.get("required") is True
        and suite.get("runtime") is True
        and suite.get("upgrade") is False
        and suite.get("requires_postgresql") is True
        and suite.get("suite_version") == "0.109.0"
        and suite.get("command_argv") == ["python3", "scripts/run_release_field_regressions.py"]
        and suite.get("measurement_file") == "qualification-logs/raw/field-regressions.json"
        and suite.get("e2e_image") == "pg_trickle_release_candidate:local"
        and suite.get("required_field_cases") == FIELD_REGRESSION_CASES
        and "qualification-field-regressions:" in workflow
        and "--suite field-regressions" in workflow
        and "needs.qualification-field-regressions.result" in workflow,
        "release qualification must run all required field regressions against the exact release candidate package",
    )


def check_timescaledb_contract(contract: dict) -> None:
    suites = {suite["id"]: suite for suite in contract["required_suites"]}
    workflow = (prior.ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    dockerfile = (prior.ROOT / "tests/Dockerfile.release-e2e").read_text(encoding="utf-8")
    version = "2.32.3"
    configuration_id = "timescaledb-pg18.7-2.32.3"
    suite = suites.get(f"timescaledb-{version}", {})
    cases = suite.get("required_cases", [])
    prior.shared.require(
        set(cases) == TIMESCALEDB_CASES
        and len(cases) == len(TIMESCALEDB_CASES)
        and suite.get("required") is True
        and suite.get("kind") == "test"
        and suite.get("command_argv")
        == ["python3", "scripts/run_release_timescaledb_suite.py", version]
        and suite.get("e2e_image") == f"pg_trickle_e2e_timescaledb:{version}"
        and suite.get("runtime") is True
        and suite.get("upgrade") is False
        and suite.get("requires_postgresql") is True
        and suite.get("nextest_retries") == 0,
        f"timescaledb {version} must run every required safety case against the candidate package",
    )
    prior.shared.require(
        f"compatibility_configuration_id: {configuration_id}" in workflow
        and 'PGS_E2E_BASE_IMAGE=pg_trickle_release_candidate:local tests/build_e2e_timescaledb_image.sh \\\n              "${{ matrix.compatibility_configuration_id }}"' in workflow,
        f"timescaledb {version} image must derive from the candidate package",
    )
    check_timescaledb_runtime_base(workflow, dockerfile)


def check_timescaledb_runtime_base(workflow: str, dockerfile: str) -> None:
    configuration = timescaledb_compatibility.configuration(
        timescaledb_compatibility.load_matrix(), "timescaledb-pg18.7-2.32.3"
    )
    prior.shared.require(
        configuration["postgres_version"] == "18.7"
        and configuration["timescaledb_version"] == "2.32.3"
        and 'POSTGRES_BASE_IMAGE="$(python3 scripts/timescaledb_compatibility.py show \\\n              "${{ matrix.compatibility_configuration_id }}" base_image)"' in workflow
        and '--build-arg "POSTGRES_BASE_IMAGE=${POSTGRES_BASE_IMAGE}"' in workflow
        and "ARG POSTGRES_BASE_IMAGE=postgres:18.6\nFROM ${POSTGRES_BASE_IMAGE}" in dockerfile,
        "TimescaleDB qualification must use a PostgreSQL 18.7 candidate image",
    )


if __name__ == "__main__":
    main()
