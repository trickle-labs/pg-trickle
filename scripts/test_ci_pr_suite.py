"""Guard the PR allocation, runner invocation, and terminal merge verdict."""

import copy
import json
import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import check_ci_results
import check_lsn_verification
import ci_pr_suite
import run_ci_allocation


class AllocationTests(unittest.TestCase):
    def test_v0111_stale_window_recovery_has_a_pinned_scheduled_invocation(self):
        case = "e2e_upgrade_tests::test_upgrade_v0111_stale_grouped_window_requires_reinitialize"
        policy = json.loads((ci_pr_suite.ROOT / ".github/ci-suites.json").read_text())
        self.assertEqual(policy["case_allocations"][case]["allocation"], "scheduled_only")
        self.assertIn(case, policy["scheduled_cases"])

        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        upgrade = workflow.split("  upgrade-e2e-tests:\n")[1].split(
            "  # ── Benchmark regression gate", 1
        )[0]
        self.assertIn("if: matrix.from == '0.108.3'", upgrade)
        self.assertIn("c19b7dbb477a65f9917857d21c9f643a7acee900f94f2c3125094aaeea54f6da", upgrade)
        self.assertIn('echo "PGS_UPGRADE_V0111_DIR=$history/package"', upgrade)
        self.assertIn("not test(test_upgrade_v0111_stale_grouped_window_requires_reinitialize)", upgrade)
        self.assertIn("--no-tests fail --retries 0", upgrade)
        self.assertIn("test(test_upgrade_v0111_stale_grouped_window_requires_reinitialize)", upgrade)

    def test_current_inventory_and_permanent_regressions_are_covered(self):
        full = ci_pr_suite.targets()
        for name in (
            "e2e_refresh_atomicity_tests", "e2e_long_txn_visibility_tests",
            "e2e_keyless_duplicate_tests", "e2e_safety_tests", "e2e_rls_wal_tests",
            "e2e_dvm_corpus_tests", "e2e_dvm_negative_control_tests",
            "e2e_dvm_semantic_mutant_tests",
            "e2e_sensitivity_baseline_tests", "e2e_window_state_recovery_tests",
            "e2e_dag_operations_tests", "e2e_dag_concurrent_tests",
            "e2e_monitoring_tests", "e2e_stmt_cdc_tests", "e2e_ownership_tests",
            "e2e_scheduler_tests", "e2e_dvm_failpoint_tests",
            "e2e_shadow_primitives_tests",
        ):
            self.assertIn(name, full)

    def test_sensitive_cases_are_run_serially_on_both_allocations(self):
        expected = [
            "./scripts/run_e2e_tests.sh", "--profile", "ci", "--retries", "0",
            "--no-fail-fast", "--test-threads", "1",
            "--test", "e2e_wal_receipt_recovery_tests", "--test", "e2e_v043_tests",
            "--test", "e2e_lsn_contract_tests",
            "--test", "e2e_property_circular_tests",
            "--test", "e2e_v0878_security_tests", "-E",
            "test(=test_wal_recovery_before_receipt_commit_preserves_committed_changes) | "
            "test(=test_wal_recovery_after_receipt_commit_before_ack_converges_once) | "
            "test(=test_wal_recovery_after_apply_before_ack_does_not_reapply) | "
            "test(=test_wal_recovery_after_slot_advance_finishes_acknowledgement) | "
            "test(=test_wal_receipt_commit_order_preserves_late_old_lsn_transaction) | "
            "test(=test_wal_trigger_fallback_received_receipt_requires_rebaseline) | "
            "test(=test_wal_trigger_fallback_undecoded_commit_requires_rebaseline) | "
            "test(=test_wal_recovery_semantic_controls_are_detected) | "
            "test(=test_t_a44_10_insert_correctness) | "
            "test(=test_lsn_manual_refresh_own_writes_visible_in_caller_transaction) | "
            "test(=test_lsn_manual_refresh_fixed_snapshots_preserve_frontier) | "
            "test(=test_lsn_scheduler_cdc_holdback_recovers_after_long_writer) | "
            "test(=test_prop_monotone_cycle_small_graph_converges) | "
            "test(=test_v0878_revoked_source_preserves_state_and_stages)",
        ]
        with patch("sys.argv", ["ci_pr_suite.py"]), patch(
            "ci_pr_suite.subprocess.run", return_value=SimpleNamespace(returncode=0),
        ) as run:
            self.assertEqual(ci_pr_suite.main(), 0)
        serial = next(call.args[0] for call in run.call_args_list if "--no-fail-fast" in call.args[0])
        self.assertIn(
            "not (binary(=e2e_wal_receipt_recovery_tests) & test(=test_wal_recovery_before_receipt_commit_preserves_committed_changes))",
            run.call_args_list[0].args[0][-1],
        )
        self.assertIn(
            "(not binary(=e2e_partition_tests) | ",
            run.call_args_list[0].args[0][-1],
        )
        self.assertIn("not test(/^e2e::oracle::/)", run.call_args_list[0].args[0][-1])
        self.assertEqual(serial, expected)

        before = run_ci_allocation.commands("before", "full")
        after = run_ci_allocation.commands("after", "full")
        self.assertIn("not (binary(=e2e_wal_receipt_recovery_tests)", before[0][-1])
        self.assertEqual(before[2], run_ci_allocation.serial_case_command())
        self.assertEqual(after[0][1:3], ["scripts/ci_pr_suite.py", "--no-fail-fast"])

    def fixture(self, root):
        (root / "tests").mkdir()
        (root / "scripts").mkdir()
        (root / ".github").mkdir()
        (root / "tests/e2e_example_tests.rs").write_text(
            "#[tokio::test]\nasync fn test_example() {}\n"
        )
        (root / "scripts/run_light_e2e_tests.sh").write_text("    e2e_example_tests\n")
        (root / "scripts/run_dvm_integration_tests.sh").write_text("DVM_TESTS=(\n)\n")
        (root / ".github/ci-suites.json").write_text(json.dumps({
            "pr_full": [],
            "pr_full_case_allowlist": {},
            "pr_full_shard_2": [],
            "pr_pure": [],
            "shared_pure_submodules": ["e2e::oracle::", "dvm_fuzz::"],
            "dvm_components": [],
            "integration_targets": [],
            "scheduled_only": {},
            "scheduled_cases": {},
            "case_allocations": {
                "e2e_example_tests::test_example": {
                    "allocation": "light_only",
                    "dual_reason": None,
                },
            },
        }))

    def test_shards_cover_each_target_once_and_keep_witnesses_isolated(self):
        self.assertTrue({
            "e2e_drain_mode_tests", "e2e_long_txn_visibility_tests",
            "e2e_shadow_primitives_tests",
        } <= ci_pr_suite.SCHEDULER_ISOLATED)
        shards = []
        policy = json.loads((ci_pr_suite.ROOT / ".github/ci-suites.json").read_text())
        shard_2 = set(policy["pr_full_shard_2"])
        all_targets = set(ci_pr_suite.targets())
        self.assertIn("e2e_v078_tests", ci_pr_suite.SCHEDULER_ISOLATED)
        self.assertIn("e2e_dvm_strategy_tests", ci_pr_suite.SCHEDULER_ISOLATED)
        self.assertIn("e2e_bgworker_tests", ci_pr_suite.SCHEDULER_ISOLATED)
        for shard in (1, 2):
            with patch("sys.argv", ["ci_pr_suite.py", "--shard", str(shard)]), patch(
                "ci_pr_suite.subprocess.run", return_value=SimpleNamespace(returncode=0)
            ) as run:
                self.assertEqual(ci_pr_suite.main(), 0)
                commands = [call.args[0] for call in run.call_args_list]
                selected = {
                    command[index + 1]
                    for command in commands
                    for index, arg in enumerate(command[:-1])
                    if arg == "--test"
                }
                expected = {name for name in all_targets if (name in shard_2) == (shard == 2)}
                self.assertEqual(selected, expected)
                for command in commands:
                    self.assertEqual(command[command.index("--retries") + 1], "0")
                scheduler_runs = {
                    command[command.index("--test") + 1]
                    for command in commands[1:]
                    if "--test-threads" in command and "--no-fail-fast" not in command
                    and command[command.index("--test") + 1] in ci_pr_suite.SCHEDULER_ISOLATED
                }
                self.assertEqual(scheduler_runs, expected & ci_pr_suite.SCHEDULER_ISOLATED)
                serial = [command for command in commands if "--no-fail-fast" in command]
                self.assertEqual(len(serial), 1)
                self.assertIn("--test-threads", serial[0])
                serial_cases = [
                    (binary, test) for binary, test in ci_pr_suite.SERIAL_CASES
                    if binary in expected and binary not in ci_pr_suite.SCHEDULER_ISOLATED
                ]
                self.assertEqual(
                    serial[0][serial[0].index("-E") + 1],
                    " | ".join(f"test(={test})" for _, test in serial_cases),
                )
                shards.append(selected)
        self.assertEqual(shards[0] | shards[1], all_targets)
        self.assertFalse(set(shards[0]) & set(shards[1]))
        for name in ("e2e_refresh_atomicity_tests", "e2e_failure_recovery_tests", "e2e_dvm_failpoint_tests"):
            self.assertIn(name, shards[0])

    def test_invalid_shard_allocation_fails_closed(self):
        for allocation in (["e2e_missing"], ["e2e_refresh_atomicity_tests"],
                           ["e2e_one", "e2e_one"], [], ["e2e_one", "e2e_refresh_atomicity_tests"]):
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.fixture(root)
                path = root / ".github/ci-suites.json"
                policy = json.loads(path.read_text())
                policy.update(pr_full=["e2e_one", "e2e_refresh_atomicity_tests"], pr_full_shard_2=allocation)
                path.write_text(json.dumps(policy))
                with self.assertRaisesRegex(ValueError, "invalid full-suite shard"):
                    ci_pr_suite.targets(root)

    def test_both_shards_propagate_failure_and_cancellation(self):
        for shard in (1, 2):
            for status in (1, 130):
                with patch("sys.argv", ["ci_pr_suite.py", "--shard", str(shard)]), patch(
                    "ci_pr_suite.subprocess.run", return_value=SimpleNamespace(returncode=status)
                ) as run:
                    self.assertEqual(ci_pr_suite.main(), status)
                    self.assertEqual(run.call_count, 1)

    def test_repetition_has_pr_regressions_and_executable_nightly_destination(self):
        policy = json.loads((ci_pr_suite.ROOT / ".github/ci-suites.json").read_text())
        self.assertIn("failure_recovery", policy["scheduled_repetitions"])
        runner = (ci_pr_suite.ROOT / "scripts/run_failure_recovery_repetition.sh").read_text()
        cases = re.findall(r"test\((test_\w+)\)", runner)
        self.assertEqual(len(set(cases)), 16)
        self.assertIn('test(test_scheduler_inline_full_refresh_lock_timeout_does_not_crash_server)', runner)
        self.assertIn('test(test_scheduler_inline_full_refresh_insert_error_rolls_back_partial_refresh)', runner)
        self.assertIn('--test e2e_scheduler_tests', runner)
        sources = "\n".join((ci_pr_suite.ROOT / "tests" / f"{name}.rs").read_text() for name in (
            "e2e_failure_recovery_tests", "e2e_dvm_failpoint_tests", "e2e_refresh_atomicity_tests",
            "e2e_scheduler_tests",
        ))
        for case in cases:
            self.assertIn(f"fn {case}(", sources)
        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        pr = workflow.split("  e2e-sensitive-gate:\n")[1].split("  pr-correctness:")[0]
        self.assertIn("fail-fast: false", pr)
        self.assertIn("shard: [1, 2]", pr)
        self.assertIn("ci_pr_suite.py --shard ${{ matrix.shard }}", pr)
        self.assertIn("matrix.shard == 1 && steps.full-image.outcome == 'success'", pr)
        self.assertIn("FAILURE_RECOVERY_ATTEMPTS: '2'", pr)
        nightly = workflow.split("  production-recovery-qualification:\n")[1].split("  unsafe-boundary-asan:")[0]
        self.assertIn("github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'", nightly)
        self.assertIn("cron: '0 3 * * *'", workflow)
        self.assertIn("FAILURE_RECOVERY_ATTEMPTS: '10'", nightly)
        self.assertIn("bash ./scripts/run_failure_recovery_repetition.sh", nightly)
        self.assertIn("name: failure-recovery-repetition-nightly", nightly)
        self.assertIn("if-no-files-found: error", nightly)
        self.assertIn("always() && steps.recovery-image.outcome == 'success' && github.event_name != 'pull_request'", nightly)
        self.assertIn("outputs.production_recovery_changed == 'true'", nightly)
        self.assertIn("args+=(--test-threads 1 --retries 0)", nightly)
        self.assertIn("args+=(--run-ignored all)", nightly)

    def test_phase0_uses_an_exact_candidate_package_and_keeps_every_witness(self):
        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        phase0 = workflow.split("  phase0-sensitive-qualification:\n")[1].split(
            "  release-evidence-runtime:\n"
        )[0]
        sensitive = workflow.split("  e2e-sensitive-gate:\n")[1].split("  pr-correctness:")[0]
        witness_cases = re.findall(
            r"async fn (test_q1_\w+)",
            (ci_pr_suite.ROOT / "tests/e2e_shadow_primitives_tests.rs").read_text(),
        )
        expected_cases = [
            "test_q1_bgw_helper_termination_rolls_back_uncommitted_pin",
            "test_q1_bgw_builder_registration_failure_releases_helper",
            "test_q1_bgw_builder_termination_rolls_back_helper_pin",
            "test_q1_dynamic_worker_spawn_fails_cleanly_when_postgres_slots_are_exhausted",
            "test_q1_phase0_bgw_pair_bypasses_saturated_extension_worker_quota",
            "test_q1_two_bgw_handoff_imports_post_discovery_read_committed_snapshot",
        ]

        self.assertIn("needs: [light-e2e-package, release-qualification-contract]", phase0)
        self.assertNotIn("e2e-sensitive-gate", phase0.split("    needs:", 1)[1].split("\n", 1)[0])
        self.assertIn("run: bash scripts/ci_prepare_disk.sh", phase0)
        self.assertIn("uses: ./.github/actions/setup-pgrx", phase0)
        self.assertIn("PGT_PACKAGE_FEATURES: pg18,phase0-test-hooks", phase0)
        self.assertIn("PGT_BUILDER_TARGET_DIR: /build/target/builder-release", phase0)
        self.assertIn("docker pull ghcr.io/trickle-labs/pg-trickle/builder:pg18", phase0)
        self.assertIn("--from-package target/phase0-package", phase0)
        self.assertIn("--expected-commit \"$PGT_RELEASE_CANDIDATE_COMMIT\"", phase0)
        self.assertIn("--require-feature phase0-test-hooks", phase0)
        package_script = (ci_pr_suite.ROOT / "scripts/run_light_e2e_tests.sh").read_text()
        self.assertIn('PACKAGE_FEATURES="${PGT_PACKAGE_FEATURES:-pg18}"', package_script)
        self.assertIn('chown "${HOST_UID}:${HOST_GID}" /build/tests/generated/schema.rs', package_script)
        self.assertIn('cargo pgrx package --features "${PGT_PACKAGE_FEATURES:-pg18}"', package_script)
        self.assertIn('--features "${PACKAGE_FEATURES}"', package_script)
        self.assertIn("--features pg18,phase0-test-hooks", phase0)
        self.assertIn("--test-threads 1", phase0)
        self.assertIn("--retries 0", phase0)
        self.assertIn("-E 'test(/^test_q1_/)'", phase0)
        self.assertEqual(len(witness_cases), 6)
        self.assertCountEqual(witness_cases, expected_cases)
        for case in expected_cases:
            qualified = f"e2e_shadow_primitives_tests::{case}"
            self.assertIn(f"--expected-case {qualified}", phase0)
            self.assertIn(f"--require-case \"$case\" --require-passed-case \"$case\"", phase0)
        self.assertIn("--expected-invocations 1", phase0)
        self.assertIn("--expected-tests 6", phase0)
        self.assertNotIn("Run Phase 0 two-BGW qualification", sensitive)
        report_upload = sensitive.split("      - name: Upload sensitive E2E immutable test reports\n")[1]
        self.assertIn("path: ${{ runner.temp }}/ci-test-reports/sensitive-shard-${{ matrix.shard }}", report_upload)
        self.assertIn("if-no-files-found: error", report_upload)
        pr = workflow.split("  pr-correctness:\n")[1]
        self.assertIn("- phase0-sensitive-qualification", pr.split("    runs-on:", 1)[0])

    def test_pure_tier_rejects_installed_tests_and_conflicting_allocation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            policy_path = root / ".github/ci-suites.json"
            policy = json.loads(policy_path.read_text())
            policy["pr_pure"] = ["e2e_example_tests"]
            policy_path.write_text(json.dumps(policy))
            with self.assertRaisesRegex(ValueError, "conflicting"):
                ci_pr_suite.targets(root)
            (root / "scripts/run_light_e2e_tests.sh").write_text("")
            (root / "tests/e2e_example_tests.rs").write_text("#[tokio::test]")
            with self.assertRaisesRegex(ValueError, "database test allocated to pure tier"):
                ci_pr_suite.targets(root)

    def test_pure_runner_and_failure_propagation(self):
        for status in (0, 1, 130):
            with self.subTest(status=status), patch("sys.argv", ["ci_pr_suite.py", "--pure"]), patch(
                "ci_pr_suite.subprocess.run"
            ) as run:
                run.return_value.returncode = status
                self.assertEqual(ci_pr_suite.main(), status)
                self.assertEqual(run.call_args.args[0], [
                    "cargo", "test", "--features", "pg18", "--test", "e2e_dvm_fuzz_tests",
                    "--", "--test-threads=1",
                ])

    def test_proof_dependencies_and_consolidated_sensitive_selection(self):
        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        package = workflow.split("  light-e2e-package:\n")[1].split("  release-evidence-runtime:")[0]
        self.assertIn("needs: [release-qualification-contract]", package)
        self.assertIn("needs.release-qualification-contract.outputs.runtime", package)
        candidate = workflow.split("  lsn-candidate-runtime:\n")[1].split("    steps:")[0]
        self.assertIn("needs: [light-e2e-package, release-qualification-contract]", candidate)
        unit = workflow.split("  unit-tests:\n")[1].split("  unit-tests-macos:")[0]
        self.assertIn("python3 scripts/ci_pr_suite.py --pure", unit)
        self.assertNotIn("detect-e2e-gates", workflow)
        self.assertNotIn("report_paths: 'target/nextest/ci/junit.xml'", workflow)
        contract_job = workflow.split("  release-qualification-contract:\n")[1].split("  unit-tests:\n")[0]
        self.assertIn("scripts/check_upgrade_completeness.sh", contract_job)
        self.assertIn("Exercise OpenTelemetry Collector OTLP/HTTP contract", contract_job)
        evidence_job = workflow.split("  release-evidence-runtime:\n")[1].split("  light-e2e-tests:\n")[0]
        for source in ("0.106.1", "0.108.3", "0.109.0"):
            self.assertIn(f'bash scripts/qualify_live_package_upgrade.sh {source} "$candidate"', evidence_job)
        for wf_name in ("pgvector-conformance.yml", "live-rag-fixture.yml", "security.yml"):
            wf_text = (ci_pr_suite.ROOT / ".github/workflows" / wf_name).read_text()
            self.assertIn("cancel-in-progress: true", wf_text)
        for name, expected_needs in (
            ("e2e-sensitive-gate", "needs: [light-e2e-package, release-qualification-contract]"),
            ("unsafe-boundary-asan", "needs: release-qualification-contract"),
        ):
            gate = workflow.split(f"  {name}:\n")[1].split("    runs-on:")[0]
            self.assertIn(expected_needs, gate)
            self.assertIn("!github.event.pull_request.draft", gate)
            self.assertIn("needs.release-qualification-contract.outputs.runtime == 'true'", gate)
        smoke = workflow.split("  e2e-smoke:\n")[1].split("    timeout-minutes:")[0]
        self.assertIn("E2E smoke test (post-merge gate)", smoke)
        self.assertIn("github.event_name == 'push'", smoke)
        self.assertIn("needs.release-qualification-contract.outputs.runtime == 'true'", smoke)
        paths = (ci_pr_suite.ROOT / ".github/ci-paths.yml").read_text()
        self.assertIn("'scripts/ci_prepare_disk.sh'", paths.split("harness:\n")[1].split("benchmarks:\n")[0])
        self.assertIn("'scripts/ci_prepare_disk.sh'", paths.split("failure_recovery_changed:\n")[1].split("unsafe_boundary_changed:\n")[0])
        asan = workflow.split("  unsafe-boundary-asan:\n")[1].split("  e2e-sensitive-gate:\n")[0]
        self.assertIn("--test e2e_scheduler_tests", asan)
        self.assertIn("--expected-case e2e_scheduler_tests::test_scheduler_inline_full_refresh_lock_timeout_does_not_crash_server", asan)
        self.assertIn("--expected-case e2e_scheduler_tests::test_scheduler_inline_full_refresh_insert_error_rolls_back_partial_refresh", asan)
        self.assertIn("--require-label scheduler-boundary-asan", asan)

    def test_proof_consolidation_cannot_skip_verification_or_ungate_package(self):
        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        check_lsn_verification.check_ci_contract(workflow)
        for old, new in (
            ("  release-qualification-contract:\n", "  release-qualification-contract:\n    if: false\n"),
            ("  release-qualification-contract:\n", "  release-qualification-contract:\n    continue-on-error: true\n"),
            ("      - name: Run pinned Verus baseline and mutation control\n",
             "      - name: Run pinned Verus baseline and mutation control\n        if: false\n"),
            ("      - name: Run pinned Verus baseline and mutation control\n",
             "      - name: Run pinned Verus baseline and mutation control\n        continue-on-error: true\n"),
            ("run: python3 scripts/check_lsn_verification.py\n", "run: python3 scripts/check_lsn_verification.py --contract-only\n"),
            ("needs: [release-qualification-contract]", "needs: []"),
            ("    if: >\n      needs.release-qualification-contract.outputs.defer_to_queue != 'true' &&\n"
             "      (needs.release-qualification-contract.outputs.runtime == 'true' && (github.event_name != 'pull_request'",
             "    if: >\n      always() && needs.release-qualification-contract.outputs.defer_to_queue != 'true' &&\n"
             "      (needs.release-qualification-contract.outputs.runtime == 'true' && (github.event_name != 'pull_request'"),
        ):
            with self.subTest(mutation=new), self.assertRaises(ValueError):
                self.assertIn(old, workflow)
                check_lsn_verification.check_ci_contract(workflow.replace(old, new))

    def test_new_target_requires_explicit_allocation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/e2e_new.rs").write_text("")
            with self.assertRaisesRegex(ValueError, "unmapped targets.*e2e_new"):
                ci_pr_suite.targets(root)

    def test_light_conditional_requires_full_harness(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                '#[cfg(not(feature = "light-e2e"))]\n#[tokio::test]\nasync fn test_example() {}\n'
            )
            with self.assertRaisesRegex(ValueError, "full-harness cases omitted"):
                ci_pr_suite.targets(root)

    def test_runner_propagates_test_failure_and_cancellation(self):
        for status in (1, 130):
            with self.subTest(status=status), patch("sys.argv", ["ci_pr_suite.py"]), patch(
                "ci_pr_suite.subprocess.run"
            ) as run:
                run.return_value.returncode = status
                self.assertEqual(ci_pr_suite.main(), status)
                command = run.call_args.args[0]
                self.assertEqual(command[:4], ["./scripts/run_e2e_tests.sh", "--shared-container", "--profile", "ci"])
                self.assertNotIn("e2e_*", command)
                self.assertEqual(command[command.index("--retries") + 1], "0")

    def test_isolated_scheduler_failure_propagates_without_retries(self):
        for failed_phase in (1, 2, 3):
            with self.subTest(failed_phase=failed_phase), patch(
                "sys.argv", ["ci_pr_suite.py", "--shard", "2"]
            ), patch("ci_pr_suite.subprocess.run") as run:
                run.side_effect = [
                    SimpleNamespace(returncode=value)
                    for value in ([0] * failed_phase + [130])
                ]
                self.assertEqual(ci_pr_suite.main(), 130)
                self.assertEqual(run.call_count, failed_phase + 1)
                command = run.call_args.args[0]
                self.assertEqual(command[command.index("--test-threads") + 1], "1")
                self.assertEqual(command[command.index("--retries") + 1], "0")

    def test_atomicity_runs_isolated_without_retries_and_propagates_failure(self):
        for status in (0, 1, 130):
            with self.subTest(status=status), patch("sys.argv", ["ci_pr_suite.py"]), patch(
                "ci_pr_suite.subprocess.run"
            ) as run:
                atomicity_index = 1 + len(ci_pr_suite.SCHEDULER_ISOLATED)
                run.side_effect = [
                    SimpleNamespace(returncode=value)
                    for value in ([0] * atomicity_index + [status, 0])
                ]
                self.assertEqual(ci_pr_suite.main(), status)
                self.assertNotIn("e2e_refresh_atomicity_tests", run.call_args_list[0].args[0])
                self.assertEqual(len(run.call_args_list), atomicity_index + 2 if status == 0 else atomicity_index + 1)
                self.assertEqual(run.call_args_list[atomicity_index].args[0], [
                    "./scripts/run_e2e_tests.sh", "--profile", "ci", "--test",
                    "e2e_refresh_atomicity_tests", "--test-threads", "1", "--retries", "0",
                    "-E", "not test(/^e2e::oracle::/) & not test(/^dvm_fuzz::/)",
                ])
                if status == 0:
                    self.assertIn("--no-fail-fast", run.call_args_list[atomicity_index + 1].args[0])

    def test_new_case_in_existing_binary_and_stale_case_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                "#[tokio::test]\nasync fn test_example() {}\n"
                "#[tokio::test]\nasync fn test_unmapped_new_case() {}\n"
            )
            with self.assertRaisesRegex(ValueError, "unmapped test cases.*test_unmapped_new_case"):
                ci_pr_suite.targets(root)
            (root / "tests/e2e_example_tests.rs").write_text("")
            with self.assertRaisesRegex(ValueError, "stale case allocations.*test_example"):
                ci_pr_suite.targets(root)

    def test_unknown_non_e2e_file_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/unknown_helper_tests.rs").write_text("#[test]\nfn helper() {}\n")
            with self.assertRaisesRegex(ValueError, "unmapped non-e2e test files.*unknown_helper_tests"):
                ci_pr_suite.targets(root)

    def test_inline_non_pause_not_light_and_pause_guard_allocations(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                "#[tokio::test]\nasync fn test_example() {\n"
                '    #[cfg(not(feature = "light-e2e"))]\n'
                "    db.restart();\n"
                "}\n"
            )
            with self.assertRaisesRegex(ValueError, "inline non-pause"):
                ci_pr_suite.targets(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                "#[tokio::test]\nasync fn test_example() {\n"
                '    #[cfg(not(feature = "light-e2e"))]\n'
                '    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY[\'s\'])");\n'
                "}\n"
            )
            with patch("ci_pr_suite.SERIAL_CASES", []):
                self.assertEqual(ci_pr_suite.targets(root), [])

    def test_unsafe_hooks_ignore_and_dual_reason_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                '#[cfg(feature = "e2e-unsafe-test-hooks")]\n#[tokio::test]\nasync fn test_example() {}\n'
            )
            with self.assertRaisesRegex(ValueError, "asan_only"):
                ci_pr_suite.targets(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                "#[ignore]\n#[tokio::test]\nasync fn test_example() {}\n"
            )
            with self.assertRaisesRegex(ValueError, "scheduled_only"):
                ci_pr_suite.targets(root)
            (root / "tests/e2e_example_tests.rs").write_text(
                "#[tokio::test]\nasync fn test_example() {}\n"
            )
            policy_path = root / ".github/ci-suites.json"
            policy = json.loads(policy_path.read_text())
            policy["case_allocations"]["e2e_example_tests::test_example"] = {
                "allocation": "dual",
                "dual_reason": "",
            }
            policy_path.write_text(json.dumps(policy))
            with self.assertRaisesRegex(ValueError, "dual_reason"):
                ci_pr_suite.targets(root)

    def test_allowlist_and_case_filter_expressions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            (root / "tests/e2e_mixed.rs").write_text(
                "#[tokio::test]\nasync fn test_keep() {}\n"
                "#[tokio::test]\nasync fn test_light_only() {}\n"
            )
            (root / "tests/e2e_full_other.rs").write_text(
                '#[cfg(not(feature = "light-e2e"))]\n#[tokio::test]\nasync fn test_other() {}\n'
            )
            (root / "scripts/run_light_e2e_tests.sh").write_text(
                "    e2e_example_tests\n    e2e_mixed\n"
            )
            policy_path = root / ".github/ci-suites.json"
            policy = json.loads(policy_path.read_text())
            policy.update(
                pr_full=["e2e_mixed", "e2e_full_other"],
                pr_full_shard_2=["e2e_full_other"],
                pr_full_case_allowlist={"e2e_mixed": ["test_keep"]},
            )
            policy["case_allocations"].update({
                "e2e_mixed::test_keep": {"allocation": "dual", "dual_reason": "diff runtime"},
                "e2e_mixed::test_light_only": {"allocation": "light_only", "dual_reason": None},
                "e2e_full_other::test_other": {"allocation": "full_only", "dual_reason": None},
            })
            policy_path.write_text(json.dumps(policy))
            with patch("ci_pr_suite.SERIAL_CASES", []):
                self.assertEqual(ci_pr_suite.targets(root), ["e2e_mixed", "e2e_full_other"])
            flt = ci_pr_suite.build_parallel_filter(
                ["e2e_mixed"], [], [], {"e2e_mixed": ["test_keep"]}, ["e2e::oracle::", "dvm_fuzz::"],
            )
            self.assertIn("(not binary(=e2e_mixed) | test(=test_keep))", flt)
            self.assertIn("not test(/^e2e::oracle::/)", flt)
            self.assertIn("not test(/^dvm_fuzz::/)", flt)
            iso = ci_pr_suite.build_isolated_filter(
                "e2e_mixed", {"e2e_mixed": ["test_keep"]}, ["e2e::oracle::"],
            )
            self.assertEqual(iso, "(test(=test_keep)) & not test(/^e2e::oracle::/)")
            # Drift: dropping test_keep or omitting allowlist entry must fail closed.
            policy["pr_full_case_allowlist"]["e2e_mixed"] = []
            policy_path.write_text(json.dumps(policy))
            with self.assertRaisesRegex(ValueError, "invalid or empty pr_full_case_allowlist"):
                ci_pr_suite.targets(root)


class RepetitionTests(unittest.TestCase):
    def test_every_attempt_is_retained_and_a_later_pass_cannot_hide_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "scripts").mkdir()
            runner = root / "scripts/run_e2e_tests.sh"
            runner.write_text(
                '#!/bin/bash\n'
                'printf "%s\\n" "$*" >> calls\n'
                'if [ "$(wc -l < calls)" -eq 1 ]; then exit 1; fi\n'
            )
            runner.chmod(0o755)
            result = subprocess.run(
                ["bash", str(ci_pr_suite.ROOT / "scripts/run_failure_recovery_repetition.sh")],
                cwd=root, capture_output=True, text=True,
                env=dict(os.environ, FAILURE_RECOVERY_ATTEMPTS="2",
                         FAILURE_RECOVERY_ARTIFACT_DIR=str(root / "witnesses")),
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            summary = (root / "witnesses/summary.tsv").read_text().splitlines()
            self.assertEqual([line.split("\t")[:2] for line in summary[1:]], [["1", "1"], ["2", "0"]])
            for attempt in (1, 2):
                self.assertTrue((root / f"witnesses/attempt-{attempt}.log").exists())
            calls = (root / "calls").read_text().splitlines()
            self.assertEqual(len(calls), 2)
            for call in calls:
                self.assertIn("--test-threads 1", call)
                self.assertIn("--retries 0", call)
                self.assertIn("test_refresh_caller_rollback_preserves_committed_state", call)
                self.assertIn("--test e2e_scheduler_tests", call)
                self.assertIn("test_scheduler_retries_full_when_upstream_is_locked", call)
                self.assertIn("test_scheduler_inline_full_refresh_lock_timeout_does_not_crash_server", call)
                self.assertIn("test_scheduler_inline_full_refresh_insert_error_rolls_back_partial_refresh", call)

    def test_nonpositive_or_invalid_repetition_count_cannot_pass(self):
        for attempts in ("0", "-1", "abc", "1.5"):
            result = subprocess.run(
                ["bash", str(ci_pr_suite.ROOT / "scripts/run_failure_recovery_repetition.sh")],
                capture_output=True, text=True,
                env=dict(os.environ, FAILURE_RECOVERY_ATTEMPTS=attempts),
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("positive integer", result.stderr)


class DiskPreparationTests(unittest.TestCase):
    def test_ample_space_skips_cleanup_and_tight_space_retains_it(self):
        for available, cleanup in ((87 * 1024 * 1024, False), (60 * 1024 * 1024, False), (10 * 1024 * 1024, True)):
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                for name, body in {
                    "df": f'printf "Filesystem Blocks Used Available Capacity Mounted\\nroot 100 0 {available} 0 /\\n"\n',
                    "sudo": 'printf "%s\\n" "$*" > cleanup\n',
                }.items():
                    path = root / name
                    path.write_text("#!/bin/bash\n" + body)
                    path.chmod(0o755)
                result = subprocess.run(
                    ["bash", str(ci_pr_suite.ROOT / "scripts/ci_prepare_disk.sh")],
                    cwd=root, capture_output=True, text=True,
                    env=dict(os.environ, PATH=f"{root}:/usr/bin:/bin", GITHUB_ACTIONS="true",
                             RUNNER_OS="Linux", AGENT_TOOLSDIRECTORY="/runner/tools"),
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((root / "cleanup").exists(), cleanup)
                if cleanup:
                    self.assertEqual((root / "cleanup").read_text().strip(),
                                     "rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /usr/local/share/boost /runner/tools")

    def test_local_machine_is_not_cleaned(self):
        result = subprocess.run(
            ["bash", str(ci_pr_suite.ROOT / "scripts/ci_prepare_disk.sh")],
            capture_output=True, text=True, env=dict(os.environ, GITHUB_ACTIONS="false"),
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("only supported", result.stderr)


    def test_atomicity_runs_isolated_without_retries_and_propagates_failure(self):
        for status in (0, 1, 130):
            with self.subTest(status=status), patch("sys.argv", ["ci_pr_suite.py"]), patch(
                "ci_pr_suite.subprocess.run"
            ) as run:
                atomicity_index = 1 + len(ci_pr_suite.SCHEDULER_ISOLATED)
                run.side_effect = [
                    SimpleNamespace(returncode=value)
                    for value in ([0] * atomicity_index + [status, 0])
                ]
                self.assertEqual(ci_pr_suite.main(), status)
                self.assertNotIn("e2e_refresh_atomicity_tests", run.call_args_list[0].args[0])
                self.assertEqual(len(run.call_args_list), atomicity_index + 2 if status == 0 else atomicity_index + 1)
                self.assertEqual(run.call_args_list[atomicity_index].args[0], [
                    "./scripts/run_e2e_tests.sh", "--profile", "ci", "--test",
                    "e2e_refresh_atomicity_tests", "--test-threads", "1", "--retries", "0",
                    "-E", "not test(/^e2e::oracle::/) & not test(/^dvm_fuzz::/)",
                ])
                if status == 0:
                    self.assertIn("--no-fail-fast", run.call_args_list[atomicity_index + 1].args[0])

    def test_comparison_collects_all_selected_failures_without_changing_result(self):
        for status in (0, 1, 130):
            with self.subTest(status=status), patch(
                "sys.argv", ["ci_pr_suite.py", "--no-fail-fast"]
            ), patch("ci_pr_suite.subprocess.run") as run:
                run.return_value.returncode = status
                self.assertEqual(ci_pr_suite.main(), status)
                self.assertIn("--no-fail-fast", run.call_args_list[0].args[0])


class VerdictTests(unittest.TestCase):
    def needs(self, *, runtime=True, shipping_upgrade=False, published_upgrade=False, windows_compile=False):
        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        dependencies = workflow.split("  pr-correctness:\n", 1)[1].split("    runs-on:", 1)[0]
        names = [line.strip()[2:] for line in dependencies.splitlines() if line.startswith("      - ")]
        needs = {name: {"result": "skipped", "outputs": {}} for name in names}
        needs["release-qualification-contract"]["result"] = "success"
        needs["release-qualification-contract"]["outputs"].update({
            "runtime": str(runtime).lower(),
            "defer_to_queue": "false",
            "routine_merge": "false",
            "shipping": "false",
            "shipping_upgrade": str(shipping_upgrade).lower(),
            "published_upgrade": str(published_upgrade).lower(),
            "windows_compile": str(windows_compile).lower(),
            "unsafe_boundary_changed": "false",
            "failure_recovery_changed": "false",
            "production_recovery_changed": "false",
            "intersect_mutants": "false",
        })
        if runtime:
            for name in ("unit-tests", "integration-tests"):
                needs[name]["result"] = "success"
        return needs

    def test_docs_and_draft_then_ready_then_draft(self):
        self.assertEqual(check_ci_results.check(self.needs(runtime=False), draft=False), [])
        draft = self.needs(shipping_upgrade=True, published_upgrade=True, windows_compile=True)
        self.assertEqual(check_ci_results.check(draft, draft=True), [])
        self.assertIn("light-e2e-tests: skipped", check_ci_results.check(draft, draft=False))
        ready = copy.deepcopy(draft)
        for name in ready:
            if name not in {"unsafe-boundary-asan", "intersect-semantic-mutants", "production-recovery-qualification"}:
                ready[name]["result"] = "success"
        self.assertEqual(check_ci_results.check(ready, draft=False), [])
        self.assertEqual(check_ci_results.check(draft, draft=True), [])

    def test_metadata_only_and_draft_then_ready_then_draft(self):
        metadata_only = self.needs(runtime=False)
        self.assertEqual(check_ci_results.check(metadata_only, draft=True), [])
        self.assertEqual(check_ci_results.check(metadata_only, draft=False), [])
        failed_contract = copy.deepcopy(metadata_only)
        failed_contract["release-qualification-contract"]["result"] = "failure"
        self.assertIn(
            "release-qualification-contract: failure",
            check_ci_results.check(failed_contract, draft=False),
        )
        missing_pgv = PgvectorVerdictTests().needs(shared=False, direct=False)
        self.assertEqual(check_ci_results.check_pgvector(missing_pgv, draft=True), [])
        self.assertEqual(check_ci_results.check_pgvector(missing_pgv, draft=False), [])
        mixed_draft = self.needs(
            runtime=True, shipping_upgrade=True, published_upgrade=True, windows_compile=True
        )
        self.assertEqual(check_ci_results.check(mixed_draft, draft=True), [])
        self.assertIn("light-e2e-tests: skipped", check_ci_results.check(mixed_draft, draft=False))

    def test_test_only_ready_pr_allows_selective_skips_while_keeping_core_gates(self):
        ready = self.needs(shipping_upgrade=False, published_upgrade=False, windows_compile=False)
        for name in (
            "light-e2e-package", "light-e2e-tests",
            "release-evidence-runtime", "lsn-candidate-runtime", "e2e-sensitive-gate",
            "phase0-sensitive-qualification",
        ):
            ready[name]["result"] = "success"
        self.assertEqual(check_ci_results.check(ready, draft=False), [])

    def test_each_selected_job_rejects_failure_cancellation_and_skip(self):
        needs = self.needs(shipping_upgrade=True, published_upgrade=True, windows_compile=True)
        for job in needs.values():
            job["result"] = "success"
        needs["release-qualification-contract"]["outputs"]["unsafe_boundary_changed"] = "true"
        needs["release-qualification-contract"]["outputs"]["production_recovery_changed"] = "true"
        needs["release-qualification-contract"]["outputs"]["intersect_mutants"] = "true"
        for name in needs:
            for status in ("failure", "cancelled", "skipped", "missing"):
                with self.subTest(name=name, status=status):
                    failed = copy.deepcopy(needs)
                    failed[name]["result"] = status
                    self.assertIn(f"{name}: {status}", check_ci_results.check(failed, draft=False))
            missing = copy.deepcopy(needs)
            del missing[name]
            self.assertIn(f"{name}: missing", check_ci_results.check(missing, draft=False))

    def test_shipping_input_selects_its_check(self):
        for flag in ("shipping", "shipping_upgrade"):
            needs = self.needs(runtime=False)
            needs["release-qualification-contract"]["outputs"][flag] = "true"
            self.assertIn("shipping-image-upgrade: skipped", check_ci_results.check(needs, draft=False))

    def test_missing_selection_cannot_pass_as_docs_only(self):
        needs = self.needs(runtime=False)
        del needs["release-qualification-contract"]["outputs"]["runtime"]
        self.assertIn(
            "release-qualification-contract: missing/invalid runtime selection",
            check_ci_results.check(needs, draft=False),
        )

    def test_missing_sensitive_selection_cannot_skip_qualification(self):
        for flag in (
            "unsafe_boundary_changed", "failure_recovery_changed", "production_recovery_changed",
            "intersect_mutants", "published_upgrade", "windows_compile",
        ):
            needs = self.needs()
            del needs["release-qualification-contract"]["outputs"][flag]
            self.assertIn(
                f"release-qualification-contract: missing/invalid {flag}",
                check_ci_results.check(needs, draft=False),
            )
        docs = self.needs(runtime=False)
        del docs["release-qualification-contract"]["outputs"]["shipping_upgrade"]
        self.assertIn(
            "release-qualification-contract: missing/invalid shipping_upgrade",
            check_ci_results.check(docs, draft=False),
        )

    def test_recovery_qualification_is_required_only_for_selected_ready_prs(self):
        needs = self.needs()
        for job in needs.values():
            job["result"] = "success"
        needs["production-recovery-qualification"]["result"] = "skipped"
        self.assertEqual(check_ci_results.check(needs, draft=False), [])
        needs["release-qualification-contract"]["outputs"]["production_recovery_changed"] = "true"
        self.assertIn("production-recovery-qualification: skipped", check_ci_results.check(needs, draft=False))
        self.assertEqual(check_ci_results.check(needs, draft=True), [])
        needs["production-recovery-qualification"]["result"] = "success"
        self.assertEqual(check_ci_results.check(needs, draft=False), [])

    def test_intersect_mutations_are_required_when_intersect_paths_change(self):
        needs = self.needs()
        for job in needs.values():
            job["result"] = "success"
        needs["release-qualification-contract"]["outputs"]["intersect_mutants"] = "true"
        needs["intersect-semantic-mutants"]["result"] = "skipped"
        self.assertIn(
            "intersect-semantic-mutants: skipped",
            check_ci_results.check(needs, draft=False),
        )
        needs["intersect-semantic-mutants"] = {"result": "success", "outputs": {}}
        self.assertEqual(check_ci_results.check(needs, draft=False), [])

    def _fresh_ci_needs(
        self,
        *,
        runtime=True,
        draft=False,
        head_sha="a" * 40,
        base_sha="b" * 40,
    ):
        needs = self.needs(runtime=runtime)
        needs["release-qualification-contract"]["outputs"].update({
            "candidate_commit": head_sha,
            "base_commit": base_sha,
            "pr_draft": str(draft).lower(),
        })
        if runtime and not draft:
            for name in (
                "light-e2e-package", "light-e2e-tests",
                "release-evidence-runtime", "lsn-candidate-runtime",
                "e2e-sensitive-gate", "phase0-sensitive-qualification",
            ):
                needs[name]["result"] = "success"
        return needs

    def test_immutable_event_provenance_and_draft_fail_closed(self):
        head, base, merge, other = ("1" * 40, "2" * 40, "3" * 40, "4" * 40)
        for runtime in (True, False):
            ci = self._fresh_ci_needs(runtime=runtime, head_sha=head, base_sha=base)
            pgv = PgvectorVerdictTests()._fresh_pgv_needs(shared=runtime, head_sha=head, base_sha=base)
            for fn, needs, job in (
                (check_ci_results.check, ci, "release-qualification-contract"),
                (check_ci_results.check_pgvector, pgv, "select"),
            ):
                outputs = needs[job]["outputs"]
                outputs.update(qualification_event="pull_request", workflow_commit=merge)
                kwargs = dict(draft=False, expected_head_sha=head, expected_base_sha=base,
                              expected_workflow_sha=merge, require_provenance=True)
                self.assertEqual(fn(needs, **kwargs), [])
                for field, bad in (
                    ("candidate_commit", other), ("base_commit", other),
                    ("workflow_commit", other), ("qualification_event", "merge_group"),
                    ("pr_draft", "true"),
                ):
                    with self.subTest(job=job, field=field):
                        bad_needs = copy.deepcopy(needs)
                        bad_needs[job]["outputs"][field] = bad
                        self.assertTrue(fn(bad_needs, **kwargs))
                        del bad_needs[job]["outputs"][field]
                        self.assertTrue(fn(bad_needs, **kwargs))
                for key in ("expected_head_sha", "expected_base_sha", "expected_workflow_sha"):
                    with self.subTest(job=job, missing=key):
                        self.assertTrue(fn(needs, **{**kwargs, key: None}))
                        self.assertTrue(fn(needs, **{**kwargs, key: "invalid"}))
                outputs["pr_draft"] = "true"
                self.assertEqual(fn(needs, **{**kwargs, "draft": True}), [])

    def test_two_prs_keep_validation_but_new_merge_group_requires_new_evidence(self):
        base_m0, base_m1, head_b, pr_merge, group1, group2 = (
            "0" * 40, "1" * 40, "b" * 40, "c" * 40, "d" * 40, "e" * 40
        )
        for fn, make, job in (
            (check_ci_results.check, self._fresh_ci_needs, "release-qualification-contract"),
            (check_ci_results.check_pgvector,
             lambda **kw: PgvectorVerdictTests()._fresh_pgv_needs(shared=True, **kw), "select"),
        ):
            pr = make(head_sha=head_b, base_sha=base_m0)
            pr[job]["outputs"].update(qualification_event="pull_request", workflow_commit=pr_merge)
            pr_context = dict(draft=False, expected_head_sha=head_b, expected_base_sha=base_m0,
                              expected_workflow_sha=pr_merge, require_provenance=True)
            self.assertEqual(fn(pr, **pr_context), [])
            # Main advances to M1. The event remains immutable; this is not
            # a claim that the PR is mergeable under strict branch protection.
            self.assertEqual(fn(pr, **pr_context), [])
            queue_context = dict(draft=False, event_name="merge_group", expected_head_sha=group1,
                                 expected_base_sha=base_m1, expected_workflow_sha=group1,
                                 require_provenance=True)
            self.assertTrue(fn(pr, **queue_context))
            queued = make(head_sha=group1, base_sha=base_m1)
            queued[job]["outputs"].update(qualification_event="merge_group", workflow_commit=group1)
            self.assertEqual(fn(queued, **queue_context), [])
            self.assertTrue(fn(queued, **{**queue_context, "expected_head_sha": group2,
                                         "expected_workflow_sha": group2}))
            self.assertTrue(fn(queued, **{**queue_context, "expected_base_sha": base_m0}))
            self.assertTrue(fn(queued, **{**queue_context, "expected_workflow_sha": group2}))
            self.assertTrue(fn(queued, **{**queue_context, "draft": True}))
            # A selected integration job cannot be skipped just because PR CI passed.
            selected_job = "light-e2e-tests" if job == "release-qualification-contract" else "installed-extension"
            broken = copy.deepcopy(queued)
            broken[selected_job]["result"] = "skipped"
            self.assertIn(f"{selected_job}: skipped", fn(broken, **queue_context))

    def test_check_ci_results_cli_does_not_consult_live_base(self):
        head, base, merge, newer = ("4" * 40, "5" * 40, "6" * 40, "7" * 40)
        for workflow, needs, job in (
            ("ci", self._fresh_ci_needs(runtime=False, head_sha=head, base_sha=base),
             "release-qualification-contract"),
            ("pgvector", PgvectorVerdictTests()._fresh_pgv_needs(head_sha=head, base_sha=base),
             "select"),
        ):
            for event, candidate, workflow_sha in (
                ("pull_request", head, merge), ("merge_group", merge, merge),
            ):
                needs[job]["outputs"].update(candidate_commit=candidate, merge_plan="full",
                    qualification_event=event, workflow_commit=workflow_sha)
                env = {**os.environ, "CI_NEEDS": json.dumps(needs),
                       "CI_DRAFT": "false", "CI_EVENT_NAME": event,
                       "CI_HEAD_SHA": candidate, "CI_BASE_SHA": base,
                       "GITHUB_SHA": workflow_sha}
                command = ["python3", str(ci_pr_suite.ROOT / "scripts/check_ci_results.py"),
                           "--workflow", workflow]
                for extra in ({}, {"CI_CURRENT_BASE_SHA": newer, "CI_BASE_COMPARE_STATUS": "diverged"}):
                    result = subprocess.run(command, env={**env, **extra}, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                for key in ("CI_HEAD_SHA", "CI_BASE_SHA", "GITHUB_SHA"):
                    result = subprocess.run(command, env={**env, key: newer}, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_queue_deferred_pr_retains_fast_checks_and_full_group_rejects_skips(self):
        needs = self.needs(runtime=True, shipping_upgrade=True, windows_compile=True)
        outputs = needs["release-qualification-contract"]["outputs"]
        outputs.update(defer_to_queue="true", unsafe_boundary_changed="true",
                       production_recovery_changed="true", intersect_mutants="true")
        needs["integration-tests"]["result"] = "skipped"
        self.assertEqual(check_ci_results.check(needs, draft=False), [])
        self.assertEqual(check_ci_results.check(needs, draft=True), [])
        for job in ("unit-tests", "release-qualification-contract"):
            broken = copy.deepcopy(needs)
            broken[job]["result"] = "skipped"
            self.assertIn(f"{job}: skipped", check_ci_results.check(broken, draft=False))
        # Even deferred jobs may never silently swallow real failures.
        for result in ("failure", "cancelled"):
            broken = copy.deepcopy(needs)
            broken["integration-tests"]["result"] = result
            self.assertIn(f"integration-tests: {result}", check_ci_results.check(broken, draft=False))
        errors = check_ci_results.check(needs, draft=False, event_name="merge_group")
        self.assertTrue(any("only pull_request" in error for error in errors))
        outputs["defer_to_queue"] = "false"
        errors = check_ci_results.check(needs, draft=False, event_name="merge_group")
        for job in ("integration-tests", "light-e2e-package", "light-e2e-tests",
                    "release-evidence-runtime", "lsn-candidate-runtime", "phase0-sensitive-qualification",
                    "e2e-sensitive-gate", "windows-compile-gate", "shipping-image-upgrade",
                    "unsafe-boundary-asan", "production-recovery-qualification", "intersect-semantic-mutants"):
            self.assertIn(f"{job}: skipped", errors)
        del outputs["defer_to_queue"]
        self.assertIn("release-qualification-contract: missing/invalid defer_to_queue",
                      check_ci_results.check(needs, draft=False))

    def test_routine_queue_retains_core_and_selected_checks(self):
        needs = self.needs(shipping_upgrade=True, windows_compile=True)
        outputs = needs["release-qualification-contract"]["outputs"]
        outputs["routine_merge"] = "true"
        retained = ("light-e2e-package", "light-e2e-tests", "lsn-candidate-runtime",
                    "shipping-image-upgrade", "windows-compile-gate")
        for name in retained:
            needs[name]["result"] = "success"
        self.assertEqual(check_ci_results.check(needs, draft=False, event_name="merge_group"), [])
        for name in (*retained, "unit-tests", "integration-tests"):
            incomplete = copy.deepcopy(needs)
            incomplete[name]["result"] = "skipped"
            self.assertIn(f"{name}: skipped", check_ci_results.check(
                incomplete, draft=False, event_name="merge_group"))
        for flag in ("unsafe_boundary_changed", "failure_recovery_changed",
                     "production_recovery_changed", "intersect_mutants"):
            mixed = copy.deepcopy(needs)
            mixed["release-qualification-contract"]["outputs"][flag] = "true"
            self.assertIn("release-qualification-contract: routine group selected sensitive runtime paths",
                          check_ci_results.check(mixed, draft=False, event_name="merge_group"))
        for event in ("pull_request", "schedule", "workflow_dispatch", "push"):
            self.assertIn("release-qualification-contract: only merge_group may use routine qualification",
                          check_ci_results.check(needs, draft=False, event_name=event))
        outputs["routine_merge"] = "false"
        errors = check_ci_results.check(needs, draft=False, event_name="merge_group")
        for name in ("release-evidence-runtime", "e2e-sensitive-gate", "phase0-sensitive-qualification"):
            self.assertIn(f"{name}: skipped", errors)
        del outputs["routine_merge"]
        self.assertIn("release-qualification-contract: missing/invalid routine_merge",
                      check_ci_results.check(needs, draft=False, event_name="merge_group"))

    def test_light_ci_consumers_bind_verified_download_not_cached_package(self):
        workflow = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text()
        for name in ("Run light-E2E test suite", "Run packaged light LSN E2E"):
            step = workflow.split(f"      - name: {name}\n", 1)[1].split("      - name:", 1)[0]
            self.assertIn("PGT_EXTENSION_DIR: ${{ github.workspace }}/target/release/pg_trickle-pg18", step)
            self.assertIn('PGT_REQUIRE_PROVENANCE: "1"', step)
            self.assertIn("PGT_EXPECTED_RUN_ID: ${{ github.run_id }}", step)
            self.assertIn("PGT_EXPECTED_RUN_ATTEMPT: ${{ github.run_attempt }}", step)

    def test_required_workflows_qualify_queue_snapshot(self):
        for filename, terminal in (("ci.yml", "pr-correctness"),
                                   ("pgvector-conformance.yml", "pgvector-verdict")):
            workflow = (ci_pr_suite.ROOT / ".github/workflows" / filename).read_text()
            self.assertIn("merge_group:\n    types: [checks_requested]", workflow)
            self.assertIn("github.event.merge_group.base_sha", workflow)
            self.assertIn("github.event.merge_group.head_sha", workflow)
            self.assertIn("qualification_event: ${{ github.event_name }}", workflow)
            self.assertIn("defer_to_queue: ${{ steps.queue_policy.outputs.defer == 'true' }}", workflow)
            self.assertIn("QUEUE_POLICY_CHANGED: ${{ steps.paths.outputs.queue_policy }}", workflow)
            self.assertIn("python3 scripts/ci_queue_policy.py", workflow)
            deferred_jobs = (
                ("integration-tests", "windows-compile-gate", "light-e2e-package",
                 "phase0-sensitive-qualification", "shipping-image-upgrade",
                 "production-recovery-qualification", "unsafe-boundary-asan",
                 "intersect-semantic-mutants", "e2e-sensitive-gate")
                if filename == "ci.yml" else ("package-extension", "installed-extension")
            )
            for job in deferred_jobs:
                job_body = workflow.split(f"  {job}:\n", 1)[1].split("    steps:", 1)[0]
                self.assertIn("outputs.defer_to_queue != 'true'", job_body)
            self.assertIn("workflow_commit: ${{ github.sha }}", workflow)
            verdict = workflow.split(f"  {terminal}:\n", 1)[1]
            self.assertNotIn("git ls-remote", verdict)
            self.assertNotIn("CI_CURRENT_BASE_SHA", verdict)
            self.assertNotIn("CI_BASE_COMPARE_STATUS", verdict)
            self.assertIn('test "$(git rev-parse HEAD)" = "$GITHUB_SHA"', verdict)


class PgvectorVerdictTests(unittest.TestCase):
    def needs(self, *, shared=False, direct=False, package="skipped", installed="skipped", select="success"):
        return {
            "select": {
                "result": select,
                "outputs": {
                    "defer_to_queue": "false",
                    "routine_merge": "false",
                    "pgvector_matrix": '["0.8.7","1.0.0"]',
                    "pgvector_shared": str(shared).lower(),
                    "pgvector_direct": str(direct).lower(),
                },
            },
            "package-extension": {"result": package, "outputs": {}},
            "installed-extension": {"result": installed, "outputs": {}},
        }

    def test_routine_pgvector_matrix_is_representative_only_on_queue(self):
        needs = self.needs(shared=True, package="success", installed="success")
        outputs = needs["select"]["outputs"]
        outputs.update(routine_merge="true", pgvector_matrix='["1.0.0"]')
        self.assertEqual(check_ci_results.check_pgvector(needs, draft=False, event_name="merge_group"), [])
        for event in ("pull_request", "schedule", "workflow_dispatch", "push"):
            self.assertIn("select: only merge_group may use routine qualification",
                          check_ci_results.check_pgvector(needs, draft=False, event_name=event))
        outputs["pgvector_direct"] = "true"
        self.assertIn("select: missing/invalid pgvector_matrix for qualification tier",
                      check_ci_results.check_pgvector(needs, draft=False, event_name="merge_group"))
        outputs["pgvector_matrix"] = '["0.8.7","1.0.0"]'
        self.assertEqual(check_ci_results.check_pgvector(needs, draft=False, event_name="merge_group"), [])
        del outputs["routine_merge"]
        self.assertIn("select: missing/invalid routine_merge",
                      check_ci_results.check_pgvector(needs, draft=False, event_name="merge_group"))

    def test_draft_and_non_pgvector_prs_pass_when_skipped(self):
        self.assertEqual(
            check_ci_results.check_pgvector(self.needs(shared=False, direct=False), draft=False),
            [],
        )
        self.assertEqual(
            check_ci_results.check_pgvector(self.needs(shared=True, direct=True), draft=True),
            [],
        )

    def test_selected_pr_and_scheduled_runs_fail_closed_on_skip_cancel_or_failure(self):
        for event_name, shared, direct in (
            ("pull_request", True, False),
            ("pull_request", False, True),
            ("schedule", False, False),
            ("workflow_dispatch", False, False),
        ):
            for job_name in ("package-extension", "installed-extension"):
                for status in ("skipped", "failure", "cancelled", "missing"):
                    with self.subTest(event_name=event_name, shared=shared, direct=direct, job_name=job_name, status=status):
                        kwargs = {"shared": shared, "direct": direct, "package": "success", "installed": "success"}
                        if job_name == "package-extension":
                            kwargs["package"] = status
                        else:
                            kwargs["installed"] = status
                        needs = self.needs(**kwargs)
                        if status == "missing":
                            del needs[job_name]
                        errors = check_ci_results.check_pgvector(needs, draft=False, event_name=event_name)
                        self.assertIn(f"{job_name}: {status}", errors)
            ok = self.needs(shared=shared, direct=direct, package="success", installed="success")
            self.assertEqual(check_ci_results.check_pgvector(ok, draft=False, event_name=event_name), [])

    def test_missing_or_invalid_selection_fails_closed(self):
        for key in ("pgvector_shared", "pgvector_direct"):
            needs = self.needs()
            del needs["select"]["outputs"][key]
            self.assertIn(
                f"select: missing/invalid {key}",
                check_ci_results.check_pgvector(needs, draft=False),
            )
        for status in ("failure", "cancelled", "skipped"):
            needs = self.needs(select=status)
            self.assertIn(f"select: {status}", check_ci_results.check_pgvector(needs, draft=False))

    def _fresh_pgv_needs(
        self,
        *,
        shared=False,
        direct=False,
        draft=False,
        head_sha="a" * 40,
        base_sha="b" * 40,
    ):
        selected = (shared or direct) and not draft
        return {
            "select": {
                "result": "success",
                "outputs": {
                    "candidate_commit": head_sha,
                    "base_commit": base_sha,
                    "pr_draft": str(draft).lower(),
                    "defer_to_queue": "false",
                    "routine_merge": "false",
                    "pgvector_matrix": '["0.8.7","1.0.0"]',
                    "pgvector_shared": str(shared).lower(),
                    "pgvector_direct": str(direct).lower(),
                },
            },
            "package-extension": {"result": "success" if selected else "skipped", "outputs": {}},
            "installed-extension": {"result": "success" if selected else "skipped", "outputs": {}},
        }

    def test_queue_deferred_pgvector_requires_full_integration_and_scheduled_checks(self):
        needs = self.needs(shared=True, direct=True)
        outputs = needs["select"]["outputs"]
        outputs["defer_to_queue"] = "true"
        self.assertEqual(check_ci_results.check_pgvector(needs, draft=False), [])
        for event in ("merge_group", "schedule", "workflow_dispatch"):
            errors = check_ci_results.check_pgvector(needs, draft=False, event_name=event)
            self.assertTrue(any("only pull_request" in error for error in errors))
            self.assertIn("installed-extension: skipped", errors)
            self.assertIn("package-extension: skipped", errors)
        outputs["defer_to_queue"] = "false"
        self.assertIn("installed-extension: skipped", check_ci_results.check_pgvector(needs, draft=False))
        del outputs["defer_to_queue"]
        self.assertIn("select: missing/invalid defer_to_queue",
                      check_ci_results.check_pgvector(needs, draft=False))

    def test_scheduled_pgvector_uses_exact_workflow_commit(self):
        head = "7" * 40
        scheduled = self._fresh_pgv_needs(shared=True, head_sha=head)
        outputs = scheduled["select"]["outputs"]
        outputs.update(qualification_event="schedule", workflow_commit=head)
        del outputs["base_commit"]
        del outputs["pr_draft"]
        kwargs = dict(draft=False, event_name="schedule", expected_head_sha=head,
                      expected_workflow_sha=head, require_provenance=True)
        self.assertEqual(check_ci_results.check_pgvector(scheduled, **kwargs), [])
        self.assertTrue(check_ci_results.check_pgvector(scheduled, **{
            **kwargs, "expected_workflow_sha": "8" * 40,
        }))


def _load_ci_paths(root: Path = ci_pr_suite.ROOT) -> dict[str, list[str]]:
    filters: dict[str, list[str]] = {}
    current: str | None = None
    for raw in (root / ".github/ci-paths.yml").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if not raw.startswith(" ") and line.endswith(":"):
            current = line[:-1]
            filters[current] = []
        elif current is not None and line.startswith("- "):
            filters[current].append(line[2:].strip().strip("'\""))
    return filters


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    out = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        if pattern[i : i + 3] == "**/":
            out.append("(?:.*/)?")
            i += 3
        elif pattern[i : i + 2] == "**":
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def _matches_some_with_excludes(patterns: list[str], files: list[str]) -> bool:
    positives = [_glob_to_regex(p) for p in patterns if not p.startswith("!")]
    negatives = [_glob_to_regex(p[1:]) for p in patterns if p.startswith("!")]
    for path in files:
        if any(rx.match(path) for rx in positives) and not any(rx.match(path) for rx in negatives):
            return True
    return False


def _load_paths_ignore(workflow_path: Path) -> list[str]:
    lines = workflow_path.read_text(encoding="utf-8").splitlines()
    patterns: list[str] = []
    in_ignore = False
    for raw in lines:
        if raw.strip() == "paths-ignore:":
            in_ignore = True
            continue
        if in_ignore:
            if raw.strip().startswith("- "):
                patterns.append(raw.strip()[2:].strip().strip("'\""))
            elif raw.strip() and not raw.strip().startswith("#"):
                break
    return patterns


def _load_s1_paths(root: Path = ci_pr_suite.ROOT) -> list[str]:
    lines = (root / ".github/workflows/s1-qualification.yml").read_text(encoding="utf-8").splitlines()
    patterns: list[str] = []
    in_paths = False
    for raw in lines:
        if raw.strip() == "paths:":
            in_paths = True
            continue
        if in_paths:
            if raw.strip().startswith("- "):
                patterns.append(raw.strip()[2:].strip().strip("'\""))
            elif raw.strip() and not raw.strip().startswith("#"):
                break
    return patterns


class PathSelectionTests(unittest.TestCase):
    PR_1586_COHORT = [
        ".agents/skills/aase-assess/LICENSE",
        ".agents/skills/aase-assess/SKILL.md",
        ".agents/skills/aase-deliver/LICENSE",
        ".agents/skills/aase-deliver/SKILL.md",
        ".agents/skills/aase-reassess/LICENSE",
        ".agents/skills/aase-reassess/SKILL.md",
        ".agents/skills/aase-resume/LICENSE",
        ".agents/skills/aase-resume/SKILL.md",
        ".agents/skills/aase-review/LICENSE",
        ".agents/skills/aase-review/SKILL.md",
        ".codex/agents/pg_trickle_architect.toml",
        ".codex/agents/pg_trickle_verifier.toml",
        "AGENTS.md",
    ]

    def evaluate(
        self,
        changed_files: list[str],
        *,
        diff_complete: bool = True,
        changed_file_count: int | None = None,
    ) -> dict[str, bool]:
        filters = _load_ci_paths()
        s1_patterns = _load_s1_paths()
        incomplete = (
            not diff_complete
            or not changed_files
            or any(not path or path.strip() != path or "=>" in path or "..." in path for path in changed_files)
            or (changed_file_count is not None and (changed_file_count < 1 or changed_file_count > 2500))
        )
        if incomplete:
            return {
                "runtime": True,
                "pgvector": True,
                "shipping_upgrade": True,
                "published_upgrade": True,
                "windows_compile": True,
                "failure_recovery": True,
                "unsafe_boundary": True,
                "production_recovery": True,
                "intersect_mutants": True,
                "s1": True,
            }
        matched = {name: _matches_some_with_excludes(pats, changed_files) for name, pats in filters.items()}
        return {
            "runtime": matched["runtime"] or matched["harness"],
            "pgvector": matched["pgvector_shared"] or matched["pgvector_direct"],
            "shipping_upgrade": matched["shipping"] or matched["shipping_upgrade_shared"] or matched["shipping_upgrade_direct"],
            "published_upgrade": matched["published_upgrade_shared"] or matched["published_upgrade_direct"],
            "windows_compile": matched["windows_compile_shared"] or matched["windows_compile_direct"],
            "failure_recovery": matched["failure_recovery_changed"],
            "unsafe_boundary": matched["unsafe_boundary_changed"],
            "production_recovery": matched["production_recovery_changed"],
            "intersect_mutants": matched["intersect_mutants"],
            "s1": _matches_some_with_excludes(s1_patterns, changed_files),
        }

    def test_routine_merge_requires_entire_nonempty_diff_to_match_allowlist(self):
        filters = _load_ci_paths()
        def routine(files):
            return (_matches_some_with_excludes(filters["routine_merge"], files)
                    and not _matches_some_with_excludes(filters["nonroutine_merge"], files))
        for files in (["Cargo.lock"], ["src/bin/cli.rs", "src/monitor/stats.rs"],
                      ["src/diagnostics.rs", "src/metrics_server.rs", "src/otel.rs"]):
            self.assertTrue(routine(files), files)
        for path in ("src/dvm/mod.rs", "src/refresh/orchestrator.rs", "Cargo.toml",
                     "sql/update.sql", "tests/e2e_tests.rs", ".github/workflows/ci.yml",
                     "scripts/run_light_e2e_tests.sh", "unknown/new.rs", "README.md"):
            self.assertFalse(routine([path]), path)
            self.assertFalse(routine(["Cargo.lock", path]), path)
        self.assertFalse(routine([]))

    def test_pr_1586_and_agent_metadata_only_cohorts_skip_runtime_while_retaining_contracts(self):
        filters = _load_ci_paths()
        for catch_all in (
            "runtime",
            "pgvector_shared",
            "shipping_upgrade_shared",
            "published_upgrade_shared",
            "windows_compile_shared",
        ):
            pats = filters[catch_all]
            for forbidden_blanket in ("!.agents/**", "!.codex/**", "!**/*.toml", "!**/LICENSE"):
                self.assertNotIn(forbidden_blanket, pats, f"{catch_all} has blanket exclusion {forbidden_blanket}")
            for required_narrow in (
                "!.agents/skills/openwiki/**",
                "!.agents/skills/*/SKILL.md",
                "!.agents/skills/*/LICENSE",
                "!.codex/config.toml",
                "!.codex/agents/*.toml",
            ):
                self.assertIn(required_narrow, pats, f"{catch_all} missing {required_narrow}")

        for files in (
            self.PR_1586_COHORT,
            [".agents/skills/aase-assess/SKILL.md"],
            [".agents/skills/aase-deliver/LICENSE"],
            [".codex/agents/pg_trickle_architect.toml"],
            [".github/skills/create-pull-request/SKILL.md"],
            [".agents/skills/create-pull-request/SKILL.md"],
            # Treat all old/new paths of the skill migration as reviewed
            # non-runtime Markdown, including the supplementary checklist.
            [
                ".github/skills/create-pull-request/SKILL.md",
                ".agents/skills/create-pull-request/SKILL.md",
                ".github/skills/enrich-release-roadmap/SKILL.md",
                ".agents/skills/enrich-release-roadmap/SKILL.md",
                ".github/skills/grill-me/SKILL.md",
                ".agents/skills/grill-me/SKILL.md",
                ".github/skills/implement-roadmap-version/SKILL.md",
                ".agents/skills/implement-roadmap-version/SKILL.md",
                ".github/skills/improve-documentation/SKILL.md",
                ".agents/skills/improve-documentation/SKILL.md",
                ".github/skills/improve-documentation/REVIEW_CHECKLIST.md",
                ".agents/skills/improve-documentation/REVIEW_CHECKLIST.md",
                ".github/skills/write-release-changelog/SKILL.md",
                ".agents/skills/write-release-changelog/SKILL.md",
            ],
            [
                ".agents/skills/openwiki/SKILL.md",
                ".agents/skills/openwiki/.openwiki-install.json",
                ".agents/skills/openwiki/agents/openai.yaml",
                ".codex/config.toml",
            ],
        ):
            with self.subTest(files=files):
                result = self.evaluate(files)
                self.assertFalse(any(result.values()), result)

        # Neither ci.yml nor pgvector-conformance.yml excludes any PR path at workflow level,
        # ensuring AGENTS.md-only and OpenWiki-only PRs still emit required verdicts.
        for wf_name in ("ci.yml", "pgvector-conformance.yml"):
            wf_lines = (ci_pr_suite.ROOT / ".github/workflows" / wf_name).read_text(encoding="utf-8").splitlines()
            on_start = wf_lines.index("on:")
            pr_block: list[str] = []
            in_pr = False
            for line in wf_lines[on_start + 1 :]:
                if line and not line.startswith(" "):
                    break
                if line == "  pull_request:":
                    in_pr = True
                    continue
                if in_pr:
                    if line.startswith("  ") and not line.startswith("    ") and line.strip():
                        break
                    pr_block.append(line)
            self.assertTrue(pr_block, f"{wf_name} missing on.pull_request")
            for forbidden in ("paths:", "paths-ignore:"):
                self.assertFalse(
                    any(item.strip() == forbidden for item in pr_block),
                    f"{wf_name} on.pull_request must not define {forbidden}",
                )

        # secret-scan.yml does not blanket-ignore AASE skills or .codex/agents/*.toml.
        secret_ignores = _load_paths_ignore(ci_pr_suite.ROOT / ".github/workflows/secret-scan.yml")
        self.assertTrue(any(not _matches_some_with_excludes(secret_ignores, [p]) for p in self.PR_1586_COHORT))
        ci_text = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("python3 scripts/check_agent_metadata.py", ci_text)
        for job_marker in (
            "  light-e2e-package:\n",
            "  phase0-sensitive-qualification:\n",
            "  release-evidence-runtime:\n",
            "  light-e2e-tests:\n",
            "  lsn-candidate-runtime:\n",
            "  e2e-sensitive-gate:\n",
        ):
            self.assertIn(job_marker, ci_text)
        for needle in (
            'PGT_REQUIRE_PROVENANCE: "1"',
            "PGT_EXPECTED_RUN_ID: ${{ github.run_id }}",
            "PGT_EXPECTED_RUN_ATTEMPT: ${{ github.run_attempt }}",
            '--expected-run-id "$GITHUB_RUN_ID"',
            '--expected-run-attempt "$GITHUB_RUN_ATTEMPT"',
        ):
            self.assertIn(needle, ci_text)

    def test_mixed_agent_metadata_and_runtime_selects_full_gates(self):
        mixed_dvm = self.evaluate(self.PR_1586_COHORT + ["src/dvm/operators/join.rs"])
        for expected in ("runtime", "pgvector", "published_upgrade", "windows_compile", "s1"):
            self.assertTrue(mixed_dvm[expected], f"mixed DVM missed {expected}: {mixed_dvm}")
        self.assertFalse(mixed_dvm["shipping_upgrade"])

        mixed_sched = self.evaluate([".codex/agents/pg_trickle_verifier.toml", "src/scheduler/mod.rs"])
        for expected in (
            "runtime", "pgvector", "shipping_upgrade", "published_upgrade",
            "windows_compile", "failure_recovery", "unsafe_boundary", "production_recovery", "s1",
        ):
            self.assertTrue(mixed_sched[expected], f"mixed scheduler missed {expected}: {mixed_sched}")

        mixed_pgv = self.evaluate([".agents/skills/aase-assess/LICENSE", "tests/e2e_pgvector_tests.rs"])
        self.assertTrue(mixed_pgv["runtime"])
        self.assertTrue(mixed_pgv["pgvector"])

    def test_executable_unclassified_rename_delete_and_incomplete_diff_fail_closed(self):
        for files in (
            [".agents/skills/aase-deliver/scripts/run.sh"],
            [".agents/skills/aase-deliver/tool.py"],
            [".agents/skills/aase-deliver/hooks/pre.sh"],
            [".agents/skills/aase-deliver/LICENSE.sh"],
            [".agents/skills/aase-deliver/nested/LICENSE"],
            [".agents/skills/LICENSE"],
            [".agents/tools/helper.rs"],
            [".agents/unknown.json"],
            [".codex/hooks/pre_tool.sh"],
            [".codex/hooks.toml"],
            [".codex/shared.toml"],
            [".codex/agents/helper.sh"],
            [".codex/agents/nested/agent.toml"],
            [".claude/hooks/post.sh"],
            # Renames in either direction (metadata <-> runtime / unclassified)
            [".codex/agents/pg_trickle_architect.toml", "src/hooks.rs"],
            ["src/hooks.rs", ".agents/skills/aase-assess/LICENSE"],
            [".agents/skills/aase-assess/LICENSE", ".agents/skills/aase-assess/run.sh"],
            # Deletion of runtime file alongside metadata edit
            ["src/hooks.rs", ".codex/agents/pg_trickle_verifier.toml"],
        ):
            with self.subTest(files=files):
                result = self.evaluate(files)
                for key in ("runtime", "pgvector", "shipping_upgrade", "published_upgrade", "windows_compile"):
                    self.assertTrue(result[key], f"{files} missed {key}: {result}")

        dvm_delete = self.evaluate(["src/dvm/operators/aggregate.rs", ".codex/agents/pg_trickle_verifier.toml"])
        for key in ("runtime", "pgvector", "published_upgrade", "windows_compile", "s1"):
            self.assertTrue(dvm_delete[key], f"DVM deletion missed {key}: {dvm_delete}")
        self.assertFalse(dvm_delete["shipping_upgrade"])

        # Incomplete/empty/truncated diffs must fail closed.
        for kwargs in (
            {"changed_files": [], "diff_complete": True},
            {"changed_files": self.PR_1586_COHORT, "diff_complete": False},
            {"changed_files": self.PR_1586_COHORT, "changed_file_count": 0},
            {"changed_files": self.PR_1586_COHORT, "changed_file_count": 2501},
            {"changed_files": ["src/{old.rs => new.rs}"]},
            {"changed_files": ["..."]},
        ):
            with self.subTest(kwargs=kwargs):
                result = self.evaluate(**kwargs)
                self.assertTrue(all(result.values()), f"incomplete diff did not fail closed: {result}")

        ci_text = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        pgv_text = (ci_pr_suite.ROOT / ".github/workflows/pgvector-conformance.yml").read_text(encoding="utf-8")
        self.assertIn("github.event.pull_request.changed_files > 2500", ci_text)
        self.assertIn("github.event.pull_request.changed_files > 2500", pgv_text)

    def test_docs_only_and_excluded_surfaces_skip_runtime_and_qualification(self):
        for files in (
            ["README.md"],
            ["docs/CI_COVERAGE.md", "plans/PLAN.md"],
            ["benchmarks/s1/README.md"],
            ["benchmarks/pgvector/results/2026-11-10/summary.json"],
            ["openwiki/architecture.md", "AGENTS.md"],
        ):
            with self.subTest(files=files):
                result = self.evaluate(files)
                self.assertFalse(any(result.values()), result)

    def test_test_only_pr_keeps_core_runtime_and_skips_unrelated_qualification(self):
        result = self.evaluate(["tests/e2e_topk_tests.rs"])
        self.assertTrue(result["runtime"])
        for skipped in ("pgvector", "shipping_upgrade", "published_upgrade", "windows_compile", "s1"):
            self.assertFalse(result[skipped], f"{skipped} unexpectedly selected: {result}")

    def test_mixed_docs_and_runtime_selects_union(self):
        result = self.evaluate(["docs/ARCHITECTURE.md", "src/dvm/operators/join.rs"])
        for expected in ("runtime", "pgvector", "published_upgrade", "windows_compile", "s1"):
            self.assertTrue(result[expected], f"{expected} missing: {result}")
        self.assertFalse(result["shipping_upgrade"])

    def test_unknown_paths_renames_and_deletions_fail_closed(self):
        for files in (
            ["unknown_new_component/handler.rs"],
            # Rename src/hooks.rs -> docs/hooks.md retains both paths in PR diff
            ["src/hooks.rs", "docs/hooks.md"],
            # Deletion of shared DVM operator
            ["src/dvm/operators/aggregate.rs"],
            # Rename pgvector test file -> unrelated test name
            ["tests/e2e_pgvector_tests.rs", "tests/e2e_renamed_tests.rs"],
        ):
            with self.subTest(files=files):
                result = self.evaluate(files)
                self.assertTrue(result["runtime"], result)
                self.assertTrue(result["pgvector"], result)

    def test_harness_and_policy_edits_select_fail_closed_gates(self):
        for path in (
            ".github/ci-paths.yml",
            "scripts/check_ci_results.py",
        ):
            with self.subTest(path=path):
                result = self.evaluate([path])
                for key in ("runtime", "pgvector", "shipping_upgrade", "published_upgrade", "windows_compile"):
                    self.assertTrue(result[key], f"{path} missed {key}: {result}")
        self.assertTrue(self.evaluate(["src/dvm/centroid_numerics.rs"])["unsafe_boundary"])
        ci_wf = self.evaluate([".github/workflows/ci.yml"])
        for key in ("runtime", "shipping_upgrade", "published_upgrade", "windows_compile", "failure_recovery", "unsafe_boundary", "intersect_mutants"):
            self.assertTrue(ci_wf[key], f"ci.yml missed {key}: {ci_wf}")
        for path in (
            ".github/workflows/pgvector-conformance.yml",
            "scripts/ci_test_reports.py",
            "scripts/candidate_provenance.py",
            "scripts/run_light_e2e_tests.sh",
            "tests/Dockerfile.e2e-from-package",
        ):
            with self.subTest(path=path):
                result = self.evaluate([path])
                self.assertTrue(result["pgvector"], f"{path} missed pgvector: {result}")

    def test_scheduler_and_cdc_changes_select_recovery_qualification(self):
        for path in ("src/scheduler/mod.rs", "src/scheduler/dispatch.rs",
                     "src/scheduler/new_boundary.rs", "src/config/scheduler.rs",
                     "vendor/pgrx-pg-sys/src/submodules/panic.rs",
                     "tests/e2e_scheduler_tests.rs"):
            with self.subTest(path=path):
                result = self.evaluate([path])
                for key in ("runtime", "failure_recovery", "unsafe_boundary", "production_recovery"):
                    self.assertTrue(result[key], result)
        for path in ("src/cdc/mod.rs", "tests/e2e_publication_crash_recovery_tests.rs",
                     "tests/e2e_wal_cdc_tests.rs", "tests/resilience_tests.rs"):
            self.assertTrue(self.evaluate([path])["production_recovery"], path)
        for path in ("src/dvm/operators/join.rs", "tests/e2e_topk_tests.rs", "README.md"):
            self.assertFalse(self.evaluate([path])["production_recovery"], path)

    def test_shipping_only_and_bin_only_surfaces(self):
        shipping = self.evaluate(["Dockerfile.ghcr", "docker/pg_trickle-defaults.conf"])
        self.assertFalse(shipping["runtime"])
        self.assertTrue(shipping["shipping_upgrade"])
        self.assertFalse(shipping["pgvector"])
        self.assertFalse(shipping["s1"])

        cli_bin = self.evaluate(["src/bin/pg_trickle_dump.rs"])
        self.assertTrue(cli_bin["runtime"])
        self.assertFalse(cli_bin["windows_compile"])
        self.assertFalse(cli_bin["pgvector"])
        self.assertTrue(cli_bin["s1"])

    def test_historical_defect_replays_select_protective_gates(self):
        replays = {
            "#1512_delta_fraction_centroid": (
                ["src/refresh/delta_stage.rs", "tests/e2e_pgvector_tests.rs"],
                ("runtime", "pgvector", "published_upgrade", "shipping_upgrade", "windows_compile", "failure_recovery", "s1"),
            ),
            "#1513_fuse_upgrade": (
                ["src/scheduler/mod.rs", "src/catalog.rs", "sql/pg_trickle--0.108.3--0.109.0.sql", "scripts/qualify_live_package_upgrade.sh"],
                ("runtime", "pgvector", "published_upgrade", "shipping_upgrade", "windows_compile", "failure_recovery", "s1"),
            ),
            "#1514_source_endpoints": (
                ["src/refresh/mod.rs", "src/cdc/mod.rs", "tests/e2e_pgvector_tests.rs"],
                ("runtime", "pgvector", "published_upgrade", "shipping_upgrade", "windows_compile", "failure_recovery", "s1"),
            ),
            "#1444_windows_hook_types": (
                ["src/hooks.rs"],
                ("runtime", "pgvector", "published_upgrade", "shipping_upgrade", "windows_compile", "s1"),
            ),
            "#1541_topk_ranking": (
                ["src/dvm/parser/sublinks/mod.rs", "src/refresh/merge/insert.rs", "tests/e2e_topk_tests.rs"],
                ("runtime", "pgvector", "published_upgrade", "shipping_upgrade", "windows_compile", "intersect_mutants", "failure_recovery", "s1"),
            ),
            "#1528_s1_policy": (
                ["benchmarks/s1/check_result.py", ".github/workflows/s1-qualification.yml", ".github/workflows/release.yml"],
                ("s1",),
            ),
        }
        for name, (files, expected_true) in replays.items():
            with self.subTest(defect=name):
                result = self.evaluate(files)
                for key in expected_true:
                    self.assertTrue(result[key], f"{name} missed {key}: {result}")

    def test_companion_workflow_triggers_and_s1_policy_preserved(self):
        pgv = (ci_pr_suite.ROOT / ".github/workflows/pgvector-conformance.yml").read_text(encoding="utf-8")
        self.assertIn("ready_for_review", pgv)
        self.assertIn("converted_to_draft", pgv)
        self.assertIn("cron: '0 4 * * *'", pgv)
        self.assertIn("!github.event.pull_request.draft", pgv)
        self.assertIn("filters: .github/ci-paths.yml", pgv)
        self.assertIn("python3 scripts/check_ci_results.py --workflow pgvector", pgv)
        self.assertIn("package-extension:", pgv)
        pkg_job = pgv.split("  package-extension:\n", 1)[1].split("  installed-extension:\n", 1)[0]
        self.assertIn("needs: select", pkg_job)
        self.assertNotIn("setup-pgrx", pkg_job)
        self.assertIn("bash ./scripts/run_light_e2e_tests.sh --package-in-builder --package-only", pkg_job)
        self.assertIn("--expected-run-id \"$GITHUB_RUN_ID\"", pkg_job)
        self.assertIn("--expected-run-attempt \"$GITHUB_RUN_ATTEMPT\"", pkg_job)
        inst_job = pgv.split("  installed-extension:\n", 1)[1].split("  pgvector-verdict:\n", 1)[0]
        self.assertIn("needs: [select, package-extension]", inst_job)
        self.assertIn("--from-package target/release/pg_trickle-pg18", inst_job)
        self.assertIn("verify-pgvector-image", inst_job)
        self.assertIn("pgvector: ${{ fromJSON(needs.select.outputs.pgvector_matrix) }}", inst_job)
        self.assertIn('["0.8.7","1.0.0"]', pgv)
        self.assertIn('["1.0.0"]', pgv)
        self.assertNotIn("0.8.1", inst_job)
        self.assertIn("versions+=(0.8.7)", inst_job)
        release_step = inst_job.split("id: run-release-cases\n", 1)[1].split("\n      - name:", 1)[0]
        self.assertIn("if: needs.select.outputs.merge_plan == 'full' && (matrix.pgvector == '1.0.0' || needs.select.outputs.pgvector_direct == 'true')", release_step)
        self.assertIn("--require-label pgvector-upgrade", inst_job)
        self.assertIn("needs.select.outputs.merge_plan == 'bounded' && matrix.pgvector == '1.0.0'", inst_job)
        self.assertIn('PGS_E2E_IMAGE: pg_trickle_e2e_pgvector:${{ matrix.pgvector }}', release_step)
        self.assertIn('python3 scripts/run_release_pgvector_suite.py "$PGVECTOR_VERSION"', release_step)
        self.assertIn('if [ "${{ matrix.pgvector == \'1.0.0\' || needs.select.outputs.pgvector_direct == \'true\' }}" = "true" ]; then', inst_job)
        self.assertIn("--require-label pgvector-functional-release", inst_job)
        self.assertIn("--require-passed-case e2e_pgvector_upgrade_tests::test_pgvector_upgrade_087_to_100", inst_job)
        verdict_job = pgv.split("  pgvector-verdict:\n", 1)[1]
        self.assertIn("- package-extension", verdict_job)
        self.assertIn("- installed-extension", verdict_job)
        self.assertIn("ci_test_reports.py aggregate", pgv)
        self.assertIn("--nextest-junit target/nextest/ci/junit.xml", pgv)
        for step_id in ("run-bounded", "run-drift"):
            step = pgv.split(f"id: {step_id}\n", 1)[1].split("\n      - name:", 1)[0]
            self.assertIn("./scripts/run_e2e_tests.sh --profile ci --retries 0", step)

        s1 = (ci_pr_suite.ROOT / ".github/workflows/s1-qualification.yml").read_text(encoding="utf-8")
        self.assertIn("benchmarks/s1/check_result.py", s1)
        self.assertIn("--scope \"$S1_QUALIFICATION_MODE\"", s1)
        self.assertIn("!github.event.pull_request.draft", s1)
        self.assertIn("benchmarks/s1/test_s1_build_cache.py", s1)
        self.assertIn("benchmarks/s1/s1_build_cache.py restore-sdk", s1)
        self.assertIn("benchmarks/s1/s1_build_cache.py save-sdk", s1)
        self.assertIn("benchmarks/s1/s1_build_cache.py summarize-run", s1)
        self.assertIn("!github.event.pull_request.head.repo.fork", s1)
        self.assertIn("control-libraries.sha256", s1)
        s1_df = (ci_pr_suite.ROOT / "benchmarks/s1/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("cargo clean -p pg_trickle --release", s1_df)
        self.assertIn("s1-${TARGETARCH}-registry-trickle", s1_df)
        self.assertIn("s1-${TARGETARCH}-registry-mdm", s1_df)
        self.assertIn("s1-${TARGETARCH}-registry-react", s1_df)
        self.assertIn("S1_CARGO_BUILD_JOBS", s1_df)

        rag = (ci_pr_suite.ROOT / ".github/workflows/live-rag-fixture.yml").read_text(encoding="utf-8")
        self.assertIn("ready_for_review", rag)
        self.assertIn("!github.event.pull_request.draft", rag)

        ci = (ci_pr_suite.ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        upgrade_step = ci.split("Qualify published-source aggregate upgrade\n", 1)[1].split("Prove package identity", 1)[0]
        self.assertIn("github.event_name == 'schedule'", upgrade_step)
        self.assertIn("published_upgrade == 'true'", upgrade_step)


if __name__ == "__main__":
    unittest.main()
