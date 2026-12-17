import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import run_release_pgvector_suite as pgvector_suite
import v0_109_0_release_gate as gate


class RetirementContractTests(unittest.TestCase):
    def test_release_workflow_requires_ann_payload_verification_and_files(self):
        workflow = (gate.prior.ROOT / ".github/workflows/release.yml").read_text()
        gate.check_ann_packaging_workflow(workflow)
        with self.assertRaises(SystemExit):
            gate.check_ann_packaging_workflow(workflow.replace("run: python scripts/check_ann_release_payload.py", "run: true"))
        with self.assertRaises(SystemExit):
            gate.check_ann_packaging_workflow(workflow.replace("ann_maintenance_worker.sql", "omitted.sql", 1))

    def test_live_rag_contract_requires_exact_capped_package_matrix(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_live_rag_contract(contract)
        broken = copy.deepcopy(contract)
        suite = next(s for s in broken["required_suites"] if s["id"] == "live-rag-100k")
        suite["command_argv"][4] = "100001"
        with self.assertRaises(SystemExit):
            gate.check_live_rag_contract(broken)
    def test_retention_contract_requires_trim_retain_and_upgrade_api(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_retention_contract(contract)
        broken = copy.deepcopy(contract)
        next(s for s in broken["required_suites"] if s["id"] == "partition-retention")["required_cases"].pop()
        with self.assertRaises(SystemExit):
            gate.check_retention_contract(broken)

    def test_retention_upgrade_requires_runtime_after_direct_upgrade(self):
        script = (gate.prior.ROOT / "scripts/qualify_live_package_upgrade.sh").read_text()
        gate.check_retention_upgrade_script(script)
        broken = script.replace("DETACH PARTITION public.retention_upgrade_old CONCURRENTLY", "DETACH PARTITION public.retention_upgrade_old", 1)
        with self.assertRaises(SystemExit):
            gate.check_retention_upgrade_script(broken)
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_retention_contract(contract)
        contract["required_suites"] = [
            suite for suite in contract["required_suites"] if suite["id"] != "retention-upgrade-1084"
        ]
        with self.assertRaises(SystemExit):
            gate.check_retention_contract(contract)

    def test_published_vector_upgrade_checks_cannot_be_removed(self):
        script = (gate.prior.ROOT / "scripts/qualify_live_package_upgrade.sh").read_text()
        gate.check_pgvector_upgrade_script(script)
        with self.assertRaises(SystemExit):
            gate.check_pgvector_upgrade_script(script.replace("bool_and(pgt_id IS NULL)", "true"))

    def test_published_upgrade_targets_v109_from_published_predecessor(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        suites = {suite["id"]: suite for suite in contract["required_suites"]}
        for suite_id in ("upgrade-chain", "wal-retirement-upgrade"):
            self.assertEqual(suites[suite_id]["command_argv"][-2:], ["0.108.3", "0.109.0"])

    def test_pgvector_runner_selects_declared_cases_and_version(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        cases = next(s for s in contract["required_suites"] if s["id"] == "pgvector-0.8.7")["required_cases"]
        with patch("sys.argv", ["runner", "0.8.7"]), patch.object(pgvector_suite.subprocess, "run") as run:
            run.return_value.returncode = 0
            self.assertEqual(pgvector_suite.main(), 0)
        command = run.call_args.args[0]
        self.assertEqual(command[command.index("--run-ignored") + 1], "all")
        for case in cases:
            binary, name = case.split("::", 1)
            self.assertIn(binary, command)
            self.assertIn(f"test(={name})", command[-1])
        self.assertEqual(run.call_args.kwargs["env"]["PGVECTOR_EXPECTED_VERSION"], "0.8.7")

    def test_retired_pgvector_versions_are_rejected(self):
        import subprocess

        builder = gate.prior.ROOT / "tests/build_e2e_pgvector_image.sh"
        for version in ("0.8.1", "0.8.6"):
            with self.subTest(version=version):
                with patch("sys.argv", ["runner", version]), patch.object(pgvector_suite.subprocess, "run") as run:
                    with self.assertRaisesRegex(ValueError, "unsupported pgvector version"):
                        pgvector_suite.main()
                    run.assert_not_called()
                result = subprocess.run(
                    ["bash", str(builder), version],
                    capture_output=True, text=True, check=False,
                )
                self.assertEqual(result.returncode, 2)
                self.assertIn(f"Unsupported pgvector test version: {version}", result.stderr)

    def test_pgvector_contract_rejects_retired_suite_and_missing_supported_version(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_pgvector_contract(contract)
        retired = copy.deepcopy(contract)
        legacy = copy.deepcopy(next(s for s in retired["required_suites"] if s["id"] == "pgvector-0.8.7"))
        legacy["id"] = "pgvector-0.8.1"
        retired["required_suites"].append(legacy)
        with self.assertRaises(SystemExit):
            gate.check_pgvector_contract(retired)
        for version in ("0.8.7", "1.0.0"):
            missing = copy.deepcopy(contract)
            missing["required_suites"] = [
                s for s in missing["required_suites"] if s["id"] != f"pgvector-{version}"
            ]
            with self.assertRaises(SystemExit):
                gate.check_pgvector_contract(missing)

    def test_pgvector_100_runner_requires_exact_upgrade_case_and_no_retries_in_ci(self):
        with patch.dict(os.environ, {"PGT_TEST_REPORT_DIR": "/tmp/pgvector-report"}, clear=True), patch("sys.argv", ["runner", "1.0.0"]), patch.object(pgvector_suite.subprocess, "run") as run, patch.object(pgvector_suite, "verify_ci_invocation") as verify:
            run.return_value.returncode = 0
            self.assertEqual(pgvector_suite.main(), 0)
        command = run.call_args.args[0]
        self.assertEqual(run.call_args.kwargs["env"]["PGVECTOR_EXPECTED_VERSION"], "1.0.0")
        self.assertEqual(command[command.index("--retries") + 1], "0")
        self.assertEqual(command[command.index("--no-tests") + 1], "fail")
        self.assertIn("e2e_pgvector_upgrade_tests", command)
        self.assertIn("(binary(=e2e_pgvector_upgrade_tests) & test(=test_pgvector_upgrade_087_to_100))", command[-1])
        verify.assert_called_once()
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        suite = next(s for s in contract["required_suites"] if s["id"] == "pgvector-1.0.0")
        suite["required_cases"].remove("e2e_pgvector_upgrade_tests::test_pgvector_upgrade_087_to_100")
        with self.assertRaises(SystemExit):
            gate.check_pgvector_contract(contract)

    def test_pgvector_ci_invocation_rejects_missing_skipped_retried_or_wrong_label(self):
        identity = "e2e_pgvector_upgrade_tests::test_pgvector_upgrade_087_to_100"
        valid = {
            "label": "pgvector-functional-release",
            "status": "ok",
            "exit_code": 0,
            "observed_cases": [{"id": identity, "status": "passed", "attempts": ["passed"]}],
        }
        with tempfile.TemporaryDirectory() as directory:
            report_dir = Path(directory)
            reports = report_dir / "invocations"
            reports.mkdir()
            report = reports / "0001-functional.meta.json"
            report.write_text(json.dumps(valid), encoding="utf-8")
            pgvector_suite.verify_ci_invocation(report_dir, set(), [identity], valid["label"])
            with self.assertRaises(ValueError):
                pgvector_suite.verify_ci_invocation(report_dir, {report}, [identity], valid["label"])
            for cases in (
                [],
                [{"id": identity, "status": "skipped", "attempts": ["skipped"]}],
                [{"id": identity, "status": "passed", "attempts": ["failed", "passed"]}],
                valid["observed_cases"] * 2,
            ):
                report.write_text(json.dumps({**valid, "observed_cases": cases}), encoding="utf-8")
                with self.assertRaises(ValueError):
                    pgvector_suite.verify_ci_invocation(report_dir, set(), [identity], valid["label"])
            report.write_text(json.dumps({**valid, "label": "wrong"}), encoding="utf-8")
            with self.assertRaises(ValueError):
                pgvector_suite.verify_ci_invocation(report_dir, set(), [identity], valid["label"])

    def test_release_pgvector_runner_requires_and_uses_packaged_worker(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "PGT_RELEASE_CANDIDATE_COMMIT": "a" * 40,
            "PGT_EXTENSION_DIR": directory,
        }), patch("sys.argv", ["runner", "0.8.7"]), patch.object(pgvector_suite.subprocess, "run") as run:
            run.return_value.returncode = 0
            with self.assertRaises(ValueError):
                pgvector_suite.main()
            scripts = Path(directory) / "scripts"
            scripts.mkdir()
            for name in ("ann_maintenance_supervisor.py", "ann_maintenance_worker.sql"):
                (scripts / name).write_text("test", encoding="utf-8")
            self.assertEqual(pgvector_suite.main(), 0)
            self.assertEqual(run.call_args.kwargs["env"]["PGT_ANN_OPERATOR_ROOT"], directory)

    def test_pgvector_contract_rejects_missing_cases_and_wrong_image(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_pgvector_contract(contract)
        for field, value in [("required_cases", []), ("e2e_image", "pg_trickle_e2e:latest"), ("runtime", False)]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "pgvector-0.8.7")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_pgvector_contract(broken)
        for version in ("0.8.7", "1.0.0"):
            broken = copy.deepcopy(contract)
            cases = next(s for s in broken["required_suites"] if s["id"] == f"pgvector-{version}")["required_cases"]
            cases.remove("e2e_pgvector_tests::test_centroid_crash_recovers_committed_source_and_rolls_back_refresh")
            with self.assertRaises(SystemExit):
                gate.check_pgvector_contract(broken)
        broken = copy.deepcopy(contract)
        next(s for s in broken["required_suites"] if s["id"] == "pgvector-catalog-upgrade")["required_cases"].pop()
        with self.assertRaises(SystemExit):
            gate.check_pgvector_contract(broken)

    def test_centroid_cost_matrix_is_required_and_package_bound(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_pgvector_contract(contract)
        for field, value in [
            ("required", False),
            ("e2e_image", "pg_trickle_e2e:latest"),
            ("command_argv", ["true"]),
            ("measurement_file", "qualification-logs/raw/other.json"),
            ("required_modes", []),
            ("measured_rounds_per_case", 1),
            ("controlled_writer_hold_ms", 0),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "centroid-cost-matrix")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_pgvector_contract(broken)

    def test_field_regressions_contract_requires_candidate_image_and_all_cases(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_field_regressions_contract(contract)
        for field, value in [
            ("required", False),
            ("e2e_image", "pg_trickle_e2e:latest"),
            ("command_argv", ["true"]),
            ("measurement_file", "qualification-logs/raw/other.json"),
            ("required_field_cases", ["1488-on"]),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "field-regressions")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_field_regressions_contract(broken)

    def test_ann_supervisor_fault_and_load_cases_are_required_for_both_versions(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        for version in ("0.8.7", "1.0.0"):
            for case in (
                "test_ann_supervisor_allows_restricted_reads_and_writes_during_reindex",
                "test_ann_worker_retries_after_restart_during_concurrent_reindex",
                "test_ann_supervisor_reconnects_after_database_restart",
                "test_ann_supervisor_bounds_repeated_failures",
                "test_ann_supervisor_waits_for_natural_worker_cooldown",
                "test_ann_supervisor_natural_repeated_failure_backoff",
                "test_ann_worker_sustains_reads_and_refresh_during_concurrent_reindex",
                "test_ann_supervisor_sustains_reads_and_refresh_during_concurrent_reindex",
            ):
                broken = copy.deepcopy(contract)
                cases = next(s for s in broken["required_suites"] if s["id"] == f"pgvector-{version}")["required_cases"]
                cases.remove(f"e2e_pgvector_tests::{case}")
                with self.assertRaises(SystemExit):
                    gate.check_pgvector_contract(broken)

    def test_live_rag_cases_are_required_for_both_versions(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        for version in ("0.8.7", "1.0.0"):
            for case in ("test_live_rag_model_rollover_hides_old_results_until_reconciled", "test_live_rag_converges_after_writes_during_maintenance", "test_live_rag_converges_after_writes_during_active_maintenance", "test_live_rag_recovers_after_maintenance_cancellation", "test_live_rag_recovers_after_database_crash_during_maintenance", "test_live_rag_paced_writes_and_tenant_reads_during_refresh"):
                broken = copy.deepcopy(contract)
                cases = next(s for s in broken["required_suites"] if s["id"] == f"pgvector-{version}")["required_cases"]
                cases.remove(f"e2e_pgvector_revision_tests::{case}")
                with self.assertRaises(SystemExit):
                    gate.check_pgvector_contract(broken)

    def test_subscription_concurrency_case_is_required_for_both_versions(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        for version in ("0.8.7", "1.0.0"):
            for name in ("test_distance_subscription_concurrent_commit_and_rollback", "test_distance_subscription_trigger_concurrent_commit_and_rollback"):
                broken = copy.deepcopy(contract)
                cases = next(s for s in broken["required_suites"] if s["id"] == f"pgvector-{version}")["required_cases"]
                cases.remove(f"e2e_pgvector_tests::{name}")
                with self.assertRaises(SystemExit):
                    gate.check_pgvector_contract(broken)

    def test_duplicate_subscription_case_is_required_for_both_versions(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        for version in ("0.8.7", "1.0.0"):
            broken = copy.deepcopy(contract)
            cases = next(s for s in broken["required_suites"] if s["id"] == f"pgvector-{version}")["required_cases"]
            cases.remove("e2e_pgvector_tests::test_distance_subscription_duplicate_predicates_with_user_trigger")
            with self.assertRaises(SystemExit):
                gate.check_pgvector_contract(broken)

    def test_metadata_tracks_package_and_never_precedes_gate(self):
        check = gate.prior.shared.check_metadata_version
        check("0.110.0", "0.110.0", "0.109.0")
        check("0.109.0", "0.109.0", "0.109.0")
        for meta, package, version in [
            ("0.109.0", "0.110.0", "0.109.0"),
            ("0.108.3", "0.108.3", "0.109.0"),
        ]:
            with self.assertRaises(SystemExit):
                check(meta, package, version)

    def test_requires_pause_cases_in_recovery_suite_and_shard(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        self.assertTrue(gate.PAUSE_CASES <= set(contract["required_cases"]))
        for section, identity in [("required_shards", "failure-recovery"), ("required_suites", "recovery")]:
            selected = next(item for item in contract[section] if item["id"] == identity)
            self.assertTrue(gate.PAUSE_CASES <= set(selected["required_cases"]))
        recovery = next(item for item in contract["required_suites"] if item["id"] == "recovery")
        selector_index = recovery["command_argv"].index("-E") + 1
        name = "test_scheduler_pause_drain_protects_transitive_immediate_descendant"
        recovery["command_argv"][selector_index] = recovery["command_argv"][selector_index].replace(name + "|", "")
        with self.assertRaises(SystemExit):
            gate.check_retirement_contract(contract)

    def test_requires_runtime_cases_and_published_predecessor(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_retirement_contract(contract)
        for suite_id, field, value in [
            ("release-gate", "command_argv", ["python3", "scripts/v0_108_3_release_gate.py"]),
            ("wal-retirement", "required_cases", sorted(gate.CASES)[:-1]),
            ("wal-retirement", "command_argv", ["true"]),
            ("wal-retirement-upgrade", "command_argv", ["bash", "scripts/qualify_live_package_upgrade.sh", "0.109.0", "0.109.0"]),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == suite_id)[field] = value
            with self.assertRaises(SystemExit):
                gate.check_retirement_contract(broken)

    def test_subscription_scale_contract_requires_only_the_100k_matrix(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_subscription_scale_contract(contract)
        for field, value in [
            ("required", False),
            ("measurement_file", "qualification-logs/raw/wrong.json"),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "subscription-scale-100k")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_subscription_scale_contract(broken)

    def test_subscription_scale_contract_rejects_1m_suite(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        one_million = copy.deepcopy(
            next(s for s in contract["required_suites"] if s["id"] == "subscription-scale-100k")
        )
        one_million["id"] = "subscription-scale-1m"
        contract["required_suites"].append(one_million)
        with self.assertRaises(SystemExit):
            gate.check_subscription_scale_contract(contract)

    def test_centroid_cost_matrix_is_required_and_package_bound(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_pgvector_contract(contract)
        for field, value in [
            ("required", False),
            ("e2e_image", "pg_trickle_e2e:latest"),
            ("command_argv", ["true"]),
            ("measurement_file", "qualification-logs/raw/other.json"),
            ("required_modes", []),
            ("measured_rounds_per_case", 1),
            ("controlled_writer_hold_ms", 0),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "centroid-cost-matrix")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_pgvector_contract(broken)

    def test_field_regressions_contract_requires_candidate_image_and_all_cases(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_field_regressions_contract(contract)
        for field, value in [
            ("required", False),
            ("e2e_image", "pg_trickle_e2e:latest"),
            ("command_argv", ["true"]),
            ("measurement_file", "qualification-logs/raw/other.json"),
            ("required_field_cases", ["1488-on"]),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "field-regressions")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_field_regressions_contract(broken)

    def test_timescaledb_contract_requires_pinned_image_and_all_safety_cases(self):
        contract = json.loads((gate.prior.ROOT / "tests/release/v0.109.0-qualification.json").read_text())
        gate.check_timescaledb_contract(contract)
        for field, value in [
            ("required", False),
            ("e2e_image", "pg_trickle_e2e:latest"),
            ("command_argv", ["true"]),
            ("required_cases", []),
            ("nextest_retries", 1),
        ]:
            broken = copy.deepcopy(contract)
            next(s for s in broken["required_suites"] if s["id"] == "timescaledb-2.32.3")[field] = value
            with self.assertRaises(SystemExit):
                gate.check_timescaledb_contract(broken)

    def test_timescaledb_runtime_base_requires_postgresql_18_7(self):
        workflow = (gate.prior.ROOT / ".github/workflows/release.yml").read_text()
        dockerfile = (gate.prior.ROOT / "tests/Dockerfile.release-e2e").read_text()
        gate.check_timescaledb_runtime_base(workflow, dockerfile)
        bad_workflow = workflow.replace("POSTGRES_BASE_IMAGE=postgres:18.7", "POSTGRES_BASE_IMAGE=postgres:18.6", 1)
        bad_build = workflow.replace('--build-arg "POSTGRES_BASE_IMAGE=${POSTGRES_BASE_IMAGE}"', "", 1)
        bad_dockerfile = dockerfile.replace("FROM ${POSTGRES_BASE_IMAGE}", "FROM postgres:18.6", 1)
        for candidate_workflow, candidate_dockerfile in (
            (bad_workflow, dockerfile),
            (bad_build, dockerfile),
            (workflow, bad_dockerfile),
        ):
            with self.assertRaises(SystemExit):
                gate.check_timescaledb_runtime_base(candidate_workflow, candidate_dockerfile)
