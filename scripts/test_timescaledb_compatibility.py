import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts import timescaledb_compatibility as compatibility
from scripts import run_release_timescaledb_suite as runner
from scripts.release_install_attestation import payload_digest


class TimescaleCompatibilityMatrixTests(unittest.TestCase):
    def setUp(self) -> None:
        self.matrix = compatibility.load_matrix()

    def test_matrix_has_three_distinct_timescaledb_versions_and_native_control(self) -> None:
        ts_versions = {
            config["timescaledb_version"]
            for config in self.matrix["configurations"]
            if config["kind"] == "timescaledb"
        }
        self.assertEqual(ts_versions, {"2.31.2", "2.32.1", "2.32.3"})
        self.assertEqual(
            compatibility.configuration(self.matrix, "postgres-pg18.7-no-timescaledb")["kind"],
            "postgres",
        )

    def test_matrix_without_native_postgresql_control_fails_closed(self) -> None:
        changed = copy.deepcopy(self.matrix)
        changed["configurations"] = [
            config for config in changed["configurations"] if config["kind"] != "postgres"
        ]
        with self.assertRaisesRegex(ValueError, "at least one native PostgreSQL control"):
            compatibility.validate_matrix(changed)

    def test_lifecycle_matrix_requires_exact_selected_witnesses_and_dispositions(self) -> None:
        changed = copy.deepcopy(self.matrix)
        config = compatibility.configuration(changed, "timescaledb-pg18.7-2.32.3")
        del config["lifecycle_dispositions"]["automatic_chunk_creation"]
        with self.assertRaisesRegex(ValueError, "cover the operation contract exactly"):
            compatibility.validate_matrix(changed)

        changed = copy.deepcopy(self.matrix)
        config = compatibility.configuration(changed, "timescaledb-pg18.7-2.32.3")
        config["lifecycle_dispositions"]["automatic_chunk_creation"] = "maybe-supported"
        with self.assertRaisesRegex(ValueError, "unknown lifecycle disposition"):
            compatibility.validate_matrix(changed)

        changed = copy.deepcopy(self.matrix)
        changed["lifecycle_operation_contract"]["automatic_chunk_creation"]["witness_cases"].append(
            "e2e_example_tests::test_unselected_case"
        )
        with self.assertRaisesRegex(ValueError, "witnesses are not selected"):
            compatibility.validate_matrix(changed)

    def test_lifecycle_dispositions_are_emitted_only_after_all_witnesses_pass(self) -> None:
        config = compatibility.configuration(self.matrix, "timescaledb-pg18.7-2.32.3")
        operation = "automatic_chunk_creation"
        witness_cases = self.matrix["lifecycle_operation_contract"][operation]["witness_cases"]
        observed = [{"id": case, "status": "passed"} for case in witness_cases]
        result = compatibility.lifecycle_capability_results(
            self.matrix, config, observed, suite_passed=True
        )[operation]
        self.assertEqual(result["disposition"], "supported-differential")
        self.assertTrue(result["qualified"])

        observed[0]["status"] = "failed"
        result = compatibility.lifecycle_capability_results(
            self.matrix, config, observed, suite_passed=True
        )[operation]
        self.assertEqual(result["disposition"], "unqualified")
        self.assertEqual(result["expected_disposition"], "supported-differential")

        observed[0]["status"] = "passed"
        result = compatibility.lifecycle_capability_results(
            self.matrix, config, observed, suite_passed=False
        )[operation]
        self.assertEqual(result["disposition"], "unqualified")

    def test_native_configuration_has_no_timescaledb_lifecycle_dispositions(self) -> None:
        config = compatibility.configuration(self.matrix, "postgres-pg18.7-no-timescaledb")
        self.assertEqual(
            compatibility.lifecycle_capability_results(self.matrix, config, [], suite_passed=True),
            {},
        )

    def test_unknown_configuration_and_unsupported_version_pair_fail_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "unknown TimescaleDB"):
            compatibility.configuration(self.matrix, "timescaledb-pg18.7-2.99.0")
        with self.assertRaisesRegex(ValueError, "unknown or ambiguous TimescaleDB version"):
            compatibility.configuration_for_version(self.matrix, "2.31.3")

    def test_invalid_or_unpinned_images_fail_closed(self) -> None:
        changed = copy.deepcopy(self.matrix)
        changed["configurations"][0]["base_image"] = "timescale/timescaledb-ha:pg18.7-ts2.31.2"
        with self.assertRaisesRegex(ValueError, "pinned by digest"):
            compatibility.validate_matrix(changed)

    def test_missing_duplicate_or_empty_required_cases_fail_closed(self) -> None:
        changed = copy.deepcopy(self.matrix)
        changed["case_sets"]["timescaledb-safety-and-sql"] = []
        with self.assertRaisesRegex(ValueError, "non-empty list"):
            compatibility.validate_matrix(changed)
        changed = copy.deepcopy(self.matrix)
        changed["case_sets"]["timescaledb-safety-and-sql"].append(
            changed["case_sets"]["timescaledb-safety-and-sql"][0]
        )
        with self.assertRaisesRegex(ValueError, "malformed or duplicate"):
            compatibility.validate_matrix(changed)
        config = compatibility.configuration(self.matrix, "timescaledb-pg18.7-2.32.3")
        cases = compatibility.required_cases(self.matrix, config)
        self.assertEqual(len(cases), 40)
        self.assertEqual(sum(case.startswith("e2e_timescaledb_sql_tests::") for case in cases), 9)

    def test_tier_a_is_bounded_and_tier_b_contains_complete_matrix(self) -> None:
        self.assertEqual(
            set(compatibility.configurations_for_tier(self.matrix, "A")),
            {"timescaledb-pg18.7-2.32.3", "postgres-pg18.7-no-timescaledb"},
        )
        self.assertEqual(len(compatibility.configurations_for_tier(self.matrix, "B")), 4)
        with self.assertRaisesRegex(ValueError, "unknown TimescaleDB"):
            compatibility.configurations_for_tier(self.matrix, "B", "unknown")

    def test_image_architecture_digests_must_match_declared_platforms(self) -> None:
        changed = copy.deepcopy(self.matrix)
        del changed["configurations"][0]["base_image_arch_digests"]["linux/arm64"]
        with self.assertRaisesRegex(ValueError, "platform image digests"):
            compatibility.validate_matrix(changed)

    def test_runner_rejects_empty_missing_duplicate_skipped_and_retried_cases(self) -> None:
        required = ["e2e_example_tests::test_example_case"]
        passed = [[{"id": required[0], "status": "passed"}]]
        self.assertEqual(runner.validate_observed_cases(required, passed), passed[0])
        with self.assertRaisesRegex(ValueError, "empty or contains duplicates"):
            runner.validate_observed_cases([], passed)
        with self.assertRaisesRegex(ValueError, "incomplete or duplicated"):
            runner.validate_observed_cases(required, [[]])
        with self.assertRaisesRegex(ValueError, "incomplete or duplicated"):
            runner.validate_observed_cases(required, [[*passed[0], *passed[0]]])
        with self.assertRaisesRegex(ValueError, "failed, skipped"):
            runner.validate_observed_cases(required, [[{"id": required[0], "status": "skipped"}]])
        with self.assertRaisesRegex(ValueError, "exactly one zero-retry"):
            runner.validate_observed_cases(required, [passed[0], passed[0]])

    def test_runner_records_test_source_commit_and_tree_digest(self) -> None:
        identity = runner.test_source_identity()
        self.assertRegex(identity["commit"] or "", r"^[0-9a-f]{40}$")
        self.assertRegex(identity["tree_sha256"] or "", r"^[0-9a-f]{64}$")

    def test_machine_summary_must_match_selected_cases(self) -> None:
        with patch.object(runner, "machine_summary", return_value=(10, 2, 30)):
            counts = runner.machine_test_counts("machine output", ["--run-ignored", "all"])
        with self.assertRaisesRegex(ValueError, "disagree with selected cases"):
            runner.validate_machine_test_counts(
                counts,
                [{"id": f"e2e_example_tests::test_case_{index}", "status": "passed"} for index in range(10)],
            )
        self.assertEqual(
            runner.validate_machine_test_counts(
                {"passed": 10, "failed": 0, "skipped": 0},
                [{"id": f"e2e_example_tests::test_case_{index}", "status": "passed"} for index in range(10)],
            ),
            {"passed": 10, "failed": 0, "skipped": 0},
        )

    def test_runner_requires_ordinary_only_performance_percentiles(self) -> None:
        report = {field: None for field in runner.TIMESCALEDB_PERFORMANCE_SMOKE_FIELDS}
        runner.validate_timescaledb_performance_smoke(report)

        report.pop("ordinary_rollover_refresh_latency_median_ms")
        report["refresh_latency_median_ms"] = 12.0
        with self.assertRaisesRegex(
            ValueError,
            "missing: ordinary_rollover_refresh_latency_median_ms",
        ):
            runner.validate_timescaledb_performance_smoke(report)

    def test_runner_rejects_image_with_wrong_pinned_base_provenance(self) -> None:
        config = compatibility.configuration(self.matrix, "timescaledb-pg18.7-2.32.3")
        inspected = {
            "Id": "sha256:" + "a" * 64,
            "Os": "linux",
            "Architecture": "arm64",
            "RepoDigests": [],
            "Config": {"Labels": {"com.pgtrickle.timescaledb.base-image": "timescale/unpinned:latest"}},
        }
        with patch.object(runner.subprocess, "run", return_value=SimpleNamespace(
            returncode=0, stdout=json.dumps(inspected), stderr=""
        )):
            with self.assertRaisesRegex(ValueError, "base provenance mismatch"):
                runner.image_identity(config, config["e2e_image"], "linux/arm64")

    def test_runner_rejects_image_with_wrong_postgresql_minor_version(self) -> None:
        config = compatibility.configuration(self.matrix, "timescaledb-pg18.7-2.32.3")
        inspected = {
            "Id": "sha256:" + "a" * 64,
            "Os": "linux",
            "Architecture": "amd64",
            "RepoDigests": [],
            "Config": {"Labels": {"com.pgtrickle.timescaledb.base-image": config["base_image"]}},
        }
        with patch.object(runner.subprocess, "run", side_effect=[
            SimpleNamespace(returncode=0, stdout=json.dumps(inspected), stderr=""),
            SimpleNamespace(returncode=0, stdout="PostgreSQL 18.6\n", stderr=""),
        ]):
            with self.assertRaisesRegex(ValueError, "installed PostgreSQL version mismatch"):
                runner.image_identity(config, config["e2e_image"], "linux/amd64")

    def test_native_runner_verifies_timescaledb_is_absent(self) -> None:
        config = compatibility.configuration(self.matrix, "postgres-pg18.7-no-timescaledb")
        inspected = {
            "Id": "sha256:" + "a" * 64,
            "Os": "linux",
            "Architecture": "amd64",
            "RepoDigests": [],
            "Config": {"Labels": {"com.pgtrickle.postgres.base-image": config["base_image"]}},
        }
        with patch.object(runner.subprocess, "run", side_effect=[
            SimpleNamespace(returncode=0, stdout=json.dumps(inspected), stderr=""),
            SimpleNamespace(returncode=0, stdout="PostgreSQL 18.7\n", stderr=""),
            SimpleNamespace(returncode=0, stdout="", stderr=""),
        ]):
            identity = runner.image_identity(config, config["e2e_image"], "linux/amd64")
        self.assertIs(identity["timescaledb_absent"], True)

    def test_native_runner_rejects_image_with_timescaledb_files(self) -> None:
        config = compatibility.configuration(self.matrix, "postgres-pg18.7-no-timescaledb")
        inspected = {
            "Id": "sha256:" + "a" * 64,
            "Os": "linux",
            "Architecture": "amd64",
            "RepoDigests": [],
            "Config": {"Labels": {"com.pgtrickle.postgres.base-image": config["base_image"]}},
        }
        with patch.object(runner.subprocess, "run", side_effect=[
            SimpleNamespace(returncode=0, stdout=json.dumps(inspected), stderr=""),
            SimpleNamespace(returncode=0, stdout="PostgreSQL 18.7\n", stderr=""),
            SimpleNamespace(returncode=1, stdout="", stderr="TimescaleDB control file exists"),
        ]):
            with self.assertRaisesRegex(ValueError, "TimescaleDB extension files are present"):
                runner.image_identity(config, config["e2e_image"], "linux/amd64")

    def test_runner_requires_exact_installed_package_image_and_server_attestations(self) -> None:
        files = [{"path": "usr/lib/postgresql/18/lib/pg_trickle.so", "bytes": 1, "sha256": "a" * 64}]
        digest = payload_digest(files)
        image_id = "sha256:" + "b" * 64
        observation = {
            "candidate_commit": "c" * 40,
            "artifact_digest": "d" * 64,
            "payload_digest": digest,
            "installed_payload_digest": digest,
            "candidate_files": files,
            "installed_files": files,
            "server": {"server_version": "18.7 (Debian)", "fresh_postmaster": True},
            "image": {"expected": image_id, "observed": image_id},
        }
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / "installation.json"
            report.write_text(json.dumps([observation]), encoding="utf-8")
            package = {"files": files, "package_payload_sha256": digest}
            self.assertEqual(
                runner.validate_installation_attestations(
                    report,
                    candidate_commit="c" * 40,
                    artifact_digest="d" * 64,
                    expected_image_id=image_id,
                    package_provenance=package,
                    expected_postgres_version="18.7",
                ),
                1,
            )
            wrong_server = dict(observation, server={"server_version": "18.6"})
            report.write_text(json.dumps([wrong_server]), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "does not match"):
                runner.validate_installation_attestations(
                    report,
                    candidate_commit="c" * 40,
                    artifact_digest="d" * 64,
                    expected_image_id=image_id,
                    package_provenance=package,
                    expected_postgres_version="18.7",
                )
            stale_postmaster = dict(observation, server={"server_version": "18.7 (Debian)", "fresh_postmaster": False})
            report.write_text(json.dumps([stale_postmaster]), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "does not match"):
                runner.validate_installation_attestations(
                    report,
                    candidate_commit="c" * 40,
                    artifact_digest="d" * 64,
                    expected_image_id=image_id,
                    package_provenance=package,
                    expected_postgres_version="18.7",
                )

    def test_release_contract_cases_must_match_matrix_exactly(self) -> None:
        config = compatibility.configuration(self.matrix, "timescaledb-pg18.7-2.32.3")
        with tempfile.TemporaryDirectory() as tmp:
            contract = Path(tmp) / "qualification.json"
            contract.write_text(
                json.dumps({"required_suites": [{"id": "timescaledb-2.32.3", "required_cases": ["e2e_x::test_y"]}]}),
                encoding="utf-8",
            )
            cases = compatibility.required_cases(self.matrix, config)
            with self.assertRaisesRegex(ValueError, "case selection differs from the matrix"):
                runner.release_suite_cases(config, cases, str(contract))


if __name__ == "__main__":
    unittest.main()
