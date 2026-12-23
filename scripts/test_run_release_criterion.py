import json
import os
import subprocess
import tarfile
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import run_release_criterion as criterion

ROOT = Path(__file__).resolve().parents[1]


class ReleaseCriterionTests(unittest.TestCase):
    @staticmethod
    def setup_root(root: Path) -> Path:
        contract = root / "tests/release/v0.110.0-qualification.json"
        contract.parent.mkdir(parents=True)
        contract.write_text(
            json.dumps(
                {
                    "source_versions": ["0.110.0", "0.109.0"],
                    "performance_budgets": [
                        {"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}
                    ],
                }
            ),
            encoding="utf-8",
        )
        return contract

    @staticmethod
    def invoke(
        root: Path,
        measurement: Path,
        candidate_values=(2_000.0, 2_000.0, 2_000.0),
        *,
        fail_first=False,
        mismatched_criterion=False,
        mismatched_preload=False,
        missing_preload=False,
        args=None,
    ):
        values = {"candidate": iter(candidate_values), "baseline": iter((2_000.0, 2_000.0, 2_000.0))}
        calls = []

        def fake_run(command, *, cwd, env=None, log_path=None):
            calls.append((command, cwd, env))
            if command[:2] == ["git", "worktree"]:
                Path(command[-2]).mkdir(parents=True)
            elif command[0] == "bash":
                side = "candidate" if cwd == root else "baseline"
                if fail_first and len([call for call in calls if call[0][0] == "bash"]) == 1:
                    raise subprocess.CalledProcessError(2, command)
                estimate = next(values[side])
                estimate_path = Path(env["BENCH_EXEC_DIR"]) / "target/criterion/group/benchmark/new/estimates.json"
                estimate_path.parent.mkdir(parents=True, exist_ok=True)
                estimate_path.write_text(json.dumps({"mean": {"estimate": estimate}}), encoding="utf-8")
                manifest = {
                    "profile": "bench",
                    "features": "pg18",
                    "cargo_lock_sha256": "c" * 64,
                    "criterion_version": "0.5.2" if mismatched_criterion and side == "candidate" else "0.5.1",
                    "binaries": {
                        "diff_operators": {"path": "target/bench", "size_bytes": 1, "sha256": "a" * 64}
                    },
                }
                if not missing_preload:
                    manifest["preload_library"] = {
                        "path": "target/libpg_stub.so",
                        "size_bytes": 1,
                        "sha256": "e" * 64 if mismatched_preload and side == "candidate" else "b" * 64,
                    }
                Path(env["BENCH_BINARY_MANIFEST"]).write_text(json.dumps(manifest), encoding="utf-8")
                if log_path:
                    log_path.write_text("synthetic run log\n", encoding="utf-8")

        environment = {
            "schema_version": 1,
            "runner": {"class": "ubuntu-24.04", "architecture": "X64"},
            "host": {
                "cpu_model": "test cpu",
                "topology": {
                    "logical_cpu_count": 2,
                    "available_cpu_ids": [2, 3],
                    "measurement_cpu_id": 2,
                },
            },
            "toolchain": {
                "python_version": "3.12.0",
                "criterion_version": "0.5.1",
                "rustc_target": "x86_64-unknown-linux-gnu",
            },
            "build": {"profile": "bench", "target": "x86_64-unknown-linux-gnu"},
            "workflow": {"run_id": "1", "run_attempt": "1"},
        }
        with (
            patch.object(criterion, "ROOT", root),
            patch.object(criterion, "run", side_effect=fake_run),
            patch.object(
                criterion,
                "git_commit",
                side_effect=lambda project, ref="HEAD": "b" * 40
                if ref == "baseline-ref" or (args is not None and "--baseline-ref" in args and project != root)
                else "a" * 40,
            ),
            patch.object(criterion, "collect_environment", return_value=environment),
            patch.object(criterion.subprocess, "run", return_value=None),
            patch.dict(
                os.environ,
                {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement), "GITHUB_RUN_ID": "1"},
            ),
        ):
            code = criterion.main(
                args or ["--same-source", "--shard-id", "test", "--bench", "diff_operators"]
            )
        return code, calls

    def test_seeded_pair_order_and_raw_provenance_are_archived(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, calls = self.invoke(root, measurement)
            self.assertEqual(code, 0)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(result["status"], "pass")
            self.assertEqual(result["baseline_version"], "same-source")
            self.assertEqual(result["provenance"]["environment"]["toolchain"]["python_version"], "3.12.0")
            order_seed = criterion.paired_order_seed("1", "test")
            self.assertEqual(result["execution_order_strategy"], criterion.PAIRED_ORDER_STRATEGY)
            self.assertEqual(result["execution_order_seed"], order_seed)
            self.assertEqual(result["execution_order"], list(criterion.paired_order_for_seed(order_seed)))
            self.assertEqual({sample["measurement_cpu_id"] for sample in result["samples"]}, {2})
            self.assertEqual(
                {env["BENCH_CPU_AFFINITY"] for command, _, env in calls if command[0] == "bash"},
                {"2"},
            )
            self.assertEqual(
                result["criterion_settings"]["execution_context"],
                "shared-per-shard-binary-working-directory-and-preload-path",
            )
            self.assertEqual(result["provenance"]["baseline"]["builds"]["binaries"]["diff_operators"]["sha256"], "a" * 64)
            self.assertEqual(result["provenance"]["baseline"]["builds"]["preload_library"]["sha256"], "b" * 64)
            benchmark_calls = [call for call, _, _ in calls if call[0] == "bash"]
            self.assertEqual(len(benchmark_calls), 6)
            execution_dirs = {call_env["BENCH_EXEC_DIR"] for call, _, call_env in calls if call[0] == "bash"}
            self.assertEqual(execution_dirs, {str(root / "results/criterion-raw-test/execution")})
            archive_path = root / result["raw_evidence_files"][0]
            with tarfile.open(archive_path) as archive:
                names = archive.getnames()
            self.assertIn(f"runs/01-{result['execution_order'][0]}/criterion/group/benchmark/new/estimates.json", names)
            self.assertIn(f"runs/06-{result['execution_order'][5]}/criterion/group/benchmark/new/estimates.json", names)
            self.assertEqual(result["raw_evidence"][0]["sha256"], criterion._sha256(archive_path))
            self.assertEqual(result["samples"][0]["estimates"], {"group/benchmark": 2_000.0})

    def test_v011_uses_published_v010_as_the_previous_release_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            contract = root / "tests/release/v0.111.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(
                json.dumps({"source_versions": ["0.110.0", "0.109.0", "0.108.3"]}),
                encoding="utf-8",
            )
            previous = criterion.QUALIFICATION, criterion.BASELINE_VERSION, criterion.BASELINE_TAG
            try:
                with patch.object(criterion, "ROOT", root):
                    criterion.configure_release("0.111.0")
                self.assertEqual(criterion.BASELINE_VERSION, "0.110.0")
                self.assertEqual(criterion.BASELINE_TAG, "v0.110.0")
            finally:
                criterion.QUALIFICATION, criterion.BASELINE_VERSION, criterion.BASELINE_TAG = previous

    def test_median_regression_blocks_and_isolated_pair_warning_passes(self) -> None:
        for values, expected_code, expected_status, expected_warnings in (
            ((2_301.0, 2_301.0, 2_301.0), 1, "regression", 0),
            ((2_301.0, 2_000.0, 2_000.0), 0, "pass", 1),
        ):
            with self.subTest(expected=expected_status), tempfile.TemporaryDirectory() as temp:
                root = Path(temp).resolve()
                self.setup_root(root)
                measurement = root / "results/criterion.json"
                measurement.parent.mkdir()
                code, _ = self.invoke(root, measurement, values)
                result = json.loads(measurement.read_text(encoding="utf-8"))
                self.assertEqual(code, expected_code)
                self.assertEqual(result["status"], expected_status)
                self.assertEqual(len(result["diagnostic_warnings"]), expected_warnings)

    def test_different_criterion_versions_are_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, _ = self.invoke(root, measurement, mismatched_criterion=True)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(result["status"], "invalid_measurement")
            self.assertIn("same Criterion version", result["errors"][0])

    def test_missing_preload_identity_is_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, _ = self.invoke(root, measurement, missing_preload=True)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(result["status"], "invalid_measurement")
            self.assertIn("missing or malformed preload library identity", result["errors"][0])

    def test_aa_requires_matching_preload_library_identity(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, _ = self.invoke(root, measurement, mismatched_preload=True)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(result["status"], "invalid_measurement")
            self.assertIn("preload library contents do not match", result["errors"][0])

    def test_ab_rejects_mismatched_preload_library_identity(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, _ = self.invoke(
                root,
                measurement,
                mismatched_preload=True,
                args=["--baseline-ref", "baseline-ref", "--shard-id", "test", "--bench", "diff_operators"],
            )
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(result["status"], "invalid_measurement")
            self.assertIn("preload library contents do not match", result["errors"][0])

    def test_explicit_baseline_ref_uses_published_release_policy_and_fixed_pairs(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, _ = self.invoke(
                root,
                measurement,
                args=["--baseline-ref", "baseline-ref", "--shard-id", "test", "--bench", "diff_operators"],
            )
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(code, 0)
            self.assertEqual(result["status"], "pass")
            self.assertEqual(result["baseline_version"], "explicit-ref")
            self.assertEqual(result["provenance"]["baseline"]["ref"], "baseline-ref")
            self.assertEqual(result["provenance"]["baseline"]["commit"], "b" * 40)
            self.assertEqual(len(result["samples"]), 6)

    def test_scheduled_ci_benchmark_gate_uses_fixed_paired_runner_without_retry(self) -> None:
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        start = workflow.index("  bench-regression:")
        end = workflow.index("  # ── Benchmarks", start)
        job = workflow[start:end]
        self.assertIn("scripts/run_release_criterion.py", job)
        self.assertIn("--baseline-ref", job)
        self.assertIn("- refresh_bench", job)
        self.assertIn("- diff_operators", job)
        self.assertNotIn("criterion_regression_check.py", job)
        self.assertNotIn("re-run", job)

    def test_failed_run_retains_partial_artifact_and_is_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            code, _ = self.invoke(root, measurement, fail_first=True)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(result["status"], "invalid_measurement")
            self.assertTrue((root / result["raw_evidence_files"][0]).is_file())
            self.assertIn("non-zero exit status 2", result["errors"][0])

    def test_existing_result_is_never_overwritten(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            measurement.write_text("original\n", encoding="utf-8")
            with (
                patch.object(criterion, "ROOT", root),
                patch.object(criterion, "run") as run,
                patch.object(criterion, "git_commit", return_value="a" * 40),
                patch.object(
                    criterion,
                    "collect_environment",
                    return_value={"host": {"topology": {"available_cpu_ids": [0], "measurement_cpu_id": 0}}},
                ),
                patch.object(criterion.subprocess, "run", return_value=None),
                patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}),
            ):
                self.assertEqual(criterion.main(["--same-source"]), 1)
            run.assert_not_called()
            self.assertEqual(measurement.read_text(encoding="utf-8"), "original\n")

    def test_concurrent_shard_cannot_enter_same_runner_checkout(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            self.setup_root(root)
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            entered = threading.Event()
            release = threading.Event()

            def hold(command, *, cwd, env=None, log_path=None):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("test did not release first runner")
                raise OSError("stop first runner")

            first_result = []
            with (
                patch.object(criterion, "ROOT", root),
                patch.object(criterion, "run", side_effect=hold),
                patch.object(criterion, "git_commit", return_value="a" * 40),
                patch.object(
                    criterion,
                    "collect_environment",
                    return_value={"host": {"topology": {"available_cpu_ids": [0], "measurement_cpu_id": 0}}},
                ),
                patch.object(criterion.subprocess, "run", return_value=None),
                patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}),
            ):
                first = threading.Thread(target=lambda: first_result.append(criterion.main(["--same-source"])))
                first.start()
                try:
                    self.assertTrue(entered.wait(10))
                    self.assertEqual(criterion.main(["--same-source"]), 1)
                    self.assertFalse(measurement.exists())
                finally:
                    release.set()
                    first.join(10)
                self.assertFalse(first.is_alive())
            self.assertEqual(first_result, [1])
            self.assertFalse((root / "target/.criterion-release.lock").exists())


if __name__ == "__main__":
    unittest.main()
