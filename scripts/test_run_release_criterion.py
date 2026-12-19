import json
import os
import subprocess
import tarfile
import threading
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import run_release_criterion as criterion


class ReleaseCriterionTests(unittest.TestCase):
    def setUp(self) -> None:
        version = patch.object(criterion, "PACKAGE_VERSION", "0.109.0")
        version.start()
        self.addCleanup(version.stop)

    def test_concurrent_shard_cannot_enter_until_first_runner_exits(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            entered = threading.Event()
            release = threading.Event()
            first_result = []

            def hold(command, *, cwd, env=None):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("test did not release first runner")
                raise OSError("stop first runner")

            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=hold), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                first = threading.Thread(target=lambda: first_result.append(criterion.main(["--shard-id", "first"])))
                first.start()
                try:
                    self.assertTrue(entered.wait(10))
                    self.assertEqual(criterion.main(["--shard-id", "second"]), 1)
                    self.assertFalse((measurement.parent / "criterion-raw-second").exists())
                finally:
                    release.set()
                    first.join(10)
                self.assertFalse(first.is_alive())
            self.assertEqual(first_result, [1])
            self.assertFalse((root / "target/.criterion-release.lock").exists())

    def test_copy_error_during_interruption_does_not_release_lock(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()

            def interrupt(command, *, cwd, env=None):
                (root / "target/criterion").mkdir(parents=True)
                raise KeyboardInterrupt

            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=interrupt), patch.object(criterion.shutil, "copytree", side_effect=OSError("copy failed")), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 1)
            self.assertTrue((root / "target/.criterion-release.lock").is_dir())

    def test_interrupted_benchmark_leaves_lock_for_manual_inspection(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=KeyboardInterrupt), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                with self.assertRaises(KeyboardInterrupt):
                    criterion.main()
            self.assertTrue((root / "target/.criterion-release.lock").is_dir())

    def test_result_created_during_lock_acquisition_is_not_overwritten(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            lock = root / "target/.criterion-release.lock"
            original_mkdir = Path.mkdir

            def mkdir(path, *args, **kwargs):
                result = original_mkdir(path, *args, **kwargs)
                if path == lock:
                    measurement.write_text("existing result")
                return result

            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run") as run, patch.object(Path, "mkdir", mkdir), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 1)
            run.assert_not_called()
            self.assertEqual(measurement.read_text(), "existing result")
            self.assertFalse(lock.exists())

    def test_shared_checkout_rejects_overlapping_shards(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            lock = root / "target/.criterion-release.lock"
            lock.mkdir(parents=True)
            marker = lock / "existing"
            marker.write_text("original")
            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run") as run, patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(["--shard-id", "other"]), 1)
            run.assert_not_called()
            self.assertEqual(marker.read_text(), "original")
            self.assertFalse((measurement.parent / "criterion-raw-other").exists())

    def test_invalid_comparison_result_is_preserved_and_fails(self) -> None:
        for invalid in (b"{", b"[]", b"\xff"):
            with self.subTest(invalid=invalid), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                contract = root / "tests/release/v0.109.0-qualification.json"
                contract.parent.mkdir(parents=True)
                contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
                measurement = root / "results/criterion.json"
                measurement.parent.mkdir()

                def run(command, *, cwd, env=None):
                    if command[:2] == ["git", "worktree"]:
                        Path(command[-2]).mkdir()
                    elif command[0] == "bash":
                        name = "0.108.3" if "--save-baseline" in command else "new"
                        (cwd / "target/criterion/example" / name).mkdir(parents=True)
                    else:
                        measurement.write_bytes(invalid)

                with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                    self.assertEqual(criterion.main(), 1)
                result = json.loads(measurement.read_text())
                self.assertIn("error", result)
                self.assertEqual(len(result["raw_evidence_files"]), 2)
                self.assertTrue((root / result["raw_evidence_files"][0]).is_file())
                self.assertEqual((root / result["raw_evidence_files"][1]).read_bytes(), invalid)

    def test_missing_comparison_result_still_references_raw_archive(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()

            def run(command, *, cwd, env=None):
                if command[:2] == ["git", "worktree"]:
                    Path(command[-2]).mkdir()
                elif command[0] == "bash":
                    name = "0.108.3" if "--save-baseline" in command else "new"
                    (cwd / "target/criterion/example" / name).mkdir(parents=True)
                else:
                    raise subprocess.CalledProcessError(1, command)

            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 1)
            result = json.loads(measurement.read_text())
            self.assertIn("error", result)
            self.assertTrue((root / result["raw_evidence_files"][0]).is_file())

    def test_partial_candidate_and_baseline_outputs_survive_failure(self) -> None:
        for failed_phase in ("candidate", "baseline"):
            with self.subTest(failed_phase=failed_phase), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                contract = root / "tests/release/v0.109.0-qualification.json"
                contract.parent.mkdir(parents=True)
                contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
                measurement = root / "results/criterion.json"
                measurement.parent.mkdir()

                def run(command, *, cwd, env=None):
                    if command[:2] == ["git", "worktree"]:
                        Path(command[-2]).mkdir()
                    elif command[0] == "bash":
                        phase = "baseline" if "--save-baseline" in command else "candidate"
                        name = "0.108.3" if phase == "baseline" else "new"
                        (cwd / "target/criterion/example" / name).mkdir(parents=True)
                        if phase == failed_phase:
                            raise subprocess.CalledProcessError(1, command)

                with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                    self.assertEqual(criterion.main(), 1)
                name = "0.108.3" if failed_phase == "baseline" else "new"
                self.assertTrue((measurement.parent / "criterion-raw" / failed_phase / "example" / name).is_dir())

    def test_failed_comparison_is_not_retried_and_keeps_raw_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            calls = []

            def run(command, *, cwd, env=None):
                calls.append(command)
                if command[:2] == ["git", "worktree"]:
                    Path(command[-2]).mkdir()
                elif command[0] == "bash":
                    name = "0.108.3" if "--save-baseline" in command else "new"
                    (cwd / "target/criterion/example" / name).mkdir(parents=True)
                else:
                    measurement.write_text('{"regressions": 7}')
                    raise subprocess.CalledProcessError(1, command)

            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 1)
            self.assertEqual(sum("scripts/criterion_regression_check.py" in call for call in calls), 1)
            self.assertEqual(sum(call[0] == "bash" for call in calls), 2)
            result = json.loads(measurement.read_text())
            self.assertEqual(result["regressions"], 7)
            with tarfile.open(root / result["raw_evidence_files"][0]) as archive:
                self.assertIn("candidate/example/new", archive.getnames())
                self.assertIn("baseline/example/0.108.3", archive.getnames())
            calls.clear()
            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 1)
            self.assertFalse(calls)
            measurement.unlink()
            measurement.symlink_to(root / "missing-result.json")
            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 1)
            self.assertFalse(calls)
            self.assertFalse((root / "missing-result.json").exists())

    def test_baseline_matches_previous_release_in_current_contract(self) -> None:
        criterion.configure_release("0.109.0")
        self.assertEqual(criterion.BASELINE_TAG, "v0.108.3")
        self.assertEqual(criterion.BASELINE_VERSION, "0.108.3")
        self.assertEqual(criterion.QUALIFICATION.name, "v0.109.0-qualification.json")
        contract = json.loads(criterion.QUALIFICATION.read_text(encoding="utf-8"))
        suite = next(s for s in contract["required_suites"] if s["id"] == "criterion-regression")
        self.assertIn(f"v{criterion.BASELINE_VERSION}", suite["workload"])

    def test_missing_contract_does_not_fall_back_to_an_older_release(self) -> None:
        with self.assertRaises(FileNotFoundError):
            criterion.configure_release("999.0.0")

    def test_baseline_uses_current_runner_with_baseline_project(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(json.dumps({"source_versions": ["0.108.3"], "performance_budgets": [{"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}]}))
            measurement = root / "results/criterion.json"
            measurement.parent.mkdir()
            calls = []

            def run(command, *, cwd, env=None):
                calls.append((command, cwd, env))
                if command[:2] == ["git", "worktree"]:
                    Path(command[-2]).mkdir()
                elif command[0] == "bash":
                    name = "0.108.3" if "--save-baseline" in command else "new"
                    (cwd / "target/criterion/example" / name).mkdir(parents=True)
                else:
                    measurement.write_text("{}")

            with patch.object(criterion, "ROOT", root), patch.object(criterion, "run", side_effect=run), patch.object(criterion.subprocess, "run"), patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                self.assertEqual(criterion.main(), 0)
            baseline = next(call for call in calls if "--save-baseline" in call[0])
            self.assertEqual(baseline[0][1], str(root / "scripts/run_benchmarks.sh"))
            self.assertEqual(baseline[2]["BENCH_PROJECT_DIR"], str(baseline[1]))


if __name__ == "__main__":
    unittest.main()
