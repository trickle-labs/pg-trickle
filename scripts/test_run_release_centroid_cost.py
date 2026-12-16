import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import run_release_centroid_cost as runner


class CentroidCostMeasurementTests(unittest.TestCase):
    def measurement(self, dimensions=384, changed_rows=1, observations=None, cache_mode="warm", concurrent_writer=False):
        report = {
            "dimensions": dimensions,
            "rows": runner.ROWS,
            "centroid_repeated": {
                "measured_rounds": runner.SAMPLES,
                "warmup_rounds": runner.WARMUP,
                "changed_rows_per_round": changed_rows,
                "cache_mode": cache_mode,
                "concurrent_writer": concurrent_writer,
                "lock_wait_ms": {"p50": 12.0} if concurrent_writer else None,
                "cache_reset_ms": {"p50": 1.0} if cache_mode == "cold" else None,
                "observations": (
                    [
                        {
                            "group_shape": group,
                            "strategy": strategy,
                            "sample": sample,
                            "changed_rows": changed_rows,
                            "cache_mode": cache_mode,
                            "concurrent_writer": concurrent_writer,
                            "writer_lock_wait_ms": 0.0 if concurrent_writer else None,
                            "writer_transaction_ms": 12.0 if concurrent_writer else None,
                            "cache_reset_ms": 1.0 if cache_mode == "cold" else None,
                            "actual_strategy": "merge",
                            "buffer_usage": {field: 0 for field in runner.BUFFER_METRICS},
                            "fallback_reason": None,
                            "rebase": None,
                            "centroid_decision_timings_ms": None,
                            **{field: 0 for field in runner.OBSERVATION_METRICS},
                        }
                        for group in runner.GROUP_SHAPES
                        for strategy in runner.STRATEGIES
                        for sample in range(runner.SAMPLES)
                    ]
                    if observations is None
                    else observations
                ),
            },
        }
        return runner.MARKER + json.dumps(report)

    def test_accepts_complete_release_matrix_case(self):
        report = runner.parse_measurement(self.measurement(), 384, 1)
        self.assertEqual(report["centroid_repeated"]["measured_rounds"], runner.SAMPLES)
        concurrent = self.measurement(
            cache_mode="warm",
            concurrent_writer=True,
        )
        runner.parse_measurement(concurrent, 384, 1, "warm", True)

    def test_release_matrix_covers_cache_and_writer_modes(self):
        self.assertEqual(
            runner.MODES,
            (("warm", False), ("cold", False), ("warm", True)),
        )
        contract = json.loads(
            (runner.ROOT / "tests/release/v0.109.0-qualification.json").read_text(encoding="utf-8")
        )
        suite = next(item for item in contract["required_suites"] if item["id"] == "centroid-cost-matrix")
        self.assertEqual(
            suite["required_modes"],
            [{"cache_mode": mode, "concurrent_writer": writer} for mode, writer in runner.MODES],
        )

    def test_run_case_disables_retries_in_both_output_modes(self):
        report = json.loads(self.measurement().partition(runner.MARKER)[2])
        report.update({"pgvector": "1.0.0", "postgres": "PostgreSQL 18.0"})
        output = runner.MARKER + json.dumps(report)
        sampler = SimpleNamespace(samples=1, start=lambda: None, stop=lambda: None)

        for machine_format in ("0", "1"):
            with self.subTest(machine_format=machine_format), tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
                measurement = Path(directory) / "measurement.json"
                with patch.dict(
                    os.environ,
                    {
                        "GITHUB_ACTIONS": "true",
                        "PGT_EXTENSION_DIR": "/tmp/package",
                        "PGT_RELEASE_MACHINE_FORMAT": machine_format,
                    },
                ), patch.object(runner, "DockerStatsSampler", return_value=sampler), patch.object(
                    runner.subprocess,
                    "run",
                    side_effect=lambda *args, **kwargs: (kwargs["stdout"].write(output), SimpleNamespace(returncode=0))[1],
                ) as run:
                    runner.run_case(384, 1, "warm", False, measurement)

                command = run.call_args.args[0]
                environment = run.call_args.kwargs["env"]
                if machine_format == "1":
                    self.assertNotIn("--retries", command)
                else:
                    self.assertEqual(command[command.index("--retries") + 1], "0")
                self.assertEqual(environment["PGT_RELEASE_NEXTEST_RETRIES"], "0")
                self.assertEqual(environment["PGVECTOR_EXPECTED_VERSION"], "1.0.0")

    def test_expected_pgvector_version_allowlist(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PGVECTOR_EXPECTED_VERSION", None)
            self.assertEqual(runner.expected_pgvector_version(), "1.0.0")
        for version in ("0.8.7", "1.0.0"):
            with patch.dict(os.environ, {"PGVECTOR_EXPECTED_VERSION": version}):
                self.assertEqual(runner.expected_pgvector_version(), version)
        for retired in ("0.8.1", "0.8.6", "2.0.0"):
            with patch.dict(os.environ, {"PGVECTOR_EXPECTED_VERSION": retired}):
                with self.assertRaises(ValueError):
                    runner.expected_pgvector_version()

    def test_rejects_missing_cache_or_lock_wait_evidence(self):
        with self.assertRaises(ValueError):
            runner.parse_measurement(self.measurement(cache_mode="warm"), 384, 1, "cold", False)
        with self.assertRaises(ValueError):
            runner.parse_measurement(
                self.measurement(
                    cache_mode="warm",
                    concurrent_writer=True,
                    observations=[{"writer_lock_wait_ms": 12.0}] * (4 * 3 * runner.SAMPLES),
                ),
                384,
                1,
                "warm",
                True,
            )

    def test_rejects_missing_or_duplicate_result_markers(self):
        with self.assertRaises(ValueError):
            runner.parse_measurement("", 384, 1)
        record = self.measurement()
        with self.assertRaises(ValueError):
            runner.parse_measurement(record + "\n" + record, 384, 1)

    def test_rejects_wrong_shape_or_incomplete_observations(self):
        with self.assertRaises(ValueError):
            runner.parse_measurement(self.measurement(dimensions=1536), 384, 1)
        with self.assertRaises(ValueError):
            runner.parse_measurement(self.measurement(observations=[]), 384, 1)
        with self.assertRaises(ValueError):
            runner.parse_measurement(self.measurement(changed_rows=2), 384, 1)

    def test_rejects_wrong_rewrite_and_duplicate_or_mislabeled_samples(self):
        report = json.loads(self.measurement().partition(runner.MARKER)[2])
        with self.assertRaises(ValueError):
            runner.validate_measurement(report, 384, 2500, "warm", False)
        for mutation in ("duplicate", "rewrite", "sample", "missing_metric", "nonfinite_metric", "missing_decision", "invalid_decision"):
            changed = json.loads(json.dumps(report))
            items = changed["centroid_repeated"]["observations"]
            if mutation == "duplicate":
                items[-1] = items[0].copy()
            elif mutation == "rewrite":
                items[-1]["changed_rows"] = 2500
            elif mutation == "sample":
                items[-1]["sample"] = True
            elif mutation == "missing_metric":
                del items[-1]["refresh_ms"]
            elif mutation == "nonfinite_metric":
                items[-1]["max_absolute_component_error"] = float("nan")
            elif mutation == "missing_decision":
                del items[-1]["rebase"]
            else:
                items[-1]["rebase"] = "invalid"
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                runner.validate_measurement(changed, 384, 1, "warm", False)

    def test_rejects_nonfinite_mode_timings(self):
        for mode, writer, field in [("warm", True, "writer_lock_wait_ms"), ("cold", False, "cache_reset_ms")]:
            report = json.loads(self.measurement(cache_mode=mode, concurrent_writer=writer).partition(runner.MARKER)[2])
            report["centroid_repeated"]["observations"][0][field] = float("nan")
            with self.subTest(field=field), self.assertRaises(ValueError):
                runner.validate_measurement(report, 384, 1, mode, writer)

    def test_run_case_preserves_existing_and_partial_logs(self):
        sampler = SimpleNamespace(samples=1, start=lambda: None, stop=lambda: None)
        with tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
            measurement = Path(directory) / "measurement.json"
            log = measurement.with_name("centroid-cost-warm-serial-384-batch-1.log")
            log.write_text("earlier attempt\n", encoding="utf-8")
            with patch.dict(os.environ, {"PGT_EXTENSION_DIR": "/tmp/package"}), patch.object(
                runner, "DockerStatsSampler", return_value=sampler
            ):
                with self.assertRaises(FileExistsError):
                    runner.run_case(384, 1, "warm", False, measurement)
                self.assertEqual(log.read_text(encoding="utf-8"), "earlier attempt\n")
                log.unlink()

                def interrupted(*args, **kwargs):
                    kwargs["stdout"].write("partial output\n")
                    raise RuntimeError("interrupted")

                with patch.object(runner.subprocess, "run", side_effect=interrupted):
                    with self.assertRaisesRegex(RuntimeError, "interrupted"):
                        runner.run_case(384, 1, "warm", False, measurement)
                self.assertEqual(log.read_text(encoding="utf-8"), "partial output\n")

    def test_existing_measurement_is_not_overwritten(self):
        with tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
            measurement = Path(directory) / "measurement.json"
            measurement.write_text("earlier attempt\n", encoding="utf-8")
            with patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}):
                with self.assertRaises(FileExistsError):
                    runner.main()
            self.assertEqual(measurement.read_text(encoding="utf-8"), "earlier attempt\n")

    def test_failed_case_retains_partial_raw_evidence(self):
        def fail_case(dimensions, changed_rows, cache_mode, concurrent_writer, measurement_path):
            writer_mode = "concurrent" if concurrent_writer else "serial"
            stem = f"centroid-cost-{cache_mode}-{writer_mode}-{dimensions}-batch-{changed_rows}"
            measurement_path.with_name(f"{stem}.log").write_text("failed run", encoding="utf-8")
            measurement_path.with_name(f"{stem}-docker-stats.jsonl").write_text("{}\n", encoding="utf-8")
            raise RuntimeError("benchmark failed")

        with tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
            measurement = Path(directory) / "centroid-cost-matrix.json"
            with patch.dict(
                os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}
            ), patch.object(
                runner, "DIMENSIONS", (384,)
            ), patch.object(
                runner, "REWRITES", (1,)
            ), patch.object(
                runner, "run_case", side_effect=fail_case
            ):
                with self.assertRaises(RuntimeError):
                    runner.main()

            report = json.loads(measurement.read_text(encoding="utf-8"))
            expected = sorted(
                path.relative_to(runner.ROOT).as_posix()
                for path in (
                    measurement.with_name("centroid-cost-warm-serial-384-batch-1.log"),
                    measurement.with_name("centroid-cost-warm-serial-384-batch-1-docker-stats.jsonl"),
                )
            )
            self.assertEqual(report["raw_evidence_files"], expected)

    def test_keyboard_interrupt_records_partial_raw_evidence(self):
        def interrupt_case(dimensions, changed_rows, cache_mode, concurrent_writer, measurement_path):
            log = measurement_path.with_name("centroid-cost-warm-serial-384-batch-1.log")
            log.write_text("partial output\n", encoding="utf-8")
            raise KeyboardInterrupt()

        with tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
            measurement = Path(directory) / "measurement.json"
            with patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}), patch.object(
                runner, "DIMENSIONS", (384,)
            ), patch.object(runner, "REWRITES", (1,)), patch.object(runner, "run_case", side_effect=interrupt_case):
                with self.assertRaises(KeyboardInterrupt):
                    runner.main()
            report = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(report["status"], "failed")
            self.assertIn("KeyboardInterrupt", report["error"])
            self.assertEqual(len(report["raw_evidence_files"]), 1)


if __name__ == "__main__":
    unittest.main()
