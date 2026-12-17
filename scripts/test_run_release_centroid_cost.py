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
        sampler = SimpleNamespace(samples=1, start=lambda: None, stop=lambda: None, raise_if_failed=lambda: None)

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
                ), patch.object(runner, "DockerStatsSampler", return_value=sampler) as sampler_type, patch.object(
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
                self.assertEqual(environment["PGT_E2E_RUN_ID"], sampler_type.call_args.kwargs["run_id"])
                self.assertTrue(environment["PGT_E2E_RUN_ID"].startswith("centroid-cost-"))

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
        sampler = SimpleNamespace(samples=1, start=lambda: None, stop=lambda: None, raise_if_failed=lambda: None)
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


class DockerStatsSamplerTests(unittest.TestCase):
    container_id = "a" * 64
    workload_id = "subscription-scale-384-1000-0-unanalyzed-explicit-single_update"
    stats = json.dumps({"Container": "candidate", "CPUPerc": "6.67%", "MemUsage": "55.46MiB / 7.748GiB"})

    def wait_for(self, predicate, message):
        deadline = runner.time.monotonic() + 3
        while runner.time.monotonic() < deadline:
            if predicate():
                return
            runner.time.sleep(0.01)
        self.fail(message)

    def new_sampler(self, directory):
        root = Path(directory)
        stats_path = root / "stats.jsonl"
        paths = {name: root / f"{name}.json" for name in ("target", "ready", "finish", "complete")}
        sampler = runner.DockerStatsSampler(
            stats_path,
            target_path=paths["target"],
            ready_path=paths["ready"],
            finish_path=paths["finish"],
            complete_path=paths["complete"],
            workload_id=self.workload_id,
        )
        return sampler, stats_path, paths

    def write_request(self, path):
        temporary = path.with_suffix(".tmp")
        temporary.write_text(
            json.dumps({"container_id": self.container_id, "workload_id": self.workload_id}),
            encoding="utf-8",
        )
        temporary.replace(path)

    @classmethod
    def docker_result(cls, returncode=0, stdout=None, stderr=""):
        return runner.subprocess.CompletedProcess(
            ["docker", "stats"], returncode, cls.stats if stdout is None else stdout, stderr
        )

    @staticmethod
    def records(path):
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def test_docker_output_requires_finite_cpu_and_memory(self):
        self.assertEqual(
            runner.parse_docker_stats(self.stats),
            (6.67, int(55.46 * 1_048_576)),
        )
        self.assertEqual(
            runner.parse_docker_stats(json.dumps({"CPUPerc": "0.5%", "MemUsage": "2.5MB / 8GB"})),
            (0.5, 2_500_000),
        )
        for invalid in ("", "not json", "{}", json.dumps({"CPUPerc": "nan%", "MemUsage": "1MiB / 2GiB"})):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                runner.parse_docker_stats(invalid)

    def test_labelled_sampler_still_collects_centroid_container_stats(self):
        run_id = "centroid-cost-test-run"
        commands = []

        def run(command, **kwargs):
            if command[1] == "ps":
                commands.append(command)
                return runner.subprocess.CompletedProcess(command, 0, f"{self.container_id}\n", "")
            return self.docker_result()

        with tempfile.TemporaryDirectory() as directory, patch.object(
            runner.subprocess, "run", side_effect=run
        ), patch.object(runner, "RESOURCE_SAMPLE_INTERVAL_SECONDS", 0.01):
            path = Path(directory) / "stats.jsonl"
            sampler = runner.DockerStatsSampler(path, run_id=run_id)
            sampler.start()
            self.wait_for(lambda: sampler.samples > 0, "labelled sampler did not collect a valid sample")
            sampler.stop()
            sampler.raise_if_failed()
            observations = [{"server": {"container_id": self.container_id}}]
            parsed = runner.validate_resource_samples(path, observations)
            self.assertEqual(len(parsed), sampler.samples)
            self.assertEqual(parsed[0]["container_id"], self.container_id)
            self.assertIn(f"label=com.pgtrickle.run-id={run_id}", commands[0])

    def test_eof_before_first_sample_recovers_and_stops_after_final_sample(self):
        responses = [self.docker_result(1, "", "EOF"), self.docker_result()]

        def run(*args, **kwargs):
            return responses.pop(0) if responses else self.docker_result()

        with tempfile.TemporaryDirectory() as directory, patch.object(
            runner.subprocess, "run", side_effect=run
        ), patch.object(runner, "RESOURCE_SAMPLE_INTERVAL_SECONDS", 0.01):
            sampler, stats_path, paths = self.new_sampler(directory)
            sampler.start()
            self.write_request(paths["target"])
            self.wait_for(paths["ready"].exists, "sampler did not recover and acknowledge readiness")
            self.wait_for(
                lambda: any(
                    item.get("phase") == "sample" and item.get("status") == "sample"
                    for item in self.records(stats_path)
                ),
                "sampler did not collect during the workload window",
            )
            self.write_request(paths["finish"])
            self.wait_for(paths["complete"].exists, "sampler did not collect its final observation")
            sampler.stop()
            sampler.raise_if_failed()
            records = self.records(stats_path)
            self.assertEqual(records[0]["error"], "EOF")
            self.assertEqual(records[0]["phase"], "startup")
            self.assertEqual(sampler.samples, sum(item.get("status") == "sample" for item in records))
            self.assertFalse(sampler.thread.is_alive())
            parsed = runner.validate_resource_samples(
                stats_path,
                [{"server": {"container_id": self.container_id}}],
                expected_container_id=self.container_id,
                expected_workload_id=self.workload_id,
                target_path=paths["target"],
                ready_path=paths["ready"],
                finish_path=paths["finish"],
                complete_path=paths["complete"],
                sampler_started_at_utc=sampler.started_at_utc,
                sampler_stopped_at_utc=sampler.stopped_at_utc,
            )
            self.assertGreaterEqual(len(parsed), 3)

    def test_in_window_eof_is_recorded_and_recovers(self):
        responses = [self.docker_result(), self.docker_result(1, "", "EOF"), self.docker_result()]

        def run(*args, **kwargs):
            return responses.pop(0) if responses else self.docker_result()

        with tempfile.TemporaryDirectory() as directory, patch.object(
            runner.subprocess, "run", side_effect=run
        ), patch.object(runner, "RESOURCE_SAMPLE_INTERVAL_SECONDS", 0.01):
            sampler, stats_path, paths = self.new_sampler(directory)
            sampler.start()
            self.write_request(paths["target"])
            self.wait_for(paths["ready"].exists, "sampler did not become ready")
            self.wait_for(
                lambda: any(item.get("error") == "EOF" for item in self.records(stats_path)),
                "transient in-window EOF was not recorded",
            )
            self.wait_for(
                lambda: sum(item.get("status") == "sample" for item in self.records(stats_path)) >= 2,
                "sampler did not recover from in-window EOF",
            )
            self.write_request(paths["finish"])
            self.wait_for(paths["complete"].exists, "sampler did not complete after recovery")
            sampler.stop()
            sampler.raise_if_failed()
            self.assertEqual(sum(item.get("error") == "EOF" for item in self.records(stats_path)), 1)

    def test_repeated_in_window_eof_fails_closed_after_bounded_recovery(self):
        responses = [self.docker_result(), *[self.docker_result(1, "", "EOF") for _ in range(3)]]

        def run(*args, **kwargs):
            return responses.pop(0)

        with tempfile.TemporaryDirectory() as directory, patch.object(
            runner.subprocess, "run", side_effect=run
        ), patch.object(runner, "RESOURCE_SAMPLE_INTERVAL_SECONDS", 0.01):
            sampler, stats_path, paths = self.new_sampler(directory)
            sampler.start()
            self.write_request(paths["target"])
            self.wait_for(paths["ready"].exists, "sampler did not become ready")
            self.wait_for(paths["complete"].exists, "sampler did not fail closed after repeated EOF")
            sampler.stop()
            records = self.records(stats_path)
            self.assertEqual(sum(item.get("error") == "EOF" for item in records), 3)
            self.assertIn("3 consecutive times", sampler.failure)
            self.assertEqual(json.loads(paths["complete"].read_text(encoding="utf-8"))["status"], "failed")

    def test_malformed_empty_timeout_and_exited_target_fail_closed(self):
        cases = (
            ([self.docker_result(stdout=""), self.docker_result(stdout="{}"), self.docker_result(1, "", "No such container")], "missing a valid"),
            ([FileNotFoundError("docker unavailable") for _ in range(3)], "could not run docker stats"),
            ([self.docker_result(1, "", "EOF")] * 3, "EOF"),
            ([runner.subprocess.TimeoutExpired("docker stats", 2, stderr=b"EOF")] * 3, "timed out after 2s"),
        )
        for responses, expected_error in cases:
            with self.subTest(expected_error=expected_error), tempfile.TemporaryDirectory() as directory, patch.object(
                runner.subprocess, "run", side_effect=responses
            ) as docker, patch.object(runner, "RESOURCE_SAMPLE_INTERVAL_SECONDS", 0.01):
                sampler, stats_path, paths = self.new_sampler(directory)
                sampler.start()
                self.write_request(paths["target"])
                self.wait_for(paths["ready"].exists, "sampler did not acknowledge startup failure")
                sampler.stop()
                self.assertIn("3 consecutive", sampler.failure)
                self.assertIn(expected_error, " ".join(item.get("error", "") for item in self.records(stats_path)))
                self.assertTrue(all(call.args[0][-1] == self.container_id for call in docker.call_args_list))
                self.assertFalse(any(item.get("status") == "sample" for item in self.records(stats_path)))
                self.assertEqual(json.loads(paths["ready"].read_text(encoding="utf-8"))["status"], "failed")

    def test_resource_validation_rejects_missing_incomplete_stale_and_unrelated_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw = json.dumps({"Container": "candidate", "CPUPerc": "1.0%", "MemUsage": "1MiB / 2GiB"})
            ready_at = "2026-12-17T18:00:00+00:00"
            complete_at = "2026-12-17T18:00:02+00:00"
            controls = {name: root / f"{name}.json" for name in ("target", "ready", "finish", "complete")}
            identity = {"container_id": self.container_id, "workload_id": self.workload_id}
            controls["target"].write_text(json.dumps(identity), encoding="utf-8")
            controls["finish"].write_text(json.dumps(identity), encoding="utf-8")
            controls["ready"].write_text(json.dumps({**identity, "status": "ready", "sampled_at_utc": ready_at}), encoding="utf-8")
            controls["complete"].write_text(json.dumps({**identity, "status": "complete", "sampled_at_utc": complete_at}), encoding="utf-8")
            path = root / "stats.jsonl"
            records = [
                {**identity, "attempt": 1, "phase": "ready", "status": "sample", "sampled_at_utc": ready_at, "stats": raw},
                {**identity, "attempt": 2, "phase": "complete", "status": "sample", "sampled_at_utc": complete_at, "stats": raw},
            ]
            observations = [{"server": {"container_id": self.container_id}}]
            args = dict(
                expected_container_id=self.container_id,
                expected_workload_id=self.workload_id,
                target_path=controls["target"],
                ready_path=controls["ready"],
                finish_path=controls["finish"],
                complete_path=controls["complete"],
                sampler_started_at_utc="2026-12-17T17:59:59+00:00",
                sampler_stopped_at_utc="2026-12-17T18:00:03+00:00",
            )
            path.write_text("\n".join(json.dumps(item) for item in records) + "\n", encoding="utf-8")
            self.assertEqual(len(runner.validate_resource_samples(path, observations, **args)), 2)
            with self.assertRaises(FileNotFoundError):
                runner.validate_resource_samples(root / "missing.jsonl", observations, **args)
            for mutation in ("incomplete", "missing-attempt", "missing-status", "stale", "unrelated", "malformed"):
                changed = json.loads(json.dumps(records))
                if mutation == "incomplete":
                    changed.pop()
                elif mutation == "missing-attempt":
                    changed[1]["attempt"] = 3
                elif mutation == "missing-status":
                    changed[1].pop("status")
                elif mutation == "stale":
                    changed[0]["sampled_at_utc"] = "2000-01-01T00:00:00+00:00"
                elif mutation == "unrelated":
                    changed[1]["container_id"] = "b" * 64
                else:
                    changed[1]["stats"] = "{}"
                path.write_text("\n".join(json.dumps(item) for item in changed) + "\n", encoding="utf-8")
                with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                    runner.validate_resource_samples(path, observations, **args)


if __name__ == "__main__":
    unittest.main()
