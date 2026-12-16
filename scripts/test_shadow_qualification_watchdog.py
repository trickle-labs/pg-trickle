import datetime as dt
import gzip
import hashlib
import importlib.util
import json
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def load_script(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


coordinator = load_script(
    "shadow_qualification_coordinator",
    ROOT / "benchmarks/full-refresh-availability/qualify-25m-1612.py",
)
runner = load_script(
    "shadow_qualification_runner",
    ROOT / "benchmarks/full-refresh-availability/run.py",
)


class ShadowQualificationWatchdogTests(unittest.TestCase):
    def test_soft_stop_and_unreliable_disk_samples_fail_closed(self):
        now = dt.datetime.now(dt.timezone.utc)
        sample = {"sampled_at": now.isoformat(), "free_bytes": 132_000_000_000,
                  "total_bytes": 1_000_000_000_000}
        self.assertIsNone(coordinator.disk_watchdog_error(sample, now=now))
        sample["free_bytes"] -= 1_000_000_001
        self.assertIn("soft-stop", coordinator.disk_watchdog_error(sample, now=now) or "")
        sample["free_bytes"] = coordinator.EARLY_DISK_RESERVE_BYTES - 1
        self.assertIn("protected disk reserve", coordinator.disk_watchdog_error(sample, now=now) or "")
        self.assertIn("missing or unreliable", coordinator.disk_watchdog_error(None) or "")
        sample["free_bytes"] = 132_000_000_000
        sample["sampled_at"] = (now - dt.timedelta(seconds=11)).isoformat()
        self.assertIn("stale", coordinator.disk_watchdog_error(sample, now=now) or "")
        sample["sampled_at"] = now.isoformat()
        sample["free_bytes"] = sample["total_bytes"] + 1
        self.assertIn("outside", coordinator.disk_watchdog_error(sample, now=now) or "")

    def test_interrupted_compression_keeps_raw_then_atomically_publishes_gzip(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "host-disk-samples.jsonl"
            raw.write_text('{"sample": 1}\n', encoding="utf-8")
            partial = root / "host-disk-samples.jsonl.gz.partial"
            with patch.object(runner.shutil, "copyfileobj", side_effect=OSError("interrupted")):
                with self.assertRaises(OSError):
                    runner.compress_raw_artifacts(root)
            self.assertTrue(raw.exists())
            self.assertTrue(partial.exists())
            self.assertFalse((root / "host-disk-samples.jsonl.gz").exists())
            runner.compress_raw_artifacts(root)
            self.assertFalse(raw.exists())
            self.assertEqual(gzip.decompress((root / "host-disk-samples.jsonl.gz").read_bytes()), b'{"sample": 1}\n')

    def test_rapid_disk_growth_activates_bounded_emergency_stop(self):
        class RunningProcess:
            pid = 11
            returncode = None

            @staticmethod
            def poll():
                return None

            def wait(self, timeout=None):
                self.returncode = 130
                return self.returncode

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            samples = root / "coordinator-disk-samples.jsonl"
            process = RunningProcess()
            errors = []
            usage = [
                type("Usage", (), {"free": coordinator.DISK_SOFT_STOP_FREE_BYTES + 1,
                                    "total": 1_000_000_000_000})(),
                type("Usage", (), {"free": coordinator.DISK_SOFT_STOP_FREE_BYTES - 1,
                                    "total": 1_000_000_000_000})(),
            ]
            started = time.monotonic()
            with (
                patch.object(coordinator.subprocess, "Popen", return_value=process),
                patch.object(coordinator.shutil, "disk_usage", side_effect=usage),
                patch.object(coordinator, "stop_owned_container", return_value=[]) as stop_container,
                patch.object(coordinator, "DockerVmDiskSampler",
                             return_value=type("Sampler", (), {"snapshot": lambda _self: (0, None, None),
                                                               "close": lambda _self: True})()),
                patch.object(coordinator.os, "killpg"),
            ):
                result = coordinator.run_step(
                    ["runner"], time.monotonic() + 601,
                    disk_watchdog=coordinator.DiskWatchdog(
                        samples, root, root / "runner-state.json", "attempt-1", "ffavail-1561",
                    ),
                    watchdog_errors=errors,
                )
            elapsed = time.monotonic() - started
            self.assertEqual(result, 1)
            self.assertLess(elapsed, coordinator.DISK_EMERGENCY_BUDGET_SECONDS)
            self.assertTrue(any("soft-stop" in error for error in errors))
            stop_container.assert_called_once_with("attempt-1")
            lines = [json.loads(line) for line in samples.read_text(encoding="utf-8").splitlines()]
            self.assertTrue(any(item.get("boundary") == "disk-emergency" for item in lines))
            self.assertTrue(lines[-1]["completed_within_target"])

    def test_hung_runner_escalates_and_stops_writing_within_emergency_budget(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            samples = root / "coordinator-disk-samples.jsonl"
            ready = root / "runner-ready"
            errors = []
            usage_count = 0

            def disk_usage(_path):
                nonlocal usage_count
                usage_count += 1
                if usage_count == 2:
                    ready_deadline = time.monotonic() + 2
                    while not ready.exists() and time.monotonic() < ready_deadline:
                        time.sleep(0.01)
                    self.assertTrue(ready.exists(), "synthetic runner did not reach its hung-operation state")
                free = (coordinator.DISK_SOFT_STOP_FREE_BYTES + 1 if usage_count == 1
                        else coordinator.DISK_SOFT_STOP_FREE_BYTES - 1)
                return type("Usage", (), {"free": free, "total": 1_000_000_000_000})()

            command = [
                coordinator.sys.executable, "-c",
                f"import pathlib,signal,time; signal.signal(signal.SIGINT, signal.SIG_IGN); "
                f"pathlib.Path({str(ready)!r}).touch(); "
                "exec('while True: time.sleep(1)')",
            ]
            started = time.monotonic()
            with (
                patch.object(coordinator.shutil, "disk_usage", side_effect=disk_usage),
                patch.object(coordinator, "stop_owned_container", return_value=[]),
                patch.object(coordinator, "DockerVmDiskSampler",
                             return_value=type("Sampler", (), {"snapshot": lambda _self: (0, None, None),
                                                               "close": lambda _self: True})()),
            ):
                result = coordinator.run_step(
                    command, time.monotonic() + 601,
                    disk_watchdog=coordinator.DiskWatchdog(
                        samples, root, root / "runner-state.json", "attempt-hung", "ffavail-1561",
                    ),
                    watchdog_errors=errors,
                )
            elapsed = time.monotonic() - started
            self.assertEqual(result, 1)
            self.assertGreaterEqual(elapsed, 4.5)
            self.assertLess(elapsed, coordinator.DISK_EMERGENCY_BUDGET_SECONDS)
            self.assertTrue(any("soft-stop" in error for error in errors))
            self.assertFalse(any("disk emergency stop exceeded" in error for error in errors))
            lines = [json.loads(line) for line in samples.read_text(encoding="utf-8").splitlines()]
            emergency = next(item for item in lines if item.get("boundary") == "disk-emergency")
            self.assertTrue(emergency["completed_within_target"])
            self.assertLess(emergency["elapsed_seconds"], coordinator.DISK_EMERGENCY_BUDGET_SECONDS)

    def test_emergency_escalates_only_the_exact_qualified_container(self):
        calls = []
        state_reads = 0

        def run(args, **kwargs):
            calls.append(args)
            if args[:3] == ["docker", "ps", "-aq"]:
                return subprocess.CompletedProcess(args, 0, "owned-id\n", "")
            if any("{{ index .Config.Labels" in part for part in args):
                return subprocess.CompletedProcess(args, 0, "attempt-1\n", "")
            if args[:2] == ["docker", "stop"]:
                self.assertEqual(kwargs.get("timeout"), 4)
                raise subprocess.TimeoutExpired(args, 4)
            if args[:2] == ["docker", "kill"]:
                return subprocess.CompletedProcess(args, 0, "owned-id\n", "")
            if any("{{.State.Running}}" in part for part in args):
                nonlocal state_reads
                state_reads += 1
                return subprocess.CompletedProcess(args, 0, "true\n" if state_reads == 1 else "false\n", "")
            self.fail(f"unexpected Docker operation: {args}")

        with patch.object(coordinator.subprocess, "run", side_effect=run):
            errors = coordinator.stop_owned_container("attempt-1")
        self.assertTrue(any(args[:2] == ["docker", "kill"] and args[-1] == "owned-id" for args in calls))
        self.assertTrue(any("stop did not complete" in error for error in errors))
        self.assertFalse(any("unrelated" in " ".join(args) for args in calls))

    def test_emergency_refuses_a_container_with_another_qualification_label(self):
        calls = []

        def run(args, **kwargs):
            calls.append(args)
            if args[:3] == ["docker", "ps", "-aq"]:
                return subprocess.CompletedProcess(args, 0, "other-id\n", "")
            if any("{{ index .Config.Labels" in part for part in args):
                return subprocess.CompletedProcess(args, 0, "another-attempt\n", "")
            self.fail(f"unexpected Docker operation: {args}")

        with patch.object(coordinator.subprocess, "run", side_effect=run):
            errors = coordinator.stop_owned_container("attempt-1")
        self.assertTrue(any("unexpected ownership label" in error for error in errors))
        self.assertFalse(any(args[:2] in (["docker", "stop"], ["docker", "kill"]) for args in calls))

    def test_cleanup_retains_data_when_container_absence_cannot_be_verified(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            qualification_id = "cleanup-test"
            data_dir = root / f"pgtrickle-ffavail-data-{qualification_id}"
            data_dir.mkdir()
            (data_dir / "pgdata").write_text("fixture", encoding="utf-8")
            with (
                patch.object(coordinator.tempfile, "gettempdir", return_value=str(root)),
                patch.object(coordinator.subprocess, "run", side_effect=OSError("Docker unavailable")),
            ):
                errors = coordinator.cleanup_attempt(qualification_id, data_dir)
            self.assertTrue(errors)
            self.assertTrue(data_dir.exists())

    def test_coordinator_telemetry_survives_runner_artifact_compression(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            sample = root / "watchdog.jsonl"
            sample.write_text('{"free_bytes": 200}\n', encoding="utf-8")
            artifacts = root / "artifacts"
            artifacts.mkdir()
            case = artifacts / "case"
            case.mkdir()
            (case / "host-disk-samples.jsonl").write_text('{"free_bytes": 100}\n', encoding="utf-8")
            evidence = coordinator.finalize_disk_watchdog_evidence(sample, artifacts)
            runner.compress_raw_artifacts(case)
            portable = artifacts / "coordinator-disk-samples.jsonl"
            self.assertFalse(sample.exists())
            self.assertEqual(evidence["sha256"], hashlib.sha256(portable.read_bytes()).hexdigest())
            self.assertEqual(portable.read_text(encoding="utf-8"), '{"free_bytes": 200}\n')

    def test_wal_retention_preflight_fails_on_slots_and_unexpected_archive(self):
        profile = {
            "wal_level": "logical", "wal_keep_size_bytes": 0, "max_slot_wal_keep_size": "-1",
            "archive_mode": "off", "archive_command_configured": False,
            "archive_library_configured": False, "replication_slot_count": 0,
            "active_replication_slot_count": 0, "max_wal_size_bytes": 4 * 1024**3,
            "min_wal_size_bytes": 80 * 1024**2, "checkpoint_timeout_seconds": 300,
            "checkpoint_completion_target": 0.9,
        }
        self.assertTrue(runner.validate_wal_retention_profile(profile.copy())["verified"])
        with self.assertRaisesRegex(runner.RunError, "replication_slot_count"):
            runner.validate_wal_retention_profile({**profile, "replication_slot_count": 1})
        with self.assertRaisesRegex(runner.RunError, "archive_mode"):
            runner.validate_wal_retention_profile({**profile, "archive_mode": "on"})
        parsed = runner.parse_df_root_space(
            "Filesystem 1B-blocks Used Available Use% Mounted on\noverlay 1000 200 800 20% /\n"
        )
        self.assertEqual(parsed, {"total_bytes": 1000, "free_bytes": 800})

    def test_runner_exit_and_operator_cancellation_are_bounded(self):
        class ExitedProcess:
            pid = 10
            returncode = 0

            @staticmethod
            def poll():
                return 0

        with patch.object(coordinator.subprocess, "Popen", return_value=ExitedProcess()):
            self.assertEqual(coordinator.run_step(["runner"], time.monotonic() + 3600), 0)

        class RunningProcess:
            pid = 11
            returncode = None

            @staticmethod
            def poll():
                return None

            def wait(self, timeout=None):
                self.returncode = 130
                return self.returncode

        running = RunningProcess()
        with (
            patch.object(coordinator.subprocess, "Popen", return_value=running),
            patch.object(coordinator.os, "killpg"),
            patch.object(coordinator.time, "sleep", side_effect=KeyboardInterrupt),
        ):
            with self.assertRaisesRegex(RuntimeError, "operator interrupted"):
                coordinator.run_step(["runner"], time.monotonic() + 3600)

    def test_database_failure_is_not_rewritten_as_watchdog_incomplete(self):
        self.assertEqual(coordinator.attempt_outcome("FAIL", 1, False), "FAIL")
        self.assertEqual(coordinator.attempt_outcome("PASS", 1, False), "INCOMPLETE")


if __name__ == "__main__":
    unittest.main()
