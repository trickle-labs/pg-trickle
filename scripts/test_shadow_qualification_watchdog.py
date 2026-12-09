import datetime as dt
import gzip
import importlib.util
import json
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
    def test_compressed_samples_fallback_and_finalization_disk_check(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            monitor = root / "headroom-monitor.json"
            samples = root / "host-disk-samples.jsonl"
            lifecycle = root / "runner-state.json"
            monitor.write_text(json.dumps({"minimum_free_bytes": 100}), encoding="utf-8")
            sample = {"sampled_at": dt.datetime.now(dt.timezone.utc).isoformat(), "free_bytes": 100}
            with gzip.open(samples.with_name(samples.name + ".gz"), "wt", encoding="utf-8") as target:
                target.write(json.dumps(sample) + "\n")
            self.assertIsNone(coordinator.disk_watchdog_error(monitor, samples, lifecycle))
            samples.with_name(samples.name + ".gz").unlink()
            self.assertIn(
                "no host free-space samples",
                coordinator.disk_watchdog_error(monitor, samples, lifecycle) or "",
            )
            lifecycle.write_text(json.dumps({"phase": "finalizing"}), encoding="utf-8")
            with patch.object(coordinator.shutil, "disk_usage", return_value=type("Usage", (), {"free": 100})()):
                self.assertIsNone(coordinator.disk_watchdog_error(monitor, samples, lifecycle, root))
            with patch.object(coordinator.shutil, "disk_usage", return_value=type("Usage", (), {"free": 99})()):
                self.assertIn(
                    "during finalizing",
                    coordinator.disk_watchdog_error(monitor, samples, lifecycle, root) or "",
                )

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
