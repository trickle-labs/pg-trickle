"""Check resource qualification selects isolated full-harness cases and fails closed."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class ResourceBoundariesRunnerTests(unittest.TestCase):
    def run_runner(self, fail_on=""):
        with tempfile.TemporaryDirectory() as directory:
            temp = Path(directory)
            bash = temp / "bash"
            calls = temp / "calls"
            bash.write_text(
                '#!/bin/sh\n'
                'printf "%s|%s\\n" "${PGS_E2E_IMAGE-}" "$*" >> "$CALLS"\n'
                'case "$*" in *"$FAIL_ON"*) [ -z "$FAIL_ON" ] || exit 23;; esac\n'
            )
            bash.chmod(0o755)
            env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                   "CALLS": str(calls), "FAIL_ON": fail_on}
            env.pop("PGS_E2E_IMAGE", None)
            result = subprocess.run(["/bin/bash", "scripts/run_v107_resource_tests.sh"],
                                    cwd=ROOT, env=env, capture_output=True, text=True)
            return result.returncode, calls.read_text().splitlines()

    def test_required_cases_use_the_expected_harnesses(self):
        status, calls = self.run_runner()
        self.assertEqual(status, 0)
        self.assertEqual(len(calls), 3)
        self.assertIn("scripts/run_light_e2e_tests.sh --test e2e_coverage_error_tests", calls[0])
        self.assertIn("pg_trickle_release_candidate:local|scripts/run_e2e_tests.sh --test e2e_buffer_growth_tests test_buffer_growth_triggers_full_fallback --run-ignored all", calls[1])
        self.assertIn("pg_trickle_release_candidate:local|scripts/run_e2e_tests.sh --test e2e_failure_recovery_tests test_cancel_backend_during_refresh_recovers", calls[2])

    def test_failed_resource_case_stops_the_suite(self):
        status, calls = self.run_runner("e2e_buffer_growth_tests")
        self.assertEqual(status, 23)
        self.assertEqual(len(calls), 2)


if __name__ == "__main__":
    unittest.main()
