#!/usr/bin/env python3
"""Unit and negative-control tests for the field-regression harness and release integration."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

import release_evidence

ROOT = Path(__file__).resolve().parents[1]
FIELD_DIR = ROOT / "tests/repro/field-regressions"


class FieldRegressionScriptSyntaxTests(unittest.TestCase):
    def test_bash_syntax_and_shellcheck(self):
        scripts = sorted(FIELD_DIR.glob("*.sh"))
        self.assertTrue(scripts)
        bash_res = subprocess.run(
            ["bash", "-n", *(str(p) for p in scripts)],
            capture_output=True,
            text=True,
        )
        self.assertEqual(bash_res.returncode, 0, bash_res.stderr)
        if shutil.which("shellcheck"):
            sc_res = subprocess.run(
                ["shellcheck", "-x", *(p.name for p in scripts)],
                cwd=FIELD_DIR,
                capture_output=True,
                text=True,
            )
            self.assertEqual(sc_res.returncode, 0, sc_res.stdout + sc_res.stderr)

    def test_workflow_security_and_triggers(self):
        wf = (ROOT / ".github/workflows/field-regressions.yml").read_text(encoding="utf-8")
        self.assertNotIn("pull_request_target", wf)
        self.assertIn("contents: read", wf)
        self.assertIn("schedule:", wf)
        self.assertIn("workflow_dispatch:", wf)
        self.assertIn("github.event_name != 'pull_request'", wf)


class RunAllPrecedenceAndSelectionTests(unittest.TestCase):
    def _make_mock_suite(self, root: Path, behaviors: dict[str, tuple[int, str]]) -> Path:
        suite = root / "field-regressions"
        suite.mkdir()
        shutil.copy2(FIELD_DIR / "run_all.sh", suite / "run_all.sh")
        (suite / "run_all.sh").chmod(0o755)
        for script_name in (
            "1488-fused-chain-delta-loss.sh",
            "1552-bounded-source-copy.sh",
            "1565-long-refresh-stalls-others.sh",
            "1486-frontier-holdback.sh",
        ):
            target = suite / script_name
            cases_json = json.dumps(behaviors)
            target.write_text(
                "#!/usr/bin/env bash\n"
                "python3 - \"$CASE_ID\" <<'PY'\n"
                "import json, os, sys\n"
                f"b = json.loads({cases_json!r})\n"
                "cid = sys.argv[1]\n"
                "rc, line = b.get(cid, [0, f'PASS {cid} (pg_trickle 0.109.0, img): ok'])\n"
                "if line:\n"
                "    print(line)\n"
                "sys.exit(rc)\n"
                "PY\n",
                encoding="utf-8",
            )
            target.chmod(0o755)
        return suite / "run_all.sh"

    def test_fail_is_never_hidden_by_inconclusive_or_error(self):
        matrix = [
            (
                {
                    "1488-on": (1, "FAIL 1488-on: regression"),
                    "1552-sum": (2, "INCONCLUSIVE 1552-sum: short"),
                    "1552-max": (3, "ERROR 1552-max: infra"),
                    "1565-adaptive-off": (0, "PASS 1565-adaptive-off: ok"),
                    "1565-adaptive-on": (0, "PASS 1565-adaptive-on: ok"),
                    "1486-holdback": (0, "PASS 1486-holdback: ok"),
                },
                1,
                "FAIL",
            ),
            (
                {
                    "1488-on": (2, "INCONCLUSIVE 1488-on: short"),
                    "1552-sum": (3, "ERROR 1552-sum: infra"),
                },
                3,
                "ERROR",
            ),
            (
                {
                    "1488-on": (0, "PASS 1488-on: ok"),
                    "1552-sum": (2, "INCONCLUSIVE 1552-sum: short"),
                },
                2,
                "INCONCLUSIVE",
            ),
            (
                {
                    "1488-on": (0, ""),
                },
                3,
                "ERROR",
            ),
            (
                {
                    "1488-on": (2, ""),
                },
                3,
                "ERROR",
            ),
        ]
        for behaviors, expected_rc, expected_status in matrix:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                runner = self._make_mock_suite(root, behaviors)
                art_dir = root / "artifacts"
                res = subprocess.run(
                    ["bash", str(runner), "--variants", "all"],
                    capture_output=True,
                    text=True,
                    env={**os.environ, "FIELD_ARTIFACTS_DIR": str(art_dir)},
                )
                self.assertEqual(res.returncode, expected_rc, res.stdout + res.stderr)
                summary = json.loads((art_dir / "summary.json").read_text(encoding="utf-8"))
                self.assertEqual(summary["overall_status"], expected_status)
                self.assertEqual(summary["overall_exit_code"], expected_rc)
                self.assertEqual(len(summary["cases"]), 6)

    def test_case_and_variant_selection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runner = self._make_mock_suite(root, {})
            art_core = root / "core"
            res_core = subprocess.run(
                ["bash", str(runner), "--variants", "core"],
                capture_output=True,
                text=True,
                env={**os.environ, "FIELD_ARTIFACTS_DIR": str(art_core)},
            )
            self.assertEqual(res_core.returncode, 0, res_core.stderr)
            core_cases = [c["case_id"] for c in json.loads((art_core / "summary.json").read_text())["cases"]]
            self.assertEqual(core_cases, ["1488-on", "1552-sum", "1565-adaptive-off", "1486-holdback"])

            art_sub = root / "sub"
            res_sub = subprocess.run(
                ["bash", str(runner), "--cases", "1552-max,1488-off"],
                capture_output=True,
                text=True,
                env={**os.environ, "FIELD_ARTIFACTS_DIR": str(art_sub)},
            )
            self.assertEqual(res_sub.returncode, 0, res_sub.stderr)
            sub_cases = [c["case_id"] for c in json.loads((art_sub / "summary.json").read_text())["cases"]]
            self.assertEqual(sub_cases, ["1552-max", "1488-off"])


class CommonHarnessTimeoutAndCleanupTests(unittest.TestCase):
    def _setup_mock_docker(self, tmp: Path, mode: str) -> tuple[Path, Path, Path]:
        bin_dir = tmp / "bin"
        bin_dir.mkdir()
        log_file = tmp / "docker.calls"
        state_file = tmp / "docker.state"
        docker = bin_dir / "docker"
        docker.write_text(
            "#!/usr/bin/env python3\n"
            "import os, sys, time\n"
            "from pathlib import Path\n"
            f"log = Path({str(log_file)!r})\n"
            f"state = Path({str(state_file)!r})\n"
            f"mode = {mode!r}\n"
            "args = sys.argv[1:]\n"
            "with log.open('a') as f:\n"
            "    f.write(' '.join(args) + '\\n')\n"
            "cmd = args[0] if args else ''\n"
            "if cmd == 'info':\n"
            "    if '--format' in args:\n"
            "        print('8589934592')\n"
            "    sys.exit(0)\n"
            "if cmd == 'image' and args[1] == 'inspect':\n"
            "    if mode == 'missing_image':\n"
            "        sys.exit(1)\n"
            "    print('sha256:mock')\n"
            "    sys.exit(0)\n"
            "if cmd == 'run':\n"
            "    state.write_text('running')\n"
            "    print('mockcontainerid')\n"
            "    sys.exit(0)\n"
            "if cmd == 'inspect':\n"
            "    if not state.exists():\n"
            "        sys.exit(1)\n"
            "    if mode == 'container_exit' and '{{.State.Running}}' in ' '.join(args):\n"
            "        print('false')\n"
            "    else:\n"
            "        print('true')\n"
            "    sys.exit(0)\n"
            "if cmd == 'logs':\n"
            "    print('mock pg log')\n"
            "    sys.exit(0)\n"
            "if cmd == 'rm':\n"
            "    state.unlink(missing_ok=True)\n"
            "    sys.exit(0)\n"
            "if cmd == 'exec':\n"
            "    if 'pg_isready' in args:\n"
            "        sys.exit(1 if mode in ('pg_timeout', 'container_exit') else 0)\n"
            "    if 'psql' in args:\n"
            "        sql = args[args.index('-c') + 1] if '-c' in args else ''\n"
            "        if mode == 'slow_sql' and 'SELECT 1' in sql:\n"
            "            time.sleep(30)\n"
            "        if 'extversion' in sql:\n"
            "            print('0.109.0')\n"
            "        elif 'server_version' in sql:\n"
            "            print('18.7')\n"
            "        elif 'pg_trickle scheduler' in sql:\n"
            "            print('f' if mode == 'sched_timeout' else 't')\n"
            "        elif 'to_reg' in sql or 'pg_extension' in sql:\n"
            "            print('f')\n"
            "        elif sql.strip().upper().startswith('SELECT'):\n"
            "            print('1')\n"
            "        sys.exit(0)\n"
            "sys.exit(0)\n",
            encoding="utf-8",
        )
        docker.chmod(0o755)
        return bin_dir, log_file, state_file

    def _run_harness_script(self, tmp: Path, mode: str, body: str, extra_env: dict[str, str] | None = None):
        bin_dir, log_file, state_file = self._setup_mock_docker(tmp, mode)
        suite = tmp / "suite"
        suite.mkdir(exist_ok=True)
        shutil.copy2(FIELD_DIR / "common.sh", suite / "common.sh")
        script = suite / "mock-case.sh"
        script.write_text(
            "#!/usr/bin/env bash\n"
            'cd "$(dirname "$0")"\n'
            "source ./common.sh\n"
            + body,
            encoding="utf-8",
        )
        script.chmod(0o755)
        env = {
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "PG_START_TIMEOUT_SECS": "1",
            "SCHEDULER_START_TIMEOUT_SECS": "1",
            "FIELD_ARTIFACTS_DIR": str(tmp / "artifacts"),
        }
        if extra_env:
            env.update(extra_env)
        res = subprocess.run(["bash", str(script)], capture_output=True, text=True, env=env)
        return res, log_file.read_text(encoding="utf-8") if log_file.exists() else "", state_file

    def test_startup_and_scheduler_failures_propagate_error_3_and_clean_up(self):
        for mode, expected_msg in (
            ("missing_image", "Docker image not found locally"),
            ("container_exit", "container exited during startup"),
            ("pg_timeout", "PostgreSQL did not become ready"),
            ("sched_timeout", "pg_trickle scheduler did not start"),
        ):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp_s:
                tmp = Path(tmp_s)
                res, calls, state = self._run_harness_script(tmp, mode, "start_pg\nresult PASS 'ok'\n")
                self.assertEqual(res.returncode, 3, res.stdout + res.stderr)
                self.assertIn("ERROR mock-case", res.stdout)
                self.assertIn(expected_msg, res.stdout)
                self.assertFalse(state.exists(), "container must be cleaned up on error")
                if mode != "missing_image":
                    self.assertIn("rm -f -v", calls)
                meta = json.loads((tmp / "artifacts/mock-case/meta.json").read_text(encoding="utf-8"))
                self.assertEqual(meta["status"], "ERROR")
                self.assertEqual(meta["exit_code"], 3)

    def test_keep_on_failure_retains_failed_container_and_collects_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp_s:
            tmp = Path(tmp_s)
            res, calls, state = self._run_harness_script(
                tmp,
                "ok",
                "start_pg\nresult FAIL 'simulated regression'\n",
                extra_env={"KEEP_ON_FAILURE": "1"},
            )
            self.assertEqual(res.returncode, 1)
            self.assertTrue(state.exists(), "KEEP_ON_FAILURE=1 must retain failed container")
            self.assertIn("Retained container", res.stderr)
            self.assertTrue((tmp / "artifacts/mock-case/postgres.log").is_file())
            self.assertTrue((tmp / "artifacts/mock-case/meta.json").is_file())

    def test_sql_error_propagates_as_error_3(self):
        with tempfile.TemporaryDirectory() as tmp_s:
            tmp = Path(tmp_s)
            res, calls, state = self._run_harness_script(
                tmp,
                "ok",
                "start_pg\nfalse\nresult PASS 'unreachable'\n",
            )
            self.assertEqual(res.returncode, 3)
            self.assertIn("ERROR mock-case", res.stdout)
            self.assertFalse(state.exists())

    def test_sigterm_cleans_up_container(self):
        with tempfile.TemporaryDirectory() as tmp_s:
            tmp = Path(tmp_s)
            bin_dir, _, state_file = self._setup_mock_docker(tmp, "ok")
            suite = tmp / "suite"
            suite.mkdir()
            shutil.copy2(FIELD_DIR / "common.sh", suite / "common.sh")
            script = suite / "sig-case.sh"
            script.write_text(
                "#!/usr/bin/env bash\n"
                'cd "$(dirname "$0")"\n'
                "source ./common.sh\n"
                "start_pg\n"
                "echo READY\n"
                "sleep_interruptible 30\n",
                encoding="utf-8",
            )
            script.chmod(0o755)
            proc = subprocess.Popen(
                ["bash", str(script)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={
                    **os.environ,
                    "PATH": f"{bin_dir}:{os.environ['PATH']}",
                    "FIELD_ARTIFACTS_DIR": str(tmp / "artifacts"),
                },
            )
            try:
                assert proc.stdout is not None
                ready_line = proc.stdout.readline().strip()
                self.assertEqual(ready_line, "READY")
                time.sleep(0.1)
                proc.send_signal(signal.SIGTERM)
                out, _ = proc.communicate(timeout=10)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("interrupted by signal TERM", out)
            self.assertFalse(state_file.exists(), "SIGTERM must remove container")


class ReleaseEvidenceFieldRegressionTests(unittest.TestCase):
    def test_rejects_failed_inconclusive_or_missing_field_cases(self):
        contract = {"postgresql_major": 18}
        spec = {
            "id": "field-regressions",
            "required_field_cases": ["1488-on", "1552-sum", "1552-max"],
        }
        suite_results = [{"suite_id": "field-regressions", "postgresql_version": "18.6"}]
        valid = {
            "kind": "field-regressions",
            "status": "complete",
            "overall_status": "PASS",
            "overall_exit_code": 0,
            "postgresql_version": "18.6",
            "cases": [
                {"case_id": "1488-on", "status": "PASS", "exit_code": 0},
                {"case_id": "1552-sum", "status": "PASS", "exit_code": 0},
                {"case_id": "1552-max", "status": "PASS", "exit_code": 0},
            ],
        }
        release_evidence.validate_field_regressions_measurement(
            "field-regressions", valid, suite_results, contract, spec
        )

        for bad_status in ("FAIL", "INCONCLUSIVE", "ERROR"):
            broken = json.loads(json.dumps(valid))
            broken["cases"][1]["status"] = bad_status
            broken["cases"][1]["exit_code"] = {"FAIL": 1, "INCONCLUSIVE": 2, "ERROR": 3}[bad_status]
            with self.assertRaises(ValueError):
                release_evidence.validate_field_regressions_measurement(
                    "field-regressions", broken, suite_results, contract, spec
                )

        missing = json.loads(json.dumps(valid))
        missing["cases"].pop()
        with self.assertRaises(ValueError):
            release_evidence.validate_field_regressions_measurement(
                "field-regressions", missing, suite_results, contract, spec
            )


if __name__ == "__main__":
    unittest.main()
