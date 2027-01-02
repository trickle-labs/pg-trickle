"""Contract checks for the manually dispatched exploratory centroid shard."""

import re
import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path


WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/e2e-benchmarks.yml"


class ExploratoryCentroidWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")
        jobs = cls.workflow.split("\njobs:\n", 1)[1]
        cls.jobs = dict(re.findall(r"(?ms)^  ([a-z][a-z0-9-]*):\n(.*?)(?=^  [a-z][a-z0-9-]*:\n|\Z)", jobs))
        cls.job = cls.jobs["exploratory-centroid-pair"]

    def test_manual_selector_only_accepts_complete_supported_inputs(self):
        self.assertIn("github.event_name == 'workflow_dispatch' && startsWith(inputs.job, 'exploratory-centroid-pair|')", self.job)
        pattern = re.search(r"(?m)^          pattern='([^']+)'$", self.job).group(1)
        valid = "exploratory-centroid-pair|" + "|".join(("a" * 40, "b" * 40, "c" * 40, "0.8.7", "384"))
        for value, expected in ((valid, 0), (valid.replace("0.8.7", "1.0.0"), 0),
                                (valid + "|extra", 1), (valid.replace("0.8.7", "0.8.6"), 1),
                                (valid.replace("384", "2"), 1), (valid.replace("a" * 40, "A" * 40), 1)):
            with self.subTest(value=value):
                result = subprocess.run(["bash", "-c", '[[ "$1" =~ $2 ]]', "bash", value, pattern], check=False)
                self.assertEqual(result.returncode, expected)
        self.assertIn('"$harness" == "$GITHUB_SHA" && "$baseline" != "$candidate"', self.job)
        self.assertNotIn("${{ inputs.job }}", self.job.split("run: |", 1)[1])

    def test_unrelated_jobs_do_not_select_the_shard(self):
        for name, job in self.jobs.items():
            if name in ("exploratory-centroid-pair", "invalid-manual-job"):
                continue
            with self.subTest(job=name):
                condition = re.search(r"(?ms)^    if: (.*?)(?=^    [a-z-]+:)", job)
                self.assertIsNotNone(condition)
                self.assertNotIn("exploratory-centroid-pair", condition.group(1))

    def test_run_is_isolated_and_preserves_failed_attempts(self):
        self.assertIn("runs-on: ubuntu-24.04", self.job)
        self.assertIn("persist-credentials: false", self.job)
        self.assertIn('git worktree add --detach "$source" "$revision"', self.job)
        self.assertIn('tests/build_e2e_pgvector_image.sh "$CENTROID_VECTOR"', self.job)
        self.assertIn("scripts/run_exploratory_centroid_pair.py", self.job)
        self.assertIn('test ! -e "$source"', self.job)
        self.assertNotIn("docker system prune", self.job)
        self.assertNotIn("continue-on-error", self.job)
        self.assertIn("timeout-minutes: 300", self.job)
        self.assertIn("if: always()", self.job)
        self.assertIn("if-no-files-found: error", self.job)
        self.assertIn("overwrite: false", self.job)
        self.assertIn("${{ github.run_id }}-${{ github.run_attempt }}", self.job)
        self.assertIn("candidate-provenance.json", self.job)
        self.assertIn('"$RUNNER_TEMP/centroid-hosted-evidence/request.txt"', self.job)
        self.assertIn("--exclude='cargo-home/' --exclude='target/'", self.job)

    def test_collection_keeps_partial_logs_and_provenance_without_build_cache(self):
        match = re.search(r"(?ms)^      - name: Collect exploratory first-attempt evidence\n"
                          r"        if: always\(\)\n        run: \|\n(.*?)(?=^      - name: )", self.job)
        script = textwrap.dedent(match.group(1))
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            shard = root / "target/centroid-workflow/shard"
            provenance = shard / "baseline-build/target/release/pg_trickle-pg18/candidate-provenance.json"
            cache = shard / "baseline-build/cargo-home/cache/large-file"
            compiled = shard / "baseline-build/target/debug/large-file"
            log = shard / "1-baseline/runner.log"
            for path in (provenance, cache, compiled, log):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(path.name, encoding="utf-8")
            env = dict(os.environ, RUNNER_TEMP=str(root / "runner"))
            subprocess.run(["bash", "-c", script], cwd=root, env=env, check=True)
            evidence = root / "runner/centroid-hosted-evidence/shard"
            self.assertTrue((evidence / provenance.relative_to(shard)).is_file())
            self.assertTrue((evidence / log.relative_to(shard)).is_file())
            self.assertFalse((evidence / cache.relative_to(shard)).exists())
            self.assertFalse((evidence / compiled.relative_to(shard)).exists())

    def test_minor_mismatch_fails_before_build_and_is_recorded(self):
        match = re.search(r"(?ms)^      - name: Check PostgreSQL minor compatibility\n"
                          r"        run: \|\n(.*?)(?=^      - name: )", self.job)
        script = textwrap.dedent(match.group(1))
        self.assertLess(self.job.index("Check PostgreSQL minor compatibility"),
                        self.job.index("Run exploratory centroid shard"))
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "bin").mkdir()
            (root / "target/centroid-workflow").mkdir(parents=True)
            for name, body in (("pg_config", "printf 'PostgreSQL 18.7\\n'"),
                               ("docker", "if [ \"$FAKE_IMAGE_VERSION\" = fail ]; then echo inspect-failed >&2; exit 2; fi; printf 'PostgreSQL %s\\n' \"$FAKE_IMAGE_VERSION\""),
                               ("pgrep", "exit \"$FAKE_PGREP_STATUS\"")):
                program = root / "bin" / name
                program.write_text("#!/bin/sh\n" + body + "\n", encoding="utf-8")
                program.chmod(0o755)
            for version, active, expected in (("18.7", "1", 0), ("18.6", "1", 1), ("18.7", "0", 1)):
                env = dict(os.environ, PATH=f"{root / 'bin'}:{os.environ['PATH']}",
                           CENTROID_VECTOR="0.8.7", FAKE_IMAGE_VERSION=version, FAKE_PGREP_STATUS=active)
                result = subprocess.run(["bash", "-c", script], cwd=root, env=env,
                                        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                self.assertEqual(result.returncode, expected)
                log = (root / "target/centroid-workflow/postgres-version.log").read_text()
                self.assertIn(f"image=PostgreSQL {version}", log)
                if active == "0":
                    self.assertIn("host PostgreSQL process is running", log)
            env = dict(os.environ, PATH=f"{root / 'bin'}:{os.environ['PATH']}",
                       CENTROID_VECTOR="0.8.7", FAKE_IMAGE_VERSION="fail", FAKE_PGREP_STATUS="1")
            result = subprocess.run(["bash", "-c", script], cwd=root, env=env,
                                    text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            self.assertEqual(result.returncode, 2)
            self.assertIn("inspect-failed", (root / "target/centroid-workflow/image-pg-config.log").read_text())


if __name__ == "__main__":
    unittest.main()
