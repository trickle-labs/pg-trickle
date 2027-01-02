"""Contract checks for the manually dispatched exploratory RAG workflow."""

import re
import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/e2e-benchmarks.yml"


class ExploratoryRagWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")
        cls.text = cls.workflow.split("\n  exploratory-pair:\n", 1)[1]
        cls.steps = {match.group(1): match.group(2) for match in re.finditer(
            r"(?ms)^      - name: (.+?)\n(.*?)(?=^      - name: |\Z)", cls.text)}

    def test_dispatch_requires_exact_source_and_harness_inputs(self):
        self.assertIn("  workflow_dispatch:\n", self.workflow)
        self.assertIn("  schedule:\n", self.workflow)
        self.assertIn("        default: 'all'", self.workflow)
        self.assertIn("exploratory-rag-pair / exploratory-rag-matrix", self.workflow)
        self.assertIn("startsWith(inputs.job, 'exploratory-rag-pair|')", self.workflow)
        self.assertIn("startsWith(inputs.job, 'exploratory-rag-matrix|')", self.workflow)
        for name in ("harness_sha", "baseline_sha", "candidate_sha", "pgvector", "rows", "dimensions"):
            self.assertNotRegex(self.workflow, rf"(?m)^      {name}:$")
        planner_job = self.workflow.split("\n  plan-exploratory-rag:\n", 1)[1].split("\n  exploratory-pair:\n", 1)[0]
        self.assertIn("startsWith(inputs.job, 'exploratory-rag-pair|')", planner_job)
        self.assertIn("startsWith(inputs.job, 'exploratory-rag-matrix|')", planner_job)
        self.assertIn("scripts/plan_exploratory_rag_matrix.py", planner_job)
        self.assertIn('WORKFLOW_SHA: ${{ github.sha }}', planner_job)
        self.assertIn("ref: ${{ github.sha }}", planner_job)
        self.assertIn("needs: plan-exploratory-rag", self.text)
        self.assertIn("max-parallel: 1", self.text)
        self.assertIn("fromJSON(needs.plan-exploratory-rag.outputs.coordinates", self.text)
        for name, ref in (("Check out pinned harness", "github.sha"),
                          ("Check out pinned baseline source", "env.EXPLORE_BASELINE_SHA"),
                          ("Check out pinned candidate source", "env.EXPLORE_CANDIDATE_SHA")):
            self.assertIn(f"ref: ${{{{ {ref} }}}}", self.steps[name])
            self.assertIn("persist-credentials: false", self.steps[name])

    def test_runner_has_isolated_inputs_and_failure_evidence_upload(self):
        self.assertIn("runs-on: ubuntu-24.04", self.text)
        run = self.steps["Run one exploratory pair"]
        self.assertIn("set -euo pipefail", run)
        self.assertIn('scripts/run_exploratory_rag_pair.py', run)
        for value in ('"$HARNESS_SHA"', '"$BASELINE_SHA"', '"$CANDIDATE_SHA"',
                      '"$VECTOR_VERSION"', '"$ROWS"', '"$DIMENSIONS"'):
            self.assertIn(value, run)
        self.assertIn("tee \"$GITHUB_WORKSPACE/hosted-evidence/runner.log\"", run)
        collect = self.steps["Collect first-attempt evidence"]
        upload = self.steps["Upload first-attempt evidence"]
        self.assertIn("if: always()", collect)
        self.assertIn("if: always()", upload)
        self.assertIn("pg_trickle-pg18", collect)
        self.assertIn("${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.pgvector }}-${{ matrix.rows }}-${{ matrix.dimensions }}", upload)
        self.assertIn("overwrite: false", upload)
        self.assertIn("if-no-files-found: error", upload)
        self.assertIn("not release qualification", self.text)
        verify = self.workflow.split("\n  verify-exploratory-rag:\n", 1)[1]
        self.assertIn("always()", verify)
        self.assertIn("scripts/check_exploratory_rag_matrix.py", verify)
        self.assertIn("needs.exploratory-pair.result", verify)
        self.assertIn("exploratory-rag-summary-${{ github.run_id }}-${{ github.run_attempt }}", verify)

    def test_collection_keeps_logs_and_package_but_omits_cargo_cache(self):
        collect = self.steps["Collect first-attempt evidence"]
        script = textwrap.dedent(collect.split("        run: |\n", 1)[1])
        script = script.replace("'${{ job.status }}'", "failure")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            attempt = root / "harness/target/exploratory-rag-pair"
            for relative in ("baseline/build/status.json", "baseline/build/build.log",
                             "baseline/build/cargo-home/registry/cache",
                             "baseline/build/target/release/pg_trickle-pg18/usr/lib/pg_trickle.so"):
                path = attempt / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(relative)
            env = dict(os.environ, GITHUB_WORKSPACE=str(root), GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="1",
                       EXPLORE_VECTOR_VERSION="0.8.7", EXPLORE_ROWS="10000", EXPLORE_DIMENSIONS="384",
                       EXPLORE_HARNESS_SHA="a" * 40, EXPLORE_BASELINE_SHA="b" * 40,
                       EXPLORE_CANDIDATE_SHA="c" * 40)
            subprocess.run(["bash", "-c", script], env=env, cwd=root, check=True)
            evidence = root / "hosted-evidence/pair/baseline/build"
            self.assertTrue((evidence / "status.json").is_file())
            self.assertTrue((evidence / "build.log").is_file())
            self.assertTrue((evidence / "target/release/pg_trickle-pg18/usr/lib/pg_trickle.so").is_file())
            self.assertFalse((evidence / "cargo-home").exists())

    def test_opt_in_does_not_select_other_benchmark_jobs(self):
        jobs = self.workflow.split("\njobs:\n", 1)[1]
        blocks = dict(re.findall(r"(?ms)^  ([a-z][a-z0-9-]*):\n(.*?)(?=^  [a-z][a-z0-9-]*:\n|\Z)", jobs))
        self.assertIn("plan-exploratory-rag", blocks)
        self.assertIn("exploratory-pair", blocks)
        self.assertIn("verify-exploratory-rag", blocks)
        self.assertIn("exploratory-subscription-pair", blocks)
        subscription_condition = re.search(
            r"(?ms)^    if: (.*?)(?=^    [a-z-]+:)", blocks["exploratory-subscription-pair"]
        )
        self.assertIsNotNone(subscription_condition)
        self.assertIn("startsWith(inputs.job, 'exploratory-subscription-pair|')", subscription_condition.group(1))
        for name, block in blocks.items():
            if name in ("plan-exploratory-rag", "exploratory-pair", "verify-exploratory-rag",
                        "exploratory-subscription-pair", "invalid-manual-job"):
                continue
            with self.subTest(job=name):
                condition = re.search(r"(?ms)^    if: (.*?)(?=^    [a-z-]+:)", block)
                self.assertIsNotNone(condition)
                if name == "exploratory-centroid-pair":
                    self.assertIn("startsWith(inputs.job, 'exploratory-centroid-pair|')", condition.group(1))
                else:
                    self.assertIn("inputs.job ==", condition.group(1))
                self.assertNotIn("exploratory-rag-pair", condition.group(1))

    def test_invalid_manual_selection_fails_and_attempts_are_isolated(self):
        jobs = self.workflow.split("\njobs:\n", 1)[1]
        invalid = re.search(r"(?ms)^  invalid-manual-job:\n(.*?)(?=^  [a-z][a-z0-9-]*:\n|\Z)", jobs).group(1)
        self.assertIn("github.event_name == 'workflow_dispatch'", invalid)
        allowed = set(re.findall(r"inputs\.job != '([^']+)'", invalid))
        self.assertEqual(allowed, {"all", "refresh", "latency", "cdc", "tpch", "overhead", "pgvector", "centroid-drift"})
        self.assertIn("!startsWith(inputs.job, 'exploratory-rag-pair|')", invalid)
        self.assertIn("!startsWith(inputs.job, 'exploratory-rag-matrix|')", invalid)
        self.assertIn("!startsWith(inputs.job, 'exploratory-centroid-pair|')", invalid)
        self.assertIn("!startsWith(inputs.job, 'exploratory-subscription-pair|')", invalid)
        self.assertIn("exit 1", invalid)
        for value in ("", "unknown", "exploratory-rag-pair", "exploratory-rag-pairX",
                      "exploratory-rag-matrix", "exploratory-rag-matrixX"):
            with self.subTest(invalid=value):
                self.assertTrue(value not in allowed and not value.startswith("exploratory-rag-pair|")
                                and not value.startswith("exploratory-rag-matrix|"))
        for value in allowed:
            with self.subTest(existing=value):
                self.assertFalse(value not in allowed and not value.startswith("exploratory-rag-pair|"))
        group = re.search(r"(?m)^  group: (.+)$", self.workflow).group(1)
        self.assertEqual(group, "${{ github.workflow }}")


if __name__ == "__main__":
    unittest.main()
