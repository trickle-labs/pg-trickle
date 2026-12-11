import tempfile
import unittest
from pathlib import Path

from ci_run_metrics import parse_workflow_dag, summarize, summarize_cohort, summarize_pr


ROOT = Path(__file__).resolve().parent.parent


class MetricsTests(unittest.TestCase):
    def test_ci_critical_path_includes_the_separate_phase0_gate(self):
        dag = parse_workflow_dag(ROOT / ".github/workflows/ci.yml")
        self.assertEqual(
            dag["phase0-sensitive-qualification"]["needs"],
            ["light-e2e-package", "release-qualification-contract"],
        )
        self.assertIn("phase0-sensitive-qualification", dag["pr-correctness"]["needs"])

    def test_queue_execution_and_skipped_jobs_are_separate(self):
        run = {
            "status": "completed", "conclusion": "success", "html_url": "fixture",
            "head_sha": "abc", "event": "pull_request",
            "created_at": "2026-10-18T09:59:00Z",
        }
        job = {
            "name": "suite", "conclusion": "success",
            "labels": ["ubuntu-latest"],
            "created_at": "2026-10-18T10:00:00Z", "started_at": "2026-10-18T10:03:00Z",
            "completed_at": "2026-10-18T10:05:00Z",
        }
        result = summarize(run, [job, {"name": "skip", "conclusion": "skipped"}])
        self.assertEqual(result["active_jobs"], 1)
        self.assertEqual(result["skipped_jobs"], 1)
        self.assertEqual(result["creation_to_start_minutes"], 3)
        self.assertEqual(result["execution_minutes"], 2)
        self.assertEqual(result["conclusion"], "success")
        self.assertEqual(result["wall_minutes"], 6)
        self.assertEqual(result["time_to_green_minutes"], 6)
        self.assertEqual(result["jobs"][0]["release_delay_minutes"], 1)
        self.assertEqual(result["runner_minutes_by_label"], {"ubuntu-latest": 2.0})
        self.assertIsNone(result["first_failed_step_minutes"])
        run["conclusion"] = "failure"
        job["steps"] = [{
            "name": "test", "conclusion": "failure",
            "started_at": "2026-10-18T10:03:00Z", "completed_at": "2026-10-18T10:04:00Z",
        }]
        failed = summarize(run, [job])
        self.assertIsNone(failed["time_to_green_minutes"])
        self.assertEqual(failed["first_failed_step_minutes"], 5)
        self.assertEqual(failed["first_actionable_failure"]["step"], "test")
        self.assertEqual(failed["jobs"][0]["steps"][0]["execution_minutes"], 1)
        run["conclusion"] = "cancelled"
        self.assertIsNone(summarize(run, [job])["time_to_green_minutes"])
        run["conclusion"] = "success"
        # Parallel execution adds runner cost but not wall time.
        parallel = summarize(run, [job, job])
        self.assertEqual(parallel["execution_minutes"], 4)
        self.assertEqual(parallel["wall_minutes"], 6)
        run["status"] = "in_progress"
        with self.assertRaisesRegex(ValueError, "partial timings"):
            summarize(run, [job])

    def test_cancelled_before_start_and_workflow_dag_critical_path(self):
        with tempfile.TemporaryDirectory() as directory:
            wf_dir = Path(directory)
            (wf_dir / "ci.yml").write_text(
                "name: CI\n"
                "jobs:\n"
                "  contract:\n"
                "    name: Contract\n"
                "  pkg:\n"
                "    name: Package\n"
                "    needs: [contract]\n"
                "  shard:\n"
                "    name: Light (${{ matrix.n }})\n"
                "    needs: [pkg, contract]\n"
                "  verdict:\n"
                "    name: Verdict\n"
                "    needs:\n"
                "      - contract\n"
                "      - shard\n",
                encoding="utf-8",
            )
            dag = parse_workflow_dag(wf_dir / "ci.yml")
            self.assertEqual(dag["verdict"]["needs"], ["contract", "shard"])

            run = {
                "id": 1, "name": "CI", "path": ".github/workflows/ci.yml",
                "status": "completed", "conclusion": "cancelled", "html_url": "https://ex/1",
                "head_sha": "sha1", "event": "pull_request",
                "created_at": "2026-11-30T00:00:00Z",
            }
            jobs = [
                {
                    "name": "Contract", "conclusion": "success", "labels": ["ubuntu-latest"],
                    "created_at": "2026-11-30T00:01:00Z", "started_at": "2026-11-30T00:02:00Z",
                    "completed_at": "2026-11-30T00:04:00Z",
                },
                {
                    "name": "Package", "conclusion": "success", "labels": ["ubuntu-latest"],
                    "created_at": "2026-11-30T00:05:00Z", "started_at": "2026-11-30T00:07:00Z",
                    "completed_at": "2026-11-30T00:10:00Z",
                },
                {
                    "name": "Light (1/2)", "conclusion": "cancelled", "labels": ["ubuntu-latest"],
                    "created_at": "2026-11-30T00:10:30Z", "started_at": None,
                    "completed_at": "2026-11-30T00:12:00Z",
                },
                {
                    "name": "Verdict", "conclusion": "success", "labels": ["ubuntu-latest"],
                    "created_at": "2026-11-30T00:12:00Z", "started_at": "2026-11-30T00:13:00Z",
                    "completed_at": "2026-11-30T00:14:00Z",
                },
            ]
            summary = summarize(run, jobs, workflows_dir=wf_dir)
            self.assertEqual(summary["critical_path_source"], "workflow_dag")
            self.assertEqual([node["name"] for node in summary["critical_path"]],
                             ["Contract", "Package", "Light (1/2)", "Verdict"])
            pkg_row = next(row for row in summary["jobs"] if row["name"] == "Package")
            self.assertEqual(pkg_row["dependency_delay_minutes"], 4.0)
            self.assertEqual(pkg_row["orchestration_delay_minutes"], 1.0)
            self.assertEqual(pkg_row["creation_to_start_minutes"], 2.0)
            self.assertEqual(summary["cancelled_jobs"], ["Light (1/2)"])
            self.assertEqual(summary["wasted_runner_minutes"], 6.0)

    def test_pr_and_cohort_aggregation_preserve_failures_and_companions(self):
        ci_run = {
            "id": 10, "name": "CI", "status": "completed", "conclusion": "success",
            "html_url": "https://ex/10", "head_sha": "sha1", "event": "pull_request",
            "created_at": "2026-11-30T01:00:00Z",
        }
        ci_jobs = [{
            "name": "Contract", "conclusion": "success", "labels": ["ubuntu-latest"],
            "created_at": "2026-11-30T01:00:00Z", "started_at": "2026-11-30T01:05:00Z",
            "completed_at": "2026-11-30T01:15:00Z",
        }]
        pgvec_run = {
            "id": 11, "name": "pgvector compatibility", "status": "completed", "conclusion": "failure",
            "html_url": "https://ex/11", "head_sha": "sha1", "event": "pull_request",
            "created_at": "2026-11-30T01:00:00Z",
        }
        pgvec_jobs = [{
            "name": "PostgreSQL 18 / pgvector 0.8.7", "conclusion": "failure", "labels": ["ubuntu-latest"],
            "created_at": "2026-11-30T01:01:00Z", "started_at": "2026-11-30T01:02:00Z",
            "completed_at": "2026-11-30T01:20:00Z",
            "steps": [{"name": "Run tests", "conclusion": "failure",
                       "started_at": "2026-11-30T01:05:00Z", "completed_at": "2026-11-30T01:19:00Z"}],
        }]
        skipped_run = {
            "id": 12, "name": "Pinned audit", "status": "completed", "conclusion": "skipped",
            "html_url": "https://ex/12", "head_sha": "sha1", "event": "pull_request",
            "created_at": "2026-11-30T01:00:00Z",
        }
        pr = summarize_pr([(ci_run, ci_jobs), (pgvec_run, pgvec_jobs), (skipped_run, [])], cohort="ordinary")
        self.assertFalse(pr["all_workflows_green"])
        self.assertEqual(pr["workflows_active"], 2)
        self.assertEqual(pr["workflows_skipped"], 1)
        self.assertEqual(pr["ci_wall_minutes"], 15.0)
        self.assertEqual(pr["pr_wall_minutes"], 20.0)
        self.assertEqual(pr["ci_runner_minutes"], 10.0)
        self.assertEqual(pr["companion_runner_minutes"], 18.0)
        self.assertEqual(pr["total_runner_minutes"], 28.0)
        self.assertEqual(pr["wasted_runner_minutes"], 18.0)
        self.assertEqual(pr["first_actionable_failure"]["minutes_from_pr_start"], 19.0)

        green_pr = summarize_pr([({**ci_run, "head_sha": "sha2"}, ci_jobs)], cohort="ordinary")
        cohort = summarize_cohort([pr, green_pr], cohort="ordinary")
        self.assertEqual(cohort["samples"], 2)
        self.assertEqual(cohort["all_green_samples"], 1)
        self.assertEqual(cohort["failed_or_cancelled_samples"], 1)
        self.assertEqual(cohort["pr_wall_median_minutes"], 17.5)
        self.assertEqual(cohort["pr_wall_p90_minutes"], 20.0)
        self.assertEqual(cohort["green_pr_wall_median_minutes"], 15.0)
        with self.assertRaisesRegex(ValueError, "one commit SHA"):
            summarize_pr([(ci_run, ci_jobs), ({**pgvec_run, "head_sha": "other"}, pgvec_jobs)])


if __name__ == "__main__":
    unittest.main()
