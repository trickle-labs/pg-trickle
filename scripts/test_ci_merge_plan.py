"""Regression coverage for queue qualification and historical failures."""

import json
import os
import re
import subprocess
import tempfile
import sys
from types import SimpleNamespace
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import check_ci_results
import ci_merge_plan as plan
import ci_plan_audit
import ci_pr_suite
import ci_queue_report
import ci_vector_filter

ROOT = plan.ROOT
POLICY = json.loads((ROOT / ".github/ci-suites.json").read_text())
FULL = POLICY["pr_full"]


class MergePlanTests(unittest.TestCase):
    def test_union_and_unknown(self):
        changes = {"src/cdc/window.rs": "M", "src/scheduler/tier.rs": "M"}
        self.assertEqual(plan.classify(changes, None), "cdc,scheduler")
        union = set(plan.selected_targets(FULL, "cdc,scheduler"))
        self.assertEqual(union, set(plan.selected_targets(FULL, "cdc")) |
                         set(plan.selected_targets(FULL, "scheduler")))
        for extra in ("src/unknown.rs", "src/scheduler/new.rs", ".github/workflows/ci.yml",
                      "sql/new.sql", "tests/e2e_scheduler_tests.rs", "scripts/ci_merge_plan.py"):
            self.assertEqual(plan.classify({**changes, extra: "M"}, None), "full")
        for status in ("A", "D", "R"):
            self.assertEqual(plan.classify({"src/scheduler/tier.rs": status}, None), "full")
        for bad in ("", "unknown", "dvm,dvm", "scheduler,cdc"):
            with self.assertRaises(ValueError):
                plan.selected_targets(FULL, bad)

    def test_all_reduced_shards_keep_mandatory_witnesses(self):
        for group in plan.EXTRA:
            targets = set(plan.selected_targets(FULL, group))
            self.assertTrue(targets < set(FULL))
            self.assertTrue({"e2e_v0878_security_tests", "e2e_fuse_tests", "e2e_refresh_atomicity_tests",
                             "e2e_wal_receipt_recovery_tests", "e2e_rls_wal_tests"} <= targets)
            for second in (False, True):
                shard = {t for t in targets if (t in POLICY["pr_full_shard_2"]) == second}
                self.assertTrue(shard - ci_pr_suite.SCHEDULER_ISOLATED - {"e2e_refresh_atomicity_tests"})
                self.assertTrue(any(t in shard - ci_pr_suite.SCHEDULER_ISOLATED
                                    for t, _ in ci_pr_suite.SERIAL_CASES))

    def test_historical_replays(self):
        # The failing #1778 group changed only Cargo.lock. It has no
        # sensitive shards under #1790, so require the installed RLS probe.
        ci = (ROOT / ".github/workflows/ci.yml").read_text()
        lsn = ci.split("  lsn-candidate-runtime:")[1].split("  e2e-smoke:")[0]
        self.assertIn("routine_merge == 'true'", lsn)
        self.assertIn("--require-label routine-rls --require-passed-case "
                      "e2e_v0878_security_tests::test_v0878_source_rls_uses_stream_owner", lsn)
        self.assertEqual(plan.classify({"Cargo.lock": "M"}, None), "full")
        self.assertEqual(plan.classify({".github/workflows/ci.yml": "M"}, None), "full")
        for name in ("test_function_change_marks_st_for_reinit", "test_diamond_linear_unaffected",
                     "test_diff_full_equivalence_window_rank"):
            rows = [v for k, v in POLICY["case_allocations"].items() if k.endswith("::" + name)]
            self.assertEqual([r["allocation"] for r in rows], ["light_only"])

    def test_complete_git_diff_and_wrong_checkout(self):
        with tempfile.TemporaryDirectory() as work, patch.object(plan, "ROOT", Path(work)):
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=work).decode().strip()
            git("init", "-q")
            path = Path(work) / "src/scheduler/controller.rs"
            path.parent.mkdir(parents=True)
            for value in ("old", "new"):
                path.write_text(value)
                git("add", ".")
                git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid",
                    "commit", "-qm", value)
            base, head = git("rev-parse", "HEAD~1"), git("rev-parse", "HEAD")
            self.assertEqual(plan.diff_plan(base, head), "scheduler")
            with self.assertRaises(ValueError):
                plan.diff_plan(head, base)

    def test_version_cycle_is_content_checked(self):
        archive = "sql/archive/pg_trickle--0.111.0.sql"
        migration = "sql/pg_trickle--0.110.0--0.111.0.sql"
        old = 'name = "pg_trickle"\nversion = "0.110.0"\n'
        before = {"Cargo.toml": old, "Cargo.lock": old,
                  "sql/archive/pg_trickle--0.110.0.sql": "SELECT 1;"}
        after = {"Cargo.toml": old.replace("110", "111"), "Cargo.lock": old.replace("110", "111"),
                 archive: "SELECT 1;", migration: "-- empty\n"}
        def classify(files):
            return plan.classify({p: "M" if p in before else "A" for p in files},
                                 lambda side, p: (before if side == "base" else files)[p])
        self.assertEqual(classify(after), "cycle")
        for name in after:
            self.assertEqual(classify({**after, name: after[name] + "\nSELECT 2;"}), "full")
        self.assertEqual(classify({**after, "src/lib.rs": ""}), "full")

    def test_nightly_health_requires_three_recent_first_attempt_passes(self):
        now = datetime.now(timezone.utc)
        rows = [{"created_at": (now - timedelta(days=i)).isoformat(), "run_attempt": 1,
                 "conclusion": "success"} for i in range(3)]
        for update, expected in (({}, True), ({"conclusion": "failure"}, False),
                                 ({"run_attempt": 2}, False),
                                 ({"created_at": "2020-01-01T00:00:00Z"}, False)):
            data = json.dumps({"workflow_runs": [{**rows[0], **update}, *rows[1:]]})
            with patch("ci_merge_plan.subprocess.check_output", return_value=data):
                self.assertEqual(plan.recent_green("ci.yml", now), expected)

    def test_rollout_observes_before_activation_and_restores_full_on_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            env = dict(GITHUB_STEP_SUMMARY=str(Path(tmp) / "summary"), GITHUB_OUTPUT=str(output),
                       PLAN_WORKFLOW="ci.yml", GITHUB_EVENT_NAME="merge_group", GITHUB_SHA="c"*40,
                       QUEUE_HEAD="c"*40, QUEUE_BASE="a"*40, VECTOR_DIRECT="false", ROUTINE="false")
            for mode, health, expected in (("", True, "full"), ("targeted", True, "scheduler"),
                                            ("targeted", False, "full"), ("targeted", OSError(), "full")):
                with patch.dict(os.environ, {**env, "QUEUE_MODE": mode}), \
                     patch.object(plan, "diff_plan", return_value="scheduler"), \
                     patch.object(plan, "recent_green", side_effect=[health]):
                    output.write_text("")
                    plan.main()
                    self.assertEqual(output.read_text().splitlines(), ["plan=" + expected, "proposed=scheduler"])
            for direct, group, expected in (("true", "scheduler", "full"), ("true", "cycle", "bounded"),
                                            ("false", "vector", "full"), ("false", "scheduler", "bounded")):
                with patch.dict(os.environ, {**env, "PLAN_WORKFLOW": "pgvector-conformance.yml",
                                             "QUEUE_MODE": "targeted", "VECTOR_DIRECT": direct}), \
                     patch.object(plan, "diff_plan", return_value=group), \
                     patch.object(plan, "recent_green", return_value=True):
                    output.write_text("")
                    plan.main()
                    self.assertEqual(output.read_text().splitlines()[0], "plan=" + expected)

    def test_terminal_plan_rejects_missing_and_wrong_event(self):
        for vector, value in ((False, "cdc"), (True, "bounded")):
            outputs = dict(merge_plan=value, runtime="true", routine_merge="false")
            self.assertEqual(check_ci_results.validate_plan(outputs, "merge_group", vector), [])
            self.assertTrue(check_ci_results.validate_plan({}, "merge_group", vector))
            self.assertTrue(check_ci_results.validate_plan(outputs, "pull_request", vector))
            self.assertTrue(check_ci_results.validate_plan(outputs, "merge_group", not vector))

    def test_dedup_matches_the_actual_functional_contract(self):
        workflow = (ROOT / ".github/workflows/pgvector-conformance.yml").read_text()
        bounded = workflow.split("id: run-bounded")[1].split("id: run-drift")[0]
        names = set(re.findall(r"test\((test_\w+)\)", bounded))
        for version in ("0.8.7", "1.0.0"):
            ids = set()
            for minor in (109, 110):
                contract = json.loads((ROOT / f"tests/release/v0.{minor}.0-qualification.json").read_text())
                cases = set(next(s["required_cases"] for s in contract["required_suites"]
                                 if s["id"] == "pgvector-" + version))
                if ids:
                    self.assertEqual(ids, cases)
                ids = cases
            exclusion = ci_vector_filter.exclusions(version, "full", "true")
            excluded = {f"{binary}::{name}" for binary, name in re.findall(
                r"binary\(=(\w+)\) & test\(=([\w:]+)\)", exclusion)}
            self.assertLessEqual(excluded, ids)
            self.assertEqual(len({i.split("::")[-1] for i in excluded} & names), 16)
            self.assertEqual(ci_vector_filter.exclusions(version, "bounded", "true"), "")
        self.assertEqual(ci_vector_filter.exclusions("0.8.7", "full", "false"), "")
        self.assertIn('--test-threads 1', workflow.split("id: run-drift")[1].split("id: run-release")[0])

    def test_targeted_runner_keeps_both_shards_and_propagates_failures(self):
        seen = []
        for shard in ("1", "2"):
            with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "merge_group", "PGT_MERGE_PLAN": "cycle"}), \
                 patch.object(sys, "argv", ["ci_pr_suite.py", "--shard", shard]), \
                 patch.object(ci_pr_suite, "targets", return_value=FULL), \
                 patch.object(ci_pr_suite.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as run:
                self.assertEqual(ci_pr_suite.main(), 0)
                targets = set()
                for call in run.call_args_list:
                    argv = call.args[0]
                    self.assertEqual(argv[argv.index("--retries") + 1], "0")
                    targets.update(argv[i+1] for i, arg in enumerate(argv) if arg == "--test")
                self.assertTrue(targets)
                seen.append(targets)
                run.return_value.returncode = 17
                self.assertEqual(ci_pr_suite.main(), 17)
        self.assertFalse(seen[0] & seen[1])
        self.assertEqual(seen[0] | seen[1], set(plan.selected_targets(FULL, "cycle")))

    def test_observation_exposes_missed_failures(self):
        summary = {"failed_cases": [{"id": "e2e_v0878_security_tests::test_v0878_source_rls_uses_stream_owner"}],
                   "retried_cases": [{"id": "e2e_scheduler_tests::other"}], "verdict": "failed"}
        result = ci_plan_audit.audit("cycle", summary)
        self.assertFalse(result["complete"])
        self.assertEqual(result["missed"], ["e2e_scheduler_tests::other"])
        self.assertEqual(ci_plan_audit.audit("scheduler", summary)["missed"], [])

    def test_metrics_paginate_and_keep_failure_links(self):
        run = {"id": 1, "run_attempt": 1, "name": "CI", "status": "completed", "head_sha": "abc",
               "created_at": "2026-01-01T00:00:00Z", "event": "merge_group",
               "conclusion": "failure", "html_url": "fixture"}
        job = {"name": "first", "created_at": run["created_at"], "started_at": "2026-01-01T00:01:00Z",
               "completed_at": "2026-01-01T00:03:00Z", "conclusion": "failure"}
        with patch.object(ci_queue_report, "api", side_effect=[
            {"workflow_runs": [run]}, {"total_count": 2, "jobs": [job]},
            {"total_count": 2, "jobs": [{"name": "second", "conclusion": "skipped"}]},
        ]):
            result = list(ci_queue_report.completed("ci.yml", "merge_group", 1))
            self.assertEqual(result[0]["execution_minutes"], 2)
            self.assertIn("[first](fixture)", ci_queue_report.render(result))
