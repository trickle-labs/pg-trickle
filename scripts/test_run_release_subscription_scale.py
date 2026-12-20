import gzip
import json
import os
import tempfile
import unittest
from unittest import mock

import run_release_subscription_scale as scale


def report(
    rows: int,
    subscriptions: int,
    analyzed: bool,
    dimensions: int = 384,
    pivots: int = 1,
    force_explicit: bool = True,
    mutation_shape: str = "single_update",
    pgvector: str = "1.0.0",
) -> dict:
    return {
        "pg_trickle": scale.PACKAGE_VERSION,
        "pgvector": pgvector,
        "postgres": "PostgreSQL 18.6 on x86_64-pc-linux-gnu",
        "dimensions": dimensions,
        "distinct_pivots": pivots,
        "force_explicit_with_noop_trigger": force_explicit,
        "nested_plan_capture": False,
        "measurements": [
            {
                "initial_rows": rows,
                "subscriptions": subscriptions,
                "analyzed": analyzed,
                "mutation_shape": mutation_shape,
                "samples": [
                    {
                        "mutation_shape": mutation_shape,
                        "changed_rows": {
                            "single_update": 1,
                            "small_batch": scale.BATCH_ROWS,
                            "repeated_updates_delete": 2,
                        }[mutation_shape],
                        "source_mutation_ms": 0.2,
                        "source_wal_bytes": 10,
                        "merge_strategy": "explicit_dml" if force_explicit else "delete_insert",
                        "refresh_ms": 1.0,
                        "commit_ms": 0.1,
                        "refresh_wal_bytes": 20,
                        "stream_sequential_tuples_returned": 0,
                        "stream_index_tuples_fetched": 1,
                        "source_sequential_tuples_returned": 0,
                        "source_index_tuples_fetched": 1,
                        "stream_heap_blks_read": 0,
                        "stream_heap_blks_hit": 1,
                        "stream_idx_blks_read": 0,
                        "stream_idx_blks_hit": 1,
                        "source_heap_blks_read": 0,
                        "source_heap_blks_hit": 1,
                        "source_idx_blks_read": 0,
                        "source_idx_blks_hit": 1,
                    }
                ],
            }
        ],
    }


class SubscriptionScaleTests(unittest.TestCase):
    def test_release_run_pins_legacy_layout_and_disables_batch_proof(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            env = {"PGS_RELEASE_MEASUREMENT_JSON": str(scale.Path(directory) / "result.json"),
                   "PGVECTOR_SUB_PIVOT_LAYOUT": "spread", "PGVECTOR_SUB_BATCH_PROOF": "1",
                   "PGT_RELEASE_NEXTEST_RETRIES": "2"}
            with mock.patch.dict(os.environ, env), mock.patch.object(scale, "SubscriptionStatsSampler"), \
                    mock.patch.object(scale.subprocess, "Popen", side_effect=RuntimeError("stop")) as run:
                with self.assertRaisesRegex(RuntimeError, "stop"):
                    scale.run_case(384, 1000, 10, "analyzed", False, 1, None)
            self.assertEqual(run.call_args.kwargs["env"]["PGVECTOR_SUB_PIVOT_LAYOUT"], "legacy")
            self.assertEqual(run.call_args.kwargs["env"]["PGVECTOR_SUB_BATCH_PROOF"], "0")
            self.assertEqual(run.call_args.kwargs["env"]["PGT_RELEASE_NEXTEST_RETRIES"], "0")

    def test_existing_case_evidence_stops_before_child(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            root = scale.Path(directory)
            measurement = root / "result.json"
            stem = scale.case_evidence_stem(384, 1000, 10, "analyzed", False, "single_update")
            plan = root / "plan.log"
            paths = [root / f"{stem}.log", root / f"{stem}-docker-stats.jsonl", plan,
                     root / "plan.log.gz"]
            for path in paths:
                with self.subTest(path=path):
                    path.write_text("first attempt", encoding="utf-8")
                    with mock.patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}), \
                            mock.patch.object(scale.subprocess, "Popen") as child:
                        with self.assertRaises(FileExistsError):
                            scale.run_case(384, 1000, 10, "analyzed", False, 1, plan)
                    child.assert_not_called()
                    self.assertEqual(path.read_text(encoding="utf-8"), "first attempt")
                    path.unlink()

    def test_existing_measurement_is_not_replaced(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            path = scale.Path(directory) / "result.json"
            path.write_text("first attempt", encoding="utf-8")
            env = {"PGS_RELEASE_MEASUREMENT_JSON": str(path),
                   "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
            with mock.patch.dict(os.environ, env), mock.patch.object(scale, "run_case") as case:
                self.assertEqual(scale.main(), 1)
            case.assert_not_called()
            self.assertEqual(path.read_text(encoding="utf-8"), "first attempt")

    def test_symlink_evidence_collisions_are_not_followed(self):
        for dangling in (False, True):
            for kind in ("measurement", "log", "stats", "plan", "archive"):
                with self.subTest(dangling=dangling, kind=kind), tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
                    root = scale.Path(directory)
                    measurement = root / "result.json"
                    stem = scale.case_evidence_stem(384, 1000, 10, "analyzed", False, "single_update")
                    plan = root / "plan.log"
                    paths = {"measurement": measurement, "log": root / f"{stem}.log",
                             "stats": root / f"{stem}-docker-stats.jsonl", "plan": plan,
                             "archive": root / "plan.log.gz"}
                    target = root / "target"
                    if not dangling:
                        target.write_text("previous", encoding="utf-8")
                    paths[kind].symlink_to(target)
                    env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                           "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
                    with mock.patch.dict(os.environ, env), mock.patch.object(scale.subprocess, "Popen") as child:
                        if kind == "measurement":
                            self.assertEqual(scale.main(), 1)
                            with self.assertRaises(FileExistsError):
                                scale.run_case(384, 1000, 10, "analyzed", False, 1, None)
                        else:
                            with self.assertRaises(FileExistsError):
                                scale.run_case(384, 1000, 10, "analyzed", False, 1, plan)
                    child.assert_not_called()
                    self.assertTrue(paths[kind].is_symlink())
                    self.assertEqual(paths[kind].readlink(), target)
                    if dangling:
                        self.assertFalse(target.exists())
                    else:
                        self.assertEqual(target.read_text(encoding="utf-8"), "previous")

    def test_partial_output_survives_interruption(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            root = scale.Path(directory)
            measurement = root / "result.json"
            stem = scale.case_evidence_stem(384, 1000, 10, "analyzed", False, "single_update")
            process = mock.Mock()
            process.stdout.read1.side_effect = [b"partial line", KeyboardInterrupt()]
            process.poll.return_value = None
            with mock.patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}), \
                    mock.patch.object(scale, "SubscriptionStatsSampler"), \
                    mock.patch.object(scale.subprocess, "Popen", return_value=process):
                with self.assertRaises(KeyboardInterrupt):
                    scale.run_case(384, 1000, 10, "analyzed", False, 1, None)
            self.assertEqual((root / f"{stem}.log").read_text(encoding="utf-8"), "partial line")
            process.terminate.assert_called_once()
            process.wait.assert_called_once_with(timeout=10)

    def test_interruption_kills_child_after_termination_timeout(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            measurement = scale.Path(directory) / "result.json"
            process = mock.Mock()
            process.stdout.read1.side_effect = KeyboardInterrupt()
            process.poll.return_value = None
            process.wait.side_effect = [scale.subprocess.TimeoutExpired("workload", 10), 0]
            with mock.patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}), \
                    mock.patch.object(scale, "SubscriptionStatsSampler"), \
                    mock.patch.object(scale.subprocess, "Popen", return_value=process):
                with self.assertRaises(KeyboardInterrupt):
                    scale.run_case(384, 1000, 10, "analyzed", False, 1, None)
            process.terminate.assert_called_once()
            process.kill.assert_called_once()
            self.assertEqual(process.wait.call_args_list, [mock.call(timeout=10), mock.call(timeout=10)])

    def test_failed_cases_attach_only_new_evidence(self):
        class Sampler:
            def __init__(self, path):
                self.path = path
                self.samples = 1
                self.created = False

            def start(self):
                self.path.write_text("stats", encoding="utf-8")
                self.created = True

            def stop(self):
                pass

        for extra in (False, True):
            for collision in (False, True):
                with self.subTest(extra=extra, collision=collision), tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
                    root = scale.Path(directory)
                    measurement = root / "result.json"
                    shape = "small_batch" if extra else "single_update"
                    stem = scale.case_evidence_stem(384, 100_000, 10, "analyzed", False, shape)
                    log = root / f"{stem}.log"
                    stats = root / f"{stem}-docker-stats.jsonl"
                    if collision:
                        stats.write_text("previous", encoding="utf-8")
                    process = mock.Mock()
                    process.stdout.read1.side_effect = [b"first attempt output", b""]
                    process.wait.return_value = 1
                    env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                           "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
                    groups = () if extra else ((384, (100_000,), ("analyzed",), False, (10,)),)
                    shapes = ("small_batch",) if extra else ()
                    with mock.patch.dict(os.environ, env), mock.patch.object(scale, "CASE_GROUPS", groups), \
                            mock.patch.object(scale, "EXTRA_MUTATION_SHAPES", shapes), \
                            mock.patch.object(scale, "PLAN_CASES", set()), \
                            mock.patch.object(scale, "SubscriptionStatsSampler", Sampler), \
                            mock.patch.object(scale.subprocess, "Popen", return_value=process) as child:
                        self.assertEqual(scale.main(), 1)
                    result = json.loads(measurement.read_text(encoding="utf-8"))
                    self.assertEqual(result["status"], "failed")
                    if collision:
                        child.assert_not_called()
                        self.assertEqual(result["raw_evidence_files"], [])
                        self.assertEqual(stats.read_text(encoding="utf-8"), "previous")
                    else:
                        self.assertCountEqual(result["raw_evidence_files"], [
                            log.relative_to(scale.ROOT).as_posix(), stats.relative_to(scale.ROOT).as_posix()])
                        self.assertEqual(log.read_bytes(), b"first attempt output")
                        self.assertEqual(stats.read_text(encoding="utf-8"), "stats")

    def test_plan_failure_retains_completed_case_and_raw_plan(self):
        for operation, interrupted in (("validate_plan_log", False), ("archive_plan_log", False),
                                       ("archive_plan_log", True)):
            with self.subTest(operation=operation, interrupted=interrupted), tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
                root = scale.Path(directory)
                measurement = root / "result.json"
                log = root / "case.log"
                stats = root / "stats.jsonl"
                plan = root / "subscription-scale-384-100000-10-analyzed-trigger-free.log"
                control_paths = [root / f"resource-{phase}.json" for phase in ("target", "ready", "finish", "complete")]

                def completed_case(*args, **kwargs):
                    log.write_text("case output", encoding="utf-8")
                    stats.write_text("stats", encoding="utf-8")
                    plan.write_text("raw plan", encoding="utf-8")
                    for path in control_paths:
                        path.write_text("{}", encoding="utf-8")
                    return {"postgres": "PostgreSQL 18.6", "log_file": log.relative_to(scale.ROOT).as_posix(),
                            "resource_file": stats.relative_to(scale.ROOT).as_posix(),
                            "resource_control_files": [
                                path.relative_to(scale.ROOT).as_posix() for path in control_paths
                            ]}

                env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                       "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
                group = ((384, (100_000,), ("analyzed",), False, (10,)),)
                case_id = (384, 100_000, 10, "analyzed", False)
                with mock.patch.dict(os.environ, env), mock.patch.object(scale, "CASE_GROUPS", group), \
                        mock.patch.object(scale, "PLAN_CASES", {case_id}), \
                        mock.patch.object(scale, "run_case_with_failure_evidence", side_effect=completed_case), \
                        mock.patch.object(scale, "validate_plan_log") as validate, \
                        mock.patch.object(scale, "archive_plan_log") as archive:
                    (validate if operation == "validate_plan_log" else archive).side_effect = (
                        KeyboardInterrupt() if interrupted else ValueError("bad plan")
                    )
                    if interrupted:
                        with self.assertRaises(KeyboardInterrupt):
                            scale.main()
                    else:
                        self.assertEqual(scale.main(), 1)
                result = json.loads(measurement.read_text(encoding="utf-8"))
                self.assertEqual(result["status"], "failed")
                self.assertCountEqual(
                    result["raw_evidence_files"],
                    [path.relative_to(scale.ROOT).as_posix() for path in (log, stats, plan)]
                    + [path.relative_to(scale.ROOT).as_posix() for path in control_paths],
                )
                self.assertEqual(plan.read_text(encoding="utf-8"), "raw plan")

    def test_plan_collision_is_not_attached(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            root = scale.Path(directory)
            measurement = root / "result.json"
            plan = root / "subscription-scale-384-100000-10-analyzed-trigger-free.log"
            plan.write_text("previous", encoding="utf-8")
            env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                   "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
            group = ((384, (100_000,), ("analyzed",), False, (10,)),)
            with mock.patch.dict(os.environ, env), mock.patch.object(scale, "CASE_GROUPS", group), \
                    mock.patch.object(scale, "PLAN_CASES", {(384, 100_000, 10, "analyzed", False)}), \
                    mock.patch.object(scale, "run_case_with_failure_evidence") as case:
                self.assertEqual(scale.main(), 1)
            case.assert_not_called()
            self.assertEqual(json.loads(measurement.read_text(encoding="utf-8"))["raw_evidence_files"], [])
            self.assertEqual(plan.read_text(encoding="utf-8"), "previous")

    def test_failed_case_with_archive_failure_attaches_raw_plan(self):
        class Sampler:
            def __init__(self, path):
                self.path = path
                self.created = False

            def start(self):
                self.path.write_text("stats", encoding="utf-8")
                self.created = True

            def stop(self):
                pass

        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            root = scale.Path(directory)
            measurement = root / "result.json"
            plan = root / "subscription-scale-384-100000-10-analyzed-trigger-free.log"
            process = mock.Mock()
            process.stdout.read1.side_effect = [b"partial case output", b""]
            process.wait.return_value = 1

            def start_child(*args, **kwargs):
                plan.write_text("partial plan", encoding="utf-8")
                return process

            env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                   "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
            group = ((384, (100_000,), ("analyzed",), False, (10,)),)
            with mock.patch.dict(os.environ, env), mock.patch.object(scale, "CASE_GROUPS", group), \
                    mock.patch.object(scale, "PLAN_CASES", {(384, 100_000, 10, "analyzed", False)}), \
                    mock.patch.object(scale, "SubscriptionStatsSampler", Sampler), \
                    mock.patch.object(scale.subprocess, "Popen", side_effect=start_child), \
                    mock.patch.object(scale, "archive_plan_log", side_effect=OSError("archive failed")):
                self.assertEqual(scale.main(), 1)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(result["status"], "failed")
            self.assertIn(plan.relative_to(scale.ROOT).as_posix(), result["raw_evidence_files"])
            self.assertEqual(len(result["raw_evidence_files"]), 3)
            self.assertEqual(plan.read_text(encoding="utf-8"), "partial plan")

    def test_interruption_and_sampler_start_failure_record_owned_files(self):
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted), tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
                root = scale.Path(directory)
                measurement = root / "result.json"
                stem = scale.case_evidence_stem(384, 100_000, 10, "analyzed", False, "single_update")
                log = root / f"{stem}.log"
                stats = root / f"{stem}-docker-stats.jsonl"
                env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                       "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
                group = ((384, (100_000,), ("analyzed",), False, (10,)),)
                process = mock.Mock()
                process.stdout.read1.side_effect = [b"partial", KeyboardInterrupt()]
                process.poll.return_value = None
                start_effect = None if interrupted else RuntimeError("thread start failed")
                with mock.patch.dict(os.environ, env), mock.patch.object(scale, "CASE_GROUPS", group), \
                        mock.patch.object(scale, "PLAN_CASES", set()), \
                        mock.patch("threading.Thread.start", side_effect=start_effect), \
                        mock.patch.object(scale.subprocess, "Popen", return_value=process) as child:
                    if interrupted:
                        with self.assertRaises(KeyboardInterrupt):
                            scale.main()
                    else:
                        self.assertEqual(scale.main(), 1)
                        child.assert_not_called()
                result = json.loads(measurement.read_text(encoding="utf-8"))
                self.assertEqual(result["status"], "failed")
                self.assertCountEqual(result["raw_evidence_files"], [
                    path.relative_to(scale.ROOT).as_posix() for path in (log, stats)])
                self.assertEqual(log.read_bytes(), b"partial" if interrupted else b"")

    def test_sampler_start_interruption_stops_sampler_and_preserves_exception(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            root = scale.Path(directory)
            measurement = root / "result.json"
            env = {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                   "PGT_RELEASE_CANDIDATE_COMMIT": "candidate", "PGT_RELEASE_ARTIFACT_SHA256": "digest"}
            group = ((384, (100_000,), ("analyzed",), False, (10,)),)

            def interrupted_start(sampler):
                sampler.path.touch(exist_ok=False)
                sampler.created = True
                raise KeyboardInterrupt("original interruption")

            with mock.patch.dict(os.environ, env), mock.patch.object(scale, "CASE_GROUPS", group), \
                    mock.patch.object(scale, "PLAN_CASES", set()), \
                    mock.patch.object(scale.SubscriptionStatsSampler, "start", interrupted_start), \
                    mock.patch.object(scale.SubscriptionStatsSampler, "stop", side_effect=RuntimeError("stop failed")) as stop, \
                    mock.patch.object(scale.subprocess, "Popen") as child:
                with self.assertRaisesRegex(KeyboardInterrupt, "original interruption"):
                    scale.main()
            stop.assert_called_once()
            child.assert_not_called()
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(result["status"], "failed")
            self.assertEqual(len(result["raw_evidence_files"]), 2)
            self.assertTrue(any(path.endswith("-docker-stats.jsonl") for path in result["raw_evidence_files"]))

    def test_selected_case_execution_requires_one_success(self):
        selected = {"type": "test", "name": scale.SELECTED_TEST}
        started = dict(selected, event="started")
        passed = dict(selected, event="ok")
        ignored = {"type": "test", "event": "ignored", "name": "unrelated"}
        summary = {"type": "suite", "event": "ok", "passed": 1, "failed": 0, "ignored": 38}

        def output(*events):
            return "\n".join(json.dumps(event) for event in events)

        scale.validate_case_execution(output(started, ignored, passed, summary))
        for events in (
            (ignored, summary),
            (started, dict(selected, event="ignored"), summary),
            (started, dict(selected, event="failed"), summary),
            (started, passed, passed, summary),
            (started, passed),
            (started, passed, dict(summary, passed=0)),
            (started, passed, dict(summary, failed=1)),
            (started, passed, dict(summary, event="failed")),
        ):
            with self.subTest(events=events), self.assertRaises(ValueError):
                scale.validate_case_execution(output(*events))

    def test_matrix_evidence_paths_are_unique(self):
        stems = [
            scale.case_evidence_stem(dimensions, rows, count, statistics, force_explicit, "single_update")
            for dimensions, row_counts, statistics_values, force_explicit, counts in scale.CASE_GROUPS
            for rows in row_counts
            for statistics in statistics_values
            for count in counts
        ]
        stems.extend(
            scale.case_evidence_stem(384, 100_000, 10, "analyzed", False, shape)
            for shape in scale.EXTRA_MUTATION_SHAPES
        )
        self.assertEqual(len(stems), 42)
        self.assertEqual(len(set(stems)), len(stems))

    def test_parse_case_accepts_the_requested_measurement(self):
        data = report(100_000, 10, True)
        output = scale.REPORT_MARKER + json.dumps(data)
        self.assertEqual(scale.parse_case(output, 100_000, 10, True), data)

    def test_parse_case_rejects_a_different_extension_version(self):
        data = report(100_000, 10, True)
        data["pg_trickle"] = "0.109.0"
        output = scale.REPORT_MARKER + json.dumps(data)
        with self.assertRaisesRegex(ValueError, "unexpected package"):
            scale.parse_case(output, 100_000, 10, True)

    def test_parse_case_accepts_trigger_free_768_dimension_measurement(self):
        data = report(100_000, 1_000, True, dimensions=768, pivots=10, force_explicit=False)
        output = scale.REPORT_MARKER + json.dumps(data)
        self.assertEqual(
            scale.parse_case(
                output,
                100_000,
                1_000,
                True,
                dimensions=768,
                force_explicit=False,
                pivots=10,
            ),
            data,
        )

    def test_parse_case_accepts_small_batch_and_repeated_delete_shapes(self):
        for mutation_shape in scale.EXTRA_MUTATION_SHAPES:
            data = report(
                100_000, 10, True, force_explicit=False, mutation_shape=mutation_shape
            )
            output = scale.REPORT_MARKER + json.dumps(data)
            self.assertEqual(
                scale.parse_case(
                    output,
                    100_000,
                    10,
                    True,
                    force_explicit=False,
                    mutation_shape=mutation_shape,
                ),
                data,
            )

    def test_parse_case_rejects_wrong_scale_or_uncontrolled_merge(self):
        wrong_scale = report(100_000, 10, True)
        wrong_scale["measurements"][0]["initial_rows"] -= 1
        with self.assertRaisesRegex(ValueError, "does not match"):
            scale.parse_case(scale.REPORT_MARKER + json.dumps(wrong_scale), 100_000, 10, True)

        wrong_strategy = report(100_000, 10, True)
        wrong_strategy["measurements"][0]["samples"][0]["merge_strategy"] = "delete_insert"
        with self.assertRaisesRegex(ValueError, "controlled merge strategy"):
            scale.parse_case(scale.REPORT_MARKER + json.dumps(wrong_strategy), 100_000, 10, True)

    def test_parse_case_rejects_missing_tuple_counters(self):
        missing_counter = report(1_000, 10, False)
        del missing_counter["measurements"][0]["samples"][0]["source_index_tuples_fetched"]
        with self.assertRaisesRegex(ValueError, "source_index_tuples_fetched"):
            scale.parse_case(scale.REPORT_MARKER + json.dumps(missing_counter), 1_000, 10, False)

    def test_matrix_stops_at_100k_source_rows(self):
        self.assertEqual(scale.ROW_COUNTS, (1_000, 10_000, 100_000))
        self.assertEqual(scale.SUBSCRIPTIONS, (0, 1, 10, 100, 1_000))
        self.assertEqual(scale.DIMENSIONS, (384, 768))
        self.assertEqual(
            scale.CASE_GROUPS,
            (
                (384, scale.ROW_COUNTS, scale.STATISTICS, True, scale.SUBSCRIPTIONS),
                (384, (100_000,), ("analyzed",), False, scale.SUBSCRIPTIONS),
                (768, (100_000,), ("analyzed",), False, scale.SUBSCRIPTIONS),
            ),
        )
        self.assertEqual(
            sum(
                len(rows) * len(statistics) * len(subscriptions)
                for _, rows, statistics, _, subscriptions in scale.CASE_GROUPS
            ),
            40,
        )
        self.assertEqual(40 + len(scale.EXTRA_MUTATION_SHAPES), 42)

    def test_matrix_captures_same_strategy_plans_across_subscription_counts(self):
        expected = {
            (384, 100_000, 0, "unanalyzed", True),
            (384, 100_000, 1_000, "unanalyzed", True),
            *(
                (dimensions, 100_000, subscriptions, "analyzed", False)
                for dimensions in scale.DIMENSIONS
                for subscriptions in scale.SUBSCRIPTIONS
            ),
        }
        self.assertEqual(scale.PLAN_CASES, expected)
        self.assertTrue(scale.PLAN_CASES <= {
            (dimensions, rows, subscriptions, statistics, force_explicit)
            for dimensions, row_counts, statistics_values, force_explicit, subscriptions_values in scale.CASE_GROUPS
            for rows in row_counts
            for subscriptions in subscriptions_values
            for statistics in statistics_values
        })

    def test_trigger_free_controls_require_one_merge_strategy(self):
        cases = [
            {
                "dimensions": dimensions,
                "rows": 100_000,
                "statistics": "analyzed",
                "subscriptions": subscriptions,
                "force_explicit_with_noop_trigger": False,
                "report": {
                    "measurements": [
                        {
                            "samples": [
                                {
                                    "merge_strategy": "delete_insert"
                                    if subscriptions == 0
                                    else "explicit_dml"
                                }
                            ]
                        }
                    ]
                },
            }
            for dimensions in scale.DIMENSIONS
            for subscriptions in scale.SUBSCRIPTIONS
        ]
        cases.append(
            {
                "dimensions": 384,
                "rows": 100_000,
                "statistics": "analyzed",
                "subscriptions": 10,
                "force_explicit_with_noop_trigger": False,
                "mutation_shape": "repeated_updates_delete",
                "report": {
                    "measurements": [
                        {"samples": [{"merge_strategy": "delete_insert"}]}
                    ]
                },
            }
        )
        scale.validate_trigger_free_strategies(cases)
        cases[-2]["report"]["measurements"][0]["samples"][0]["merge_strategy"] = "delete_insert"
        with self.assertRaisesRegex(ValueError, "changed merge strategy"):
            scale.validate_trigger_free_strategies(cases)

    def test_parse_case_requires_the_declared_plan_capture(self):
        data = report(100_000, 10, False)
        data["nested_plan_capture"] = True
        output = scale.REPORT_MARKER + json.dumps(data)
        self.assertEqual(
            scale.parse_case(output, 100_000, 10, False, plan_capture=True), data
        )
        with self.assertRaisesRegex(ValueError, "plan-control"):
            scale.parse_case(output, 100_000, 10, False)

    def test_plan_log_requires_case_markers_and_an_explain_plan(self):
        case = "rows=100000 subscriptions=0 analyzed=false round=0"
        plan = (
            f"2026-11-18 18:11:32 UTC [1975] LOG:  PGVECTOR_SUB_START {case}\n"
            f"2026-11-18 18:11:32 UTC [1975] STATEMENT: DO $marker$ BEGIN RAISE LOG 'PGVECTOR_SUB_START {case}'; END; $marker$\n"
            '{"Plan":{"Node Type":"Seq Scan"}}\n'
            f"2026-11-18 18:11:39 UTC [1975] LOG:  PGVECTOR_SUB_END {case}\n"
            f"2026-11-18 18:11:39 UTC [1975] STATEMENT: DO $marker$ BEGIN RAISE LOG 'PGVECTOR_SUB_END {case}'; END; $marker$\n"
        )
        scale.validate_plan_log(plan, 100_000, 0, "unanalyzed")
        with self.assertRaisesRegex(ValueError, "case markers"):
            scale.validate_plan_log(plan.replace("PGVECTOR_SUB_END", "OTHER"), 100_000, 0, "unanalyzed")
        duplicate_start = plan.replace(
            f"LOG:  PGVECTOR_SUB_START {case}\n",
            f"LOG:  PGVECTOR_SUB_START {case}\nLOG:  PGVECTOR_SUB_START {case}\n",
        )
        with self.assertRaisesRegex(ValueError, "case markers"):
            scale.validate_plan_log(duplicate_start, 100_000, 0, "unanalyzed")
        with self.assertRaisesRegex(ValueError, "no auto_explain plan"):
            scale.validate_plan_log(
                plan.replace('{"Plan":{"Node Type":"Seq Scan"}}\n', ""),
                100_000,
                0,
                "unanalyzed",
            )

    def test_partial_plan_log_can_be_archived_without_success_markers(self):
        partial = "PGVECTOR_SUB_START rows=100000 subscriptions=1000 analyzed=false round=0\npartial"
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            path = scale.Path(directory) / "partial.log"
            path.write_text(partial, encoding="utf-8")
            result = {"raw_evidence_files": []}
            archived = scale.archive_plan_log(path, result)
            with gzip.open(scale.ROOT / archived, "rt", encoding="utf-8") as compressed:
                self.assertEqual(compressed.read(), partial)
            self.assertEqual(result["raw_evidence_files"], [archived])

    def test_existing_plan_archive_does_not_replace_either_copy(self):
        with tempfile.TemporaryDirectory(dir=scale.ROOT) as directory:
            path = scale.Path(directory) / "partial.log"
            archive = scale.Path(directory) / "partial.log.gz"
            path.write_text("partial", encoding="utf-8")
            archive.write_bytes(b"first attempt")
            with self.assertRaises(FileExistsError):
                scale.archive_plan_log(path, {"raw_evidence_files": []})
            self.assertEqual(path.read_text(encoding="utf-8"), "partial")
            self.assertEqual(archive.read_bytes(), b"first attempt")


if __name__ == "__main__":
    unittest.main()
