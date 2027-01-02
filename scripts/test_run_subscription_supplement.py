import argparse
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import run_subscription_supplement as supplement
import run_release_subscription_scale as release


def report():
    samples = [
        {"round": i, "backend_pid": 123, "mutation_shape": "single_update", "changed_rows": 1, "snapshot_kind": "full", "snapshot_rows": 1000, "affected_identities": None, "source_mutation_ms": 1.0,
         "refresh_ms": 2.0, "commit_ms": 3.0, "source_wal_bytes": 4,
         "refresh_wal_bytes": 5, "merge_strategy": "explicit_dml",
         **{key: 0 for key in ("stream_sequential_tuples_returned", "stream_index_tuples_fetched", "source_sequential_tuples_returned", "source_index_tuples_fetched", "stream_heap_blks_read", "stream_heap_blks_hit", "stream_idx_blks_read", "stream_idx_blks_hit", "source_heap_blks_read", "source_heap_blks_hit", "source_idx_blks_read", "source_idx_blks_hit")}}
        for i in range(23)
    ]
    return {"postgres": "PostgreSQL 18.6", "pgvector": "1.0.0", "pg_trickle": "0.109.0", "runtime_image_id": "sha256:abc", "dimensions": 384,
            "pivot_layout": "spread", "batch_proof": False, "nested_plan_capture": False,
            "force_explicit_with_noop_trigger": True,
            "measurements": [{"initial_rows": 1000, "subscriptions": 10,
                              "actual_pivots": 1, "actual_predicates": 2,
                              "analyzed": True, "mutation_shape": "single_update", "samples": samples}]}


def args():
    return argparse.Namespace(pgvector="1.0.0", extension_version="0.109.0", image_id="sha256:abc", dimensions=384, rows=1000,
                              subscriptions=10, pivots=1, force_explicit=True,
                              statistics="analyzed", mutation="single_update", warmups=3, rounds=20)


def output(value):
    events = [
        {"type": "test", "name": release.SELECTED_TEST, "event": "started"},
        {"type": "test", "name": release.SELECTED_TEST, "event": "ok"},
        {"type": "suite", "event": "ok", "passed": 1, "failed": 0},
    ]
    return "\n".join([*(json.dumps(event) for event in events), release.REPORT_MARKER + json.dumps(value)])


class SupplementalTests(unittest.TestCase):
    def test_invocation_scopes_resource_sampling_to_its_e2e_run(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "package"
            package.mkdir()
            commit = "a" * 40
            digest = "b" * 64
            (package / "candidate-provenance.json").write_text(json.dumps({"payload_digest": digest}))
            out = root / "attempt"
            out.mkdir()
            (out / "latency-installed.json").write_text(json.dumps([{
                "candidate_commit": commit,
                "payload_digest": digest,
                "installed_payload_digest": digest,
            }]))
            sampler = mock.Mock(samples=1)
            invocation = args()
            invocation.image = "test:image"
            invocation.platform = "linux/amd64"
            invocation.package = package
            invocation.commit = commit
            with mock.patch.object(supplement, "DockerStatsSampler", return_value=sampler) as sampler_type, \
                    mock.patch.object(supplement.subprocess, "run", return_value=mock.Mock(returncode=0)) as run, \
                    mock.patch.object(supplement, "validate_resource_samples"), \
                    mock.patch.object(supplement, "parse_report", return_value=report()):
                supplement.invoke(invocation, out, False)

            run_id = run.call_args.kwargs["env"]["PGT_E2E_RUN_ID"]
            self.assertEqual(run_id, sampler_type.call_args.kwargs["run_id"])
            self.assertTrue(run_id.startswith("subscription-supplement-"))

    def test_reports_require_exact_samples_and_layout(self):
        data = report()
        self.assertEqual(supplement.parse_report(output(data), args(), False), data)
        for change in ("samples", "predicates", "layout", "nan", "image", "nonobject", "bool_round", "bool_snapshot"):
            broken = copy.deepcopy(data)
            if change == "samples":
                broken["measurements"][0]["samples"].pop()
            elif change == "predicates":
                broken["measurements"][0]["actual_predicates"] = 1
            elif change == "layout":
                broken["pivot_layout"] = "legacy"
            elif change == "image":
                broken["runtime_image_id"] = "sha256:other"
            elif change == "nonobject":
                broken["measurements"][0]["samples"][0] = None
            elif change == "bool_round":
                broken["measurements"][0]["samples"][0]["round"] = False
            elif change == "bool_snapshot":
                broken["measurements"][0]["samples"][0]["snapshot_rows"] = True
            else:
                broken["measurements"][0]["samples"][0]["refresh_ms"] = float("nan")
            with self.subTest(change=change), self.assertRaises(ValueError):
                supplement.parse_report(output(broken), args(), False)

    def test_batch_log_requires_pid_case_order_and_exact_counts(self):
        data = report()
        data["measurements"][0]["samples"] = [{"round": 0, "backend_pid": 123}]
        case = "rows=1000 subscriptions=10 analyzed=true round=0"
        start = f"2026-12-14 [123] LOG:  PGVECTOR_SUB_START {case}\n"
        batch = "2026-12-14 [123] DEBUG:  pg_trickle: distance batch evaluated 2 predicates using 1 pivots\n"
        end = f"2026-12-14 [123] LOG:  PGVECTOR_SUB_END {case}\n"
        supplement.validate_batch_log(start + batch + end, data)
        for broken in (start + end, batch + start + end, start + batch.replace("[123]", "[124]") + end,
                       start + batch.replace("2 predicates", "3 predicates") + end,
                       start + batch + batch + end, start + start + batch + end,
                       start + batch.replace("DEBUG:", "STATEMENT:") + end):
            with self.subTest(log=broken), self.assertRaises(ValueError):
                supplement.validate_batch_log(broken, data)

    def test_single_predicate_cannot_claim_batch_proof(self):
        data = report()
        data["measurements"][0]["actual_predicates"] = 1
        with self.assertRaisesRegex(ValueError, "single-predicate"):
            supplement.validate_batch_log("", data)

    def test_percentiles_report_observed_nearest_rank(self):
        self.assertEqual(supplement.percentile(list(range(1, 21)), .95), 19)
        self.assertEqual(supplement.percentile(list(range(1, 21)), .99), 20)

    def test_resource_samples_require_the_attested_container_and_reject_interference(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stats.jsonl"
            observations = [{"server": {"container_id": "abcdef1234567890"}}]
            sample = {
                "container_id": "abcdef123456",
                "sampled_at_utc": "2026-12-17T18:00:00+00:00",
                "stats": json.dumps({"CPUPerc": "1.25%", "MemUsage": "64MiB / 8GiB"}),
                "status": "sample",
            }
            path.write_text(json.dumps(sample) + "\n")
            supplement.validate_resource_samples(path, observations)
            for content in (
                "",
                json.dumps({**sample, "container_id": "foreign"}),
                path.read_text() + json.dumps({**sample, "container_id": "foreign"}),
                json.dumps({**sample, "stats": ""}),
                json.dumps({**sample, "stats": "{}"}),
            ):
                path.write_text(content)
                with self.assertRaises(ValueError):
                    supplement.validate_resource_samples(path, observations)

    def test_runtime_failure_leaves_failed_evidence(self):
        with tempfile.TemporaryDirectory(dir=supplement.ROOT) as directory:
            root = Path(directory)
            package = root / "package"
            package.mkdir()
            (package / "candidate-provenance.json").write_text(json.dumps({"extension_version": "0.109.0", "payload_digest": "x"}))
            destination = root / "attempt"
            argv = ["runner", "--output", str(destination), "--image", "test:image", "--package", str(package),
                    "--commit", "a" * 40, "--pgvector", "1.0.0", "--rows", "1000", "--subscriptions", "10",
                    "--pivots", "1", "--dimensions", "384", "--statistics", "analyzed"]
            identity = "sha256:" + "1" * 64 + " linux/amd64"
            vector_hash = "2" * 64 + "  /usr/lib/postgresql/18/lib/vector.so"
            with mock.patch("sys.argv", argv), mock.patch.object(supplement.subprocess, "check_output", side_effect=[identity, vector_hash]), \
                    mock.patch.object(supplement.subprocess, "run"), mock.patch.object(supplement.release, "host_info", return_value={}), \
                    mock.patch.object(supplement, "invoke", side_effect=RuntimeError("failed sample")):
                self.assertEqual(supplement.main(), 1)
            evidence = json.loads((destination / "metadata.json").read_text())
            self.assertEqual(evidence["status"], "failed")
            self.assertIn("failed sample", evidence["error"])


if __name__ == "__main__":
    unittest.main()
