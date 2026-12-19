"""Synthetic integration tests for exploratory RAG evidence handling."""

import argparse
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks/pgvector"))
import run_exploratory_rag as runner


class ExploratoryRagTests(unittest.TestCase):
    def setUp(self):
        self.observation = {"kind": "exploratory-package-attestation", "release_qualification": False,
                            "candidate_commit": "a" * 40, "payload_digest": "b" * 64}
        self.args = argparse.Namespace(candidate_commit="a" * 40, candidate_archive=None,
                                       attest_container=None, package_sha256=None)

    def test_before_and_after_are_retained_on_success_and_failure(self):
        for outcome in ("success", "workload", "workload_after", "interrupt", "after", "changed", "before"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
                out = Path(directory) / "attempt"
                second = {**self.observation, "payload_digest": "c" * 64} if outcome == "changed" else self.observation
                responses = [ValueError("bad before")] if outcome == "before" else [self.observation,
                    ValueError("bad after") if outcome in ("after", "workload_after") else second]
                workload_effect = (KeyboardInterrupt("stop") if outcome == "interrupt" else
                                   RuntimeError("workload failed") if outcome in ("workload", "workload_after") else
                                   {"result_kind": "exploratory-package-measurement", "release_qualification": False})
                with mock.patch.object(runner.worker, "psql", return_value='{"system_identifier":"1","postmaster_start_epoch":"2"}'), \
                        mock.patch.object(runner.exploratory_attestation, "attest", side_effect=responses), \
                        mock.patch.object(runner.batches, "_run", side_effect=workload_effect if isinstance(workload_effect, BaseException) else None,
                                          return_value=workload_effect) as workload:
                    if outcome == "success":
                        result = runner.run_case(self.args, {}, out)
                        self.assertFalse(result["release_qualification"])
                    else:
                        with self.assertRaises(KeyboardInterrupt if outcome == "interrupt" else (RuntimeError if outcome in ("workload", "workload_after") else ValueError)):
                            runner.run_case(self.args, {}, out)
                    if outcome == "before":
                        workload.assert_not_called()
                before = json.loads((out / "attestation-before.json").read_text())
                after = json.loads((out / "attestation-after.json").read_text())
                checkpoint = json.loads((out / "checkpoint.json").read_text())
                self.assertEqual(before["status"], "failed" if outcome == "before" else "verified")
                self.assertEqual(after["status"], "not-run" if outcome == "before" else "failed" if outcome in ("after", "workload_after") else "verified")
                self.assertEqual(checkpoint["status"], "complete" if outcome == "success" else "failed")

    def test_existing_attempt_is_never_replaced(self):
        with tempfile.TemporaryDirectory(dir=runner.ROOT) as directory:
            out = Path(directory) / "attempt"
            out.mkdir()
            (out / "first.txt").write_text("original")
            with mock.patch.object(runner.exploratory_attestation, "attest") as attest:
                with self.assertRaises(FileExistsError):
                    runner.run_case(self.args, {}, out)
            attest.assert_not_called()
            self.assertEqual((out / "first.txt").read_text(), "original")

    def test_release_and_exploratory_inputs_cannot_be_mixed(self):
        conflicting = argparse.Namespace(candidate_commit="a" * 40, candidate_archive="release.tar.gz",
                                         attest_container="db", package_sha256="c" * 64)
        with mock.patch.object(runner.batches, "database_metadata") as database:
            with self.assertRaisesRegex(ValueError, "conflicting"):
                runner.batches._run(conflicting, runner.batches.CheckpointWriter(None), self.observation)
        database.assert_not_called()

    def test_database_version_must_match_the_verified_image(self):
        version = runner.batches.attestation.PACKAGE_VERSION
        observation = {**self.observation, "pgvector_version": "0.8.7",
                       "package_provenance": {"extension_version": version}}
        metadata = {"occupied": False, "pg_trickle": version, "pgvector": "1.0.0", "postgres": "18.6"}
        with mock.patch.object(runner.batches, "database_metadata", return_value=metadata):
            with self.assertRaisesRegex(ValueError, "versions do not match"):
                runner.batches._run(self.args, runner.batches.CheckpointWriter(None), observation)

    def test_stale_extension_is_rejected_even_when_attestation_matches_database(self):
        observation = {**self.observation, "pgvector_version": "0.8.7",
                       "package_provenance": {"extension_version": "0.0.0"}}
        metadata = {"occupied": False, "pg_trickle": "0.0.0", "pgvector": "0.8.7", "postgres": "18.6"}
        with mock.patch.object(runner.batches, "database_metadata", return_value=metadata):
            with self.assertRaisesRegex(ValueError, "expected pg_trickle"):
                runner.batches._run(self.args, runner.batches.CheckpointWriter(None), observation)


if __name__ == "__main__":
    unittest.main()
