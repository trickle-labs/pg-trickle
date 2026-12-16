"""Fail-closed checks for retained exploratory RAG coordinate evidence."""

import json
import tempfile
import unittest
from pathlib import Path

from check_exploratory_rag_matrix import check_matrix
from plan_exploratory_rag_matrix import plan


HARNESS = "a" * 40
BASELINE = "b" * 40
CANDIDATE = "c" * 40
RUN_ID = "123"
RUN_ATTEMPT = "1"
VERSION = "0.8.7"
ROWS = 10_000
DIMENSIONS = 384


def write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def write_metadata(path: Path, values: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{key}={value}\n" for key, value in values.items()), encoding="utf-8")


def make_artifact(root: Path, coordinate=(VERSION, ROWS, DIMENSIONS), candidate_payload="e") -> Path:
    version, rows, dimensions = coordinate
    artifact = root / f"exploratory-rag-{RUN_ID}-{RUN_ATTEMPT}-{version}-{rows}-{dimensions}"
    write_metadata(artifact / "job.txt", {
        "run_id": RUN_ID, "run_attempt": RUN_ATTEMPT, "job_status": "success",
        "pgvector": version, "rows": str(rows), "dimensions": str(dimensions),
        "harness": HARNESS, "baseline": BASELINE, "candidate": CANDIDATE,
    })
    write_metadata(artifact / "revisions.txt", {
        "harness": HARNESS, "baseline": BASELINE, "candidate": CANDIDATE,
    })
    pair = artifact / "pair"
    side_records = []
    prepared = {}
    for side, commit, image_letter, payload_letter in (
        ("baseline", BASELINE, "1", "d"), ("candidate", CANDIDATE, "2", candidate_payload),
    ):
        image_id = "sha256:" + image_letter * 64
        payload_digest = payload_letter * 64
        side_records.append({"side": side, "commit": commit, "status": "prepared", "image_id": image_id})
        write_json(pair / side / "build/status.json", {
            "status": "built", "kind": "exploratory-source-build", "release_qualification": False,
            "source_commit": commit, "harness_commit": HARNESS, "run_id": RUN_ID,
            "run_attempt": RUN_ATTEMPT, "payload_digest": payload_digest,
        })
        write_json(pair / side / "image.json", {
            "status": "verified", "image_id": image_id, "payload_digest": payload_digest,
        })
        prepared[side] = (commit, image_id, payload_digest)

    attempts = []
    for sequence, side in enumerate(("baseline", "candidate", "candidate", "baseline"), 1):
        commit, image_id, digest = prepared[side]
        directory = f"measurements/{sequence:02d}-{side}"
        observation = {
            "kind": "exploratory-package-attestation", "release_qualification": False,
            "candidate_commit": commit, "payload_digest": digest,
            "package_provenance": {"payload_digest": digest}, "image_id": image_id,
            "pgvector_version": version,
        }
        measurement = pair / directory / "measurement"
        write_json(pair / directory / "cleanup.json", {"errors": []})
        (pair / directory / "docker-stats.jsonl").parent.mkdir(parents=True, exist_ok=True)
        (pair / directory / "docker-stats.jsonl").write_text('{"stats":{"cpu":1}}\n', encoding="utf-8")
        write_json(measurement / "attestation-before.json", {"status": "verified", "observation": observation})
        write_json(measurement / "attestation-after.json", {"status": "verified", "observation": observation})
        write_json(measurement / "checkpoint.json", {
            "status": "complete", "release_qualification": False,
            "result_kind": "exploratory-package-measurement", "candidate_commit": commit,
            "rows": rows, "dimensions": dimensions, "samples": [{}, {}, {}],
            "package_payload_digest": digest, "attestation": observation,
            "final_attestation": observation,
        })
        attempts.append({"sequence": sequence, "side": side, "status": "complete", "directory": directory})
    write_json(pair / "status.json", {
        "status": "complete", "kind": "exploratory-rag-pair", "release_qualification": False,
        "harness_commit": HARNESS, "pgvector": version, "rows": rows, "dimensions": dimensions,
        "github_run_id": RUN_ID, "github_run_attempt": RUN_ATTEMPT,
        "sides": side_records, "attempts": attempts,
    })
    return artifact


class ExploratoryRagMatrixTests(unittest.TestCase):
    def check(self, root: Path, *, mode="single", coordinates=None, result="success"):
        coordinates = coordinates or [{"pgvector": VERSION, "rows": ROWS, "dimensions": DIMENSIONS}]
        return check_matrix(root, mode, HARNESS, BASELINE, CANDIDATE, coordinates,
                            result, RUN_ID, RUN_ATTEMPT)

    def test_accepts_complete_single_coordinate_with_four_attested_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            make_artifact(root)
            summary = self.check(root)
        self.assertEqual(summary["status"], "complete")
        self.assertEqual(len(summary["coordinates"]), 1)

    def test_rejects_missing_coordinate_in_full_matrix(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            make_artifact(root)
            coordinates = plan(f"exploratory-rag-matrix|{HARNESS}|{BASELINE}|{CANDIDATE}", HARNESS)["coordinates"]
            summary = self.check(root, mode="matrix", coordinates=coordinates)
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(len(summary["coordinates"]), 12)
        self.assertEqual(sum(cell["status"] == "complete" for cell in summary["coordinates"]), 1)

    def test_rejects_different_package_payloads_across_coordinates(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            coordinates = plan(f"exploratory-rag-matrix|{HARNESS}|{BASELINE}|{CANDIDATE}", HARNESS)["coordinates"]
            make_artifact(root)
            make_artifact(root, ("1.0.0", ROWS, DIMENSIONS), candidate_payload="f")
            summary = self.check(root, mode="matrix", coordinates=coordinates)
        self.assertTrue(any("candidate package payload differs across coordinates" in error
                            for error in summary["errors"]))

    def test_rejects_failed_shard_even_if_artifact_is_present(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifact = make_artifact(root)
            job = (artifact / "job.txt").read_text(encoding="utf-8").replace("job_status=success", "job_status=failure")
            (artifact / "job.txt").write_text(job, encoding="utf-8")
            summary = self.check(root)
        self.assertEqual(summary["status"], "failed")
        self.assertIn("hosted job metadata", summary["coordinates"][0]["error"])

    def test_rejects_unexpected_artifact_entry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            make_artifact(root)
            (root / "unexpected-coordinate").mkdir()
            summary = self.check(root)
        self.assertEqual(summary["status"], "failed")
        self.assertTrue(any("unexpected artifact entry" in error for error in summary["errors"]))

    def test_rejects_unsuccessful_shard_job_result(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            make_artifact(root)
            summary = self.check(root, result="failure")
        self.assertEqual(summary["status"], "failed")
        self.assertTrue(any("coordinate jobs concluded failure" in error for error in summary["errors"]))

    def test_rejects_incomplete_abba_sequence_without_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifact = make_artifact(root)
            status_path = artifact / "pair/status.json"
            status = json.loads(status_path.read_text(encoding="utf-8"))
            status["attempts"][2]["status"] = "failed"
            status["attempts"][3]["status"] = "not_run"
            write_json(status_path, status)
            summary = self.check(root)
        self.assertEqual(summary["status"], "failed")
        self.assertIn("attempt 3", summary["coordinates"][0]["error"])


if __name__ == "__main__":
    unittest.main()
