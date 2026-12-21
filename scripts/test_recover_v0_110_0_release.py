import copy
import hashlib
import json
import tempfile
import sys
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from scripts.recover_v0_110_0_release import (
    APPROVED_EVIDENCE_PATHS,
    artifact_for,
    approval_contract_sha256,
    derive_window_result,
    normalize_machine_case_count,
    recovery_manifest,
    read_docker_image_inspection,
    verify_maintainer_approval,
    verify_package_command,
    verify_recovery_run,
    verify_source_metadata,
    verify_evidence_only_revision,
    verify_zip,
)
from scripts.v0_110_0_release_gate import check_evidence_recovery_contract
from scripts.release_evidence import validate_executed_test_count
from scripts.run_release_suite import machine_case_attempts, machine_summary


FIXTURE = ROOT / "tests/fixtures/release-evidence/window-partition-matching-50746760657.zip"
MANIFEST_PATH = ROOT / "tests/release/v0.110.0-evidence-recovery.json"


def checksum(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class ReleaseEvidenceRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = recovery_manifest(MANIFEST_PATH)
        cls.suite = next(
            item for item in json.loads(
                (ROOT / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8")
            )["required_suites"] if item["id"] == "window-partition-matching"
        )
        with zipfile.ZipFile(FIXTURE) as archive:
            cls.result_bytes = archive.read("results/window-partition-matching.json")
            cls.log_bytes = archive.read("logs/window-partition-matching.log")
            cls.measurement_bytes = archive.read("raw/window-partition-matching.json")

    def manifest_for(self, result: bytes, log: bytes, measurement: bytes) -> dict:
        manifest = copy.deepcopy(self.manifest)
        window = artifact_for(manifest, "window-suite")
        window["result_sha256"] = checksum(result)
        window["log_sha256"] = checksum(log)
        window["measurement_sha256"] = checksum(measurement)
        return manifest

    def result_and_log(self) -> tuple[dict, str]:
        return json.loads(self.result_bytes), self.log_bytes.decode("utf-8")

    def test_original_artifact_replays_six_genuine_test_executions(self) -> None:
        original = json.loads(self.result_bytes)
        self.assertEqual(original["executed_tests"], 0)
        with self.assertRaisesRegex(ValueError, "executed_tests does not match"):
            validate_executed_test_count(original, self.suite, self.log_bytes.decode("utf-8"))

        recovered, count = derive_window_result(
            self.manifest, self.suite, self.result_bytes, self.log_bytes, self.measurement_bytes
        )
        attempts = machine_case_attempts(self.log_bytes.decode("utf-8"), self.suite["required_cases"])
        summary = machine_summary(self.log_bytes.decode("utf-8"))
        self.assertEqual(count, len(self.suite["required_cases"]))
        self.assertEqual(summary[:2], (len(self.suite["required_cases"]), 0))
        self.assertEqual(len(attempts), 1)
        self.assertEqual([case["status"] for case in attempts[0]], ["passed"] * len(self.suite["required_cases"]))
        self.assertEqual(recovered["executed_tests"], count)
        validate_executed_test_count(recovered, self.suite, self.log_bytes.decode("utf-8"))

    def test_missing_or_inconsistent_machine_results_fail_closed(self) -> None:
        result, _ = self.result_and_log()
        for log in (b"", b"not machine-readable\n"):
            with self.subTest(log=log[:40]), self.assertRaises((ValueError, UnicodeDecodeError)):
                manifest = self.manifest_for(self.result_bytes, log, self.measurement_bytes)
                derive_window_result(manifest, self.suite, self.result_bytes, log, self.measurement_bytes)

        log = self.log_bytes.decode("utf-8")
        failed_log = log.replace('"event":"ok"', '"event":"failed"', 1)
        self.assertNotEqual(failed_log, log)
        with self.assertRaisesRegex(ValueError, "structured outcomes differ"):
            derive_window_result(
                self.manifest_for(self.result_bytes, failed_log.encode(), self.measurement_bytes),
                self.suite, self.result_bytes, failed_log.encode(), self.measurement_bytes,
            )

    def test_missing_failed_skipped_ignored_and_duplicate_required_cases_are_rejected(self) -> None:
        original, log = self.result_and_log()
        for event in ("failed", "skipped", "ignored"):
            with self.subTest(event=event), self.assertRaisesRegex(ValueError, "non-passing"):
                changed = log.replace('"event":"ok"', f'"event":"{event}"', 1)
                changed_result = copy.deepcopy(original)
                changed_result["observed_cases"][0]["status"] = event
                changed_result["attempts"][0]["cases"] = changed_result["observed_cases"]
                changed_bytes = json.dumps(changed_result).encode()
                derive_window_result(
                    self.manifest_for(changed_bytes, changed.encode(), self.measurement_bytes),
                    self.suite, changed_bytes, changed.encode(), self.measurement_bytes,
                )

        missing = copy.deepcopy(original)
        missing["selected_cases"].pop()
        missing_bytes = json.dumps(missing).encode()
        with self.assertRaisesRegex(ValueError, "selected case set"):
            derive_window_result(
                self.manifest_for(missing_bytes, self.log_bytes, self.measurement_bytes),
                self.suite, missing_bytes, self.log_bytes, self.measurement_bytes,
            )

        duplicate = copy.deepcopy(original)
        duplicate["observed_cases"][-1] = duplicate["observed_cases"][0]
        duplicate["attempts"][0]["cases"] = duplicate["observed_cases"]
        duplicate_bytes = json.dumps(duplicate).encode()
        with self.assertRaisesRegex(ValueError, "missing or non-passing required cases"):
            derive_window_result(
                self.manifest_for(duplicate_bytes, self.log_bytes, self.measurement_bytes),
                self.suite, duplicate_bytes, self.log_bytes, self.measurement_bytes,
            )

    def test_malformed_and_substituted_window_records_are_rejected(self) -> None:
        for result, candidate, package in (
            (b"", None, None),
            (b"{", None, None),
            (None, "0" * 40, None),
            (None, None, "f" * 64),
        ):
            with self.subTest(candidate=candidate, package=package):
                data = json.loads(self.result_bytes) if result is None else result
                if isinstance(data, dict) and candidate:
                    data["candidate_commit"] = candidate
                if isinstance(data, dict) and package:
                    data["artifact_digest"] = package
                raw = json.dumps(data).encode() if isinstance(data, dict) else data
                manifest = self.manifest_for(raw, self.log_bytes, self.measurement_bytes)
                with self.assertRaises((ValueError, json.JSONDecodeError)):
                    derive_window_result(manifest, self.suite, raw, self.log_bytes, self.measurement_bytes)

        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            derive_window_result(self.manifest, self.suite, self.result_bytes, self.log_bytes + b"x", self.measurement_bytes)

    def source_metadata(self) -> tuple[dict, dict]:
        source = self.manifest["source_run"]
        run = {
            "id": source["run_id"], "run_attempt": source["run_attempt"],
            "workflow_id": source["workflow_id"], "path": source["workflow_path"],
            "event": source["event"], "conclusion": source["conclusion"],
            "head_sha": source["candidate_commit"], "head_branch": "main",
            "repository": {"id": source["repository_id"], "full_name": source["repository"]},
            "head_repository": {"full_name": source["repository"]},
        }
        entries = [{
            "id": item["id"], "name": item["name"], "digest": f"sha256:{item['sha256']}",
            "expired": False,
            "workflow_run": {"id": source["run_id"], "head_sha": source["candidate_commit"],
                             "head_branch": "main", "repository_id": source["repository_id"],
                             "head_repository_id": source["repository_id"]},
        } for item in self.manifest["artifacts"]]
        return run, {"total_count": len(entries), "artifacts": entries}

    def test_original_artifact_selection_binds_run_attempt_and_all_pinned_digests(self) -> None:
        run, index = self.source_metadata()
        verified = verify_source_metadata(self.manifest, run, index)
        self.assertEqual(set(verified), {item["id"] for item in self.manifest["artifacts"]})
        for changed in (
            {**run, "run_attempt": 2},
            {**run, "head_sha": "0" * 40},
            {**run, "path": ".github/workflows/other.yml"},
        ):
            with self.subTest(run=changed), self.assertRaisesRegex(ValueError, "metadata"):
                verify_source_metadata(self.manifest, changed, index)
        changed_index = copy.deepcopy(index)
        changed_index["artifacts"][0]["digest"] = "sha256:" + "f" * 64
        with self.assertRaisesRegex(ValueError, "metadata differs"):
            verify_source_metadata(self.manifest, run, changed_index)
        incomplete_index = copy.deepcopy(index)
        incomplete_index["total_count"] += 1
        with self.assertRaisesRegex(ValueError, "incomplete"):
            verify_source_metadata(self.manifest, run, incomplete_index)
        duplicate_index = copy.deepcopy(index)
        duplicate_index["artifacts"].append(copy.deepcopy(duplicate_index["artifacts"][0]))
        duplicate_index["total_count"] = len(duplicate_index["artifacts"])
        with self.assertRaisesRegex(ValueError, "duplicate artifact ids"):
            verify_source_metadata(self.manifest, run, duplicate_index)

    def test_recovery_execution_is_bound_to_the_correction_workflow_attempt(self) -> None:
        source = self.manifest["source_run"]
        commit = "a" * 40
        run = {
            "id": 60000000001, "run_attempt": 1, "path": ".github/workflows/v0-110-0-evidence-recovery.yml",
            "event": "workflow_dispatch", "head_sha": commit, "head_branch": "main",
            "status": "in_progress", "conclusion": None,
            "repository": {"id": source["repository_id"], "full_name": source["repository"]},
            "head_repository": {"full_name": source["repository"]},
        }
        self.assertEqual(verify_recovery_run(self.manifest, run, commit)["run_id"], run["id"])
        for key, value in (("run_attempt", 0), ("path", ".github/workflows/release.yml"),
                           ("head_sha", "b" * 40), ("head_branch", "fix/other"), ("status", "completed")):
            changed = {**run, key: value}
            message = "attempt is invalid" if key == "run_attempt" else "not running"
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, message):
                verify_recovery_run(self.manifest, changed, commit)

    def test_maintainer_approval_is_bound_to_the_exact_tracker_comment(self) -> None:
        approval = self.manifest["authorization"]
        contract_sha256 = approval["contract_sha256"]
        comment = {
            "id": approval["approval_comment_id"],
            "issue_url": f"https://api.github.com/repos/trickle-labs/pg-trickle/issues/{approval['issue']}",
            "user": {"login": approval["approved_by"]}, "author_association": "MEMBER",
            "created_at": "2026-12-21T12:10:37Z",
            "body": "Maintainer explicitly approved a narrowly scoped, auditable recovery contract for "
                    "run 50746760657 and candidate 7743e873ee94d4fdb40b2c6c8463133b234f8742. "
                    f"Recovery contract SHA-256: `{contract_sha256}`. "
                    "It does not authorize any release tag or publication.",
        }
        permission = {"permission": "admin", "user": {"login": approval["approved_by"]}}
        verified = verify_maintainer_approval(self.manifest, comment, permission)
        self.assertEqual(verified["comment_id"], approval["approval_comment_id"])
        self.assertEqual(verified["contract_sha256"], contract_sha256)
        for changed in (
            {**comment, "id": comment["id"] + 1},
            {**comment, "user": {"login": "someone-else"}},
            {**comment, "issue_url": "https://api.github.com/repos/trickle-labs/pg-trickle/issues/1754"},
            {**comment, "body": comment["body"].replace(contract_sha256, "0" * 64)},
            {**comment, "body": "approval missing scope"},
        ):
            with self.subTest(comment=changed), self.assertRaisesRegex(ValueError, "maintainer approval"):
                verify_maintainer_approval(self.manifest, changed, permission)
        for changed in ({"permission": "write", "user": permission["user"]},
                        {"permission": "admin", "user": {"login": "someone-else"}}):
            with self.subTest(permission=changed), self.assertRaisesRegex(ValueError, "maintainer approval"):
                verify_maintainer_approval(self.manifest, comment, changed)

    def test_recovery_approval_digest_covers_artifact_pins_and_rejects_manifest_changes(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["artifacts"][0]["sha256"] = "0" * 64
        self.assertNotEqual(approval_contract_sha256(changed), self.manifest["authorization"]["contract_sha256"])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "manifest.json"
            path.write_text(json.dumps(changed), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "not authorized"):
                recovery_manifest(path)

    def test_required_machine_case_counts_override_measurement_rows(self) -> None:
        contract = json.loads((ROOT / "tests/release/v0.110.0-qualification.json").read_text())
        suite = next(item for item in contract["required_suites"] if item["id"] == "polling-snapshot-witness")
        cases = suite["required_cases"]
        groups = [cases[:5], cases[5:6], cases[6:]]
        lines = []
        observed = [{"id": case, "status": "passed"} for case in cases]
        for group in groups:
            if not group:
                continue
            for case in group:
                binary, test_name = case.split("::", 1)
                lines.append(json.dumps({
                    "type": "test", "event": "ok",
                    "name": f"pg_trickle::{binary}${test_name}",
                }, separators=(",", ":")))
            lines.append(json.dumps({
                "type": "suite", "event": "ok", "passed": len(group), "failed": 0, "ignored": 0,
            }, separators=(",", ":")))
        original = {
            "suite_id": suite["id"], "status": "passed", "executed_tests": 4,
            "selected_cases": cases, "observed_cases": observed,
            "attempts": [{"attempt": 1, "status": "passed", "cases": observed}],
            "measurement": {"cases": [{}, {}, {}, {}]},
        }
        recovered, count = normalize_machine_case_count(original, suite, "\n".join(lines))
        self.assertEqual(original["executed_tests"], 4)
        self.assertEqual(count, len(cases))
        self.assertEqual(recovered["executed_tests"], len(cases))

        failed = "\n".join(lines).replace('"event":"ok"', '"event":"failed"', 1)
        with self.assertRaisesRegex(ValueError, "differ from machine events"):
            normalize_machine_case_count(original, suite, failed)

    def test_corrupt_download_is_rejected_before_unzip(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "artifact.zip"
            path.write_bytes(FIXTURE.read_bytes() + b"corrupt")
            with self.assertRaisesRegex(ValueError, "mismatched checksum"):
                verify_zip(path, artifact_for(self.manifest, "window-suite")["sha256"])

    def test_package_verification_record_has_the_status_required_by_the_cli(self) -> None:
        artifact = artifact_for(self.manifest, "release-package", "linux-amd64")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("source-run.json", "source-artifacts.json"):
                (root / name).write_text("{}", encoding="utf-8")
            args = SimpleNamespace(
                manifest=MANIFEST_PATH, source_run_json=root / "source-run.json",
                source_artifacts_json=root / "source-artifacts.json", platform="linux-amd64",
                package_wrapper=root / "package.zip", output_dir=root / "package",
                output=root / "VERIFIED-PACKAGE.json",
            )
            package = {"artifact_id": artifact["id"], "package_path": root / "package.tar.gz"}
            verified = {artifact["id"]: {"workflow_run": {"id": self.manifest["source_run"]["run_id"]}}}
            with patch("scripts.recover_v0_110_0_release.verify_source_metadata", return_value=verified), \
                    patch("scripts.recover_v0_110_0_release.extract_package", return_value=package):
                result = verify_package_command(args)
            self.assertEqual(result["status"], "passed")
            self.assertEqual(json.loads(args.output.read_text())["status"], "passed")

    def test_docker_inspection_accepts_only_one_json_image_object(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "image-inspect.json"
            image = {"Id": "sha256:" + "a" * 64}
            path.write_text(json.dumps([image]), encoding="utf-8")
            self.assertEqual(read_docker_image_inspection(path), image)
            for invalid in ({"Id": image["Id"]}, [], [image, image], [None], "{"):
                with self.subTest(invalid=invalid):
                    path.write_text(json.dumps(invalid), encoding="utf-8")
                    with self.assertRaises((ValueError, json.JSONDecodeError)):
                        read_docker_image_inspection(path)

    def test_version_gate_accepts_only_the_scoped_nonpublishing_recovery_workflow(self) -> None:
        workflow = (ROOT / ".github/workflows/v0-110-0-evidence-recovery.yml").read_text(encoding="utf-8")
        check_evidence_recovery_contract(self.manifest, workflow)
        for changed in (
            workflow.replace("docker build --platform", "docker push && docker build --platform"),
            workflow.replace('docker create "$image" /__pg_trickle_copy_only__', 'docker create "$image"'),
            workflow.replace("scripts/recover_v0_110_0_release.py finalize", "scripts/other.py finalize"),
            workflow.replace("run-50746760657-attempt-1", "run-anything-attempt-any"),
            workflow.replace("issues/comments/7911547004", "issues/comments/7911547005"),
        ):
            with self.subTest(changed=changed[:200]), self.assertRaises(ValueError):
                check_evidence_recovery_contract(self.manifest, changed)
        changed_manifest = copy.deepcopy(self.manifest)
        changed_manifest["criterion_policy"]["maximum_relative_regression_pct"] = 20
        changed_manifest["authorization"]["contract_sha256"] = approval_contract_sha256(changed_manifest)
        with self.assertRaisesRegex(ValueError, "Criterion baseline"):
            check_evidence_recovery_contract(changed_manifest, workflow)
        changed_manifest = copy.deepcopy(self.manifest)
        changed_manifest["authorization"]["approval_comment_id"] += 1
        with self.assertRaisesRegex(ValueError, "scoped to the approved original run"):
            check_evidence_recovery_contract(changed_manifest, workflow)

    def test_recovery_revision_rejects_any_runtime_or_packaging_change(self) -> None:
        expected = sorted(APPROVED_EVIDENCE_PATHS)
        completed = type("Completed", (), {"stdout": "\n".join(expected), "returncode": 0})()
        with patch("scripts.recover_v0_110_0_release.subprocess.run", return_value=completed) as run:
            self.assertEqual(verify_evidence_only_revision("candidate", "recovery"), expected)
            self.assertEqual(run.call_args.args[0][-2:], ["candidate", "recovery"])
        completed.stdout += "\nsrc/lib.rs"
        with patch("scripts.recover_v0_110_0_release.subprocess.run", return_value=completed):
            with self.assertRaisesRegex(ValueError, "unexpected or missing changes"):
                verify_evidence_only_revision("candidate", "recovery")


if __name__ == "__main__":
    unittest.main()
