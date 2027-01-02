import json
import hashlib
import signal
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from scripts import run_exploratory_centroid_pair as pair


class CentroidPairTests(unittest.TestCase):
    def fixture(self, directory):
        side = {"commit": "a" * 40, "archive_sha256": "b" * 64, "payload_digest": "c" * 64,
                "provenance": {"files": [1]}}
        image = "sha256:" + "d" * 64
        records, markers = [], []
        for i in range(6):
            cid = f"{i:064x}"
            record = {"candidate_commit": side["commit"], "artifact_digest": side["archive_sha256"],
                      "build_kind": "exploratory-source-build", "platform": "linux-amd64",
                      "payload_digest": side["payload_digest"], "installed_payload_digest": side["payload_digest"],
                      "candidate_files": [1], "installed_files": [1], "image": {"expected": image, "observed": image},
                      "server": {"container_id": cid, "server_version": "18.6", "settings":
                                 {"fsync": "on", "full_page_writes": "on", "synchronous_commit": "on"}}}
            records.append(record)
            if i < 2:
                for group in pair.centroid.GROUP_SHAPES:
                    for strategy in pair.centroid.STRATEGIES:
                        for sample in range(pair.centroid.SAMPLES):
                            markers.append({"container_id": cid, "group_shape": group,
                                            "strategy": strategy, "sample": sample})
                            records.append({**record, "restart_check": {"status": "passed"}})
        logs = [Path(directory) / f"cold-{i}.log" for i in range(2)]
        for i, log in enumerate(logs):
            log.write_text("".join(pair.MARKER + json.dumps(m) + "\n"
                                   for m in markers if m["container_id"] == f"{i:064x}"))
        return side, image, records, logs, markers

    def test_complete_cold_evidence_and_fail_closed_controls(self):
        with tempfile.TemporaryDirectory() as directory:
            side, image, records, logs, markers = self.fixture(directory)
            self.assertEqual(pair.validate_observations(records, logs, side, image)["version"], "18.6")
            mutations = (
                records[:-1],
                [{**records[0], "image": {"expected": image, "observed": "sha256:" + "e" * 64}}, *records[1:]],
                [{**records[0], "installed_payload_digest": "wrong"}, *records[1:]],
                [records[0], {**records[1], "restart_check": {"status": "failed"}}, *records[2:]],
            )
            for bad in mutations:
                with self.subTest(kind=bad[0]), self.assertRaises(ValueError):
                    pair.validate_observations(bad, logs, side, image)
            logs[1].write_text("")
            with self.assertRaisesRegex(ValueError, "cold case log"):
                pair.validate_observations(records, logs, side, image)

    def test_first_failure_records_unexecuted_repetitions(self):
        image = "sha256:" + "d" * 64
        baseline, candidate, harness = "a" * 40, "b" * 40, "c" * 40
        provenance = {"files": [], "payload_digest": "d" * 64, "pg_config": {"minor": 6}, "features": ["pg18"],
                      "cargo_profile": "release", "instrumentation": "none", "platform": "linux/amd64"}
        def command(args):
            if args[:3] == ["git", "rev-parse", "HEAD"]:
                return harness
            if args[:3] == ["docker", "info", "--format"]:
                return "x86_64"
            return ""
        def run_logged(args, log, **kwargs):
            if len(args) > 1 and args[1] == "scripts/run_release_centroid_cost.py":
                raise subprocess.CalledProcessError(1, args)
            if len(args) > 1 and args[1] == "scripts/build_exploratory_package.py":
                path = Path(args[args.index("--output") + 1])
                path.mkdir()
                (path / "status.json").write_text(json.dumps({"package": str(path / "package")}))
        build = {"pg_config_sha256": "f" * 64, "pg_config_version": "PostgreSQL 18.6",
                 "tool_versions": {"rustc": "1", "cargo": "1", "cargo-pgrx": "1"},
                 "source_cargo_config": {}, "command": ["cargo"]}
        target = pair.ROOT / "target"
        target.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target) as directory:
            output = Path(directory) / "attempt"
            argv = ["--baseline-source", "/tmp/a", "--candidate-source", "/tmp/b",
                    "--baseline-commit", baseline, "--candidate-commit", candidate, "--pg-config", "/tmp/pg_config",
                    "--image-tag", "test:local", "--pgvector", "0.8.7", "--dimensions", "384",
                    "--harness-commit", harness, "--output", str(output)]
            with (patch.dict(pair.os.environ, {"GITHUB_ACTIONS": "true", "RUNNER_ENVIRONMENT": "github-hosted",
                                               "GITHUB_RUN_ID": "100", "GITHUB_RUN_ATTEMPT": "1"}),
                  patch.object(pair.platform, "system", return_value="Linux"),
                  patch.object(pair.platform, "machine", return_value="x86_64"),
                  patch.object(pair, "command_output", side_effect=command),
                  patch.object(pair, "image_id", return_value=image),
                  patch.object(pair, "verify_package", return_value=(provenance, "e" * 64)),
                  patch.object(pair, "verify_build_record", return_value=build),
                  patch.object(pair, "create_archive"), patch.object(pair, "inspect_common_image", return_value={}),
                  patch.object(pair.candidate_provenance, "verify_provenance", return_value=provenance),
                  patch.object(pair, "cleanup_run", return_value=[]),
                  patch.object(pair, "run_logged", side_effect=run_logged),
                  patch.object(pair.subprocess, "run", return_value=subprocess.CompletedProcess([], 0))):
                with self.assertRaises(subprocess.CalledProcessError):
                    pair.main(argv)
            state = json.loads((output / "status.json").read_text())
            self.assertEqual(state["status"], "failed")
            self.assertEqual([item["status"] for item in state["order"]], ["failed", "not_run", "not_run", "not_run"])
            self.assertTrue(all(case["status"] == "not_run" for item in state["order"][1:] for case in item["cases"]))
            self.assertGreaterEqual(state["order"][0]["elapsed_seconds"], 0)
            self.assertTrue((output / "1-baseline/runner.log").exists())

    def test_interruption_terminates_the_workload_process_group(self):
        from unittest.mock import Mock
        process = Mock(pid=12345)
        process.wait.side_effect = [InterruptedError("terminated"), 0, 0]
        with (patch.object(pair.subprocess, "Popen", return_value=process), patch.object(pair.os, "killpg") as kill,
              tempfile.TemporaryFile(mode="w+") as log):
            with self.assertRaises(InterruptedError):
                pair.run_logged(["example"], log)
            self.assertEqual(kill.call_args_list, [call(12345, signal.SIGTERM), call(12345, 0), call(12345, signal.SIGKILL)])

    def test_cleanup_removes_only_containers_with_the_full_run_label(self):
        container = "a" * 64
        with (patch.object(pair, "command_output", side_effect=[container, ""]) as query,
              patch.object(pair.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as remove):
            self.assertEqual(pair.cleanup_run("centroid-pair-example"), [container])
        filters = query.call_args_list[0].args[0]
        self.assertIn("label=com.pgtrickle.test=true", filters)
        self.assertIn("label=com.pgtrickle.suite=full-e2e", filters)
        self.assertIn("label=com.pgtrickle.run-id=centroid-pair-example", filters)
        self.assertEqual(remove.call_args.args[0], ["docker", "rm", "-f", container])

    def test_common_image_requires_matching_pgvector_and_postgres(self):
        output = "PostgreSQL 18.6\ndefault_version = '0.8.7'\n" + "a" * 64 + "  /usr/lib/postgresql/18/lib/vector.so"
        with patch.object(pair, "command_output", return_value=output):
            self.assertEqual(pair.inspect_common_image("tag", "0.8.7", 6)["vector_so_sha256"], "a" * 64)
            with self.assertRaisesRegex(ValueError, "identity differs"):
                pair.inspect_common_image("tag", "1.0.0", 6)
            with self.assertRaisesRegex(ValueError, "identity differs"):
                pair.inspect_common_image("tag", "0.8.7", 7)

    def test_complete_case_identity_and_pgvector_are_enforced(self):
        cases = []
        for rows in pair.centroid.REWRITES:
            for mode, writer in pair.centroid.MODES:
                cases.append({"dimensions": 384, "changed_rows_per_round": rows, "cache_mode": mode,
                              "concurrent_writer": writer, "measurement": {"pgvector": "0.8.7"},
                              "test_log": "target/evidence.log"})
        measurement = {"status": "complete", "cases": cases}
        with patch.object(pair.centroid, "validate_measurement") as validate:
            self.assertEqual(len(pair.validate_cases(measurement, 384, "0.8.7")), 2)
            self.assertEqual(validate.call_count, 6)
            for bad in (cases[:-1], [*cases[:-1], cases[0]],
                        [{**cases[0], "measurement": {"pgvector": "1.0.0"}}, *cases[1:]]):
                with self.subTest(cases=bad), self.assertRaises(ValueError):
                    pair.validate_cases({"status": "complete", "cases": bad}, 384, "0.8.7")

    def test_package_or_archive_mutation_rejected(self):
        side = {"package": "/tmp/package", "archive": "/tmp/archive", "commit": "a" * 40,
                "run_id": "100", "run_attempt": "1",
                "archive_sha256": "b" * 64, "provenance": {"payload_digest": "c" * 64}}
        with patch.object(pair, "verify_package", return_value=(side["provenance"], "d" * 64)):
            with self.assertRaisesRegex(ValueError, "changed since preparation"):
                pair.verify_unchanged(side)

    def test_build_record_binds_source_run_package_and_toolchain(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = (root / "package").resolve()
            package.mkdir()
            (root / "build.log").write_text("build output")
            side = {"package": str(package), "commit": "a" * 40, "run_id": "100", "run_attempt": "1",
                    "payload_digest": "b" * 64, "provenance": {"pg_config": {"version_text": "PostgreSQL 18.6"}}}
            record = {"status": "built", "kind": "exploratory-source-build", "release_qualification": False,
                      "source_commit": side["commit"], "run_id": "100", "run_attempt": "1",
                      "harness_commit": "c" * 40, "payload_digest": side["payload_digest"],
                      "package": str(package), "pg_config_version": "PostgreSQL 18.6", "pg_config_sha256": "d" * 64,
                      "pg_config": "/usr/bin/pg_config",
                      "source_cargo_config": {},
                      "command": ["cargo", "pgrx", "package", "--features", "pg18", "--pg-config", "/usr/bin/pg_config"],
                      "tool_versions": {"rustc": "rustc 1", "cargo": "cargo 1", "cargo-pgrx": "cargo-pgrx 1"}}
            path = root / "status.json"
            path.write_text(json.dumps(record))
            self.assertEqual(pair.verify_build_record(path, side, "c" * 40), record)
            for key in ("source_commit", "run_id", "package", "payload_digest", "pg_config_sha256", "tool_versions"):
                path.write_text(json.dumps({**record, key: "wrong"}))
                with self.subTest(field=key), self.assertRaises(ValueError):
                    pair.verify_build_record(path, side, "c" * 40)

    def test_archive_must_match_commit_and_verified_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "candidate.tar.gz"
            archive.write_bytes(b"candidate archive")
            commit = "a" * 40
            provenance = {"files": [{"path": "lib", "sha256": "b" * 64, "bytes": 1}],
                          "payload_digest": "c" * 64}
            archived = {"files": provenance["files"], "sha256": provenance["payload_digest"]}
            with (patch.object(pair.candidate_provenance, "verify_provenance", return_value=provenance) as verify,
                  patch.object(pair.release_evidence, "archive_payload_manifest", return_value=archived) as manifest,
                  patch.object(pair.run_release_suite, "artifact_identity", return_value={"candidate_commit": commit}) as identity):
                result, digest = pair.verify_package(root, archive, commit, "100", "1")
                self.assertEqual(result, provenance)
                self.assertEqual(digest, hashlib.sha256(b"candidate archive").hexdigest())
                self.assertEqual(verify.call_args.kwargs["expected_run_id"], "100")
                identity.return_value = {"candidate_commit": "d" * 40}
                with self.assertRaisesRegex(ValueError, "archive candidate identity"):
                    pair.verify_package(root, archive, commit, "100", "1")
                identity.return_value = {"candidate_commit": commit}
                manifest.return_value = {**archived, "sha256": "e" * 64}
                with self.assertRaisesRegex(ValueError, "archive payload"):
                    pair.verify_package(root, archive, commit, "100", "1")

    def test_source_package_archive_is_labeled_and_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            lib = root / "package/usr/lib/postgresql/18/lib"
            extension = root / "package/usr/share/postgresql/18/extension"
            lib.mkdir(parents=True)
            extension.mkdir(parents=True)
            (lib / "pg_trickle.so").write_bytes(b"library")
            (extension / "pg_trickle.control").write_bytes(b"control")
            archive = root / "exploratory.tar.gz"
            pair.create_archive(root / "package", archive, "a" * 40)
            identity = pair.run_release_suite.artifact_identity(archive)
            self.assertEqual(identity["candidate_commit"], "a" * 40)
            self.assertIs(identity["release_qualification"], False)
            self.assertEqual(len(pair.release_evidence.archive_payload_manifest(archive)["files"]), 2)
            with self.assertRaises(FileExistsError):
                pair.create_archive(root / "package", archive, "a" * 40)

    def test_failure_progress_distinguishes_completed_started_and_unrun_cases(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "measurement.json").write_text(json.dumps({"cases": [{"changed_rows_per_round": 1,
                "cache_mode": "warm", "concurrent_writer": False}]}))
            (path / "runner.log").write_text(
                "=== Exact-package centroid cost: 384 dimensions, 1 changed rows, warm cache, serial writer ===\n"
                "=== Exact-package centroid cost: 384 dimensions, 1 changed rows, cold cache, serial writer ===\n")
            statuses = [item["status"] for item in pair.case_progress(path, 384)]
            self.assertEqual(statuses, ["complete", "failed_or_interrupted", "not_run", "not_run", "not_run", "not_run"])


if __name__ == "__main__":
    unittest.main()
