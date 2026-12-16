"""Synthetic paired orchestration tests; no builds or containers are run."""

import argparse
import copy
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import run_exploratory_rag_pair as pair


class ExploratoryRagPairTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        (pair.ROOT / "target").mkdir(exist_ok=True)

    def args(self, output):
        return argparse.Namespace(output=output, baseline_source=Path("/baseline"), baseline_commit="a" * 40,
            candidate_source=Path("/candidate"), candidate_commit="b" * 40, harness_commit="c" * 40,
            pg_config=Path("/pg_config"), pgvector="0.8.7", rows=10_000, dimensions=768)

    def test_image_lineage_requires_layers_and_runtime_config(self):
        parent = {"RootFS": {"Layers": ["sha256:one", "sha256:two"]},
                  "Config": {"Entrypoint": ["entry"], "Cmd": ["postgres"], "Env": ["X=1"], "User": ""}}
        child = copy.deepcopy(parent)
        child["RootFS"]["Layers"].append("sha256:three")
        child["Config"]["User"] = "postgres"
        result = pair.verify_image_lineage(parent, child, user="postgres")
        self.assertEqual(result["parent_layers"], parent["RootFS"]["Layers"])
        for change, message in (("layers", "rootfs"), ("env", "Env"), ("user", "runtime user")):
            broken = copy.deepcopy(child)
            if change == "layers":
                broken["RootFS"]["Layers"][0] = "sha256:wrong"
            elif change == "env":
                broken["Config"]["Env"] = ["X=2"]
            else:
                broken["Config"]["User"] = "root"
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, message):
                pair.verify_image_lineage(parent, broken, user="postgres")
        for field in pair.INHERITED_IMAGE_CONFIG:
            broken = copy.deepcopy(child)
            broken["Config"][field] = "unexpected"
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                pair.verify_image_lineage(parent, broken, user="postgres")

    def test_inspect_image_checks_amd64_platform_and_metadata(self):
        identity = "sha256:" + "a" * 64
        arm = {"Id": identity, "Os": "linux", "Architecture": "arm64"}
        amd = {"Id": "sha256:" + "b" * 64, "Os": "linux", "Architecture": "amd64",
               "Config": {}, "RootFS": {"Layers": ["layer"]}}
        responses = [subprocess.CompletedProcess([], 0, stdout=json.dumps([image])) for image in (arm, amd)]
        with mock.patch.object(pair.subprocess, "run", side_effect=responses) as inspect:
            observed, platform = pair.inspect_image("local:tag")
        self.assertEqual(observed, identity)
        self.assertEqual(platform, amd)
        self.assertIn("--platform", inspect.call_args_list[1].args[0])
        for invalid in ({**arm, "Id": "bad"}, {"Id": identity, "Os": "linux", "Architecture": "amd64"}):
            with self.subTest(invalid=invalid), \
                    mock.patch.object(pair.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout=json.dumps([invalid]))):
                with self.assertRaises(ValueError):
                    pair.inspect_image("local:tag")

    def test_provision_pins_postgres_and_checks_intermediate_tag(self):
        for moved in (None, "before", "after"):
            with self.subTest(moved=moved), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                package = root / "package"
                (package / "usr/lib/postgresql/18/lib").mkdir(parents=True)
                (package / "usr/share/postgresql/18/extension").mkdir(parents=True)
                postgres_ref = "postgres@sha256:" + "a" * 64
                image = {"RepoDigests": [postgres_ref], "RootFS": {"Layers": ["base"]},
                         "Config": {"Env": ["A=B"], "User": ""}}
                base = copy.deepcopy(image)
                base["RootFS"]["Layers"].append("extension")
                vector = copy.deepcopy(base)
                vector["RootFS"]["Layers"].append("vector")
                vector["Config"]["User"] = "postgres"
                aid, bid, vid = ("sha256:" + c * 64 for c in "abc")
                inspections = [(aid, image), (aid, image), (bid, base),
                               ("sha256:" + "d" * 64 if moved == "before" else bid, base), (vid, vector),
                               ("sha256:" + "d" * 64 if moved == "after" else bid, base)]
                with mock.patch.object(pair, "logged") as logged, \
                        mock.patch.object(pair, "inspect_image", side_effect=inspections), \
                        mock.patch.object(pair.candidate_provenance, "verify_provenance", return_value={"payload_digest": "e" * 64}), \
                        mock.patch.object(pair.candidate_provenance, "verify_pgvector_image", return_value={}), \
                        mock.patch.dict(pair.os.environ, {"GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"}):
                    if moved is not None:
                        with self.assertRaisesRegex(ValueError, "tag changed"):
                            pair.provision(package, "f" * 40, "0.8.7", root, "case")
                    else:
                        self.assertEqual(pair.provision(package, "f" * 40, "0.8.7", root, "case"), vid)
                        dockerfile = (root / "image-context/Dockerfile.exploratory").read_text()
                        self.assertTrue(dockerfile.startswith("FROM " + postgres_ref + "\n"))
                        vector_command = logged.call_args_list[-1].args[0]
                        self.assertIn("PGS_E2E_BASE_IMAGE=pgt-explore-case-base:local", vector_command)
                        self.assertNotIn("PGS_E2E_BASE_IMAGE=" + bid, vector_command)

    def test_sides_build_and_run_serially_and_report_non_release(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            events = []
            measurements = []
            def build(source, commit, pg_config, target, harness):
                events.append(("build", commit))
                target.mkdir()
                (target / "status.json").write_text(json.dumps({"harness_commit": harness,
                    "pg_config_sha256": "hash", "pg_config_version": "18.6", "tool_versions": {"cargo": "v"},
                    "source_cargo_config": {}}))
                return target / "package"
            def provision(package, commit, version, target, label):
                events.append(("image", commit))
                (target / "image.json").write_text(json.dumps({"postgres_base_image_id": "sha256:" + "d" * 64}))
                return "sha256:" + commit[0] * 64
            def measure(package, commit, image, version, rows, dimensions, target, label):
                events.append(("case", commit))
                measurements.append((target, label))
            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=build), \
                    mock.patch.object(pair.builder, "check_harness"), \
                    mock.patch.object(pair, "provision", side_effect=provision), \
                    mock.patch.object(pair, "check_runner_idle"), \
                    mock.patch.object(pair, "measure", side_effect=measure):
                pair.run_pair(self.args(output))
            self.assertEqual(events, [("build", "a" * 40), ("image", "a" * 40),
                ("build", "b" * 40), ("image", "b" * 40), ("case", "a" * 40),
                ("case", "b" * 40), ("case", "b" * 40), ("case", "a" * 40)])
            self.assertEqual(len({target for target, _ in measurements}), 4)
            self.assertEqual(len({label for _, label in measurements}), 4)
            result = json.loads((output / "status.json").read_text())
            self.assertEqual(result["status"], "complete")
            self.assertFalse(result["release_qualification"])
            self.assertEqual([side["status"] for side in result["sides"]], ["prepared", "prepared"])
            self.assertEqual([attempt["side"] for attempt in result["attempts"]],
                             ["baseline", "candidate", "candidate", "baseline"])
            self.assertEqual([attempt["status"] for attempt in result["attempts"]], ["complete"] * 4)

    def test_attempt_failure_retains_completed_attempts_and_does_not_retry(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            measurements = []

            def build(source, commit, pg_config, target, harness):
                target.mkdir()
                (target / "status.json").write_text(json.dumps({"harness_commit": harness,
                    "pg_config_sha256": "hash", "pg_config_version": "18.6", "tool_versions": {"cargo": "v"},
                    "source_cargo_config": {}}))
                return target / "package"

            def provision(package, commit, version, target, label):
                (target / "image.json").write_text(json.dumps({"postgres_base_image_id": "sha256:" + "d" * 64}))
                return "sha256:" + commit[0] * 64

            def measure(package, commit, image, version, rows, dimensions, target, label):
                measurements.append((commit, target, label))
                if len(measurements) == 3:
                    raise RuntimeError("third measurement failed")

            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=build), \
                    mock.patch.object(pair.builder, "check_harness"), \
                    mock.patch.object(pair, "provision", side_effect=provision), \
                    mock.patch.object(pair, "check_runner_idle"), mock.patch.object(pair, "measure", side_effect=measure):
                with self.assertRaisesRegex(RuntimeError, "third measurement failed"):
                    pair.run_pair(self.args(output))

            result = json.loads((output / "status.json").read_text())
            self.assertEqual(result["status"], "failed")
            self.assertEqual([attempt["status"] for attempt in result["attempts"]],
                             ["complete", "complete", "failed", "not_run"])
            self.assertEqual([commit for commit, _, _ in measurements], ["a" * 40, "b" * 40, "b" * 40])
            self.assertEqual(len({target for _, target, _ in measurements}), 3)
            self.assertEqual(len({label for _, _, label in measurements}), 3)
            self.assertIn("third measurement failed", result["attempts"][2]["error"])

    def test_first_failure_is_retained_and_candidate_is_not_started(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            def fail(source, commit, pg_config, target, harness):
                target.mkdir()
                (target / "build.log").write_text("first failure")
                raise RuntimeError("build failed")
            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=fail) as build:
                with self.assertRaisesRegex(RuntimeError, "build failed"):
                    pair.run_pair(self.args(output))
                with self.assertRaises(FileExistsError):
                    pair.run_pair(self.args(output))
            self.assertEqual(build.call_count, 1)
            self.assertEqual((output / "baseline/build/build.log").read_text(), "first failure")
            result = json.loads((output / "status.json").read_text())
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["sides"][0]["status"], "failed")
            self.assertFalse((output / "candidate").exists())
            self.assertEqual(result["sides"][1]["status"], "not_run")
            self.assertGreaterEqual(result["sides"][0]["build_elapsed_seconds"], 0)

    def test_mismatched_build_tools_fail_before_either_measurement(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            def build(source, commit, pg_config, target, harness):
                target.mkdir()
                (target / "status.json").write_text(json.dumps({"harness_commit": harness,
                    "pg_config_sha256": commit[0], "pg_config_version": "18.6", "tool_versions": {"cargo": "v"}}))
                return target / "package"
            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=build), \
                    mock.patch.object(pair, "provision", return_value="sha256:" + "a" * 64), \
                    mock.patch.object(pair, "measure") as measure:
                with self.assertRaisesRegex(ValueError, "mismatched pg_config_sha256"):
                    pair.run_pair(self.args(output))
            measure.assert_not_called()
            result = json.loads((output / "status.json").read_text())
            self.assertEqual(result["status"], "failed")

    def test_mismatched_source_cargo_config_fails_before_measurement(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            def build(source, commit, pg_config, target, harness):
                target.mkdir()
                (target / "status.json").write_text(json.dumps({"harness_commit": harness,
                    "pg_config_sha256": "hash", "pg_config_version": "18.6", "tool_versions": {"cargo": "v"},
                    "source_cargo_config": {"config.toml": commit[0]}}))
                return target / "package"
            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=build), \
                    mock.patch.object(pair, "provision", return_value="sha256:" + "a" * 64), \
                    mock.patch.object(pair, "measure") as measure:
                with self.assertRaisesRegex(ValueError, "mismatched source_cargo_config"):
                    pair.run_pair(self.args(output))
            measure.assert_not_called()

    def test_failed_case_stops_sampler_and_removes_container(self):
        with tempfile.TemporaryDirectory() as directory:
            stats = mock.Mock()
            with mock.patch.object(pair.rag, "start_database", return_value=54321), \
                    mock.patch.object(pair.rag, "DockerStats", return_value=stats), \
                    mock.patch.object(pair, "logged", side_effect=RuntimeError("case failed")), \
                    mock.patch.object(pair.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="f" * 64)) as process, \
                    mock.patch.dict(pair.os.environ, {"GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"}):
                with self.assertRaisesRegex(RuntimeError, "case failed"):
                    pair.measure(Path("/pkg"), "a" * 40, "sha256:" + "c" * 64, "1.0.0", 10_000,
                                 384, Path(directory), "case")
            stats.stop.assert_called_once()
            self.assertEqual(process.call_args.args[0], ["docker", "rm", "-f", "f" * 64])

    def test_startup_interruption_removes_container_and_preserves_interrupt(self):
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(pair.rag, "start_database", side_effect=KeyboardInterrupt("startup")), \
                    mock.patch.object(pair.rag, "DockerStats") as sampler, \
                    mock.patch.object(pair.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as process:
                with self.assertRaisesRegex(KeyboardInterrupt, "startup"):
                    pair.measure(Path("/pkg"), "a" * 40, "sha256:" + "c" * 64, "1.0.0", 10_000,
                                 384, Path(directory), "case")
            sampler.assert_not_called()
            self.assertEqual(process.call_args.args[0], ["docker", "rm", "-f", "pgt-explore-case"])
            self.assertEqual(json.loads((Path(directory) / "cleanup.json").read_text()), {"errors": []})

    def test_interrupted_child_group_is_terminated_and_escalated(self):
        process = mock.Mock(pid=12345)
        process.wait.side_effect = [InterruptedError("terminated"), 0, 0]
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(pair.subprocess, "Popen", return_value=process), \
                mock.patch.object(pair.os, "killpg") as kill:
            with self.assertRaises(InterruptedError):
                pair.logged(["example"], Path(directory) / "first.log")
        self.assertEqual(kill.call_args_list, [mock.call(12345, signal.SIGTERM),
                                              mock.call(12345, 0), mock.call(12345, signal.SIGKILL)])

    def test_real_interruption_stops_descendant_ignoring_term(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ready, leader = root / "ready", root / "leader"
            child = root / "child.py"
            child.write_text(
                "import os, pathlib, signal, subprocess, sys, time\n"
                "pathlib.Path(sys.argv[2]).write_text(str(os.getpid()))\n"
                "code = 'import os,pathlib,signal,sys,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); ' "
                "+ 'pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)'\n"
                "subprocess.Popen([sys.executable, '-c', code, sys.argv[1]])\n"
                "time.sleep(60)\n"
            )
            controller = (
                "import signal, sys; from pathlib import Path; sys.path.insert(0, sys.argv[5]); "
                "import run_exploratory_rag_pair as p\n"
                "def stop(*_): raise InterruptedError('terminated')\n"
                "signal.signal(signal.SIGTERM, stop)\n"
                "try: p.logged([sys.executable, sys.argv[1], sys.argv[2], sys.argv[3]], Path(sys.argv[4]))\n"
                "except InterruptedError: sys.exit(0)\n"
            )
            proc = subprocess.Popen([sys.executable, "-c", controller, str(child), str(ready), str(leader),
                                     str(root / "child.log"), str(pair.ROOT / "scripts")], cwd=pair.ROOT)
            try:
                deadline = time.monotonic() + 10
                while not ready.exists() and proc.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue(ready.exists(), "descendant did not start")
                os.kill(proc.pid, signal.SIGTERM)
                self.assertEqual(proc.wait(timeout=20), 0)
                state = subprocess.run(["ps", "-o", "stat=", "-p", ready.read_text()],
                                       text=True, stdout=subprocess.PIPE, check=False).stdout.strip()
                self.assertTrue(not state or state.startswith("Z"), f"descendant remains active: {state}")
            finally:
                if leader.exists():
                    try:
                        os.killpg(int(leader.read_text()), signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()

    def test_harness_change_after_baseline_fails_pair_before_candidate(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            def build(source, commit, pg_config, target, harness):
                target.mkdir()
                (target / "status.json").write_text(json.dumps({"harness_commit": harness,
                    "pg_config_sha256": "hash", "pg_config_version": "18.6", "tool_versions": {"cargo": "v"},
                    "source_cargo_config": {}}))
                return target / "package"
            def provision(package, commit, version, target, label):
                (target / "image.json").write_text(json.dumps({"postgres_base_image_id": "sha256:" + "d" * 64}))
                return "sha256:" + commit[0] * 64
            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=build), \
                    mock.patch.object(pair, "provision", side_effect=provision), mock.patch.object(pair, "check_runner_idle"), \
                    mock.patch.object(pair.builder, "check_harness", side_effect=[None, ValueError("changed")]), \
                    mock.patch.object(pair, "measure") as measurement:
                with self.assertRaisesRegex(ValueError, "changed"):
                    pair.run_pair(self.args(output))
            self.assertEqual(measurement.call_count, 1)
            result = json.loads((output / "status.json").read_text())
            self.assertEqual(result["status"], "failed")
            self.assertEqual([side["status"] for side in result["sides"]], ["prepared", "prepared"])
            self.assertEqual([attempt["status"] for attempt in result["attempts"]],
                             ["failed", "not_run", "not_run", "not_run"])

    def test_harness_failure_during_failed_case_does_not_mask_case_failure(self):
        with tempfile.TemporaryDirectory(dir=pair.ROOT / "target") as directory:
            output = Path(directory) / "pair"
            def build(source, commit, pg_config, target, harness):
                target.mkdir()
                (target / "status.json").write_text(json.dumps({"harness_commit": harness,
                    "pg_config_sha256": "hash", "pg_config_version": "18.6", "tool_versions": {"cargo": "v"},
                    "source_cargo_config": {}}))
                return target / "package"
            def provision(package, commit, version, target, label):
                (target / "image.json").write_text(json.dumps({"postgres_base_image_id": "sha256:" + "d" * 64}))
                return "sha256:" + commit[0] * 64
            with mock.patch.object(pair, "capture_host"), mock.patch.object(pair, "build_package", side_effect=build), \
                    mock.patch.object(pair, "provision", side_effect=provision), mock.patch.object(pair, "check_runner_idle"), \
                    mock.patch.object(pair.builder, "check_harness", side_effect=[None, ValueError("changed")]), \
                    mock.patch.object(pair, "measure", side_effect=RuntimeError("case failed")):
                with self.assertRaisesRegex(RuntimeError, "case failed"):
                    pair.run_pair(self.args(output))
            result = json.loads((output / "status.json").read_text())
            self.assertIn("changed", result["attempts"][0]["post_measurement_harness_error"])

    def test_case_requires_matching_two_attestations_and_resource_sample(self):
        for mismatch in (False, True):
            with self.subTest(mismatch=mismatch), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                package = root / "package"
                package.mkdir()
                provenance = {"payload_digest": "d" * 64}
                (package / "candidate-provenance.json").write_text(json.dumps(provenance))
                commit, image = "a" * 40, "sha256:" + "b" * 64
                observation = {"kind": "exploratory-package-attestation", "release_qualification": False,
                    "candidate_commit": commit, "image_id": image, "pgvector_version": "1.0.0",
                    "package_provenance": provenance}
                class Stats:
                    def __init__(self, container, path):
                        if container != "f" * 64:
                            raise AssertionError("statistics must use the immutable container ID")
                        self.path = path
                    def start(self):
                        self.path.write_text('{"stats":"cpu", "error":null}\n')
                    def stop(self):
                        pass
                def logged(command, log_path, **kwargs):
                    self.assertEqual(command[command.index("--container") + 1], "f" * 64)
                    out = root / "measurement"
                    out.mkdir()
                    for name, item in (("attestation-before.json", observation),
                                       ("attestation-after.json", {**observation, "image_id": "wrong"} if mismatch else observation)):
                        (out / name).write_text(json.dumps({"status": "verified", "observation": item}))
                    checkpoint = {"status": "complete", "release_qualification": False,
                        "result_kind": "exploratory-package-measurement", "candidate_commit": commit,
                        "rows": 10_000, "dimensions": 384, "samples": [{}, {}, {}],
                        "attestation": observation, "final_attestation": observation,
                        "package_payload_digest": provenance["payload_digest"]}
                    (out / "checkpoint.json").write_text(json.dumps(checkpoint))
                with mock.patch.object(pair.rag, "start_database", return_value=54321), \
                        mock.patch.object(pair.rag, "DockerStats", Stats), mock.patch.object(pair, "logged", side_effect=logged), \
                        mock.patch.object(pair.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="f" * 64)), \
                        mock.patch.dict(pair.os.environ, {"GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"}):
                    if mismatch:
                        with self.assertRaisesRegex(ValueError, "complete"):
                            pair.measure(package, commit, image, "1.0.0", 10_000, 384, root, "case")
                    else:
                        pair.measure(package, commit, image, "1.0.0", 10_000, 384, root, "case")


if __name__ == "__main__":
    unittest.main()
