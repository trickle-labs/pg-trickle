import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

from scripts import release_install_attestation
from scripts.release_evidence import (
    archive_payload_manifest,
    canonical_digest,
    validate_attempts,
    validate_case_evidence,
    validate_case_log,
    validate_executed_test_count,
    validate_installation,
    validate_pgvector_measurement,
    validate_v0110_measurement,
)
from scripts.select_release_packages import select_packages, verify_qualified_packages
from scripts.stage_release_assets import stage_release_assets
from scripts.run_release_suite import (
    attempt_records,
    executed_test_count,
    machine_case_attempts,
    machine_summary,
    measurement_case_attempts,
)


CASE = "e2e_example_tests::test_required_case"


class ReleaseDownloadTests(unittest.TestCase):
    candidate = "a3a8dbf6f0c18ebb78d72cc4a029b24aa8e31f9a"
    root = Path(__file__).resolve().parents[1]

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dist = Path(temp.name) / "dist"
        env = patch.dict(os.environ, GITHUB_RUN_ID="51533052224", GITHUB_RUN_ATTEMPT="1",
                         GITHUB_REF_NAME="main", GITHUB_SHA=self.candidate)
        env.start()
        self.addCleanup(env.stop)
        self.route = self.dist / "release-publication-route-51533052224-1" / "RELEASE-PUBLICATION-ROUTE.json"
        self.route.parent.mkdir(parents=True)
        self.route.write_text(json.dumps({
            "schema_version": 1, "workflow_run_id": 51533052224, "run_attempt": 1,
            "release_tag": "main", "release_head_sha": self.candidate,
            "route": "normal-qualification", "publication_contract_sha256": None,
        }))
        self.contract = self.load_contract("0.111.0")

    def load_contract(self, version):
        return json.loads((self.root / f"tests/release/v{version}-qualification.json").read_bytes())

    def package(self, platform, **overrides):
        name = f"pg_trickle-{self.contract['release_version']}-pg18-{platform}"
        wrapper = self.dist / f"release-{platform}"
        wrapper.mkdir(exist_ok=True)
        source = self.dist.parent / name
        source.mkdir(exist_ok=True)
        (source / "release-candidate.json").write_text(json.dumps({
            "candidate_commit": self.candidate, "build_kind": "exact-release",
            "feature_scope": "default-release", "build_provenance": self.contract["build_provenance"],
            **overrides,
        }))
        (source / "lib").mkdir(exist_ok=True)
        (source / "lib/pg_trickle.so").write_bytes(b"fixture")
        fmt = "zip" if platform == "windows-amd64" else "gztar"
        return Path(shutil.make_archive(str(wrapper / name), fmt, source.parent, name))

    def test_run_51533052224_route_is_not_a_package_and_macos_is_still_required(self):
        expected = [self.package(key) for key in ("linux-amd64", "linux-arm64", "windows-amd64")]
        original = subprocess.run([
            sys.executable, "scripts/release_evidence.py", "--output", str(self.dist.parent / "out.json"),
            "--qualification", "tests/release/v0.111.0-qualification.json", "--version", "0.111.0",
            "--candidate-commit", self.candidate, "--artifact", *sorted(self.dist.glob("release-*/*")),
        ], cwd=self.root, capture_output=True, text=True)
        self.assertNotEqual(original.returncode, 0)
        self.assertIn("'RELEASE-PUBLICATION-ROUTE.json' must match exactly one qualified platform", original.stderr)
        self.assertEqual(select_packages(self.dist, self.contract, self.candidate, "linux-amd64"), expected[:1])
        with self.assertRaisesRegex(ValueError, "release-macos-arm64"):
            select_packages(self.dist, self.contract, self.candidate)
        expected.insert(2, self.package("macos-arm64"))
        self.assertCountEqual(select_packages(self.dist, self.contract, self.candidate), expected)
        self.assertTrue(self.route.is_file())
        self.route.write_text("{}")
        with self.assertRaisesRegex(ValueError, "routing metadata"):
            select_packages(self.dist, self.contract, self.candidate)

    def test_unexpected_or_duplicate_download_cannot_supply_package(self):
        linux = self.package("linux-amd64")
        self.package("linux-arm64")
        other = self.dist / "release-other"
        other.mkdir()
        shutil.copy(linux, other / linux.name.replace("linux-amd64", "macos-arm64"))
        with self.assertRaisesRegex(ValueError, "unexpected release artifacts"):
            select_packages(self.dist, self.contract, self.candidate)
        duplicate = linux.with_name("copy-" + linux.name)
        shutil.copy(linux, duplicate)
        with self.assertRaisesRegex(ValueError, "exactly one"):
            select_packages(self.dist, self.contract, self.candidate, "linux-amd64")
        linux.unlink()
        with self.assertRaisesRegex(ValueError, "exactly one"):
            select_packages(self.dist, self.contract, self.candidate, "linux-amd64")

    def test_wrong_archive_root_candidate_and_provenance_block_before_extraction(self):
        key = "linux-amd64"
        linux = self.package(key)
        shutil.copy(self.package("linux-arm64"), linux)
        with self.assertRaisesRegex(ValueError, "no candidate identity"):
            select_packages(self.dist, self.contract, self.candidate, key)
        for change in ({"candidate_commit": "f" * 40}, {"build_provenance": {}}, {"feature_scope": "light"}):
            self.package(key, **change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                select_packages(self.dist, self.contract, self.candidate, key)

    def test_staging_requires_exact_qualified_checksums(self):
        linux = self.package("linux-amd64")
        record = {"artifact_id": "linux-amd64", "build_status": "passed", "path": str(linux),
                  "sha256": hashlib.sha256(linux.read_bytes()).hexdigest()}
        evidence = {"release_version": "0.111.0", "status": "passed",
                    "candidate_commit": self.candidate, "artifacts": [record]}
        verify_qualified_packages([linux], evidence, "0.111.0", self.candidate)
        linux.write_bytes(b"substituted")
        with self.assertRaisesRegex(ValueError, "checksums"):
            verify_qualified_packages([linux], evidence, "0.111.0", self.candidate)

    def test_historical_contracts_preserve_optional_windows_and_required_packages(self):
        for version in ("0.109.0", "0.110.0", "0.111.0"):
            self.contract = self.load_contract(version)
            expected = [self.package(key) for key in ("linux-amd64", "linux-arm64", "macos-arm64")]
            with self.subTest(version=version):
                self.assertCountEqual(select_packages(self.dist, self.contract, self.candidate), expected)
            for path in expected:
                path.unlink()

    def test_release_workflow_passes_only_validated_paths(self):
        workflow = (self.root / ".github/workflows/release.yml").read_text()
        self.assertNotIn("--artifact dist/release-*/*", workflow)
        self.assertNotIn("find dist/release-", workflow)
        self.assertIn('scripts/select_release_packages.py dist > "$RUNNER_TEMP/packages.txt"', workflow)
        self.assertIn('--artifact "${packages[@]}"', workflow)
        self.assertIn("scripts/select_release_packages.py artifacts --evidence", workflow)


class ReleaseEvidenceTests(unittest.TestCase):
    def test_v0110_window_measurement_requires_full_correctness_and_sample_matrix(self) -> None:
        root = Path(__file__).resolve().parents[1]
        fixture = root / "tests/fixtures/release-evidence/window-partition-matching-50746760657.zip"
        with zipfile.ZipFile(fixture) as archive:
            measurement = json.loads(archive.read("raw/window-partition-matching.json"))
        suite_id = "window-partition-matching"
        contract = {"release_version": "0.110.0"}
        results = [{"suite_id": suite_id, "status": "passed"}]
        validate_v0110_measurement(suite_id, measurement, results, contract, {})
        for change in ("missing-cell", "bad-correctness", "fallback", "short-samples", "boolean-partition"):
            changed = json.loads(json.dumps(measurement))
            if change == "missing-cell":
                changed["matrix"].pop()
            elif change == "bad-correctness":
                changed["matrix"][0]["correctness"] = "failed"
            elif change == "fallback":
                changed["matrix"][0]["samples"][0]["was_full_fallback"] = True
            elif change == "boolean-partition":
                changed["matrix"][0]["samples"][0]["changed_partitions"] = True
            else:
                changed["matrix"][0]["samples"].pop()
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_v0110_measurement(suite_id, changed, results, contract, {})

    def test_v0110_polling_and_pgxn_measurements_reject_incomplete_structured_evidence(self) -> None:
        contract = {"release_version": "0.110.0"}
        polling = {
            "schema_version": 1, "extension_version": "0.110.0",
            "cases": [{"id": case, "source_rows": 1, "source_capture_ms": 0.5, "refresh_ms": [1.0],
                       "snapshot_before": [1, 2], "snapshot_after": [1, 2]}
                      for case in ("wide-unchanged", "small-unchanged", "one-row-changed", "all-rows-changed")],
        }
        result = [{"suite_id": "polling-snapshot-witness", "status": "passed"}]
        validate_v0110_measurement("polling-snapshot-witness", polling, result, contract, {})
        changed = json.loads(json.dumps(polling))
        changed["cases"].pop()
        with self.assertRaisesRegex(ValueError, "cases"):
            validate_v0110_measurement("polling-snapshot-witness", changed, result, contract, {})

        required = ["archive-build-and-verification", "source-build", "fresh-install-smoke",
                    "published-v0.109.0-upgrade", "supported-upgrade-matrix",
                    "unsupported-source-and-overlay-containment"]
        files = [{"path": "extension", "bytes": 1, "sha256": "a" * 64}]
        pgxn = {
            "schema_version": 1, "extension_version": "0.110.0",
            "source_build": "passed", "fresh_install_smoke": "passed",
            "published_v0_109_0_upgrade": "passed", "supported_upgrade_matrix": "passed",
            "unsupported_source_and_overlay_containment": "passed",
            "pgxn_archive": {"path": "pg_trickle.zip", "bytes": 1, "sha256": "b" * 64},
            "source_install_payload": {"files": files, "sha256": canonical_digest(files)},
            "cases": [{"id": case, "status": "passed"} for case in required],
        }
        result = [{"suite_id": "pgxn-source-preflight", "status": "passed"}]
        spec = {"required_cases": required}
        validate_v0110_measurement("pgxn-source-preflight", pgxn, result, contract, spec)
        changed = json.loads(json.dumps(pgxn))
        changed["cases"][-1]["status"] = "failed"
        with self.assertRaisesRegex(ValueError, "cases"):
            validate_v0110_measurement("pgxn-source-preflight", changed, result, contract, spec)

        # v0.111.0 must require published-v0.110.0-upgrade and reject the stale v0.109.0 case.
        contract_111 = {"release_version": "0.111.0", "source_versions": ["0.110.0", "0.109.0", "0.108.3", "0.106.1"]}
        required_111 = [
            "archive-build-and-verification", "source-build", "fresh-install-smoke",
            "published-v0.110.0-upgrade", "supported-upgrade-matrix",
            "unsupported-source-and-overlay-containment",
        ]
        pgxn_111 = {
            "schema_version": 1, "extension_version": "0.111.0",
            "source_build": "passed", "fresh_install_smoke": "passed",
            "published_v0_110_0_upgrade": "passed", "supported_upgrade_matrix": "passed",
            "unsupported_source_and_overlay_containment": "passed",
            "pgxn_archive": {"path": "pg_trickle.zip", "bytes": 1, "sha256": "b" * 64},
            "source_install_payload": {"files": files, "sha256": canonical_digest(files)},
            "cases": [{"id": case, "status": "passed"} for case in required_111],
        }
        validate_v0110_measurement("pgxn-source-preflight", pgxn_111, result, contract_111, {"required_cases": required_111})
        with self.assertRaises(ValueError):
            validate_v0110_measurement("pgxn-source-preflight", pgxn, result, contract_111, {"required_cases": required_111})

    def test_explicit_container_image_identity_is_retained_and_enforced(self) -> None:
        expected = "sha256:" + "a" * 64
        other = "sha256:" + "b" * 64
        container = "c" * 64
        files = [{"path": "extension", "bytes": 1, "sha256": "x"}]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "attestations.json"
            args = ["attest", "--container", container, "--candidate-root", directory, "--output", str(output)]
            with (
                patch.dict(os.environ, {"PGT_RELEASE_EXPECTED_IMAGE_ID": expected}),
                patch.object(sys, "argv", args),
                patch.object(release_install_attestation, "payload_files", return_value=files),
                patch.object(release_install_attestation, "server_observation", return_value={"container_id": container}),
                patch.object(release_install_attestation, "installed_files", return_value=files),
                patch.object(release_install_attestation.subprocess, "run") as inspect,
                redirect_stderr(io.StringIO()),
            ):
                inspect.return_value = subprocess.CompletedProcess([], 0, expected + "\n", "")
                self.assertEqual(release_install_attestation.main(), 0)
                inspect.return_value = subprocess.CompletedProcess([], 0, other + "\n", "")
                self.assertEqual(release_install_attestation.main(), 1)
                inspect.return_value = subprocess.CompletedProcess([], 1, "", "inspect failed")
                with self.assertRaisesRegex(RuntimeError, "inspect failed"):
                    release_install_attestation.main()
                inspect.return_value = subprocess.CompletedProcess([], 0, "missing", "")
                with self.assertRaisesRegex(ValueError, "container image ID"):
                    release_install_attestation.main()
            observations = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual([item["image"]["observed"] for item in observations], [expected, other])
            with self.assertRaisesRegex(ValueError, "expected image ID"):
                release_install_attestation.image_observation("test", "mutable:tag")
            with patch.dict(os.environ, {"PGT_RELEASE_EXPECTED_IMAGE_ID": expected}), \
                 patch.object(sys, "argv", ["attest", "--container", "mutable-name", "--candidate-root", directory, "--output", str(output)]):
                with self.assertRaisesRegex(ValueError, "immutable container ID"):
                    release_install_attestation.main()
            with (patch.dict(os.environ, {"PGT_RELEASE_EXPECTED_IMAGE_ID": expected}),
                  patch.object(sys, "argv", args),
                  patch.object(release_install_attestation, "payload_files", return_value=files),
                  patch.object(release_install_attestation, "server_observation", return_value={"container_id": "d" * 64})):
                with self.assertRaisesRegex(ValueError, "different container ID"):
                    release_install_attestation.main()
            with (
                patch.dict(os.environ, {}, clear=True), patch.object(sys, "argv", args),
                patch.object(release_install_attestation, "payload_files", return_value=files),
                patch.object(release_install_attestation, "server_observation", return_value={}),
                patch.object(release_install_attestation, "installed_files", return_value=files),
                patch.object(release_install_attestation, "image_observation") as inspect,
            ):
                self.assertEqual(release_install_attestation.main(), 0)
                inspect.assert_not_called()
            self.assertNotIn("image", json.loads(output.read_text(encoding="utf-8"))[-1])

    def test_restart_attestation_requires_matching_image_in_prior_observation(self) -> None:
        image = {"expected": "sha256:" + "a" * 64, "observed": "sha256:" + "a" * 64}
        container = "c" * 64
        observation = {"payload_digest": "d" * 64, "installed_payload_digest": "d" * 64,
                       "image": image, "server": {"container_id": container, "postmaster_start_time": "101"}}
        prior = {**observation, "server": {"container_id": container, "postmaster_start_time": "100"}}
        self.assertEqual(release_install_attestation.restart_check([prior], observation)["status"], "passed")
        for previous in ({k: v for k, v in prior.items() if k != "image"},
                         {**prior, "image": {**image, "observed": "sha256:" + "b" * 64}}):
            self.assertEqual(release_install_attestation.restart_check([previous], observation)["status"], "failed")
        no_image = {k: v for k, v in observation.items() if k != "image"}
        self.assertEqual(release_install_attestation.restart_check([prior], no_image)["status"], "failed")

    def test_combined_image_and_restart_checks_both_fail_closed(self) -> None:
        image = "sha256:" + "a" * 64
        wrong = "sha256:" + "b" * 64
        container = "c" * 64
        files = [{"path": "extension", "bytes": 1, "sha256": "x"}]
        for new_time, new_image, expected_status in (("101", image, 0), ("100", image, 1), ("101", wrong, 1)):
            with self.subTest(time=new_time, image=new_image), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "attestations.json"
                argv = ["attest", "--container", container, "--candidate-root", directory, "--output", str(output)]
                before = {"container_id": container, "postmaster_start_time": "100"}
                after = {"container_id": container, "postmaster_start_time": new_time}
                with (patch.dict(os.environ, {"PGT_RELEASE_EXPECTED_IMAGE_ID": image}),
                      patch.object(sys, "argv", argv),
                      patch.object(release_install_attestation, "payload_files", return_value=files),
                      patch.object(release_install_attestation, "installed_files", return_value=files),
                      patch.object(release_install_attestation, "server_observation", side_effect=[before, after]),
                      patch.object(release_install_attestation.subprocess, "run") as inspect,
                      redirect_stderr(io.StringIO())):
                    inspect.return_value = subprocess.CompletedProcess([], 0, image, "")
                    self.assertEqual(release_install_attestation.main(), 0)
                    inspect.return_value = subprocess.CompletedProcess([], 0, new_image, "")
                    with patch.object(sys, "argv", [*argv, "--require-new-postmaster"]):
                        self.assertEqual(release_install_attestation.main(), expected_status)
                records = json.loads(output.read_text(encoding="utf-8"))
                self.assertEqual(len(records), 2)
                self.assertEqual(records[-1]["image"]["observed"], new_image)
                self.assertEqual(records[-1]["restart_check"]["status"], "passed" if expected_status == 0 else "failed")

    def test_pgvector_raw_measurements_require_complete_status(self) -> None:
        contract = {"postgresql_major": 18}
        for suite_id in ("live-rag-100k", "centroid-cost-matrix", "subscription-scale-100k"):
            suite_results = [{"suite_id": suite_id, "postgresql_version": "18.7"}]
            measurement = {"status": "complete", "cases": [{}], "postgresql_version": "18.7"}
            with self.subTest(suite=suite_id):
                validate_pgvector_measurement(suite_id, measurement, suite_results, contract)
            for status in ("passed", "running", "failed", None):
                with self.subTest(suite=suite_id, status=status):
                    with self.assertRaisesRegex(ValueError, "did not complete"):
                        validate_pgvector_measurement(
                            suite_id, {**measurement, "status": status}, suite_results, contract
                        )
            for changes, message in (
                ({"cases": []}, "zero cases"),
                ({"postgresql_version": "18.6"}, "differs from its suite record"),
            ):
                with self.subTest(suite=suite_id, changes=changes):
                    with self.assertRaisesRegex(ValueError, message):
                        validate_pgvector_measurement(suite_id, {**measurement, **changes}, suite_results, contract)

    def test_failed_command_attempt_cannot_be_reported_as_passed(self) -> None:
        cases = [[{"id": CASE, "status": "passed"}]]
        self.assertEqual(attempt_records([], 1, {})[0]["status"], "failed")
        self.assertEqual(attempt_records(cases, 1, {})[0]["status"], "failed")
        self.assertEqual(attempt_records(cases, 0, {})[0]["status"], "passed")

    def test_installation_attestation_fails_on_mismatch_and_keeps_evidence(self) -> None:
        expected = [{"path": "extension", "bytes": 1, "sha256": "expected"}]
        mismatch = [{"path": "extension", "bytes": 1, "sha256": "different"}]
        messages = io.StringIO()
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "attestations.json"
            args = ["attest", "--container", "test", "--candidate-root", directory, "--output", str(output)]
            with (
                patch.object(sys, "argv", args),
                patch.object(release_install_attestation, "payload_files", return_value=expected),
                patch.object(release_install_attestation, "server_observation", return_value={}),
                patch.object(release_install_attestation, "installed_files", side_effect=[expected, mismatch]),
                redirect_stderr(messages),
            ):
                self.assertEqual(release_install_attestation.main(), 0)
                self.assertEqual(release_install_attestation.main(), 1)
            observations = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(observations[0]["installed_files"], expected)
            self.assertEqual(observations[1]["installed_files"], mismatch)
            self.assertIn("payload differs", messages.getvalue())

    def test_post_restart_attestation_requires_new_postmaster_and_retains_failure(self) -> None:
        files = [{"path": "extension", "bytes": 1, "sha256": "expected"}]
        container = "a" * 64
        for current, expected_status in (("100.000001", 1), ("99.0", 1), ("100.000002", 0)):
            with self.subTest(current=current), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "attestations.json"
                argv = ["attest", "--container", "test", "--candidate-root", directory, "--output", str(output)]
                initial = {"container_id": container, "postmaster_start_time": "100.000001"}
                restarted = {"container_id": container, "postmaster_start_time": current}
                with (patch.object(sys, "argv", argv),
                      patch.object(release_install_attestation, "payload_files", return_value=files),
                      patch.object(release_install_attestation, "installed_files", return_value=files),
                      patch.object(release_install_attestation, "server_observation", side_effect=[initial, restarted]),
                      redirect_stderr(io.StringIO())):
                    self.assertEqual(release_install_attestation.main(), 0)
                    with patch.object(sys, "argv", [*argv, "--require-new-postmaster"]):
                        self.assertEqual(release_install_attestation.main(), expected_status)
                records = json.loads(output.read_text(encoding="utf-8"))
                self.assertEqual(len(records), 2)
                self.assertEqual(records[1]["restart_check"]["status"], "passed" if expected_status == 0 else "failed")
                self.assertEqual(records[1]["restart_check"]["previous_start_time"], "100.000001")
                self.assertEqual(records[1]["restart_check"]["current_start_time"], current)

    def test_post_restart_attestation_rejects_missing_or_untrusted_prior(self) -> None:
        container = "b" * 64
        observation = {"candidate_commit": "c", "artifact_digest": "d", "payload_digest": "d" * 64,
                       "installed_payload_digest": "d" * 64, "server": {"container_id": container,
                       "postmaster_start_time": "101"}}
        prior = {**observation, "server": {"container_id": container, "postmaster_start_time": "100"}}
        for previous in ([], [{**prior, "server": {**prior["server"], "container_id": "c" * 64}}],
                         [{**prior, "installed_payload_digest": "different"}],
                         [{**prior, "restart_check": {"status": "failed"}}],
                         [{**prior, "server": {**prior["server"], "postmaster_start_time": "NaN"}}]):
            with self.subTest(previous=previous):
                self.assertEqual(release_install_attestation.restart_check(previous, observation)["status"], "failed")

    def test_installed_files_batches_docker_exec_and_rejects_symlinks_and_mismatches(self) -> None:
        files = [
            {"path": "usr/lib/postgresql/18/lib/pg_trickle.so", "bytes": 42, "sha256": "a" * 64},
            {"path": "usr/share/postgresql/18/extension/pg_trickle.control", "bytes": 0, "sha256": "b" * 64},
        ]
        good_output = "\n".join(
            [
                "42\tregular file\t/usr/lib/postgresql/18/lib/pg_trickle.so",
                "0\tregular empty file\t/usr/share/postgresql/18/extension/pg_trickle.control",
                release_install_attestation._BATCH_MARKER,
                f"{'a' * 64}  /usr/lib/postgresql/18/lib/pg_trickle.so",
                f"{'b' * 64}  /usr/share/postgresql/18/extension/pg_trickle.control",
            ]
        )
        with patch.object(release_install_attestation, "docker_exec", return_value=good_output) as mock_exec:
            observed = release_install_attestation.installed_files("pgt-test-c", files)
        self.assertEqual(mock_exec.call_count, 1)
        self.assertEqual(observed, files)

        symlink_output = good_output.replace("\tregular file\t", "\tsymbolic link\t", 1)
        with patch.object(release_install_attestation, "docker_exec", return_value=symlink_output):
            with self.assertRaisesRegex(RuntimeError, "not a regular file"):
                release_install_attestation.installed_files("pgt-test-c", files)

        missing_marker = "42\tregular file\t/usr/lib/postgresql/18/lib/pg_trickle.so"
        with patch.object(release_install_attestation, "docker_exec", return_value=missing_marker):
            with self.assertRaisesRegex(RuntimeError, "SHA-256 separator"):
                release_install_attestation.installed_files("pgt-test-c", files)

        reordered_sha = "\n".join(
            [
                "42\tregular file\t/usr/lib/postgresql/18/lib/pg_trickle.so",
                "0\tregular empty file\t/usr/share/postgresql/18/extension/pg_trickle.control",
                release_install_attestation._BATCH_MARKER,
                f"{'b' * 64}  /usr/share/postgresql/18/extension/pg_trickle.control",
                f"{'a' * 64}  /usr/lib/postgresql/18/lib/pg_trickle.so",
            ]
        )
        with patch.object(release_install_attestation, "docker_exec", return_value=reordered_sha):
            with self.assertRaisesRegex(RuntimeError, "sha256sum path mismatch"):
                release_install_attestation.installed_files("pgt-test-c", files)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux stat and sha256sum")
    def test_installed_files_executes_real_stat_format(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            files = []
            for name, data in [("payload with space", b"candidate"), ("empty", b"")]:
                path = root / name
                path.write_bytes(data)
                files.append(
                    {
                        "path": path.as_posix().lstrip("/"),
                        "bytes": len(data),
                        "sha256": hashlib.sha256(data).hexdigest(),
                    }
                )

            def local_exec(_container: str, *args: str) -> str:
                return subprocess.check_output(args, text=True).strip()

            with patch.object(release_install_attestation, "docker_exec", side_effect=local_exec) as mock_exec:
                self.assertEqual(release_install_attestation.installed_files("local", files), files)
                self.assertEqual(mock_exec.call_count, 1)
                (root / "payload with space").unlink()
                (root / "payload with space").symlink_to(root / "empty")
                with self.assertRaisesRegex(RuntimeError, "not a regular file"):
                    release_install_attestation.installed_files("local", files)

    def test_original_window_artifact_replays_required_execution_count(self) -> None:
        root = Path(__file__).resolve().parents[1]
        fixture = root / "tests/fixtures/release-evidence/window-partition-matching-50746760657.zip"
        provenance = json.loads(
            (root / "tests/fixtures/release-evidence/window-partition-matching-50746760657.json")
            .read_text(encoding="utf-8")
        )
        archive_bytes = fixture.read_bytes()
        self.assertEqual(
            hashlib.sha256(archive_bytes).hexdigest(),
            "2511fbf1509e6f37aacf515c575be4114ff82653d497c8a00c42172910d06b0f",
        )
        self.assertEqual(provenance["artifact_sha256"], hashlib.sha256(archive_bytes).hexdigest())
        self.assertEqual(len(archive_bytes), 223103)
        with zipfile.ZipFile(fixture) as archive:
            result = json.loads(archive.read("results/window-partition-matching.json"))
            measurement_bytes = archive.read("raw/window-partition-matching.json")
            log_bytes = archive.read("logs/window-partition-matching.log")
        measurement = json.loads(measurement_bytes)
        contract = json.loads((root / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8"))
        suite = next(item for item in contract["required_suites"] if item["id"] == "window-partition-matching")
        self.assertEqual(provenance["run_id"], 50746760657)
        self.assertEqual(provenance["artifact_id"], 17417353425)
        self.assertEqual(provenance["artifact_name"], "qualification-evidence-regular-window-partition-matching")
        self.assertEqual(provenance["run_attempt"], 1)
        self.assertEqual(provenance["candidate_commit"], "7743e873ee94d4fdb40b2c6c8463133b234f8742")
        self.assertEqual(
            provenance["candidate_package_sha256"],
            "307d94941c493bc552d9171f0a22d41332458e70d13922bcb9d9e47ba6d2a2d2",
        )
        self.assertEqual(result["candidate_commit"], provenance["candidate_commit"])
        self.assertEqual(result["candidate_identity"]["candidate_commit"], provenance["candidate_commit"])
        self.assertEqual(result["artifact_id"], "linux-amd64")
        self.assertEqual(result["artifact_digest"], provenance["candidate_package_sha256"])
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["executed_tests"], 0)
        self.assertEqual(result["measurement_evidence"]["sha256"], hashlib.sha256(measurement_bytes).hexdigest())
        self.assertEqual(result["log"]["sha256"], hashlib.sha256(log_bytes).hexdigest())

        output = log_bytes.decode("utf-8")
        machine = machine_summary(output)
        self.assertIsNotNone(machine)
        self.assertEqual(machine[0], len(suite["required_cases"]))
        self.assertEqual(machine[1], 0)
        cases = machine_case_attempts(output, suite["required_cases"])
        self.assertEqual(result["selected_cases"], suite["required_cases"])
        self.assertEqual(len(cases), 1)
        self.assertEqual([case["status"] for case in cases[0]], ["passed"] * len(suite["required_cases"]))
        self.assertIsNone(validate_case_evidence(result, suite))
        self.assertIsNone(validate_case_log(result, suite, output))
        count = executed_test_count(output, suite["kind"], measurement, True, "machine")
        self.assertEqual(count, len(suite["required_cases"]))
        with self.assertRaisesRegex(ValueError, "executed_tests does not match"):
            validate_executed_test_count(result, suite, output)
        recovered = {**result, "executed_tests": count}
        self.assertIsNone(validate_executed_test_count(recovered, suite, output))

    def test_machine_required_cases_do_not_fall_back_to_measurement_rows(self) -> None:
        measurement = {"matrix": [{"cell": 1}, {"cell": 2}]}
        self.assertEqual(executed_test_count("", "measurement", measurement, True, "machine"), 0)
        self.assertEqual(executed_test_count("", "measurement", measurement, True, "measurement"), 0)

    def test_test_execution_count_fallbacks_preserve_failed_and_measurement_units(self) -> None:
        self.assertEqual(
            executed_test_count(
                '{"type":"suite","event":"failed","passed":0,"failed":1}', "measurement", {}, True, "machine"
            ),
            1,
        )
        self.assertEqual(executed_test_count("test result: ok. 2 passed; 1 failed; 4 ignored;", "test", None, True, "machine"), 3)
        self.assertEqual(executed_test_count("", "measurement", {"cases": [{}, {}]}, False, "machine"), 2)
        self.assertEqual(executed_test_count("", "measurement", {"compared_benchmarks": 46}, False, "machine"), 46)
        self.assertEqual(executed_test_count("", "test", None, False, "machine"), 0)
        self.assertEqual(executed_test_count("{}", "check", None, False, "machine"), 1)
        self.assertEqual(
            executed_test_count('{"type":"suite","event":"ok","passed":1,"failed":0}', "measurement",
                                {"workloads": [{}, {}, {}]}, False, "machine"),
            3,
        )

    def test_ignored_and_filtered_cases_do_not_count_as_executed(self) -> None:
        ignored = "\n".join(
            [
                '{"type":"suite","event":"ok","passed":0,"failed":0,"ignored":1,"filtered_out":29}',
                '{"type":"test","event":"ignored","name":"pg_trickle::e2e_example_tests$test_required_case"}',
            ]
        )
        self.assertEqual(machine_summary(ignored), (0, 0, 1))
        self.assertEqual(
            machine_case_attempts(ignored, [CASE]),
            [[{"id": CASE, "status": "ignored"}]],
        )
        self.assertEqual(executed_test_count(ignored, "test", None, True, "machine"), 0)

        skipped = '{"type":"test","event":"skipped","name":"pg_trickle::e2e_example_tests$test_required_case"}'
        self.assertEqual(machine_case_attempts(skipped, [CASE]), [[{"id": CASE, "status": "skipped"}]])

        filtered = '{"type":"suite","event":"ok","passed":0,"failed":0,"ignored":0,"filtered_out":30}'
        self.assertEqual(machine_summary(filtered), (0, 0, 0))
        self.assertEqual(machine_case_attempts(filtered, [CASE]), [])
        self.assertEqual(executed_test_count(filtered, "test", None, True, "machine"), 0)

    def test_machine_case_parser_preserves_full_test_identity(self) -> None:
        case = "e2e_sensitivity_baseline_tests::test_oracle_detects_schema_mismatch"
        self.assertEqual(
            machine_case_attempts(
                "\n".join(
                    [
                        '{"type":"test","event":"started","name":"pg_trickle::e2e_sensitivity_baseline_tests$test_oracle_detects_schema_mismatch"}',
                        '{"type":"test","event":"ok","name":"pg_trickle::e2e_sensitivity_baseline_tests$test_oracle_detects_schema_mismatch"}',
                    ]
                ),
                [case],
            ),
            [[{"id": case, "status": "passed"}]],
        )

    def test_machine_case_parser_ignores_non_object_json_lines(self) -> None:
        output = "\n".join(
            [
                '"search_path=pgtrickle, pg_catalog, pg_temp"',
                "123",
                '["list", "line"]',
                '{"type":"test","event":"ok","name":"pg_trickle::e2e_example_tests$test_required_case"}',
            ]
        )
        self.assertEqual(
            machine_case_attempts(output, [CASE]),
            [[{"id": CASE, "status": "passed"}]],
        )

    def test_machine_case_parser_keeps_retried_failures(self) -> None:
        name = "pg_trickle::e2e_example_tests$test_required_case"
        output = "\n".join(
            f'{{"type":"test","event":"{event}","name":"{name}#{attempt}"}}'
            for event, attempt in (("failed", 1), ("ok", 2))
        )
        self.assertEqual(
            machine_case_attempts(output, [CASE]),
            [[{"id": CASE, "status": "failed"}], [{"id": CASE, "status": "passed"}]],
        )

    def test_required_case_omission_is_rejected(self) -> None:
        result = {
            "suite_id": "example",
            "selected_cases": [CASE],
            "observed_cases": [],
        }
        with self.assertRaisesRegex(ValueError, "observed case"):
            validate_case_evidence(result, {"required_cases": [CASE]})

    def test_failed_retry_cannot_be_erased(self) -> None:
        result = {
            "suite_id": "example",
            "status": "passed",
            "retry_count": 1,
            "attempts": [
                {"attempt": 1, "status": "failed", "cases": []},
                {"attempt": 2, "status": "passed", "cases": []},
            ],
        }
        with self.assertRaisesRegex(ValueError, "non-passing attempt"):
            validate_attempts(result, {"required": True})

    def test_failed_suite_verdict_can_be_retained_for_blocked_evidence(self) -> None:
        target = Path.cwd() / "target"
        target.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="pgt-release-evidence-", dir=target) as temporary:
            log_path = Path(temporary) / "attempt.log"
            log_path.write_bytes(b"measurement completed; release budget failed\n")
            log = {
                "path": log_path.relative_to(Path.cwd()).as_posix(),
                "bytes": log_path.stat().st_size,
                "sha256": hashlib.sha256(log_path.read_bytes()).hexdigest(),
            }
            result = {
                "suite_id": "criterion-regression",
                "status": "failed",
                "retry_count": 0,
                "attempts": [{"attempt": 1, "status": "passed", "cases": [], "log": log}],
            }

            self.assertIsNone(validate_attempts(result, {"required": True}))

    def test_failed_or_unrun_required_case_cannot_be_reported_passed(self) -> None:
        result = {
            "suite_id": "recovery",
            "status": "failed",
            "selected_cases": [CASE],
            "observed_cases": [{"id": CASE, "status": "failed"}],
        }
        for status in ("failed", "skipped", "ignored", "missing"):
            with self.subTest(status=status):
                result["observed_cases"] = [{"id": CASE, "status": status}]
                self.assertIsNone(validate_case_evidence(result, {"required_cases": [CASE]}))
                result["status"] = "passed"
                with self.assertRaisesRegex(ValueError, "did not pass"):
                    validate_case_evidence(result, {"required_cases": [CASE]})
                result["status"] = "failed"

    def test_failed_machine_event_cannot_be_dropped_from_result(self) -> None:
        name = "pg_trickle::e2e_example_tests$test_required_case"
        output = "\n".join(
            f'{{"type":"test","event":"{event}","name":"{name}"}}'
            for event in ("failed", "ok")
        )
        result = {
            "suite_id": "example",
            "attempts": [{"cases": [{"id": CASE, "status": "passed"}]}],
            "observed_cases": [{"id": CASE, "status": "passed"}],
        }
        with self.assertRaisesRegex(ValueError, "machine events"):
            validate_case_log(result, {"required_cases": [CASE]}, output)

    def test_installed_payload_mismatch_is_rejected(self) -> None:
        files = [{"path": "usr/lib/postgresql/18/lib/pg_trickle.so", "bytes": 3, "sha256": "abc"}]
        result = {
            "suite_id": "example",
            "candidate_commit": "a" * 40,
            "artifact_id": "linux-amd64",
            "artifact_digest": "artifact",
            "platform": "linux-amd64",
            "build_kind": "exact-release",
            "feature_scope": "default-release",
            "candidate_payload": {"files": files, "sha256": canonical_digest(files)},
            "server_configuration": [{}],
            "installation_observations": [{
                "candidate_commit": "a" * 40,
                "artifact_id": "linux-amd64",
                "artifact_digest": "artifact",
                "platform": "linux-amd64",
                "build_kind": "exact-release",
                "feature_scope": "default-release",
                "payload_digest": canonical_digest(files),
                "installed_payload_digest": canonical_digest([{"path": files[0]["path"], "bytes": 4, "sha256": "def"}]),
                "candidate_files": files,
                "installed_files": [{"path": files[0]["path"], "bytes": 4, "sha256": "def"}],
                "server": {"fresh_postmaster": True, "server_version": "18.6"},
            }],
        }
        with self.assertRaisesRegex(ValueError, "installed payload"):
            validate_installation(
                result,
                {"runtime": True},
                {"sha256": "artifact", "payload_manifest": result["candidate_payload"]},
                {},
            )

    def test_pgxn_source_build_attestation_is_bound_to_source_payload(self) -> None:
        release_files = [
            {"path": "usr/lib/postgresql/18/lib/pg_trickle.so", "bytes": 3, "sha256": "a" * 64},
            {"path": "usr/share/postgresql/18/extension/pg_trickle.control", "bytes": 7, "sha256": "b" * 64},
        ]
        source_files = [
            {"path": release_files[0]["path"], "bytes": 4, "sha256": "c" * 64},
            release_files[1],
        ]
        source_payload = {"files": source_files, "sha256": canonical_digest(source_files)}
        measurement = {
            "candidate_commit": "a" * 40,
            "source_build": "passed",
            "pgxn_archive": {"bytes": 10, "sha256": "d" * 64},
            "source_install_payload": source_payload,
            "cases": [
                {"id": case, "status": "passed"}
                for case in (
                    "archive-build-and-verification",
                    "source-build",
                    "fresh-install-smoke",
                    "published-v0.109.0-upgrade",
                    "supported-upgrade-matrix",
                    "unsupported-source-and-overlay-containment",
                )
            ],
        }
        result = {
            "suite_id": "pgxn-source-preflight",
            "candidate_commit": "a" * 40,
            "artifact_id": "linux-amd64",
            "artifact_digest": "artifact",
            "platform": "linux-amd64",
            "postgresql_version": "18.6",
            "build_kind": "exact-release",
            "feature_scope": "default-release",
            "candidate_payload": {"files": release_files, "sha256": canonical_digest(release_files)},
            "measurement": measurement,
            "server_configuration": [{}],
            "installation_observations": [{
                "candidate_commit": "a" * 40,
                "artifact_id": "linux-amd64",
                "artifact_digest": "artifact",
                "platform": "linux-amd64",
                "build_kind": "exact-release",
                "feature_scope": "default-release",
                "payload_digest": source_payload["sha256"],
                "installed_payload_digest": source_payload["sha256"],
                "candidate_files": source_files,
                "installed_files": source_files,
                "server": {
                    "container_id": "e" * 64,
                    "postmaster_start_epoch": 20,
                    "minimum_postmaster_start_epoch": 10,
                    "fresh_postmaster": True,
                    "server_version": "18.6",
                    "settings": {},
                },
            }],
        }
        validate_installation(
            result,
            {"runtime": True, "runtime_payload_source": "pgxn-source-build"},
            {"sha256": "artifact", "payload_manifest": result["candidate_payload"]},
            {},
        )

        measurement["source_install_payload"] = {
            "files": [source_files[0], {**release_files[1], "sha256": "f" * 64}],
            "sha256": canonical_digest([source_files[0], {**release_files[1], "sha256": "f" * 64}]),
        }
        with self.assertRaisesRegex(ValueError, "SQL payload differs"):
            validate_installation(
                result,
                {"runtime": True, "runtime_payload_source": "pgxn-source-build"},
                {"sha256": "artifact", "payload_manifest": result["candidate_payload"]},
                {},
            )

    def test_measurement_cases_bind_pgxn_acceptance_without_machine_test_ids(self) -> None:
        required = ["archive-build", "source-build", "fresh-install"]
        measurement = {"cases": [{"id": identity, "status": "passed"} for identity in required]}
        cases = measurement_case_attempts(measurement, required)
        result = {
            "suite_id": "pgxn-source-preflight",
            "measurement": measurement,
            "attempts": [{"attempt": 1, "status": "passed", "cases": cases[0]}],
            "observed_cases": cases[0],
        }
        nested_test_log = '{"type":"test","event":"ok","name":"e2e_smoke_tests$test_create_extension"}'
        validate_case_log(
            result,
            {"required_cases": required, "required_case_source": "measurement"},
            nested_test_log,
        )

        incomplete = measurement_case_attempts({"cases": measurement["cases"][:-1]}, required)
        self.assertEqual(incomplete[0][-1], {"id": "fresh-install", "status": "missing"})
        duplicated = measurement_case_attempts(
            {"cases": [*measurement["cases"], measurement["cases"][0]]}, required
        )
        self.assertEqual(duplicated[0][0], duplicated[0][-1])
        for invalid_cases in (
            duplicated[0],
            [*cases[0], {"id": "unexpected", "status": "passed"}],
        ):
            with self.assertRaisesRegex(ValueError, "missing or unexpected observed cases"):
                validate_case_evidence(
                    {"suite_id": "pgxn-source-preflight", "selected_cases": required, "observed_cases": invalid_cases},
                    {"required_cases": required},
                )

    def test_archive_payload_manifest_is_reproducible(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "pg_trickle-0.108.0-pg18-linux-amd64"
            (root / "lib").mkdir(parents=True)
            (root / "extension").mkdir()
            (root / "lib" / "pg_trickle.so").write_bytes(b"binary")
            (root / "extension" / "pg_trickle.control").write_bytes(b"control")
            (root / "release-candidate.json").write_text("{}", encoding="utf-8")
            archive_path = Path(temporary) / "candidate.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                archive.add(root, arcname=root.name)

            manifest = archive_payload_manifest(archive_path)
            self.assertEqual(
                [file["path"] for file in manifest["files"]],
                [
                    "usr/lib/postgresql/18/lib/pg_trickle.so",
                    "usr/share/postgresql/18/extension/pg_trickle.control",
                ],
            )

    def test_structured_cli_rejects_manually_declared_suite_pass(self) -> None:
        root = Path(__file__).resolve().parents[1]
        qualification = root / "tests/release/v0.108.0-qualification.json"
        with tempfile.TemporaryDirectory() as temporary:
            completed = subprocess.run(
                [
                    sys.executable,
                    "scripts/release_evidence.py",
                    "--output",
                    str(Path(temporary) / "RELEASE-EVIDENCE.json"),
                    "--version",
                    "0.108.0",
                    "--candidate-commit",
                    "a" * 40,
                    "--qualification",
                    str(qualification),
                    "--suite",
                    "sensitivity-baseline=passed",
                ],
                cwd=root,
                text=True,
                capture_output=True,
                check=False,
            )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("manually declared suite results", completed.stderr)

    def test_release_runner_records_unavailable_runtime_diagnostic(self) -> None:
        root = Path(__file__).resolve().parents[1]
        qualification = json.loads(
            (root / "tests/release/v0.108.0-qualification.json").read_text(encoding="utf-8")
        )
        suite = next(item for item in qualification["required_suites"] if item["id"] == "sensitivity-baseline")
        diagnostic = "Docker daemon unavailable for qualification"
        suite["command_argv"] = [
            "bash", "-c", f'test "$NEXTEST_RETRIES" = 0 && test "$PGT_RELEASE_NEXTEST_RETRIES" = 0 && printf \'%s\\n\' \'{diagnostic}\'; exit 125',
        ]
        suite["command"] = " ".join(suite["command_argv"])
        candidate_commit = "a" * 40
        (root / "target").mkdir(exist_ok=True)

        with tempfile.TemporaryDirectory(prefix="pgt-unavailable-proof-", dir=root / "target") as temporary:
            directory = Path(temporary)
            package = directory / "package"
            (package / "lib").mkdir(parents=True)
            (package / "extension").mkdir()
            (package / "lib/pg_trickle.so").write_bytes(b"test library")
            (package / "extension/pg_trickle.control").write_text(
                "default_version = '0.108.0'\n", encoding="utf-8"
            )
            identity = {
                "candidate_commit": candidate_commit,
                "build_kind": qualification["build_kind"],
                "feature_scope": qualification["feature_scope"],
                "build_provenance": qualification["build_provenance"],
            }
            (package / "release-candidate.json").write_text(json.dumps(identity), encoding="utf-8")
            artifact = directory / "pg_trickle-0.108.0-pg18-linux-amd64.tar.gz"
            with tarfile.open(artifact, "w:gz") as archive:
                archive.add(package, arcname=package.name)
            contract_path = directory / "qualification.json"
            contract_path.write_text(json.dumps(qualification), encoding="utf-8")
            result_path = directory / "suite.json"
            log_path = directory / "suite.log"

            completed = subprocess.run(
                [
                    sys.executable,
                    "scripts/run_release_suite.py",
                    "--qualification",
                    str(contract_path),
                    "--suite",
                    "sensitivity-baseline",
                    "--artifact",
                    str(artifact),
                    "--candidate-commit",
                    candidate_commit,
                    "--log",
                    str(log_path),
                    "--result",
                    str(result_path),
                ],
                cwd=root,
                text=True,
                capture_output=True,
                check=False,
            )
            record = json.loads(result_path.read_text(encoding="utf-8"))
            self.assertNotEqual(completed.returncode, 0)
            self.assertNotEqual(record["status"], "passed")
            self.assertTrue(all(case["status"] == "missing" for case in record["observed_cases"]))
            self.assertIn(diagnostic, log_path.read_text(encoding="utf-8"))

            previous = {
                path: path.read_bytes()
                for path in (log_path, result_path, result_path.with_suffix(".installation.json"))
            }
            repeated = subprocess.run(completed.args, cwd=root, text=True, capture_output=True, check=False)
            self.assertNotEqual(repeated.returncode, 0)
            self.assertIn("suite evidence already exists", repeated.stderr)
            self.assertEqual({path: path.read_bytes() for path in previous}, previous)

            for kind in ("log", "result", "attestation"):
                with self.subTest(occupied=kind):
                    fresh_log = directory / f"{kind}-attempt.log"
                    fresh_result = directory / f"{kind}-attempt.json"
                    fresh_attestation = fresh_result.with_suffix(".installation.json")
                    occupied = {"log": fresh_log, "result": fresh_result, "attestation": fresh_attestation}[kind]
                    occupied.write_text("previous output\n", encoding="utf-8")
                    command = list(completed.args)
                    command[command.index("--log") + 1] = str(fresh_log)
                    command[command.index("--result") + 1] = str(fresh_result)
                    collision = subprocess.run(command, cwd=root, text=True, capture_output=True, check=False)
                    self.assertNotEqual(collision.returncode, 0)
                    self.assertIn("suite evidence already exists", collision.stderr)
                    self.assertEqual(occupied.read_text(encoding="utf-8"), "previous output\n")
                    self.assertTrue(all(path == occupied or not path.exists() for path in (fresh_log, fresh_result, fresh_attestation)))

            for kind in ("log", "result", "attestation"):
                with self.subTest(dangling=kind):
                    fresh_log = directory / f"{kind}-dangling.log"
                    fresh_result = directory / f"{kind}-dangling.json"
                    fresh_attestation = fresh_result.with_suffix(".installation.json")
                    occupied = {"log": fresh_log, "result": fresh_result, "attestation": fresh_attestation}[kind]
                    target = directory / f"{kind}-missing"
                    occupied.symlink_to(target.name)
                    command = list(completed.args)
                    command[command.index("--log") + 1] = str(fresh_log)
                    command[command.index("--result") + 1] = str(fresh_result)
                    collision = subprocess.run(command, cwd=root, text=True, capture_output=True, check=False)
                    self.assertNotEqual(collision.returncode, 0)
                    self.assertTrue(occupied.is_symlink())
                    self.assertFalse(target.exists())
                    self.assertTrue(all(path == occupied or not path.exists() for path in (fresh_log, fresh_result, fresh_attestation)))

            measurement_path = directory / "existing-measurement.json"
            measurement_path.write_text("previous measurement\n", encoding="utf-8")
            suite["measurement_file"] = str(measurement_path.relative_to(root))
            contract_path.write_text(json.dumps(qualification), encoding="utf-8")
            fresh_log = directory / "fresh.log"
            fresh_result = directory / "fresh.json"
            command = list(completed.args)
            command[command.index("--log") + 1] = str(fresh_log)
            command[command.index("--result") + 1] = str(fresh_result)
            collision = subprocess.run(command, cwd=root, text=True, capture_output=True, check=False)
            self.assertNotEqual(collision.returncode, 0)
            self.assertIn("suite evidence already exists", collision.stderr)
            self.assertEqual(measurement_path.read_text(encoding="utf-8"), "previous measurement\n")
            self.assertFalse(fresh_log.exists())
            self.assertFalse(fresh_result.with_suffix(".installation.json").exists())

            measurement_path.unlink()
            measurement_path.symlink_to("missing-measurement.json")
            dangling = subprocess.run(command, cwd=root, text=True, capture_output=True, check=False)
            self.assertNotEqual(dangling.returncode, 0)
            self.assertIn("symbolic link", dangling.stderr)
            self.assertTrue(measurement_path.is_symlink())
            self.assertFalse((directory / "missing-measurement.json").exists())
            self.assertFalse(fresh_log.exists())

            measurement_path.unlink()
            suite["kind"] = "measurement"
            suite["runtime"] = False
            suite["requires_postgresql"] = False
            suite["required_cases"] = []
            suite["command_argv"] = [
                sys.executable, "-c",
                "import json,os; from pathlib import Path; "
                "Path(os.environ['PGS_RELEASE_MEASUREMENT_JSON']).write_text(json.dumps({'cases':[{}]}))",
            ]
            suite["command"] = " ".join(suite["command_argv"])
            contract_path.write_text(json.dumps(qualification), encoding="utf-8")
            clean = subprocess.run(command, cwd=root, text=True, capture_output=True, check=False)
            self.assertEqual(clean.returncode, 0, clean.stderr)
            self.assertEqual(json.loads(fresh_result.read_text(encoding="utf-8"))["status"], "passed")
            self.assertTrue(measurement_path.is_file())

    def test_release_asset_staging_retains_and_verifies_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary)
            evidence_dir = workspace / "qualification-logs"
            log_path = evidence_dir / "logs/release.log"
            measurement_path = evidence_dir / "raw/measurement.json"
            attachment_path = evidence_dir / "raw/measurement.svg"
            package_dir = workspace / "dist/release-linux-amd64"
            output_dir = workspace / "release-files"
            for path in (log_path, measurement_path, attachment_path, package_dir / "pg_trickle-pg18-linux-amd64.tar.gz"):
                path.parent.mkdir(parents=True, exist_ok=True)
            log_path.write_bytes(b"required suite passed\n")
            measurement_path.write_bytes(b'{"kind":"database-workloads"}\n')
            attachment_path.write_bytes(b"raw measurement graph\n")
            package = package_dir / "pg_trickle-pg18-linux-amd64.tar.gz"
            package.write_bytes(b"release package bytes")

            def reference(path: Path) -> dict[str, object]:
                data = path.read_bytes()
                return {
                    "path": path.relative_to(workspace).as_posix(),
                    "bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                }

            manifest = {
                "status": "passed",
                "retained_logs": [reference(log_path)],
                "retained_measurements": [
                    {**reference(measurement_path), "attachments": [reference(attachment_path)]}
                ],
            }
            (evidence_dir / "RELEASE-EVIDENCE.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )

            stage_release_assets(evidence_dir, workspace / "dist", output_dir, workspace=workspace)

            self.assertEqual((output_dir / package.name).read_bytes(), package.read_bytes())
            with tarfile.open(output_dir / "qualification-evidence.tar.gz", "r:gz") as archive:
                names = set(archive.getnames())
                self.assertIn("qualification-logs/RELEASE-EVIDENCE.json", names)
                self.assertIn("qualification-logs/logs/release.log", names)
                self.assertIn("qualification-logs/raw/measurement.json", names)
                self.assertIn("qualification-logs/raw/measurement.svg", names)

            manifest["retained_logs"][0]["sha256"] = "0" * 64
            (evidence_dir / "RELEASE-EVIDENCE.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with self.assertRaisesRegex(ValueError, "mismatched size or digest"):
                stage_release_assets(
                    evidence_dir,
                    workspace / "dist",
                    workspace / "release-files-tampered",
                    workspace=workspace,
                )


if __name__ == "__main__":
    unittest.main()
