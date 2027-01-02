"""Synthetic checks for the exploratory package attestation boundary."""

import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks/pgvector"))
import exploratory_attestation as attestation


class ExploratoryAttestationTests(unittest.TestCase):
    def setUp(self):
        self.commit = "a" * 40
        self.image = "sha256:" + "b" * 64
        self.identity = {"system_identifier": "42", "postmaster_start_epoch": "123.5"}
        self.files = [{"path": "usr/lib/postgresql/18/lib/pg_trickle.so", "bytes": 1, "sha256": "c" * 64}]
        self.provenance = {"files": self.files, "payload_digest": "d" * 64}
        self.container = "f" * 64
        self.args = dict(package_dir=Path("package"), commit=self.commit, container=self.container,
                         image_id=self.image, pgvector_version="0.8.7", database_identity=self.identity,
                         build_run_id="123", build_run_attempt="1")

    def test_success_requires_package_image_payload_and_instance_verification(self):
        with mock.patch.object(attestation.candidate_provenance, "verify_provenance", return_value=self.provenance) as package, \
                mock.patch.object(attestation.candidate_provenance, "verify_pgvector_image", return_value={"pgvector_version": "0.8.7"}) as image, \
                mock.patch.object(attestation.subprocess, "run", return_value=mock.Mock(stdout=self.image)) as inspect, \
                mock.patch.object(attestation.release_install_attestation, "installed_files", return_value=self.files) as files, \
                mock.patch.object(attestation.release_install_attestation, "docker_exec", return_value='{"system_identifier":"42","postmaster_start_epoch":"123.5"}') as database:
            result = attestation.attest(**self.args)
        self.assertFalse(result["release_qualification"])
        self.assertEqual(result["image_id"], self.image)
        self.assertEqual(result["container"], self.container)
        self.assertEqual(result["payload_digest"], self.provenance["payload_digest"])
        self.assertEqual(package.call_args.kwargs["expected_commit"], self.commit)
        self.assertEqual(image.call_args.kwargs["image"], self.image)
        self.assertEqual(files.call_args.args[0], self.container)
        self.assertEqual(database.call_args.args[0], self.container)
        self.assertEqual(inspect.call_args.args[0][-1], self.container)
        inspect.assert_called_once()

    def test_bad_inputs_rejected_before_package_or_container_access(self):
        for changes in ({"commit": "bad"}, {"image_id": "mutable:tag"}, {"container": "db"},
                        {"pgvector_version": "0.8.6"}, {"database_identity": {}},
                        {"build_run_id": ""}, {"build_run_attempt": "0"}):
            with self.subTest(changes=changes), mock.patch.object(attestation.candidate_provenance, "verify_provenance") as verify:
                with self.assertRaises(ValueError):
                    attestation.attest(**(self.args | changes))
                verify.assert_not_called()

    def test_package_or_image_rejection_stops_before_container(self):
        for target in ("verify_provenance", "verify_pgvector_image"):
            with self.subTest(target=target), \
                    mock.patch.object(attestation.candidate_provenance, "verify_provenance", return_value=self.provenance) as package, \
                    mock.patch.object(attestation.candidate_provenance, "verify_pgvector_image") as image, \
                    mock.patch.object(attestation.subprocess, "run") as inspect:
                (package if target == "verify_provenance" else image).side_effect = ValueError("mismatch")
                with self.assertRaises(ValueError):
                    attestation.attest(**self.args)
                inspect.assert_not_called()

    def test_wrong_container_image_payload_or_database_rejected(self):
        for failure in ("image", "payload", "database"):
            with self.subTest(failure=failure), \
                    mock.patch.object(attestation.candidate_provenance, "verify_provenance", return_value=self.provenance), \
                    mock.patch.object(attestation.candidate_provenance, "verify_pgvector_image", return_value={"pgvector_version": "0.8.7"}), \
                    mock.patch.object(attestation.subprocess, "run", return_value=mock.Mock(stdout=("sha256:" + "e" * 64 if failure == "image" else self.image))), \
                    mock.patch.object(attestation.release_install_attestation, "installed_files", return_value=[] if failure == "payload" else self.files), \
                    mock.patch.object(attestation.release_install_attestation, "docker_exec", return_value='{"system_identifier":"99","postmaster_start_epoch":"123.5"}' if failure == "database" else '{"system_identifier":"42","postmaster_start_epoch":"123.5"}'):
                with self.assertRaises(ValueError):
                    attestation.attest(**self.args)


if __name__ == "__main__":
    unittest.main()
