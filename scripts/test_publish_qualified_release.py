import copy
import hashlib
import io
import json
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import publish_qualified_release as pub
from recover_v0_110_0_release import approval_contract_sha256

MANIFEST_PATH = ROOT / "tests/release/v0.110.0-publication.json"
RECOVERY_MANIFEST_PATH = ROOT / "tests/release/v0.110.0-cnpg-recovery.json"
ACCEPTED_MANIFEST_PATH = ROOT / "tests/release/accepted-qualified-releases.json"
PUB_WORKFLOW_PATH = ROOT / ".github/workflows/release-publish-qualified.yml"
RELEASE_WORKFLOW_PATH = ROOT / ".github/workflows/release.yml"
GHCR_WORKFLOW_PATH = ROOT / ".github/workflows/ghcr.yml"
PGXN_WORKFLOW_PATH = ROOT / ".github/workflows/pgxn.yml"


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def resign(manifest: dict) -> dict:
    manifest = copy.deepcopy(manifest)
    manifest["authorization"]["contract_sha256"] = approval_contract_sha256(manifest)
    return manifest


def make_auth_comment(manifest: dict, **overrides) -> dict:
    auth = manifest["authorization"]
    doc = {
        "id": auth["approval_comment_id"],
        "issue_url": f"https://api.github.com/repos/trickle-labs/pg-trickle/issues/{auth['issue']}",
        "user": {"login": auth["approved_by"]},
        "created_at": "2026-12-21T22:03:12Z",
        "body": (
            f"On 2026-12-21, repository admin `{auth['approved_by']}` explicitly authorized "
            f"publication-only delivery of `{manifest['release_tag']}` at "
            f"`{manifest['accepted_release_commit']}` from runtime candidate "
            f"`{manifest['runtime_candidate_commit']}` (run `{manifest['source_run']['run_id']}` "
            f"and recovery run `{manifest['recovery_run']['run_id']}`).\n\n"
            f"Publication contract SHA-256: `{auth['contract_sha256']}`\n"
        ),
    }
    doc.update(overrides)
    return doc


def make_permission(**overrides) -> dict:
    doc = {"permission": "admin", "user": {"login": "grove"}}
    doc.update(overrides)
    return doc


def make_source_run(manifest: dict, **overrides) -> dict:
    src = manifest["source_run"]
    doc = {
        "id": src["run_id"],
        "run_attempt": src["run_attempt"],
        "workflow_id": src["workflow_id"],
        "path": src["workflow_path"],
        "event": src["event"],
        "conclusion": src["conclusion"],
        "head_sha": src["candidate_commit"],
        "head_branch": "main",
        "repository": {"id": src["repository_id"], "full_name": src["repository"]},
        "head_repository": {"id": src["repository_id"], "full_name": src["repository"]},
    }
    doc.update(overrides)
    return doc


def make_recovery_run(manifest: dict, **overrides) -> dict:
    rec = manifest["recovery_run"]
    doc = {
        "id": rec["run_id"],
        "run_attempt": rec["run_attempt"],
        "path": rec["workflow_path"],
        "event": rec["event"],
        "conclusion": rec["conclusion"],
        "head_sha": rec["head_sha"],
        "head_branch": "main",
        "repository": {"id": rec["repository_id"], "full_name": rec["repository"]},
        "head_repository": {"id": rec["repository_id"], "full_name": rec["repository"]},
    }
    doc.update(overrides)
    return doc


class PublishQualifiedReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))

    def test_checked_in_publication_and_recovery_contracts_match(self) -> None:
        loaded = pub.load_publication_manifest(MANIFEST_PATH)
        rec = pub.verify_frozen_recovery_contract(loaded, RECOVERY_MANIFEST_PATH)
        self.assertEqual(loaded["release_tag"], "v0.110.0")
        self.assertEqual(rec["authorization"]["allows_publication"], False)
        self.assertEqual(loaded["authorization"]["allows_publication"], True)
        self.assertEqual(loaded["authorization"]["allows_new_test_execution"], False)
        self.assertEqual(loaded["authorization"]["allows_criterion_reexecution"], False)
        self.assertEqual(loaded["authorization"]["allows_extension_rebuild"], False)

    def test_rejects_wrong_version_or_tag_mismatch(self) -> None:
        bad = copy.deepcopy(self.manifest)
        bad["release_version"] = "0.111.0"
        bad = resign(bad)
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "m.json"
            p.write_text(json.dumps(bad), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "release_tag"):
                pub.load_publication_manifest(p)

    def test_rejects_wrong_accepted_release_sha_format_and_drift(self) -> None:
        bad = copy.deepcopy(self.manifest)
        bad["accepted_release_commit"] = "not-a-sha"
        bad = resign(bad)
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "m.json"
            p.write_text(json.dumps(bad), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "accepted_release_commit"):
                pub.load_publication_manifest(p)

        drifted = copy.deepcopy(self.manifest)
        drifted["accepted_release_commit"] = "f" * 40
        drifted = resign(drifted)
        with self.assertRaisesRegex(ValueError, "frozen CNPG recovery contract"):
            pub.verify_frozen_recovery_contract(drifted, RECOVERY_MANIFEST_PATH)

    def test_rejects_tampered_recovery_contract_and_contract_hash(self) -> None:
        bad = copy.deepcopy(self.manifest)
        bad["authorization"]["contract_sha256"] = "0" * 64
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "m.json"
            p.write_text(json.dumps(bad), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "authorization contract"):
                pub.load_publication_manifest(p)

        bad_rec = copy.deepcopy(self.manifest)
        bad_rec["recovery_contract"]["contract_sha256"] = "0" * 64
        bad_rec = resign(bad_rec)
        with self.assertRaisesRegex(ValueError, "frozen CNPG recovery contract"):
            pub.verify_frozen_recovery_contract(bad_rec, RECOVERY_MANIFEST_PATH)

    def test_rejects_broadened_authorization_scope(self) -> None:
        for field in ("allows_new_test_execution", "allows_criterion_reexecution", "allows_extension_rebuild"):
            bad = copy.deepcopy(self.manifest)
            bad["authorization"][field] = True
            bad = resign(bad)
            with tempfile.TemporaryDirectory() as tmp:
                p = Path(tmp) / "m.json"
                p.write_text(json.dumps(bad), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "authorization contract"):
                    pub.load_publication_manifest(p)

    def test_authorization_positive_and_negative_controls(self) -> None:
        comment = make_auth_comment(self.manifest)
        perm = make_permission()
        res = pub.verify_publication_authorization(self.manifest, comment, perm)
        self.assertEqual(res["approved_by"], "grove")
        self.assertEqual(res["comment_id"], self.manifest["authorization"]["approval_comment_id"])

        for bad_perm in (
            make_permission(permission="write"),
            make_permission(user={"login": "other"}),
        ):
            with self.assertRaises(ValueError):
                pub.verify_publication_authorization(self.manifest, comment, bad_perm)

        for bad_comment in (
            make_auth_comment(self.manifest, id=999),
            make_auth_comment(self.manifest, user={"login": "other"}),
            make_auth_comment(self.manifest, issue_url="https://api.github.com/repos/trickle-labs/pg-trickle/issues/999"),
            make_auth_comment(self.manifest, body="missing required wording"),
        ):
            with self.assertRaises(ValueError):
                pub.verify_publication_authorization(self.manifest, bad_comment, perm)

    def test_rejects_wrong_source_or_recovery_run_or_attempt(self) -> None:
        src = make_source_run(self.manifest)
        rec = make_recovery_run(self.manifest)
        pub.verify_source_and_recovery_runs(self.manifest, src, rec)

        for bad_src in (
            make_source_run(self.manifest, run_attempt=2),
            make_source_run(self.manifest, id=12345),
            make_source_run(self.manifest, conclusion="success"),
            make_source_run(self.manifest, head_sha="1" * 40),
        ):
            with self.assertRaises(ValueError):
                pub.verify_source_and_recovery_runs(self.manifest, bad_src, rec)

        for bad_rec in (
            make_recovery_run(self.manifest, run_attempt=2),
            make_recovery_run(self.manifest, conclusion="failure"),
            make_recovery_run(self.manifest, head_branch="feature"),
        ):
            with self.assertRaises(ValueError):
                pub.verify_source_and_recovery_runs(self.manifest, src, bad_rec)

    def test_rejects_changed_criterion_thresholds(self) -> None:
        bad = copy.deepcopy(self.manifest)
        bad["expected_evidence"]["criterion_policy"]["maximum_relative_regression_pct"] = 15
        bad = resign(bad)
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "m.json"
            p.write_text(json.dumps(bad), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Criterion regression thresholds"):
                pub.load_publication_manifest(p)

    def test_diff_equivalence_rejects_runtime_changes(self) -> None:
        with patch("subprocess.run") as mock_run:
            mock_run.return_value = SimpleNamespace(
                stdout=".github/workflows/release.yml\nscripts/v0_110_0_release_gate.py\n"
            )
            res = pub.check_diff_equivalence(self.manifest, ROOT)
            self.assertTrue(res["runtime_and_packaging_inputs_unchanged"])

            mock_run.return_value = SimpleNamespace(stdout="src/lib.rs\n")
            with self.assertRaisesRegex(ValueError, "runtime/packaging inputs changed"):
                pub.check_diff_equivalence(self.manifest, ROOT)

    def test_routing_prevents_duplicate_qualification_and_arbitrary_bypass(self) -> None:
        # Normal release continues using full qualification
        normal = pub.check_routing("v0.111.0", ACCEPTED_MANIFEST_PATH, "release")
        self.assertEqual(normal["route"], "normal-qualification")

        # Accepted v0.110.0 is blocked from release.yml
        with self.assertRaisesRegex(ValueError, "already qualified release"):
            pub.check_routing("v0.110.0", ACCEPTED_MANIFEST_PATH, "release")

        # Accepted v0.110.0 is permitted via publication-only
        accepted = pub.check_routing("v0.110.0", ACCEPTED_MANIFEST_PATH, "publication-only")
        self.assertEqual(accepted["route"], "publication-only")

        # Arbitrary tag cannot bypass qualification via publication-only
        with self.assertRaisesRegex(ValueError, "not registered"):
            pub.check_routing("v0.111.0", ACCEPTED_MANIFEST_PATH, "publication-only")

    def test_tag_and_release_conflict_controls(self) -> None:
        self.assertEqual(pub.verify_tag_state(self.manifest, None)["state"], "absent")
        with tempfile.TemporaryDirectory() as tmp:
            ok_ref = Path(tmp) / "ok.json"
            ok_ref.write_text(
                json.dumps({"object": {"type": "tag", "sha": "a" * 40, "resolved_commit": self.manifest["accepted_release_commit"]}}),
                encoding="utf-8",
            )
            self.assertEqual(pub.verify_tag_state(self.manifest, ok_ref)["state"], "matches-accepted")

            bad_ref = Path(tmp) / "bad.json"
            bad_ref.write_text(
                json.dumps({"object": {"type": "commit", "sha": "b" * 40}}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "conflicts"):
                pub.verify_tag_state(self.manifest, bad_ref)

            unresolved_tag = Path(tmp) / "unresolved.json"
            unresolved_tag.write_text(json.dumps({"object": {"type": "tag", "sha": "a" * 40}}), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "resolved_commit"):
                pub.verify_tag_state(self.manifest, unresolved_tag)

        self.assertEqual(pub.check_github_release_conflict(self.manifest, None)["state"], "absent")
        with self.assertRaisesRegex(ValueError, "missing required asset"):
            pub.check_github_release_conflict(
                self.manifest,
                {"tagName": "v0.110.0", "isDraft": False, "assets": []},
                {"pg_trickle-0.110.0.zip": "abc"},
            )
        with self.assertRaisesRegex(ValueError, "digest conflicts"):
            pub.check_github_release_conflict(
                self.manifest,
                {"tagName": "v0.110.0", "isDraft": False, "assets": [{"name": "a.zip", "digest": "sha256:bad"}]},
                {"a.zip": "good"},
            )

    def test_verify_image_payload_positive_and_negative(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload_dir = root / "payload"
            (payload_dir / "lib").mkdir(parents=True)
            (payload_dir / "extension").mkdir(parents=True)
            so_bytes = b"so"
            ctl_bytes = b"ctl"
            (payload_dir / "lib/pg_trickle.so").write_bytes(so_bytes)
            (payload_dir / "extension/pg_trickle.control").write_bytes(ctl_bytes)
            inspect_path = root / "inspect.json"
            inspect_path.write_text(json.dumps([{
                "Id": "sha256:" + "a" * 64,
                "Os": "linux",
                "Architecture": "amd64",
                "Config": {"Labels": {
                    "org.opencontainers.image.version": "0.110.0",
                    "org.opencontainers.image.source": "https://github.com/trickle-labs/pg-trickle",
                }},
            }]), encoding="utf-8")
            m = copy.deepcopy(self.manifest)
            m["expected_evidence"]["expected_cnpg_payload_files"] = 2
            packages_doc = {"packages": {"linux-amd64": {
                "artifact_id": 17474171060,
                "package_sha256": "0" * 64,
                "payload_manifest": {"files": [
                    {"path": "usr/lib/postgresql/18/lib/pg_trickle.so", "sha256": sha256(so_bytes)},
                    {"path": "usr/share/postgresql/18/extension/pg_trickle.control", "sha256": sha256(ctl_bytes)},
                ]},
            }}}
            res = pub.verify_image_payload(m, "linux/amd64", packages_doc, inspect_path, payload_dir)
            self.assertEqual(res["payload_files"], 2)

            (payload_dir / "lib/pg_trickle.so").write_bytes(b"tampered")
            with self.assertRaisesRegex(ValueError, "differs"):
                pub.verify_image_payload(m, "linux/amd64", packages_doc, inspect_path, payload_dir)

    def test_verify_pgxn_rejects_bad_size_or_deferred_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            zp = Path(tmp) / "pg_trickle-0.110.0.zip"
            with zipfile.ZipFile(zp, "w") as zf:
                zf.comment = self.manifest["runtime_candidate_commit"].encode("ascii")
                zf.writestr("pg_trickle-0.110.0/Makefile", "all:\n")
                zf.writestr("pg_trickle-0.110.0/vendor/pgrx-pg-sys/lib.rs", "")
                zf.writestr("pg_trickle-0.110.0/sql/deferred/x.sql", "")
                zf.writestr("pg_trickle-0.110.0/META.json", json.dumps({
                    "name": "pg_trickle", "version": "0.110.0",
                    "provides": {"pg_trickle": {"version": "0.110.0"}},
                }))
            m = copy.deepcopy(self.manifest)
            m["pgxn_archive"]["bytes"] = zp.stat().st_size
            m["pgxn_archive"]["sha256"] = sha256(zp.read_bytes())
            with self.assertRaisesRegex(ValueError, "deferred"):
                pub.verify_pgxn_archive(m, zp)

            with self.assertRaisesRegex(ValueError, "byte size"):
                pub.verify_pgxn_archive(self.manifest, zp)

    def test_write_final_record_requires_matching_pgxn_and_digests(self) -> None:
        common = dict(
            manifest=self.manifest,
            auth_record={"issue": 1755, "comment_id": 7928094446},
            evidence_summary={"suites_passed": 49},
            packages_doc={"packages": {}},
            pgxn_doc={"filename": "pg_trickle-0.110.0.zip", "bytes": 23053660},
            pub_run={"id": 123, "run_attempt": 1, "html_url": "https://example.com"},
            pub_commit="c" * 40,
            release_doc={"tagName": "v0.110.0", "isDraft": False, "url": "https://example.com/rel", "assets": []},
            ghcr_ext_doc={"manifest_digest": "sha256:" + "1" * 64},
            ghcr_pg_doc={"manifest_digest": "sha256:" + "2" * 64},
        )
        rec = pub.write_final_record(**common, pgxn_public_sha256=self.manifest["pgxn_archive"]["sha256"])
        self.assertEqual(rec["status"], "RELEASED")
        self.assertFalse(rec["qualification_reexecuted"])
        self.assertFalse(rec["criterion_reexecuted"])
        self.assertFalse(rec["extension_rebuilt"])

        with self.assertRaisesRegex(ValueError, "PGXN SHA-256"):
            pub.write_final_record(**common, pgxn_public_sha256="0" * 64)

        bad = copy.deepcopy(common)
        bad["ghcr_ext_doc"] = {}
        with self.assertRaisesRegex(ValueError, "manifest digest"):
            pub.write_final_record(**bad, pgxn_public_sha256=self.manifest["pgxn_archive"]["sha256"])

        bad_draft = copy.deepcopy(common)
        bad_draft["release_doc"]["isDraft"] = True
        with self.assertRaisesRegex(ValueError, "draft state"):
            pub.write_final_record(**bad_draft, pgxn_public_sha256=self.manifest["pgxn_archive"]["sha256"])

        bad_digest = copy.deepcopy(common)
        bad_digest["ghcr_pg_doc"] = {"manifest_digest": "not-a-digest"}
        with self.assertRaisesRegex(ValueError, "manifest digest"):
            pub.write_final_record(**bad_digest, pgxn_public_sha256=self.manifest["pgxn_archive"]["sha256"])

    def test_workflow_routing_and_safety_contracts(self) -> None:
        pub_wf = PUB_WORKFLOW_PATH.read_text(encoding="utf-8")
        rel_wf = RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")
        ghcr_wf = GHCR_WORKFLOW_PATH.read_text(encoding="utf-8")
        pgxn_wf = PGXN_WORKFLOW_PATH.read_text(encoding="utf-8")

        self.assertIn("default: dry-run", pub_wf)
        self.assertIn("github.ref == 'refs/heads/main'", pub_wf)
        self.assertIn("verify-image-payload", pub_wf)
        self.assertIn("publish_pgxn.sh", pub_wf)
        self.assertIn("Dockerfile.ghcr-packaged", pub_wf)
        self.assertIn("cnpg/Dockerfile.ext", pub_wf)
        self.assertIn("trap re_enable EXIT", pub_wf)
        self.assertIn("check-github-release-conflict", pub_wf)
        self.assertIn("!cancelled()", pub_wf)
        self.assertIn("fetch-depth: 0", pub_wf)
        self.assertNotIn("run_release_qualification_job.py", pub_wf)
        self.assertNotIn("run_release_criterion.py", pub_wf)
        self.assertNotIn("cargo pgrx", pub_wf)

        self.assertIn("accepted-qualified-releases.json", rel_wf)
        self.assertIn("github.event.workflow_run.head_branch != 'v0.110.0'", ghcr_wf)
        self.assertIn("github.event.workflow_run.head_branch != 'v0.110.0'", pgxn_wf)


if __name__ == "__main__":
    unittest.main()
