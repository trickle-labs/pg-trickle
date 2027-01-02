import copy
import hashlib
import io
import json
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

from scripts.recover_v0_110_0_cnpg import (
    EXPECTED_CNPG_PAYLOAD_FILES,
    EXPECTED_PGXN_CASES,
    EXPECTED_RELEASE_EVIDENCE_SHA256,
    EXPECTED_SUITE_COUNT,
    INTENDED_RELEASE_COMMIT,
    RECOVERY_TOOLING_COMMIT,
    RECOVERY_WORKFLOW,
    SOURCE_CANDIDATE_COMMIT,
    SOURCE_RUN_ATTEMPT,
    SOURCE_RUN_ID,
    approval_contract_sha256,
    artifact_for,
    finalize,
    recovery_manifest,
    verify_cnpg,
    verify_maintainer_approval,
    verify_original_release_evidence,
    verify_pgxn_preflight,
    verify_recovery_run,
    verify_source_metadata,
    verify_tooling_only_revision,
    verify_unsafe_asan,
)
from scripts.v0_110_0_release_gate import check_cnpg_recovery_contract


MANIFEST_PATH = ROOT / "tests/release/v0.110.0-cnpg-recovery.json"
WORKFLOW_PATH = ROOT / ".github/workflows/v0-110-0-cnpg-recovery.yml"
RECOVERY_COMMIT = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
APPROVAL_COMMENT_ID = 7927350773


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def load_manifest_with_approval() -> dict:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    manifest["authorization"]["approval_comment_id"] = APPROVAL_COMMENT_ID
    return manifest


def fake_comment(manifest: dict, **overrides) -> dict:
    contract_sha = manifest["authorization"]["contract_sha256"]
    base = {
        "id": APPROVAL_COMMENT_ID,
        "issue_url": "https://api.github.com/repos/trickle-labs/pg-trickle/issues/1755",
        "user": {"login": "grove"},
        "created_at": "2026-12-21T21:30:00Z",
        "body": (
            f"On 2026-12-21, repository admin `grove` explicitly approved CNPG recovery "
            f"for run `{SOURCE_RUN_ID}` attempt `{SOURCE_RUN_ATTEMPT}`, preserving runtime candidate "
            f"`{SOURCE_CANDIDATE_COMMIT}` and accepting `{INTENDED_RELEASE_COMMIT}` as the intended "
            f"release revision.\n\n"
            f"Recovery contract SHA-256: `{contract_sha}`\n\n"
            f"This does not authorize any release tag, image push, or publication."
        ),
    }
    base.update(overrides)
    return base


def fake_permission(**overrides) -> dict:
    base = {"permission": "admin", "user": {"login": "grove"}}
    base.update(overrides)
    return base


def fake_source_run(manifest: dict, **overrides) -> dict:
    source = manifest["source_run"]
    base = {
        "id": source["run_id"],
        "run_attempt": source["run_attempt"],
        "workflow_id": source["workflow_id"],
        "path": source["workflow_path"],
        "event": source["event"],
        "conclusion": source["conclusion"],
        "head_sha": source["candidate_commit"],
        "head_branch": "main",
        "repository": {"id": source["repository_id"], "full_name": source["repository"]},
        "head_repository": {"id": source["repository_id"], "full_name": source["repository"]},
    }
    base.update(overrides)
    return base


def fake_artifacts_index(manifest: dict) -> dict:
    source = manifest["source_run"]
    artifacts = []
    for item in manifest["artifacts"]:
        artifacts.append({
            "id": item["id"],
            "name": item["name"],
            "digest": f"sha256:{item['sha256']}",
            "expired": False,
            "workflow_run": {
                "id": source["run_id"],
                "head_sha": source["candidate_commit"],
                "head_branch": "main",
                "repository_id": source["repository_id"],
                "head_repository_id": source["repository_id"],
            },
        })
    return {"total_count": len(artifacts), "artifacts": artifacts}


def fake_recovery_run(manifest: dict, commit: str = RECOVERY_COMMIT, **overrides) -> dict:
    source = manifest["source_run"]
    base = {
        "id": 60000000001,
        "run_attempt": 1,
        "path": RECOVERY_WORKFLOW,
        "event": "workflow_dispatch",
        "head_sha": commit,
        "head_branch": "main",
        "status": "in_progress",
        "conclusion": None,
        "repository": {"id": source["repository_id"], "full_name": source["repository"]},
        "head_repository": {"id": source["repository_id"], "full_name": source["repository"]},
    }
    base.update(overrides)
    return base


def make_synthetic_package(tmp: Path, platform: str, file_count: int = EXPECTED_CNPG_PAYLOAD_FILES,
                           candidate_commit: str = SOURCE_CANDIDATE_COMMIT) -> tuple[Path, Path, dict, str, str]:
    archive_name = f"pg_trickle-0.110.0-pg18-{platform}"
    payload_dir = tmp / f"payload-{platform}"
    (payload_dir / "lib").mkdir(parents=True, exist_ok=True)
    (payload_dir / "extension").mkdir(parents=True, exist_ok=True)
    tar_path = tmp / f"{archive_name}.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tf:
        def add_bytes(arcname: str, data: bytes) -> None:
            info = tarfile.TarInfo(arcname)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))

        so_data = b"ELF-fake-so-" + platform.encode()
        add_bytes(f"{archive_name}/lib/pg_trickle.so", so_data)
        (payload_dir / "lib/pg_trickle.so").write_bytes(so_data)
        for i in range(file_count - 1):
            fname = f"pg_trickle--0.1.{i}.sql" if i > 0 else "pg_trickle.control"
            data = f"-- file {i} {platform}\n".encode()
            add_bytes(f"{archive_name}/extension/{fname}", data)
            (payload_dir / "extension" / fname).write_bytes(data)
        rc = json.dumps({
            "candidate_commit": candidate_commit,
            "build_kind": "exact-release",
            "feature_scope": "default-release",
            "build_provenance": {
                "workflow": "release.yml",
                "cargo_profile": "release",
                "instrumentation": "none",
            },
        }).encode()
        add_bytes(f"{archive_name}/release-candidate.json", rc)
    wrapper_path = tmp / f"release-{platform}.zip"
    with zipfile.ZipFile(wrapper_path, "w") as zf:
        zf.write(tar_path, arcname=tar_path.name)
    return wrapper_path, payload_dir, json.loads(
        json.dumps({"platform": platform})
    ), sha256(wrapper_path.read_bytes()), sha256(tar_path.read_bytes())


class CnpgRecoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.manifest = load_manifest_with_approval()
        self.workflow = WORKFLOW_PATH.read_text(encoding="utf-8")

    def test_committed_manifest_and_workflow_satisfy_release_gate(self) -> None:
        committed = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        self.assertEqual(committed["authorization"]["contract_sha256"], approval_contract_sha256(committed))
        recovery_manifest(MANIFEST_PATH)
        check_cnpg_recovery_contract(committed, self.workflow)

    def test_rejects_wrong_candidate_run_attempt_or_release_revision(self) -> None:
        for mutator in (
            lambda m: m["source_run"].update(candidate_commit="0" * 40),
            lambda m: m["source_run"].update(run_id=50746760657),
            lambda m: m["source_run"].update(run_attempt=2),
            lambda m: m.update(intended_release_commit="0" * 40),
            lambda m: m.update(recovery_tooling_commit="0" * 40),
            lambda m: m["authorization"].update(allows_new_test_execution=True),
            lambda m: m["authorization"].update(allows_criterion_reexecution=True),
            lambda m: m["authorization"].update(allows_publication=True),
            lambda m: m["authorization"].update(approval_comment_id=123456),
            lambda m: m["authorization"].update(approval_comment_id=None),
            lambda m: m.update(expected_cnpg_payload_files=157),
        ):
            bad = copy.deepcopy(self.manifest)
            mutator(bad)
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "bad.json"
                path.write_text(json.dumps(bad), encoding="utf-8")
                with self.assertRaises(ValueError):
                    recovery_manifest(path)

    def test_rejects_missing_or_wrong_maintainer_approval(self) -> None:
        unapproved = copy.deepcopy(self.manifest)
        unapproved["authorization"]["approval_comment_id"] = None
        with self.assertRaisesRegex(ValueError, "not bound"):
            verify_maintainer_approval(unapproved, fake_comment(self.manifest), fake_permission())
        with self.assertRaisesRegex(ValueError, "approval"):
            verify_maintainer_approval(self.manifest, fake_comment(self.manifest, user={"login": "other"}), fake_permission())
        with self.assertRaisesRegex(ValueError, "approval"):
            verify_maintainer_approval(self.manifest, fake_comment(self.manifest), fake_permission(permission="write"))
        with self.assertRaisesRegex(ValueError, "approval"):
            bad_comment = fake_comment(self.manifest)
            bad_comment["body"] = bad_comment["body"].replace(INTENDED_RELEASE_COMMIT, "0" * 40)
            verify_maintainer_approval(self.manifest, bad_comment, fake_permission())
        with self.assertRaisesRegex(ValueError, "approval"):
            bad_comment = fake_comment(self.manifest)
            bad_comment["body"] = bad_comment["body"].replace(f"attempt `{SOURCE_RUN_ATTEMPT}`", "attempt `2`")
            verify_maintainer_approval(self.manifest, bad_comment, fake_permission())
        verified = verify_maintainer_approval(self.manifest, fake_comment(self.manifest), fake_permission())
        self.assertEqual(verified["comment_id"], APPROVAL_COMMENT_ID)

    def test_rejects_substituted_source_run_or_artifact_provenance(self) -> None:
        run = fake_source_run(self.manifest)
        index = fake_artifacts_index(self.manifest)
        self.assertEqual(len(verify_source_metadata(self.manifest, run, index)), 12)
        for overrides in (
            {"head_sha": "0" * 40},
            {"workflow_id": 999999},
            {"path": ".github/workflows/other.yml"},
            {"event": "push"},
            {"run_attempt": 2},
        ):
            with self.assertRaises(ValueError):
                verify_source_metadata(self.manifest, fake_source_run(self.manifest, **overrides), index)
        bad_index = copy.deepcopy(index)
        bad_index["artifacts"][0]["workflow_run"]["id"] = 12345
        with self.assertRaises(ValueError):
            verify_source_metadata(self.manifest, run, bad_index)

    def test_rejects_invalid_recovery_run(self) -> None:
        ok = verify_recovery_run(self.manifest, fake_recovery_run(self.manifest), RECOVERY_COMMIT)
        self.assertEqual(ok["implementation_commit"], RECOVERY_COMMIT)
        for overrides in (
            {"id": SOURCE_RUN_ID},
            {"path": ".github/workflows/other.yml"},
            {"event": "push"},
            {"head_branch": "feature"},
            {"head_sha": "0" * 40},
            {"status": "completed"},
            {"conclusion": "success"},
            {"run_attempt": 0},
        ):
            with self.assertRaises(ValueError):
                verify_recovery_run(self.manifest, fake_recovery_run(self.manifest, **overrides), RECOVERY_COMMIT)

    def test_rejects_unapproved_runtime_or_build_input_changes(self) -> None:
        def fake_ok(cmd, **kwargs):
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == SOURCE_CANDIDATE_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\nscripts/test_release_qualification_parallel.py\nscripts/v0_110_0_release_gate.py\n")
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == RECOVERY_TOOLING_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\n")
            if cmd[:3] == ["git", "merge-base", "--is-ancestor"]:
                return SimpleNamespace(returncode=0, stdout="")
            return SimpleNamespace(returncode=0, stdout=".github/workflows/v0-110-0-cnpg-recovery.yml\n")

        with patch("scripts.recover_v0_110_0_cnpg.subprocess.run", side_effect=fake_ok):
            ok = verify_tooling_only_revision(SOURCE_CANDIDATE_COMMIT, RECOVERY_TOOLING_COMMIT, RECOVERY_COMMIT)
        self.assertTrue(ok["runtime_and_packaging_inputs_unchanged"])

        def fake_run(cmd, **kwargs):
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == SOURCE_CANDIDATE_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\nscripts/test_release_qualification_parallel.py\nscripts/v0_110_0_release_gate.py\n")
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == RECOVERY_TOOLING_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\n")
            if cmd[:3] == ["git", "merge-base", "--is-ancestor"]:
                return SimpleNamespace(returncode=0, stdout="")
            return SimpleNamespace(returncode=0, stdout="src/lib.rs\n")

        with patch("scripts.recover_v0_110_0_cnpg.subprocess.run", side_effect=fake_run):
            with self.assertRaisesRegex(ValueError, "unapproved runtime or build-input paths"):
                verify_tooling_only_revision(SOURCE_CANDIDATE_COMMIT, RECOVERY_TOOLING_COMMIT, RECOVERY_COMMIT)

        def fake_non_ancestor(cmd, **kwargs):
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == SOURCE_CANDIDATE_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\nscripts/test_release_qualification_parallel.py\nscripts/v0_110_0_release_gate.py\n")
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == RECOVERY_TOOLING_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\n")
            return SimpleNamespace(returncode=1, stdout="")

        with patch("scripts.recover_v0_110_0_cnpg.subprocess.run", side_effect=fake_non_ancestor):
            with self.assertRaisesRegex(ValueError, "does not descend"):
                verify_tooling_only_revision(SOURCE_CANDIDATE_COMMIT, RECOVERY_TOOLING_COMMIT, RECOVERY_COMMIT)

        def fake_bad_intervening(cmd, **kwargs):
            if cmd[:3] == ["git", "diff", "--name-only"] and cmd[3] == SOURCE_CANDIDATE_COMMIT:
                return SimpleNamespace(returncode=0, stdout=".github/workflows/release.yml\nscripts/test_release_qualification_parallel.py\nscripts/v0_110_0_release_gate.py\n")
            return SimpleNamespace(returncode=0, stdout="Cargo.toml\n")

        with patch("scripts.recover_v0_110_0_cnpg.subprocess.run", side_effect=fake_bad_intervening):
            with self.assertRaisesRegex(ValueError, "#1779"):
                verify_tooling_only_revision(SOURCE_CANDIDATE_COMMIT, RECOVERY_TOOLING_COMMIT, RECOVERY_COMMIT)

        def fake_bad_fix(cmd, **kwargs):
            return SimpleNamespace(returncode=0, stdout="Cargo.toml\n")

        with patch("scripts.recover_v0_110_0_cnpg.subprocess.run", side_effect=fake_bad_fix):
            with self.assertRaisesRegex(ValueError, "#1773"):
                verify_tooling_only_revision(SOURCE_CANDIDATE_COMMIT, RECOVERY_TOOLING_COMMIT, RECOVERY_COMMIT)

    def test_cnpg_payload_verification_positive_and_negative_controls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            wrapper, payload_dir, _, wrapper_sha, pkg_sha = make_synthetic_package(tmp, "linux-amd64")
            manifest = copy.deepcopy(self.manifest)
            pkg = artifact_for(manifest, "release-package", "linux-amd64")
            pkg["sha256"] = wrapper_sha
            pkg["package_sha256"] = pkg_sha
            manifest["authorization"]["contract_sha256"] = approval_contract_sha256(manifest)
            manifest_path = tmp / "manifest.json"
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            source_run = tmp / "source-run.json"
            source_run.write_text(json.dumps(fake_source_run(manifest)), encoding="utf-8")
            source_artifacts = tmp / "source-artifacts.json"
            source_artifacts.write_text(json.dumps(fake_artifacts_index(manifest)), encoding="utf-8")
            recovery_run = tmp / "recovery-run.json"
            recovery_run.write_text(json.dumps(fake_recovery_run(manifest)), encoding="utf-8")
            inspect_path = tmp / "inspect.json"
            inspect_path.write_text(json.dumps([{
                "Id": "sha256:" + "1" * 64,
                "Os": "linux",
                "Architecture": "amd64",
                "Config": {"Labels": {
                    "org.opencontainers.image.version": "0.110.0",
                    "org.opencontainers.image.source": "https://github.com/trickle-labs/pg-trickle",
                }},
            }]), encoding="utf-8")
            args = SimpleNamespace(
                manifest=manifest_path,
                platform="linux/amd64",
                package_wrapper=wrapper,
                output_dir=tmp / "out-ok",
                image_inspect=inspect_path,
                image_payload=payload_dir,
                source_run_json=source_run,
                source_artifacts_json=source_artifacts,
                recovery_run_json=recovery_run,
                recovery_commit=RECOVERY_COMMIT,
                local_tag="pg-trickle-ext:cnpg-recovery-linux-amd64",
                output=tmp / "cnpg-ok.json",
            )
            record = verify_cnpg(args)
            self.assertEqual(record["status"], "passed")
            self.assertEqual(record["image"]["payload_files"], EXPECTED_CNPG_PAYLOAD_FILES)
            self.assertFalse(record["image"]["published"])
            self.assertFalse(record["image"]["push_performed"])

            # Wrong platform architecture, bad image ID, null labels
            for label, payload in (
                ("platform", inspect_path.read_text().replace('"amd64"', '"arm64"')),
                ("immutable", inspect_path.read_text().replace("sha256:" + "1" * 64, "invalid-id")),
                ("labels", inspect_path.read_text().replace('"0.110.0"', '"0.109.0"')),
                ("labels", json.dumps([{"Id": "sha256:" + "1" * 64, "Os": "linux", "Architecture": "amd64", "Config": {"Labels": None}}])),
            ):
                bad_inspect = tmp / "bad-inspect.json"
                bad_inspect.write_text(payload, encoding="utf-8")
                args_bad = copy.copy(args)
                args_bad.image_inspect = bad_inspect
                args_bad.output_dir = tmp / f"out-{label}"
                with self.assertRaisesRegex(ValueError, "platform|identity|labels"):
                    verify_cnpg(args_bad)

            # Substituted package wrapper with wrong candidate_commit
            bad_wrapper, _, _, bad_wrap_sha, bad_pkg_sha = make_synthetic_package(
                tmp / "bad-cand", "linux-amd64", candidate_commit="0" * 40
            )
            bad_manifest = copy.deepcopy(manifest)
            bad_pkg_entry = artifact_for(bad_manifest, "release-package", "linux-amd64")
            bad_pkg_entry["sha256"] = bad_wrap_sha
            bad_pkg_entry["package_sha256"] = bad_pkg_sha
            bad_manifest["authorization"]["contract_sha256"] = approval_contract_sha256(bad_manifest)
            bad_manifest_path = tmp / "bad-manifest.json"
            bad_manifest_path.write_text(json.dumps(bad_manifest), encoding="utf-8")
            bad_artifacts = tmp / "bad-artifacts.json"
            bad_artifacts.write_text(json.dumps(fake_artifacts_index(bad_manifest)), encoding="utf-8")
            args_sub = copy.copy(args)
            args_sub.manifest = bad_manifest_path
            args_sub.package_wrapper = bad_wrapper
            args_sub.source_artifacts_json = bad_artifacts
            args_sub.output_dir = tmp / "out-sub"
            with self.assertRaisesRegex(ValueError, "identity differs"):
                verify_cnpg(args_sub)

            # Package with wrong payload file count (157 instead of 158)
            short_wrapper, short_payload, _, short_wrap_sha, short_pkg_sha = make_synthetic_package(
                tmp / "short", "linux-amd64", file_count=157
            )
            short_manifest = copy.deepcopy(manifest)
            short_pkg_entry = artifact_for(short_manifest, "release-package", "linux-amd64")
            short_pkg_entry["sha256"] = short_wrap_sha
            short_pkg_entry["package_sha256"] = short_pkg_sha
            short_manifest["authorization"]["contract_sha256"] = approval_contract_sha256(short_manifest)
            short_manifest_path = tmp / "short-manifest.json"
            short_manifest_path.write_text(json.dumps(short_manifest), encoding="utf-8")
            short_artifacts = tmp / "short-artifacts.json"
            short_artifacts.write_text(json.dumps(fake_artifacts_index(short_manifest)), encoding="utf-8")
            args_short = copy.copy(args)
            args_short.manifest = short_manifest_path
            args_short.package_wrapper = short_wrapper
            args_short.image_payload = short_payload
            args_short.source_artifacts_json = short_artifacts
            args_short.output_dir = tmp / "out-short"
            with self.assertRaisesRegex(ValueError, "158 CNPG payload files"):
                verify_cnpg(args_short)

            # Extra file in payload
            (payload_dir / "extension/extra.sql").write_text("-- extra", encoding="utf-8")
            args_extra = copy.copy(args)
            args_extra.output_dir = tmp / "out-extra"
            with self.assertRaisesRegex(ValueError, "payload differs"):
                verify_cnpg(args_extra)
            (payload_dir / "extension/extra.sql").unlink()

            # Mutated byte in payload
            so_path = payload_dir / "lib/pg_trickle.so"
            orig_so = so_path.read_bytes()
            so_path.write_bytes(orig_so + b"X")
            args_corrupt = copy.copy(args)
            args_corrupt.output_dir = tmp / "out-corrupt"
            with self.assertRaisesRegex(ValueError, "payload differs"):
                verify_cnpg(args_corrupt)
            so_path.write_bytes(orig_so)

            # Missing file in payload
            so_path.unlink()
            args_missing = copy.copy(args)
            args_missing.output_dir = tmp / "out-missing"
            with self.assertRaisesRegex(ValueError, "missing package payload"):
                verify_cnpg(args_missing)

    def test_finalize_rejects_missing_published_or_substituted_cnpg_stage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            manifest_path = tmp / "manifest.json"
            manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")
            execution = {
                "repository": "trickle-labs/pg-trickle",
                "workflow_path": RECOVERY_WORKFLOW,
                "run_id": 60000000001,
                "run_attempt": 1,
                "event": "workflow_dispatch",
                "implementation_commit": RECOVERY_COMMIT,
            }
            pkgs = [
                {
                    "platform": item["platform"],
                    "artifact_id": item["id"],
                    "artifact_sha256": item["sha256"],
                    "package_sha256": item["package_sha256"],
                }
                for item in self.manifest["artifacts"] if item.get("role") == "release-package"
            ]
            reval = {
                "status": "passed",
                "local_preview": False,
                "new_runtime_tests_executed": False,
                "source_run": self.manifest["source_run"],
                "recovery_execution": execution,
                "recovery_contract_sha256": sha256(manifest_path.read_bytes()),
                "recovery_tooling_commit": RECOVERY_TOOLING_COMMIT,
                "intended_release_commit": INTENDED_RELEASE_COMMIT,
                "authorization": {
                    "issue": 1755,
                    "comment_id": APPROVAL_COMMENT_ID,
                    "approved_by": "grove",
                    "approved_permission": "admin",
                    "contract_sha256": approval_contract_sha256(self.manifest),
                    "body_sha256": "a" * 64,
                },
                "packages": pkgs,
                "release_evidence": {
                    "status": "passed",
                    "sha256": EXPECTED_RELEASE_EVIDENCE_SHA256,
                    "candidate_commit": SOURCE_CANDIDATE_COMMIT,
                    "required_suite_count": EXPECTED_SUITE_COUNT,
                    "executed_suite_count": EXPECTED_SUITE_COUNT,
                },
                "criterion": {"comparisons": [{"compared_benchmarks": 46}, {"compared_benchmarks": 67}], "reexecuted": False},
                "s1": {"s1_result": "PASS_OWNER_APPROVED_FLOOR", "reexecuted": False},
                "pgxn_preflight": {"cases_passed": 6, "source_install_payload_files": EXPECTED_CNPG_PAYLOAD_FILES, "reexecuted": False},
                "unsafe_asan": {"passed_tests": 13, "failed_tests": 0, "reexecuted": False},
            }
            reval_path = tmp / "reval.json"
            reval_path.write_text(json.dumps(reval), encoding="utf-8")
            rec_run = tmp / "recovery-run.json"
            rec_run.write_text(json.dumps(fake_recovery_run(self.manifest)), encoding="utf-8")

            def cnpg_doc(plat: str, **overrides) -> dict:
                pkg = next(p for p in pkgs if p["platform"] == plat.replace("linux/", "linux-"))
                item_pin = artifact_for(self.manifest, "release-package", pkg["platform"])
                base = {
                    "status": "passed",
                    "platform": plat,
                    "candidate_commit": SOURCE_CANDIDATE_COMMIT,
                    "recovery_tooling_commit": RECOVERY_TOOLING_COMMIT,
                    "intended_release_commit": INTENDED_RELEASE_COMMIT,
                    "recovery_execution": execution,
                    "package": {
                        "artifact_id": pkg["artifact_id"],
                        "artifact_sha256": item_pin["sha256"],
                        "package_sha256": pkg["package_sha256"],
                    },
                    "image": {
                        "id": "sha256:" + "2" * 64,
                        "platform": plat,
                        "payload_sha256": "3" * 64,
                        "published": False,
                        "push_performed": False,
                        "payload_files": EXPECTED_CNPG_PAYLOAD_FILES,
                    },
                }
                base.update(overrides)
                return base

            amd_path = tmp / "amd64.json"
            arm_path = tmp / "arm64.json"
            amd_path.write_text(json.dumps(cnpg_doc("linux/amd64")), encoding="utf-8")
            arm_path.write_text(json.dumps(cnpg_doc("linux/arm64")), encoding="utf-8")

            with patch("scripts.recover_v0_110_0_cnpg.verify_tooling_only_revision",
                       return_value={"runtime_and_packaging_inputs_unchanged": True}):
                result = finalize(SimpleNamespace(
                    manifest=manifest_path,
                    revalidation_record=reval_path,
                    recovery_run_json=rec_run,
                    recovery_commit=RECOVERY_COMMIT,
                    cnpg_record=[amd_path, arm_path],
                    output=tmp / "final.json",
                ))
                self.assertEqual(result["intended_release_sha"], INTENDED_RELEASE_COMMIT)
                self.assertEqual(result["runtime_candidate_sha"], SOURCE_CANDIDATE_COMMIT)
                self.assertEqual(result["original_workflow_conclusion"], "failure")
                self.assertFalse(result["publication_performed"])

                # Missing second arch
                with self.assertRaisesRegex(ValueError, "incomplete or duplicated"):
                    finalize(SimpleNamespace(
                        manifest=manifest_path,
                        revalidation_record=reval_path,
                        recovery_run_json=rec_run,
                        recovery_commit=RECOVERY_COMMIT,
                        cnpg_record=[amd_path],
                        output=tmp / "final-missing.json",
                    ))

                # Substituted package SHA
                bad_arm = cnpg_doc("linux/arm64")
                bad_arm["package"]["package_sha256"] = "0" * 64
                arm_path.write_text(json.dumps(bad_arm), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "verified original package"):
                    finalize(SimpleNamespace(
                        manifest=manifest_path,
                        revalidation_record=reval_path,
                        recovery_run_json=rec_run,
                        recovery_commit=RECOVERY_COMMIT,
                        cnpg_record=[amd_path, arm_path],
                        output=tmp / "final-sub.json",
                    ))

                # Published flag true, push_performed true, failed status, bad payload count, bad image id
                for mut in (
                    lambda d: d["image"].update(published=True),
                    lambda d: d["image"].update(push_performed=True),
                    lambda d: d.update(status="failed"),
                    lambda d: d["image"].update(payload_files=157),
                    lambda d: d["image"].update(id="mutable:tag"),
                    lambda d: d["image"].update(platform="linux/amd64"),
                ):
                    bad_arm = cnpg_doc("linux/arm64")
                    mut(bad_arm)
                    arm_path.write_text(json.dumps(bad_arm), encoding="utf-8")
                    with self.assertRaises(ValueError):
                        finalize(SimpleNamespace(
                            manifest=manifest_path,
                            revalidation_record=reval_path,
                            recovery_run_json=rec_run,
                            recovery_commit=RECOVERY_COMMIT,
                            cnpg_record=[amd_path, arm_path],
                            output=tmp / "final-bad-arm.json",
                        ))
                arm_path.write_text(json.dumps(cnpg_doc("linux/arm64")), encoding="utf-8")

                # Revalidation mutations: local_preview, wrong suite count, wrong criterion count, S1 fail, PGXN < 6, ASan != 13, bool comment_id
                for mut in (
                    lambda r: r.update(local_preview=True),
                    lambda r: r.update(intended_release_commit="0" * 40),
                    lambda r: r["authorization"].update(comment_id=True),
                    lambda r: r["release_evidence"].update(executed_suite_count=48),
                    lambda r: r["criterion"]["comparisons"].pop(),
                    lambda r: r["s1"].update(s1_result="FAIL"),
                    lambda r: r["pgxn_preflight"].update(cases_passed=5),
                    lambda r: r["unsafe_asan"].update(passed_tests=12),
                ):
                    bad_reval = copy.deepcopy(reval)
                    mut(bad_reval)
                    bad_reval_path = tmp / "bad-reval.json"
                    bad_reval_path.write_text(json.dumps(bad_reval), encoding="utf-8")
                    with self.assertRaises(ValueError):
                        finalize(SimpleNamespace(
                            manifest=manifest_path,
                            revalidation_record=bad_reval_path,
                            recovery_run_json=rec_run,
                            recovery_commit=RECOVERY_COMMIT,
                            cnpg_record=[amd_path, arm_path],
                            output=tmp / "final-bad-reval.json",
                        ))

    def test_pgxn_preflight_and_unsafe_asan_reject_duplicates_and_failures(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            dup_cases = [{"id": cid, "status": "passed"} for cid in EXPECTED_PGXN_CASES]
            dup_cases[-1] = {"id": EXPECTED_PGXN_CASES[0], "status": "failed"}
            raw_doc = {
                "candidate_commit": SOURCE_CANDIDATE_COMMIT,
                "pgxn_archive": {
                    "path": "pg_trickle-0.110.0.zip",
                    "bytes": 23053660,
                    "sha256": "b4d06da3eb3e962faaac9f2eaf67d54492c690d14b9721b2a6e56eedd2ff7e2a",
                },
                "cases": dup_cases,
                "source_install_payload": {"files": [{"path": f"f{i}"} for i in range(EXPECTED_CNPG_PAYLOAD_FILES)]},
            }
            raw_bytes = json.dumps(raw_doc).encode()
            pgxn_zip = tmp / "pgxn.zip"
            with zipfile.ZipFile(pgxn_zip, "w") as zf:
                zf.writestr("raw/pgxn-source-preflight.json", raw_bytes)
                zf.writestr("results/pgxn-source-preflight.json", json.dumps({"status": "passed", "executed_tests": 6}))
            m = copy.deepcopy(self.manifest)
            pin = artifact_for(m, "pgxn-source-preflight")
            pin["sha256"] = sha256(pgxn_zip.read_bytes())
            pin["raw_sha256"] = sha256(raw_bytes)
            with self.assertRaisesRegex(ValueError, "duplicate case id"):
                verify_pgxn_preflight(m, pgxn_zip)

            asan_zip = tmp / "asan.zip"
            with zipfile.ZipFile(asan_zip, "w") as zf:
                zf.writestr("unsafe-asan/workloads.log", "test result: ok. 13 passed; 0 failed; 0 ignored;\ntest result: FAILED. 12 passed; 1 failed; 0 ignored;\n")
            m2 = copy.deepcopy(self.manifest)
            artifact_for(m2, "unsafe-asan")["sha256"] = sha256(asan_zip.read_bytes())
            with patch("scripts.recover_v0_110_0_cnpg.shared_gate.unsafe_asan.missing_unsafe_asan_cases", return_value=[]):
                with self.assertRaisesRegex(ValueError, "13 passed, 0 failed"):
                    verify_unsafe_asan(m2, asan_zip)

    def test_rejects_missing_or_corrupted_release_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_str:
            qlogs = Path(tmp_str)
            with self.assertRaisesRegex(ValueError, "missing or has a mismatched checksum"):
                verify_original_release_evidence(self.manifest, qlogs)
            (qlogs / "RELEASE-EVIDENCE.json").write_text("{}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "checksum"):
                verify_original_release_evidence(self.manifest, qlogs)

    def test_rejects_workflow_mutations(self) -> None:
        for bad in (
            self.workflow.replace(" /__pg_trickle_copy_only__", "", 1),
            self.workflow.replace("actions: read\n  contents: read", "actions: read\n  packages: write", 1),
            self.workflow + "\n      - run: docker push foo\n",
            self.workflow + "\n      - run: bash scripts/run_benchmarks.sh\n",
        ):
            with self.assertRaises(ValueError):
                check_cnpg_recovery_contract(self.manifest, bad)


if __name__ == "__main__":
    unittest.main()
