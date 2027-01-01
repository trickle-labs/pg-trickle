import copy
import hashlib
import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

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


def make_v2_manifest() -> dict:
    runtime = "1" * 40
    return resign({
        "schema_version": 2,
        "release_version": "0.111.0",
        "release_tag": "v0.111.0",
        "runtime_candidate_commit": runtime,
        "accepted_release_commit": "2" * 40,
        "publication_tooling_commit": "3" * 40,
        "runtime_equivalence": {"allowed_changed_paths": []},
        "qualification": {
            "contract": {"path": "tests/release/v0.111.0-qualification.json", "sha256": "4" * 64},
            "run": {
                "repository": "trickle-labs/pg-trickle",
                "repository_id": 1164857056,
                "workflow_id": 237646172,
                "workflow_path": ".github/workflows/release.yml",
                "run_id": 1001,
                "run_attempt": 2,
                "event": "push",
                "conclusion": "success",
                "head_branch": "v0.111.0",
                "candidate_commit": runtime,
            },
            "evidence": {
                "artifact_id": 2001,
                "artifact_name": "release-evidence",
                "artifact_sha256": "5" * 64,
                "file_name": "RELEASE-EVIDENCE.json",
                "file_sha256": "6" * 64,
            },
        },
        "final_acceptance": {
            "status": "passed", "kind": "qualification", "run_id": 1001, "run_attempt": 2,
            "artifact_id": 2001, "artifact_name": "release-evidence", "artifact_sha256": "5" * 64,
            "file_name": "RELEASE-EVIDENCE.json", "file_sha256": "6" * 64,
        },
        "recovery_records": [],
        "authorization": {
            "issue": 1784, "approval_comment_id": 9001, "approved_by": "grove",
            "approved_permission": "admin", "contract_sha256": "0" * 64,
            "expires_at": "2027-01-01T00:00:00Z", "allows_publication": True,
            "allows_new_test_execution": False, "allows_criterion_reexecution": False,
            "allows_extension_rebuild": False,
        },
        "packages": [
            {
                "platform": platform, "id": 3000 + index, "name": f"release-{platform}",
                "artifact_sha256": str(index) * 64,
                "filename": f"pg_trickle-0.111.0-pg18-{platform}.{'zip' if platform == 'windows-amd64' else 'tar.gz'}",
                "package_sha256": str(index + 4) * 64,
            }
            for index, platform in enumerate(pub.REQUIRED_PLATFORMS, start=1)
        ],
        "pgxn_archive": {
            "filename": "pg_trickle-0.111.0.zip", "bytes": 1234, "sha256": "a" * 64,
            "source_commit": runtime,
        },
        "expected_evidence": {"expected_cnpg_payload_files": 158},
    })


def make_v2_auth_comment(manifest: dict, **overrides) -> dict:
    auth = manifest["authorization"]
    q = manifest["qualification"]
    pieces = [
        f"Admin `{auth['approved_by']}` explicitly authorized publication-only delivery of {manifest['release_version']} {manifest['release_tag']}.",
        f"Accepted release revision {manifest['accepted_release_commit']} and runtime candidate {manifest['runtime_candidate_commit']}.",
        f"Qualification run {q['run']['run_id']} attempt {q['run']['run_attempt']}; contract {q['contract']['path']} SHA-256 {q['contract']['sha256']}.",
        f"Publication tooling revision {manifest['publication_tooling_commit']}.",
        f"PGXN {manifest['pgxn_archive']['filename']} {manifest['pgxn_archive']['bytes']} bytes source {manifest['pgxn_archive']['source_commit']} SHA-256 {manifest['pgxn_archive']['sha256']}.",
        f"Publication contract SHA-256: `{auth['contract_sha256']}`",
    ]
    for pin in manifest["packages"]:
        pieces.append(
            f"{pin['platform']} artifact {pin['id']} {pin['filename']} artifact SHA-256 {pin['artifact_sha256']} package SHA-256 {pin['package_sha256']}"
        )
    for pin in manifest["packages"]:
        if pin.get("run_id"):
            pieces.append(f"Package run {pin['run_id']} attempt {pin['run_attempt']}")
    for recovery in manifest.get("recovery_records", []):
        pieces.append(
            f"Recovery contract {recovery['recovery_contract_sha256']} approval {recovery['approval']['comment_id']} "
            f"run {recovery['recovery_workflow']['run_id']} attempt {recovery['recovery_workflow']['run_attempt']} "
            f"artifact {recovery['result_artifact']['id']} SHA-256 {recovery['result_artifact']['sha256']}"
        )
    doc = {
        "id": auth["approval_comment_id"],
        "issue_url": f"https://api.github.com/repos/trickle-labs/pg-trickle/issues/{auth['issue']}",
        "user": {"login": auth["approved_by"]},
        "created_at": "2026-12-22T12:00:00Z",
        "body": "\n".join(pieces),
    }
    doc.update(overrides)
    return doc


def make_oci_index(amd64: str, arm64: str) -> bytes:
    return json.dumps({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {"mediaType": "application/vnd.oci.image.manifest.v1+json", "digest": amd64, "size": 100, "platform": {"os": "linux", "architecture": "amd64"}},
            {"mediaType": "application/vnd.oci.image.manifest.v1+json", "digest": arm64, "size": 100, "platform": {"os": "linux", "architecture": "arm64"}},
        ],
    }, separators=(",", ":")).encode()


def make_v2_recovery_manifest() -> dict:
    manifest = make_v2_manifest()
    manifest["qualification"]["run"]["conclusion"] = "failure"
    recovery = {
        "recovery_contract_path": "tests/release/v0.111.0-recovery.json",
        "recovery_contract_sha256": "b" * 64,
        "approval": {
            "issue": 1785, "comment_id": 9002, "approved_by": "grove",
            "approved_permission": "admin", "body_sha256": "c" * 64,
        },
        "recovery_workflow": {
            "repository": "trickle-labs/pg-trickle",
            "workflow_path": ".github/workflows/release-qualification-recovery.yml",
            "run_id": 1002, "run_attempt": 1, "event": "workflow_dispatch",
            "head_sha": "7" * 40, "conclusion": "success",
        },
        "result_artifact": {"id": 4001, "name": "qualification-recovery-accepted", "sha256": "d" * 64},
        "binds_to": {
            "source_run_id": 1001, "source_run_attempt": 2, "original_workflow_conclusion": "failure",
            "runtime_candidate_commit": manifest["runtime_candidate_commit"],
            "intended_release_commit": manifest["accepted_release_commit"],
            "qualification_contract_path": manifest["qualification"]["contract"]["path"],
            "qualification_contract_sha256": manifest["qualification"]["contract"]["sha256"],
            "qualification_result_artifact_id": 2001,
            "unchanged_qualification_evidence_sha256": manifest["qualification"]["evidence"]["file_sha256"],
        },
        "recovered_stage_ids": ["release-evidence-aggregation"],
    }
    manifest["recovery_records"] = [recovery]
    manifest["final_acceptance"] = {
        "status": "passed", "kind": "recovery", "run_id": 1002, "run_attempt": 1,
        "artifact_id": 4001, "artifact_name": "qualification-recovery-accepted",
        "artifact_sha256": "d" * 64, "record_file_name": "QUALIFICATION-RECOVERY-ACCEPTANCE.json",
    }
    return resign(manifest)


def make_recovery_criterion_comparison(
    run: dict,
    path: Path,
    candidate_estimates: tuple[float, float, float] = (1001.0, 1001.0, 1001.0),
    *,
    shard_id: str = "criterion-diff-operators",
    bench_bin: str | None = None,
) -> tuple[dict, bytes]:
    if bench_bin is None:
        bench_bin = "refresh_bench" if shard_id == "criterion-refresh-bench" else "diff_operators"
    seed = int.from_bytes(hashlib.sha256(f"pg-trickle-criterion-order-v1\0{run['run_id']}\0{shard_id}".encode()).digest()[:8], "big")
    orientations = ((0, 0, 1), (0, 1, 0), (1, 0, 0), (1, 1, 0), (1, 0, 1), (0, 1, 1))
    order = [side for first in orientations[seed % 6]
             for side in (("candidate", "baseline") if first else ("baseline", "candidate"))]
    baseline_commit, lock_sha = "8" * 40, "9" * 64
    binary = {"path": f"target/criterion/{bench_bin}", "size_bytes": 10, "sha256": "a" * 64}
    preload = {"path": "target/release/libpg_trickle.so", "size_bytes": 20, "sha256": "b" * 64}
    builds = {"binaries": {bench_bin: binary}, "criterion_version": "0.5.1", "profile": "bench",
              "features": "default", "rustflags": "", "cargo_encoded_rustflags": "",
              "cargo_lock_sha256": lock_sha, "preload_library": preload}
    environment = {
        "runner": {"provider": "github", "class": "standard", "environment": "hosted", "os": "Linux",
                   "architecture": "X64", "image_os": "ubuntu", "image_version": "24.04"},
        "host": {"cpu_model": "cpu", "architecture": "x86_64", "os": "Linux", "kernel": "6.0",
                 "topology": {"measurement_cpu_id": 3, "available_cpu_ids": [2, 3]}},
        "toolchain": {"python_version": "3.12", "rustc_verbose": "rustc 1", "cargo": "cargo 1",
                      "criterion_version": "0.5.1", "rustc_target": "x86_64-unknown-linux-gnu"},
        "build": {"profile": "bench", "target": "x86_64-unknown-linux-gnu", "cargo_lock_sha256": lock_sha},
        "workflow": {"run_id": str(run["run_id"]), "run_attempt": str(run["run_attempt"]), "job": shard_id},
    }
    provenance = {
        "schema_version": 1,
        "baseline": {"release_version": "0.110.0", "ref": "v0.110.0", "commit": baseline_commit, "builds": builds},
        "candidate": {"commit": run["candidate_commit"], "builds": builds},
        "environment": environment,
    }
    side_counts = {"baseline": 0, "candidate": 0}
    samples = []
    for index, side in enumerate(order, start=1):
        side_counts[side] += 1
        estimate = 1000.0 if side == "baseline" else candidate_estimates[side_counts[side] - 1]
        samples.append({"order": index, "side": side,
                        "source_commit": run["candidate_commit"] if side == "candidate" else baseline_commit,
                        "measurement_cpu_id": 3, "estimates": {"group/bench": estimate}})
    with tarfile.open(path, "w:gz") as archive:
        entries = {"environment.json": environment, "builds.json": {"baseline": builds, "candidate": builds}}
        for sample in samples:
            prefix = f"runs/{sample['order']:02d}-{sample['side']}"
            entries[f"{prefix}/run.json"] = {key: value for key, value in sample.items() if key != "estimates"}
            entries[f"{prefix}/build.json"] = builds
            entries[f"{prefix}/criterion/group/bench/new/estimates.json"] = {"mean": {"estimate": sample["estimates"]["group/bench"]}}
        for name, value in entries.items():
            data = json.dumps(value).encode()
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    raw = path.read_bytes()
    pairs = []
    for pair, start in enumerate((0, 2, 4), start=1):
        baseline_order = next(i for i in (start, start + 1) if samples[i]["side"] == "baseline")
        candidate_order = next(i for i in (start, start + 1) if samples[i]["side"] == "candidate")
        baseline_ns = samples[baseline_order]["estimates"]["group/bench"]
        candidate_ns = samples[candidate_order]["estimates"]["group/bench"]
        delta_ns = candidate_ns - baseline_ns
        pairs.append({
            "pair": pair, "baseline_order": baseline_order + 1, "candidate_order": candidate_order + 1,
            "baseline_ns": baseline_ns, "candidate_ns": candidate_ns, "delta_ns": delta_ns,
            "regression_pct": delta_ns / baseline_ns * 100.0, "material_regression": False,
        })
    median_delta = sorted(item["delta_ns"] for item in pairs)[1]
    median_regression = sorted(item["regression_pct"] for item in pairs)[1]
    aggregate = {
        "label": "group/bench", "status": "pass", "baseline_ns": 1000.0,
        "candidate_ns": sorted(item["candidate_ns"] for item in pairs)[1],
        "delta_ns": median_delta, "regression_pct": median_regression,
        "median_delta_ns": median_delta, "median_regression_pct": median_regression,
        "material_regression_pairs": 0, "pairs": pairs,
    }
    if median_delta >= 250 and median_regression > 10:
        aggregate["status"] = "regression"
    return ({"shard_id": shard_id, "status": "pass", "methodology": "median-of-three-paired",
             "benches": [bench_bin], "candidate_only_benchmarks": [],
             "execution_order_strategy": pub.CRITERION_ORDER_STRATEGY, "execution_order_seed": seed,
             "execution_order": order, "provenance": provenance, "diagnostic_warnings": [],
             "benchmarks": [aggregate], "raw_evidence": [{"path": path.name, "size_bytes": len(raw), "sha256": sha256(raw)}]}, raw)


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

    def test_v2_runtime_equivalence_only_allows_release_metadata(self) -> None:
        manifest = make_v2_manifest()
        manifest["runtime_equivalence"]["allowed_changed_paths"] = ["docs/RELEASE.md"]
        with patch("subprocess.run") as mock_run:
            mock_run.return_value = SimpleNamespace(stdout="docs/RELEASE.md\n")
            self.assertTrue(pub.check_release_revision_equivalence(manifest, ROOT)["runtime_and_packaging_inputs_unchanged"])
            manifest["runtime_equivalence"]["allowed_changed_paths"] = ["build.rs"]
            mock_run.return_value = SimpleNamespace(stdout="build.rs\n")
            with self.assertRaisesRegex(ValueError, "only release metadata"):
                pub.check_release_revision_equivalence(manifest, ROOT)
            manifest["runtime_equivalence"]["allowed_changed_paths"] = [".cargo/config.toml"]
            with self.assertRaisesRegex(ValueError, "only release metadata"):
                pub.check_release_revision_equivalence(manifest, ROOT)

    def test_routing_prevents_duplicate_qualification_and_arbitrary_bypass(self) -> None:
        # Normal release continues using full qualification
        normal = pub.check_routing("v0.111.0", ACCEPTED_MANIFEST_PATH, "release")
        self.assertEqual(normal["route"], "normal-qualification")

        # An accepted contract without live approval cannot suppress qualification.
        unauthorised = pub.check_routing("v0.110.0", ACCEPTED_MANIFEST_PATH, "release")
        self.assertEqual(unauthorised["route"], "normal-qualification")

        comment = make_auth_comment(self.manifest)
        permission = make_permission()
        with patch.object(pub, "verify_routing_artifacts", return_value={"status": "passed"}) as preflight:
            accepted = pub.check_routing(
                "v0.110.0", ACCEPTED_MANIFEST_PATH, "release",
                MANIFEST_PATH, comment, permission,
                event_head_sha=self.manifest["accepted_release_commit"],
            )
        preflight.assert_called_once()
        self.assertEqual(accepted["route"], "publication-only")
        with patch.object(pub, "verify_routing_artifacts", side_effect=ValueError("pinned artifact expired")):
            fallback = pub.check_routing(
                "v0.110.0", ACCEPTED_MANIFEST_PATH, "release", MANIFEST_PATH, comment, permission,
            )
            self.assertEqual(fallback["route"], "normal-qualification")
            with self.assertRaisesRegex(ValueError, "pinned artifact expired"):
                pub.check_routing("v0.110.0", ACCEPTED_MANIFEST_PATH, "publication-only", MANIFEST_PATH, comment, permission)
        with patch.object(pub, "verify_routing_artifacts", side_effect=subprocess.CalledProcessError(1, ["gh", "api"])):
            fallback = pub.check_routing(
                "v0.110.0", ACCEPTED_MANIFEST_PATH, "release", MANIFEST_PATH, comment, permission,
            )
            self.assertEqual(fallback["route"], "normal-qualification")
        with self.assertRaisesRegex(ValueError, "publication-only route rejected"):
            pub.check_routing("v0.110.0", ACCEPTED_MANIFEST_PATH, "publication-only")

        # Arbitrary tag cannot bypass qualification via publication-only
        denied = pub.check_routing("v0.111.0", ACCEPTED_MANIFEST_PATH, "release")
        self.assertEqual(denied["route"], "normal-qualification")
        with self.assertRaisesRegex(ValueError, "publication-only route rejected"):
            pub.check_routing("v0.111.0", ACCEPTED_MANIFEST_PATH, "publication-only")

    def test_v2_route_requires_runtime_and_tooling_proof_before_bypassing_qualification(self) -> None:
        manifest = make_v2_manifest()
        # Exercise the real authorization verifier within the fixture's validity window.
        verify_at_fixture_time = partial(
            pub.verify_publication_authorization,
            now=datetime(2026, 12, 25, tzinfo=timezone.utc),
        )
        with tempfile.TemporaryDirectory(dir=ROOT) as temp_dir:
            root = Path(temp_dir)
            contract_path = root / "publication.json"
            contract_path.write_text(json.dumps(manifest), encoding="utf-8")
            registry_path = root / "accepted.json"
            registry_path.write_text(json.dumps({"accepted_releases": [{
                "release_tag": manifest["release_tag"],
                "release_version": manifest["release_version"],
                "accepted_release_commit": manifest["accepted_release_commit"],
                "runtime_candidate_commit": manifest["runtime_candidate_commit"],
                "publication_workflow": pub.PUBLICATION_WORKFLOW,
                "publication_contract": "publication.json",
                "publication_contract_sha256": pub.file_digest(contract_path),
            }]}), encoding="utf-8")
            args = (
                manifest["release_tag"], registry_path, "release", contract_path,
                make_v2_auth_comment(manifest), make_permission(), manifest["accepted_release_commit"],
            )
            with (
                patch.object(pub, "verify_publication_authorization", side_effect=verify_at_fixture_time),
                patch.object(pub, "check_release_revision_equivalence", return_value={"status": "passed"}) as equivalence,
                patch.object(pub, "verify_publication_tooling", return_value={"status": "passed"}) as tooling,
                patch.object(pub, "verify_routing_artifacts", return_value={"status": "passed"}),
            ):
                result = pub.check_routing(*args)
            self.assertEqual(result["route"], "publication-only")
            equivalence.assert_called_once()
            tooling.assert_called_once()

            with (
                patch.object(pub, "verify_publication_authorization", side_effect=verify_at_fixture_time),
                patch.object(pub, "check_release_revision_equivalence", side_effect=ValueError("runtime changes")),
                patch.object(pub, "verify_publication_tooling") as tooling,
            ):
                fallback = pub.check_routing(*args)
            self.assertEqual(fallback["route"], "normal-qualification")
            tooling.assert_not_called()

            registered = json.loads(registry_path.read_text(encoding="utf-8"))["accepted_releases"][0]
            registry_path.write_text(json.dumps({"accepted_releases": [registered, registered]}), encoding="utf-8")
            with patch.object(pub, "verify_routing_artifacts") as artifacts:
                fallback = pub.check_routing(*args)
            self.assertEqual(fallback["route"], "normal-qualification")
            artifacts.assert_not_called()

    def test_v2_contract_binds_direct_and_recovered_acceptance(self) -> None:
        direct = make_v2_manifest()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "publication.json"
            path.write_text(json.dumps(direct), encoding="utf-8")
            self.assertEqual(pub.load_publication_manifest(path)["schema_version"], 2)

    def test_tooling_pin_excludes_release_registry_to_avoid_contract_cycle(self) -> None:
        commands = []

        def fake_git(args, **kwargs):
            commands.append(args)
            return SimpleNamespace(stdout="")

        with patch.object(pub.subprocess, "run", side_effect=fake_git):
            result = pub.verify_publication_tooling(make_v2_manifest())
        self.assertEqual(result["status"], "passed")
        diff = next(command for command in commands if command[:3] == ["git", "diff", "--name-only"])
        self.assertNotIn("tests/release/accepted-qualified-releases.json", diff)
        self.assertIn("tests/release/schemas/publication-contract-v2.schema.json", diff)
        for dependency in (
            "scripts/qualification_recovery.py",
            "scripts/recover_v0_110_0_cnpg.py",
            "scripts/recover_v0_110_0_release.py",
            "scripts/run_release_suite.py",
            "scripts/release_evidence.py",
        ):
            self.assertIn(dependency, diff)

    def test_tooling_pin_rejects_changed_recovery_validator_dependency(self) -> None:
        def fake_git(args, **kwargs):
            output = "scripts/qualification_recovery.py\n" if args[:3] == ["git", "diff", "--name-only"] else ""
            return SimpleNamespace(stdout=output)

        with patch.object(pub.subprocess, "run", side_effect=fake_git):
            with self.assertRaisesRegex(ValueError, "published tooling differs from authorized trusted revision"):
                pub.verify_publication_tooling(make_v2_manifest())

    def test_route_preflight_requires_live_source_and_package_artifacts(self) -> None:
        manifest = make_v2_manifest()
        run_pin = manifest["qualification"]["run"]
        run = {
            "id": run_pin["run_id"], "run_attempt": run_pin["run_attempt"],
            "workflow_id": run_pin["workflow_id"], "path": run_pin["workflow_path"],
            "event": run_pin["event"], "conclusion": run_pin["conclusion"],
            "head_sha": run_pin["candidate_commit"], "head_branch": run_pin["head_branch"],
            "repository": {"id": run_pin["repository_id"], "full_name": run_pin["repository"]},
            "head_repository": {"id": run_pin["repository_id"], "full_name": run_pin["repository"]},
        }
        pins = [manifest["qualification"]["evidence"], *manifest["packages"]]
        artifacts = [
            {
                "id": pin.get("id", pin.get("artifact_id")),
                "name": pin.get("name", pin.get("artifact_name")),
                "digest": f"sha256:{pin['artifact_sha256']}", "expired": False,
                "workflow_run": {
                    "id": run["id"], "head_sha": run["head_sha"],
                    "head_branch": run["head_branch"],
                    "repository_id": run_pin["repository_id"],
                    "head_repository_id": run_pin["repository_id"],
                },
            }
            for pin in pins
        ]
        pages = [{"total_count": len(artifacts), "artifacts": artifacts}]
        with (
            patch.object(pub, "_gh_api_json", side_effect=[run, pages]) as api,
            patch.object(pub, "_gh_api_bytes", return_value=b"verified artifact payload") as download,
            patch.object(pub, "verify_evidence_v2", return_value={"status": "passed"}) as evidence,
            patch.object(pub, "verify_packages", return_value={"packages": {p["platform"]: {} for p in manifest["packages"]}}) as packages,
        ):
            result = pub.verify_routing_artifacts(manifest, event_head_sha=manifest["accepted_release_commit"])
        self.assertEqual(result["status"], "passed")
        self.assertEqual(api.call_count, 2)
        self.assertEqual(download.call_count, len(manifest["packages"]) + 1)
        evidence.assert_called_once()
        packages.assert_called_once()
        expired = copy.deepcopy(artifacts)
        expired[0]["expired"] = True
        with patch.object(pub, "_gh_api_json", side_effect=[run, [{"total_count": len(expired), "artifacts": expired}]]):
            with self.assertRaisesRegex(ValueError, "expired"):
                pub.verify_routing_artifacts(manifest)
        with patch.object(pub, "_gh_api_json") as api:
            with self.assertRaisesRegex(ValueError, "event head"):
                pub.verify_routing_artifacts(manifest, event_head_sha="f" * 40)
        api.assert_not_called()

        recovered = make_v2_recovery_manifest()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "publication.json"
            path.write_text(json.dumps(recovered), encoding="utf-8")
            self.assertEqual(pub.load_publication_manifest(path)["final_acceptance"]["kind"], "recovery")

            wrong_run = copy.deepcopy(recovered)
            wrong_run["recovery_records"][0]["recovery_workflow"]["run_id"] = 1001
            wrong_run = resign(wrong_run)
            path.write_text(json.dumps(wrong_run), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "recovery record binding"):
                pub.load_publication_manifest(path)

            bad_package = make_v2_manifest()
            bad_package["packages"][0]["filename"] = "wrong.tar.gz"
            path.write_text(json.dumps(resign(bad_package)), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "package pin"):
                pub.load_publication_manifest(path)

    def test_historical_route_requires_live_cnpg_revalidation_artifact(self) -> None:
        manifest = self.manifest
        source_run = make_source_run(manifest)
        recovery_run = make_recovery_run(manifest)

        def artifact(run: dict, artifact_id: int, name: str, digest: str) -> dict:
            return {
                "id": artifact_id, "name": name, "digest": f"sha256:{digest}", "expired": False,
                "workflow_run": {
                    "id": run["id"], "head_sha": run["head_sha"], "head_branch": run["head_branch"],
                    "repository_id": run["repository"]["id"],
                    "head_repository_id": run["head_repository"]["id"],
                },
            }

        source_artifacts = [artifact(
            source_run, manifest["expected_evidence"]["release_evidence_artifact_id"],
            manifest["expected_evidence"]["release_evidence_artifact_name"],
            manifest["expected_evidence"]["release_evidence_artifact_sha256"],
        )]
        source_artifacts.extend(artifact(source_run, pin["id"], pin["name"], pin["artifact_sha256"])
                                for pin in manifest["packages"])
        recovery_artifacts = [artifact(
            recovery_run, manifest["expected_evidence"]["recovery_record_artifact_id"],
            manifest["expected_evidence"]["recovery_record_artifact_name"],
            manifest["expected_evidence"]["recovery_record_artifact_sha256"],
        ), artifact(recovery_run, 50907643999, "v0-110-0-cnpg-revalidation", "f" * 64)]

        def response(revalidation_expired: bool = False, include_revalidation: bool = True) -> list[object]:
            recovery_index = copy.deepcopy(recovery_artifacts)
            if not include_revalidation:
                recovery_index.pop()
            elif revalidation_expired:
                recovery_index[-1]["expired"] = True
            return [
                source_run, [{"total_count": len(source_artifacts), "artifacts": source_artifacts}],
                recovery_run, [{"total_count": len(recovery_index), "artifacts": recovery_index}],
                {"id": manifest["recovery_contract"]["approval_comment_id"]},
                {"permission": "admin", "user": {"login": "grove"}},
            ]

        revalidation_zip = io.BytesIO()
        with zipfile.ZipFile(revalidation_zip, "w") as archive:
            archive.writestr("CNPG-RECOVERY-REVALIDATION.json", "verified")
        def artifact_bytes(endpoint: str) -> bytes:
            return revalidation_zip.getvalue() if endpoint.endswith("/50907643999/zip") else b"verified artifact payload"

        with (
            patch.object(pub, "_gh_api_json", side_effect=response()),
            patch.object(pub.cnpg_recovery, "verify_maintainer_approval"),
            patch.object(pub, "_gh_api_bytes", side_effect=artifact_bytes),
            patch.object(pub, "file_digest", return_value=manifest["expected_evidence"]["cnpg_recovery_revalidation_sha256"]),
            patch.object(pub, "verify_evidence", return_value={"status": "passed"}),
            patch.object(pub, "verify_packages", return_value={"packages": {p["platform"]: {} for p in manifest["packages"]}}),
        ):
            self.assertEqual(pub.verify_routing_artifacts(manifest)["status"], "passed")
        for values, message in (
            (response(revalidation_expired=True), "expired"),
            (response(include_revalidation=False), "missing or ambiguous"),
        ):
            with (
                patch.object(pub, "_gh_api_json", side_effect=values),
                patch.object(pub.cnpg_recovery, "verify_maintainer_approval"),
            ):
                with self.assertRaisesRegex(ValueError, message):
                    pub.verify_routing_artifacts(manifest)

    def test_upstream_route_marker_binds_workflow_run_and_is_fail_closed(self) -> None:
        run = {
            "id": 8001, "run_attempt": 2, "path": ".github/workflows/release.yml",
            "event": "push", "conclusion": "success", "head_branch": "v0.111.0", "head_sha": "2" * 40,
            "repository": {"id": 1164857056, "full_name": "trickle-labs/pg-trickle"},
            "head_repository": {"id": 1164857056, "full_name": "trickle-labs/pg-trickle"},
        }
        marker = {
            "schema_version": 1, "workflow_run_id": run["id"], "run_attempt": run["run_attempt"],
            "release_tag": run["head_branch"], "release_head_sha": run["head_sha"],
            "route": "publication-only", "publication_contract_sha256": "a" * 64,
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "route.zip"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("RELEASE-PUBLICATION-ROUTE.json", json.dumps(marker))
            artifact = {
                "id": 9001, "name": f"release-publication-route-{run['id']}-{run['run_attempt']}",
                "digest": f"sha256:{sha256(path.read_bytes())}", "expired": False,
                "workflow_run": {
                    "id": run["id"], "head_sha": run["head_sha"], "head_branch": run["head_branch"],
                    "repository_id": run["repository"]["id"], "head_repository_id": run["repository"]["id"],
                },
            }
            checked = pub.verify_upstream_release_route(run, artifact, path)
            self.assertTrue(checked["publication_only"])
            self.assertEqual(checked["publication_contract_sha256"], "a" * 64)

            stale = copy.deepcopy(marker)
            stale["release_head_sha"] = "3" * 40
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("RELEASE-PUBLICATION-ROUTE.json", json.dumps(stale))
            artifact["digest"] = f"sha256:{sha256(path.read_bytes())}"
            with self.assertRaisesRegex(ValueError, "does not match"):
                pub.verify_upstream_release_route(run, artifact, path)

    def test_v2_authorization_expiry_and_exact_package_bindings(self) -> None:
        manifest = make_v2_manifest()
        comment = make_v2_auth_comment(manifest)
        permission = make_permission()
        fixture_now = datetime(2026, 12, 25, tzinfo=timezone.utc)
        accepted = pub.verify_publication_authorization(manifest, comment, permission, now=fixture_now)
        self.assertEqual(accepted["contract_sha256"], manifest["authorization"]["contract_sha256"])

        with self.assertRaisesRegex(ValueError, "stale"):
            pub.verify_publication_authorization(
                manifest, comment, permission,
                now=datetime(2027, 1, 1, tzinfo=timezone.utc),
            )

        expired = copy.deepcopy(manifest)
        expired["authorization"]["expires_at"] = "2026-12-22T00:00:00Z"
        expired = resign(expired)
        with self.assertRaisesRegex(ValueError, "stale"):
            pub.verify_publication_authorization(
                expired, make_v2_auth_comment(expired), permission,
                now=datetime(2026, 12, 23, tzinfo=timezone.utc),
            )

        wrong_platform = make_v2_auth_comment(manifest, body=comment["body"].replace("linux-amd64", "linux-x64"))
        with self.assertRaisesRegex(ValueError, "authorization comment"):
            pub.verify_publication_authorization(manifest, wrong_platform, permission, now=fixture_now)

        stale_hash = make_v2_auth_comment(manifest, body=comment["body"].replace(manifest["authorization"]["contract_sha256"], "0" * 64))
        with self.assertRaisesRegex(ValueError, "authorization comment"):
            pub.verify_publication_authorization(manifest, stale_hash, permission, now=fixture_now)

    def test_recovery_acceptance_preserves_all_authorized_identities(self) -> None:
        manifest = make_v2_recovery_manifest()
        recovery = manifest["recovery_records"][0]
        source = manifest["qualification"]["run"]
        acceptance = {
            "schema_version": 2, "status": "passed", "overall_verdict": "accepted",
            "release_version": manifest["release_version"],
            "runtime_candidate_commit": manifest["runtime_candidate_commit"],
            "intended_release_commit": manifest["accepted_release_commit"],
            "original_workflow_conclusion_preserved": True,
            "publication_performed": False, "artifact_publication_performed": False,
            "original_qualification": {
                "repository": source["repository"], "repository_id": source["repository_id"],
                "workflow_id": source["workflow_id"], "workflow_path": source["workflow_path"],
                "run_id": source["run_id"], "run_attempt": source["run_attempt"],
                "event": source["event"], "conclusion": source["conclusion"],
                "candidate_commit": source["candidate_commit"],
                "qualification_result_artifact": {
                    "id": 2001, "name": "release-evidence", "sha256": "5" * 64,
                    "release_evidence_sha256": "6" * 64,
                },
            },
            "qualification_contract": manifest["qualification"]["contract"],
            "recovery_tooling_commit": "8" * 40,
            "recovery_execution": {
                "repository": source["repository"], "workflow_path": recovery["recovery_workflow"]["workflow_path"],
                "run_id": 1002, "run_attempt": 1, "event": "workflow_dispatch",
                "head_sha": "7" * 40, "conclusion": "success",
            },
            "recovery_implementation_commit": "7" * 40,
            "recovery_authorization": {
                "contract_path": recovery["recovery_contract_path"],
                "contract_sha256": recovery["recovery_contract_sha256"],
                "issue": 1785, "comment_id": 9002, "approved_by": "grove",
                "approved_permission": "admin", "body_sha256": "c" * 64,
            },
            "recovery_record_artifact": {"id": None, "name": "qualification-recovery-accepted", "sha256": None},
            "recovered_stages": [{
                "stage_id": "release-evidence-aggregation", "action": "replay",
                "failure_category": "evidence_aggregation_or_parsing_defect", "status": "passed",
            }],
            "stage_dispositions": [{
                "stage_id": "release-evidence-aggregation", "disposition": "replayed", "status": "passed",
            }],
            "source_equivalence": {"runtime_and_build_inputs_unchanged": True, "package_rebuild_required": False},
            "suite_accounting": {
                "required_suites": ["unit"], "passed_suites": ["unit"],
                "missing_suites": [], "duplicate_suites": [], "failed_suites": [],
                "missing_cases": [], "duplicate_cases": [],
            },
            "requirements": [{"id": "qualification", "status": "passed"}],
            "packages": [
                {"platform": pin["platform"], "artifact_id": pin["id"], "artifact_name": pin["name"],
                 "artifact_sha256": pin["artifact_sha256"], "package_sha256": pin["package_sha256"]}
                for pin in manifest["packages"]
            ],
        }
        recovery_contract = {
            "recovery_tooling_commit": "8" * 40,
            "allowed_stages": [{
                "stage_id": "release-evidence-aggregation", "action": "replay",
                "failure_category": "evidence_aggregation_or_parsing_defect",
            }],
        }
        pub._verify_recovery_acceptance(acceptance, manifest, recovery, recovery_contract)

        criterion_acceptance = copy.deepcopy(acceptance)
        criterion_acceptance["suite_accounting"] = {
            "required_suites": ["criterion-regression"], "passed_suites": ["criterion-regression"],
            "missing_suites": [], "duplicate_suites": [], "failed_suites": [],
            "missing_cases": [], "duplicate_cases": [],
        }
        qualification_contract = {
            "source_versions": ["0.110.0"],
            "required_shards": [],
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            comp_diff, raw_diff = make_recovery_criterion_comparison(
                source, Path(temp_dir) / "criterion-diff.tar.gz", shard_id="criterion-diff-operators",
            )
            comp_ref, raw_ref = make_recovery_criterion_comparison(
                source, Path(temp_dir) / "criterion-refresh.tar.gz", shard_id="criterion-refresh-bench",
            )
            criterion_acceptance["criterion"] = {
                "status": "passed", "methodology": "median-of-three-paired",
                "policy": {"maximum_relative_regression_pct": 10, "minimum_absolute_delta_ns": 250,
                           "paired_repetitions": 3, "execution_order_strategy": pub.CRITERION_ORDER_STRATEGY},
                "comparisons": [comp_diff, comp_ref],
            }
            criterion_acceptance["requirements"].append({"id": "criterion-regression", "status": "passed"})
            both_raw = {"criterion-diff.tar.gz": raw_diff, "criterion-refresh.tar.gz": raw_ref}
            pub._verify_recovery_acceptance(
                criterion_acceptance, manifest, recovery, recovery_contract,
                qualification_contract=qualification_contract,
                recovery_raw_files=both_raw,
            )
            # Retained archive path under qualification-logs/ prefix must also resolve cleanly.
            prefixed_diff = copy.deepcopy(comp_diff)
            prefixed_diff["raw_evidence"][0]["path"] = "qualification-logs/raw/criterion-diff.tar.gz"
            prefixed_acc = copy.deepcopy(criterion_acceptance)
            prefixed_acc["criterion"]["comparisons"] = [prefixed_diff, comp_ref]
            pub._verify_recovery_acceptance(
                prefixed_acc, manifest, recovery, recovery_contract,
                qualification_contract=qualification_contract,
                recovery_raw_files={"raw/criterion-diff.tar.gz": raw_diff, "criterion-refresh.tar.gz": raw_ref},
            )
            # Mismatched binary name vs planned shard MUST be rejected!
            wrong_bin = copy.deepcopy(criterion_acceptance)
            wrong_bin["criterion"]["comparisons"][0]["benches"] = ["refresh_bench"]
            with self.assertRaisesRegex(ValueError, "differ from plan"):
                pub._verify_recovery_acceptance(
                    wrong_bin, manifest, recovery, recovery_contract,
                    qualification_contract=qualification_contract,
                    recovery_raw_files=both_raw,
                )
            mismatched_comparison, mismatched_archive = make_recovery_criterion_comparison(
                source, Path(temp_dir) / "criterion-regression.tar.gz", (1500.0, 1500.0, 1500.0),
                shard_id="criterion-diff-operators",
            )
            mismatched_comparison["benchmarks"] = copy.deepcopy(comp_diff["benchmarks"])
            mismatch = copy.deepcopy(criterion_acceptance)
            mismatch["criterion"]["comparisons"] = [mismatched_comparison, comp_ref]
            with self.assertRaisesRegex(ValueError, "recomputed as 'regression'"):
                pub._verify_recovery_acceptance(
                    mismatch, manifest, recovery, recovery_contract,
                    qualification_contract=qualification_contract,
                    recovery_raw_files={"criterion-regression.tar.gz": mismatched_archive, "criterion-refresh.tar.gz": raw_ref},
                )

            rerun_manifest = copy.deepcopy(manifest)
            rerun_manifest["recovery_records"][0]["recovered_stage_ids"] = ["criterion-diff-operators"]
            rerun_manifest = resign(rerun_manifest)
            rerun_acceptance = copy.deepcopy(criterion_acceptance)
            rerun_acceptance["recovered_stages"] = [{
                "stage_id": "criterion-diff-operators", "action": "rerun",
                "failure_category": "runner_cancellation_or_infra_interruption", "status": "passed",
            }]
            rerun_acceptance["stage_dispositions"] = [{
                "stage_id": "criterion-diff-operators", "disposition": "rerun", "status": "passed",
            }]
            recovery_run = {**source, "run_id": 1002, "run_attempt": 1}
            rerun_comparison, rerun_archive = make_recovery_criterion_comparison(
                recovery_run, Path(temp_dir) / "criterion-rerun.tar.gz", shard_id="criterion-diff-operators",
            )
            rerun_acceptance["criterion"]["comparisons"] = [rerun_comparison, comp_ref]
            rerun_contract = {
                "recovery_tooling_commit": "8" * 40,
                "authorization": {"allows_criterion_reexecution": True},
                "criterion_policy": {"baseline_version": "0.110.0", "baseline_commit": "8" * 40},
                "allowed_stages": [{
                    "stage_id": "criterion-diff-operators", "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                }],
            }
            pub._verify_recovery_acceptance(
                rerun_acceptance, rerun_manifest, rerun_manifest["recovery_records"][0], rerun_contract,
                qualification_contract=qualification_contract,
                recovery_raw_files={"criterion-rerun.tar.gz": rerun_archive, "criterion-refresh.tar.gz": raw_ref},
            )
            altered_provenance = copy.deepcopy(criterion_acceptance)
            altered_provenance["criterion"]["comparisons"][0]["provenance"]["environment"]["host"]["topology"]["measurement_cpu_id"] = 4
            with self.assertRaisesRegex(ValueError, "raw archive environment or build provenance"):
                pub._verify_recovery_acceptance(
                    altered_provenance, manifest, recovery, recovery_contract,
                    qualification_contract=qualification_contract,
                    recovery_raw_files=both_raw,
                )
            with self.assertRaisesRegex(ValueError, "raw archive is missing or conflicting"):
                pub._verify_recovery_acceptance(
                    criterion_acceptance, manifest, recovery, recovery_contract,
                    qualification_contract=qualification_contract,
                )
            damaged_archive = raw_diff[:-1] + bytes([raw_diff[-1] ^ 1])
            with self.assertRaisesRegex(ValueError, "raw archive size or SHA-256 mismatch"):
                pub._verify_recovery_acceptance(
                    criterion_acceptance, manifest, recovery, recovery_contract,
                    qualification_contract=qualification_contract,
                    recovery_raw_files={"criterion-diff.tar.gz": damaged_archive, "criterion-refresh.tar.gz": raw_ref},
                )
            with self.assertRaisesRegex(ValueError, "seed, order"):
                bad_order = copy.deepcopy(criterion_acceptance)
                bad_order["criterion"]["comparisons"][0]["execution_order_seed"] += 1
                pub._verify_recovery_acceptance(
                    bad_order, manifest, recovery, recovery_contract,
                    qualification_contract=qualification_contract,
                    recovery_raw_files=both_raw,
                )
        self.assertTrue(pub._recovery_record_artifact_matches(acceptance, recovery["result_artifact"]))
        embedded_exact = copy.deepcopy(acceptance)
        embedded_exact["recovery_record_artifact"].update({"id": 4001, "sha256": "d" * 64})
        self.assertTrue(pub._recovery_record_artifact_matches(embedded_exact, recovery["result_artifact"]))
        for field, value in (("id", 4002), ("sha256", "e" * 64), ("id", True)):
            conflicting_pin = copy.deepcopy(acceptance)
            conflicting_pin["recovery_record_artifact"][field] = value
            self.assertFalse(pub._recovery_record_artifact_matches(conflicting_pin, recovery["result_artifact"]))
        changed_tooling = copy.deepcopy(acceptance)
        changed_tooling["recovery_tooling_commit"] = "9" * 40
        with self.assertRaisesRegex(ValueError, "authorized workflow or maintainer approval"):
            pub._verify_recovery_acceptance(changed_tooling, manifest, recovery, recovery_contract)
        acceptance["publication_performed"] = True
        with self.assertRaisesRegex(ValueError, "recovery acceptance result"):
            pub._verify_recovery_acceptance(acceptance, manifest, recovery, recovery_contract)

    def test_stage_recovery_evidence_archive_copies_only_checksum_pinned_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "recovery-artifact.zip"
            with zipfile.ZipFile(source, "w") as archive:
                archive.writestr("QUALIFICATION-RECOVERY-ACCEPTANCE.json", "{}\n")
                archive.writestr("criterion-raw.tar.gz", b"retained raw Criterion evidence")
            artifact_sha = pub.file_digest(source)
            recovery = {
                "recovery_workflow": {"run_id": 1002},
                "result_artifact": {"sha256": artifact_sha},
            }
            output = root / "release-files"
            output.mkdir()
            staged = pub.stage_recovery_evidence_archive(
                recovery, {"artifact_zip": str(source)}, output
            )
            target = output / staged["filename"]
            self.assertEqual(target.read_bytes(), source.read_bytes())
            self.assertEqual(staged["sha256"], artifact_sha)

            recovery["result_artifact"]["sha256"] = "0" * 64
            with self.assertRaises(ValueError):
                pub.stage_recovery_evidence_archive(recovery, {"artifact_zip": str(source)}, output)
            self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_recovery_approval_is_live_and_bound_to_recovery_contract(self) -> None:
        manifest = make_v2_recovery_manifest()
        recovery = manifest["recovery_records"][0]
        rec_contract = {
            "release_version": manifest["release_version"],
            "runtime_candidate_commit": manifest["runtime_candidate_commit"],
            "intended_release_commit": manifest["accepted_release_commit"],
            "recovery_tooling_commit": recovery["recovery_workflow"]["head_sha"],
            "source_run": {"run_id": 1001, "run_attempt": 2},
            "authorization": {"issue": 1785, "approval_comment_id": 9002, "approved_by": "grove"},
            "evidence_artifacts": [{"release_evidence_sha256": "6" * 64}],
        }
        body = (
            "Admin explicitly approved recovery for 0.111.0, source run 1001 attempt 2, "
            f"runtime {manifest['runtime_candidate_commit']}, intended revision {manifest['accepted_release_commit']}, "
            f"tooling {recovery['recovery_workflow']['head_sha']}. Recovery contract SHA-256: `{recovery['recovery_contract_sha256']}`. "
            "This does not authorize publication."
        )
        recovery["approval"]["body_sha256"] = sha256(body.encode())
        comment = {
            "id": 9002, "issue_url": "https://api.github.com/repos/trickle-labs/pg-trickle/issues/1785",
            "user": {"login": "grove"}, "body": body,
        }
        verified = pub.verify_recovery_authorization(recovery, rec_contract, comment, make_permission())
        self.assertEqual(verified["comment_id"], 9002)

        bad = copy.deepcopy(comment)
        bad["body"] = body.replace("does not authorize publication", "authorizes publication")
        with self.assertRaisesRegex(ValueError, "recovery authorization"):
            pub.verify_recovery_authorization(recovery, rec_contract, bad, make_permission())

    def test_original_package_artifacts_are_retrieved_and_verified(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest["expected_evidence"]["expected_cnpg_payload_files"] = 2
        source_run = make_source_run(manifest)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            incoming, verified = root / "input", root / "verified"
            incoming.mkdir()
            artifact_entries = []
            pins = []
            for index, platform in enumerate(pub.REQUIRED_PLATFORMS, start=1):
                pin = next(item for item in manifest["packages"] if item["platform"] == platform)
                release_identity = json.dumps({
                    "candidate_commit": manifest["runtime_candidate_commit"],
                    "build_kind": "exact-release", "feature_scope": "default-release",
                }).encode()
                package_bytes = io.BytesIO()
                root_name = f"pg_trickle-0.110.0-{platform}"
                if platform == "windows-amd64":
                    with zipfile.ZipFile(package_bytes, "w") as archive:
                        archive.writestr(f"{root_name}/release-candidate.json", release_identity)
                        archive.writestr(f"{root_name}/lib/pg_trickle.dll", b"dll")
                        archive.writestr(f"{root_name}/extension/pg_trickle.control", b"control")
                else:
                    with tarfile.open(fileobj=package_bytes, mode="w:gz") as archive:
                        def add(name: str, data: bytes) -> None:
                            item = tarfile.TarInfo(f"{root_name}/{name}")
                            item.size = len(data)
                            archive.addfile(item, io.BytesIO(data))
                        add("release-candidate.json", release_identity)
                        if platform.startswith("linux-"):
                            add("lib/pg_trickle.so", b"so")
                            add("extension/pg_trickle.control", b"control")
                        else:
                            add("lib/pg_trickle.dylib", b"dylib")
                            add("extension/pg_trickle.control", b"control")
                package = package_bytes.getvalue()
                wrapper = io.BytesIO()
                with zipfile.ZipFile(wrapper, "w") as archive:
                    archive.writestr(pin["filename"], package)
                wrapper_bytes = wrapper.getvalue()
                pin.update({"artifact_sha256": sha256(wrapper_bytes), "package_sha256": sha256(package)})
                (incoming / f"{pin['id']}.zip").write_bytes(wrapper_bytes)
                artifact_entries.append({
                    "id": pin["id"], "name": pin["name"],
                    "digest": f"sha256:{pin['artifact_sha256']}", "expired": False,
                    "workflow_run": {
                        "id": manifest["source_run"]["run_id"],
                        "head_sha": manifest["runtime_candidate_commit"],
                        "head_branch": "main", "repository_id": manifest["source_run"]["repository_id"],
                        "head_repository_id": manifest["source_run"]["repository_id"],
                    },
                })
                pins.append(pin)
            manifest["packages"] = pins
            result = pub.verify_packages(
                manifest, source_run,
                {"total_count": len(artifact_entries), "artifacts": artifact_entries},
                incoming, verified,
            )
            self.assertEqual(result["status"], "passed")
            self.assertEqual(set(result["packages"]), set(pub.REQUIRED_PLATFORMS))

            first = pins[0]
            (incoming / f"{first['id']}.zip").write_bytes(b"corrupted")
            with self.assertRaisesRegex(ValueError, "artifact .* mismatched checksum"):
                pub.verify_packages(
                    manifest, source_run,
                    {"total_count": len(artifact_entries), "artifacts": artifact_entries},
                    incoming, root / "verified-again",
                )

    def test_oci_indexes_and_manifest_publication_are_idempotent_and_fail_closed(self) -> None:
        amd64 = "sha256:" + "1" * 64
        arm64 = "sha256:" + "2" * 64
        expected_index = make_oci_index(amd64, arm64)
        self.assertEqual(
            pub._verify_oci_image_index_bytes(expected_index, amd64, arm64)["architectures"],
            {"linux/amd64": amd64, "linux/arm64": arm64},
        )

        state = {}
        aliases = [{"tag": "0.111", "minor": True}, {"tag": "latest", "minor": False}]
        creates = []

        def runner(args, capture_output, text, check):
            if args[0:4] == ["docker", "buildx", "imagetools", "inspect"]:
                tag = args[4].rsplit(":", 1)[1]
                raw = state.get(tag)
                if raw is None:
                    return SimpleNamespace(returncode=1, stdout=b"", stderr=b"manifest unknown")
                return SimpleNamespace(returncode=0, stdout=raw, stderr=b"")
            if args[0:2] == ["docker", "pull"]:
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            if args[0:3] == ["docker", "image", "inspect"]:
                return SimpleNamespace(returncode=0, stdout="0.111.0", stderr="")
            if args[0:4] == ["docker", "buildx", "imagetools", "create"]:
                creates.append(args)
                tags = [args[index + 1].rsplit(":", 1)[1] for index, value in enumerate(args[:-1]) if value == "--tag"]
                for tag in tags:
                    state[tag] = expected_index
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            return SimpleNamespace(returncode=1, stdout="", stderr="unexpected command")

        published = pub.publish_ghcr_manifest(
            "ghcr.io/trickle-labs/pg_trickle-ext", "0.111.0", "0.111.0", amd64, arm64, aliases,
            command_runner=runner,
        )
        self.assertCountEqual(published["published_tags"], ["0.111.0", "0.111", "latest"])
        self.assertEqual(len(creates), 1)
        retried = pub.publish_ghcr_manifest(
            "ghcr.io/trickle-labs/pg_trickle-ext", "0.111.0", "0.111.0", amd64, arm64, aliases,
            command_runner=runner,
        )
        self.assertEqual(retried["published_tags"], [])
        self.assertEqual(len(creates), 1)

        conflict_state = {"0.111.0": make_oci_index("sha256:" + "3" * 64, arm64)}
        conflict_creates = []

        def conflict_runner(args, capture_output, text, check):
            if args[0:4] == ["docker", "buildx", "imagetools", "inspect"]:
                tag = args[4].rsplit(":", 1)[1]
                raw = conflict_state.get(tag)
                return SimpleNamespace(returncode=0 if raw else 1, stdout=raw or b"", stderr=b"manifest unknown")
            if args[0:4] == ["docker", "buildx", "imagetools", "create"]:
                conflict_creates.append(args)
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        with self.assertRaisesRegex(ValueError, "conflicting platform"):
            pub.publish_ghcr_manifest(
                "ghcr.io/trickle-labs/pg_trickle-ext", "0.111.0", "0.111.0", amd64, arm64, aliases,
                command_runner=conflict_runner,
            )
        self.assertEqual(conflict_creates, [])

    def test_ghcr_preflight_missing_and_conflicting_destinations(self) -> None:
        manifest = make_v2_manifest()
        package_doc = {"packages": {}}
        calls = []

        def absent_runner(args, capture_output, text, check):
            calls.append(args)
            return SimpleNamespace(returncode=1, stdout=b"", stderr=b"manifest unknown")

        result = pub.preflight_ghcr(manifest, package_doc, include_extension=True, include_postgres=False, command_runner=absent_runner)
        self.assertEqual(result["status"], "passed")
        self.assertTrue(all(args[0:4] == ["docker", "buildx", "imagetools", "inspect"] for args in calls))

        conflict_index = make_oci_index("sha256:" + "8" * 64, "sha256:" + "9" * 64)

        def conflicting_runner(args, capture_output, text, check):
            if args[0:4] == ["docker", "buildx", "imagetools", "inspect"] and args[4].endswith(":0.111.0"):
                return SimpleNamespace(returncode=0, stdout=conflict_index, stderr=b"")
            return SimpleNamespace(returncode=1, stdout=b"", stderr=b"manifest unknown")

        with self.assertRaisesRegex(ValueError, "missing platform tags"):
            pub.preflight_ghcr(
                manifest, package_doc, include_extension=True, include_postgres=False,
                command_runner=conflicting_runner,
            )

    def test_ghcr_preflight_verifies_matching_images_before_publication(self) -> None:
        manifest = make_v2_manifest()
        amd_raw, arm_raw = b"amd64-image-manifest", b"arm64-image-manifest"
        amd, arm = f"sha256:{sha256(amd_raw)}", f"sha256:{sha256(arm_raw)}"
        index = make_oci_index(amd, arm)
        refs = {
            "0.111.0-amd64": amd_raw,
            "0.111.0-arm64": arm_raw,
            "0.111.0": index,
            "0.111": index,
            "latest": index,
        }
        verify_calls = []

        def runner(args, capture_output, text, check):
            if args[0:4] == ["docker", "buildx", "imagetools", "inspect"]:
                raw = refs.get(args[4].rsplit(":", 1)[1])
                return SimpleNamespace(returncode=0 if raw else 1, stdout=raw or b"", stderr=b"manifest unknown")
            if args[0:2] == ["docker", "pull"]:
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            if args[0:3] == ["docker", "image", "inspect"] and "--format" in args:
                return SimpleNamespace(returncode=0, stdout="0.111.0", stderr="")
            if args[0:3] == ["docker", "image", "inspect"]:
                return SimpleNamespace(returncode=0, stdout="[]", stderr="")
            if args[0:2] == ["docker", "create"]:
                return SimpleNamespace(returncode=0, stdout="container-id", stderr="")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        with patch.object(pub, "verify_image_payload", side_effect=lambda *args: verify_calls.append(args) or {"status": "passed"}):
            result = pub.preflight_ghcr(
                manifest, {"packages": {}}, include_extension=True, include_postgres=False,
                command_runner=runner,
            )
        self.assertEqual(result["status"], "passed")
        self.assertEqual(len(verify_calls), 2)
        self.assertEqual(result["repositories"][0]["platform_digests"], {"linux/amd64": amd, "linux/arm64": arm})

    def test_criterion_validation_preserves_all_three_pairs_and_raw_evidence(self) -> None:
        manifest = make_v2_manifest()
        run = manifest["qualification"]["run"]
        shard_id = "criterion-regression-main"
        seed = int.from_bytes(
            hashlib.sha256(f"pg-trickle-criterion-order-v1\0{run['run_id']}\0{shard_id}".encode()).digest()[:8],
            "big",
        )
        orientations = ((0, 0, 1), (0, 1, 0), (1, 0, 0), (1, 1, 0), (1, 0, 1), (0, 1, 1))
        order = [
            side for candidate_first in orientations[seed % 6]
            for side in (("candidate", "baseline") if candidate_first else ("baseline", "candidate"))
        ]
        baseline_commit = "8" * 40
        lock_sha = "9" * 64
        binary = {"path": "target/criterion/bench", "size_bytes": 10, "sha256": "a" * 64}
        preload = {"path": "target/release/libpg_trickle.so", "size_bytes": 20, "sha256": "b" * 64}
        builds = {
            "binaries": {"bench": binary}, "criterion_version": "0.5.1", "profile": "bench",
            "features": "default", "rustflags": "", "cargo_encoded_rustflags": "",
            "cargo_lock_sha256": lock_sha, "preload_library": preload,
        }
        samples = [
            {"order": index, "side": side, "measurement_cpu_id": 3,
             "source_commit": manifest["runtime_candidate_commit"] if side == "candidate" else baseline_commit,
             "estimates": {"bench": 100.0 + index}}
            for index, side in enumerate(order, start=1)
        ]
        raw_bytes = b"criterion raw archive"
        measurement = {
            "status": "pass", "kind": "criterion", "shard_id": shard_id,
            "candidate_commit": manifest["runtime_candidate_commit"],
            "artifact_digest": manifest["packages"][0]["package_sha256"],
            "paired_repetitions": 3, "execution_order_strategy": pub.CRITERION_ORDER_STRATEGY,
            "execution_order_seed": seed, "execution_order": order, "samples": samples,
            "criterion_settings": {
                "sample_size": 100, "measurement_time_seconds": 5, "warm_up_seconds": 1,
                "execution_context": "shared-per-shard-binary-working-directory-and-preload-path",
            },
            "threshold_fraction": 0.10, "minimum_absolute_delta_ns": 250,
            "provenance": {
                "schema_version": 1,
                "baseline": {"release_version": "0.110.0", "ref": "v0.110.0", "commit": baseline_commit, "builds": builds},
                "candidate": {"commit": manifest["runtime_candidate_commit"], "builds": builds},
                "environment": {
                    "runner": {"provider": "github", "class": "standard", "environment": "hosted", "os": "Linux", "architecture": "X64", "image_os": "ubuntu", "image_version": "24.04"},
                    "host": {"cpu_model": "cpu", "architecture": "x86_64", "os": "Linux", "kernel": "6.0", "topology": {"measurement_cpu_id": 3, "available_cpu_ids": [2, 3]}},
                    "toolchain": {"python_version": "3.12", "rustc_verbose": "rustc 1", "cargo": "cargo 1", "criterion_version": "0.5.1", "rustc_target": "x86_64-unknown-linux-gnu"},
                    "build": {"profile": "bench", "target": "x86_64-unknown-linux-gnu", "cargo_lock_sha256": lock_sha},
                    "workflow": {"run_id": str(run["run_id"]), "run_attempt": str(run["run_attempt"]), "job": "criterion"},
                },
            },
            "benches": ["bench"], "benchmarks": [{"label": "bench"}], "diagnostic_warnings": [],
            "raw_evidence": [{"path": "raw/criterion.tar.gz", "size_bytes": len(raw_bytes), "sha256": sha256(raw_bytes)}],
            "raw_evidence_files": ["raw/criterion.tar.gz"],
        }
        args = dict(
            expected_shard_id=shard_id, source_run=run,
            runtime_commit=manifest["runtime_candidate_commit"],
            qualification_contract={"source_versions": ["0.110.0"]},
            linux_package_sha256=manifest["packages"][0]["package_sha256"],
            raw_files={"raw/criterion.tar.gz": raw_bytes},
        )
        with patch.object(pub.qualification_recovery, "verify_criterion_paired_report") as paired_report:
            pub._verify_criterion_measurement(measurement, **args)
            paired_report.assert_called_once()

        for path, value in (
            (("runner", "os"), "Windows"),
            (("runner", "architecture"), "ARM64"),
            (("host", "architecture"), "aarch64"),
            (("build", "target"), "aarch64-unknown-linux-gnu"),
        ):
            bad_platform = copy.deepcopy(measurement)
            bad_platform["provenance"]["environment"][path[0]][path[1]] = value
            with self.assertRaisesRegex(ValueError, "native Linux/AMD64"):
                pub._verify_criterion_measurement(bad_platform, **args)

        wrong_seed = copy.deepcopy(measurement)
        wrong_seed["execution_order_seed"] += 1
        with self.assertRaisesRegex(ValueError, "seed, order"):
            pub._verify_criterion_measurement(wrong_seed, **args)
        bad_raw = copy.deepcopy(measurement)
        bad_raw["raw_evidence"][0]["sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "raw archive size or SHA-256"):
            pub._verify_criterion_measurement(bad_raw, **args)

        aggregate = {
            "status": "pass", "baseline_ns": 100.0, "candidate_ns": 101.0,
            "delta_ns": 1.0, "regression_pct": 1.0,
            "median_delta_ns": 1.0, "median_regression_pct": 1.0,
            "pairs": [
                {"pair": n, "baseline_order": n * 2 - 1, "candidate_order": n * 2,
                 "baseline_ns": 100.0, "candidate_ns": 101.0, "delta_ns": 1.0,
                 "regression_pct": 1.0, "material_regression": False}
                for n in range(1, 4)
            ],
        }
        self.assertTrue(pub._valid_aggregate_criterion_benchmark(aggregate))
        aggregate["pairs"][1]["baseline_order"] = 1
        self.assertFalse(pub._valid_aggregate_criterion_benchmark(aggregate))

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
        state = pub.check_github_release_conflict(
            self.manifest,
            {"tagName": "v0.110.0", "isDraft": False, "assets": []},
            {"pg_trickle-0.110.0.zip": "abc"},
        )
        self.assertEqual(state["missing_assets"], ["pg_trickle-0.110.0.zip"])
        with self.assertRaisesRegex(ValueError, "digest is missing or malformed"):
            pub.check_github_release_conflict(
                self.manifest,
                {"tagName": "v0.110.0", "isDraft": False, "assets": [{"name": "a.zip", "digest": "sha256:bad"}]},
                {"a.zip": "good"},
            )

    def test_existing_release_retry_reuses_verified_historical_assets_and_resumes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staged = root / "staged"
            existing = root / "existing"
            staged.mkdir()
            existing.mkdir()
            manifest = copy.deepcopy(self.manifest)
            evidence_zip = root / "evidence.zip"
            evidence_files = {"RELEASE-EVIDENCE.json": b'{"status":"passed"}\n', "runs/suite.log": b"retained evidence\n"}
            with zipfile.ZipFile(evidence_zip, "w") as archive:
                for name, contents in evidence_files.items():
                    archive.writestr(name, contents)
            manifest["expected_evidence"]["release_evidence_artifact_sha256"] = pub.file_digest(evidence_zip)

            def write_tar(path: Path, mtime: int) -> None:
                with tarfile.open(path, "w:gz") as archive:
                    for name, contents in evidence_files.items():
                        info = tarfile.TarInfo(f"qualification-logs/{name}")
                        info.size = len(contents)
                        info.mtime = mtime
                        archive.addfile(info, io.BytesIO(contents))

            (staged / "pg_trickle-0.110.0.zip").write_bytes(b"qualified pgxn archive")
            (staged / "pg_trickle-0.110.0-pg18-linux-amd64.tar.gz").write_bytes(b"qualified package")
            write_tar(staged / "qualification-evidence.tar.gz", 1)
            provenance = {
                "schema_version": 1,
                "release_version": manifest["release_version"],
                "release_tag": manifest["release_tag"],
                "accepted_release_commit": manifest["accepted_release_commit"],
                "runtime_candidate_commit": manifest["runtime_candidate_commit"],
                "source_run": manifest["source_run"],
                "recovery_run": manifest["recovery_run"],
                "packages": manifest["packages"],
                "pgxn_archive": manifest["pgxn_archive"],
                "publication_tooling_commit": "a" * 40,
                "publication_run": {
                    "id": 9901, "run_attempt": 1,
                    "workflow_path": pub.PUBLICATION_WORKFLOW, "head_sha": "a" * 40,
                },
                "extension_rebuilt": False,
                "qualification_reexecuted": False,
                "criterion_reexecuted": False,
            }
            (staged / "PUBLICATION-PROVENANCE.json").write_text(json.dumps(provenance) + "\n", encoding="utf-8")

            def write_sums(directory: Path) -> None:
                files = sorted(path for path in directory.iterdir() if path.name != "SHA256SUMS.txt")
                (directory / "SHA256SUMS.txt").write_text(
                    "".join(f"{pub.file_digest(path)}  {path.name}\n" for path in files), encoding="utf-8",
                )

            write_sums(staged)
            for path in staged.iterdir():
                if path.name not in {"PUBLICATION-PROVENANCE.json", "qualification-evidence.tar.gz", "SHA256SUMS.txt"}:
                    (existing / path.name).write_bytes(path.read_bytes())
            old_provenance = copy.deepcopy(provenance)
            old_provenance["publication_tooling_commit"] = "b" * 40
            old_provenance["publication_run"] = {
                "id": 9902, "run_attempt": 2,
                "workflow_path": pub.PUBLICATION_WORKFLOW, "head_sha": "b" * 40,
            }
            (existing / "PUBLICATION-PROVENANCE.json").write_text(json.dumps(old_provenance) + "\n", encoding="utf-8")
            evidence_asset = existing / "qualification-evidence.tar.gz"
            write_tar(evidence_asset, 999)
            original_evidence_bytes = evidence_asset.read_bytes()
            write_sums(existing)
            release_doc = {
                "tagName": manifest["release_tag"], "isDraft": False, "url": "release-url",
                "assets": [{"name": path.name, "digest": f"sha256:{pub.file_digest(path)}"} for path in existing.iterdir()],
            }
            run_doc = {
                "id": 9902, "run_attempt": 2, "path": pub.PUBLICATION_WORKFLOW,
                "head_sha": "b" * 40, "event": "workflow_dispatch", "status": "completed", "conclusion": "failure",
                "head_branch": "main", "repository": {"full_name": "trickle-labs/pg-trickle"},
            }
            run_json = root / "publication-run.json"
            run_json.write_text(json.dumps(run_doc), encoding="utf-8")
            run_jobs_doc = {"jobs": [{
                "name": pub.PUBLICATION_VALIDATE_JOB, "run_id": 9902, "run_attempt": 2,
                "head_sha": "b" * 40, "status": "completed", "conclusion": "success",
            }, {
                "name": pub.PUBLICATION_RELEASE_JOB, "run_id": 9902, "run_attempt": 2,
                "head_sha": "b" * 40, "status": "completed", "conclusion": "failure",
            }]}
            run_jobs_json = root / "publication-run-jobs.json"
            run_jobs_json.write_text(json.dumps(run_jobs_doc), encoding="utf-8")

            state = pub.prepare_existing_github_release(
                manifest, release_doc, staged, existing, evidence_zip, run_json, run_jobs_json,
            )
            self.assertEqual(state["missing_assets"], [])
            self.assertEqual((staged / "PUBLICATION-PROVENANCE.json").read_bytes(),
                             (existing / "PUBLICATION-PROVENANCE.json").read_bytes())
            self.assertEqual((staged / "qualification-evidence.tar.gz").read_bytes(),
                             (existing / "qualification-evidence.tar.gz").read_bytes())
            self.assertEqual((staged / "SHA256SUMS.txt").read_bytes(), (existing / "SHA256SUMS.txt").read_bytes())

            evidence_files["runs/suite.log"] = b"tampered evidence\n"
            write_tar(evidence_asset, 1000)
            evidence_files["runs/suite.log"] = b"retained evidence\n"
            corrupt_evidence_doc = copy.deepcopy(release_doc)
            for asset in corrupt_evidence_doc["assets"]:
                if asset["name"] == "qualification-evidence.tar.gz":
                    asset["digest"] = f"sha256:{pub.file_digest(existing / asset['name'])}"
            with self.assertRaisesRegex(ValueError, "contents conflict with the qualified artifact"):
                pub.prepare_existing_github_release(
                    manifest, corrupt_evidence_doc, staged, existing, evidence_zip, run_json, run_jobs_json,
                )
            evidence_asset.write_bytes(original_evidence_bytes)

            partial_doc = copy.deepcopy(release_doc)
            missing_name = "pg_trickle-0.110.0-pg18-linux-amd64.tar.gz"
            partial_doc["assets"] = [asset for asset in partial_doc["assets"] if asset["name"] != missing_name]
            (existing / missing_name).unlink()
            partial = pub.prepare_existing_github_release(
                manifest, partial_doc, staged, existing, evidence_zip, run_json, run_jobs_json,
            )
            self.assertEqual(partial["missing_assets"], [missing_name])

            (existing / missing_name).write_bytes(b"conflicting package")
            conflicting_doc = copy.deepcopy(release_doc)
            for asset in conflicting_doc["assets"]:
                if asset["name"] == missing_name:
                    asset["digest"] = f"sha256:{pub.file_digest(existing / missing_name)}"
            with self.assertRaisesRegex(ValueError, "conflicts with the authorized checksum"):
                pub.prepare_existing_github_release(
                    manifest, conflicting_doc, staged, existing, evidence_zip, run_json, run_jobs_json,
                )

    def test_existing_v2_publication_retry_keeps_tool_and_run_identity_separate(self) -> None:
        manifest = make_v2_manifest()
        stable = {
            "schema_version": 2,
            "release_version": manifest["release_version"],
            "release_tag": manifest["release_tag"],
            "runtime_candidate_commit": manifest["runtime_candidate_commit"],
            "accepted_release_commit": manifest["accepted_release_commit"],
            "qualification": manifest["qualification"],
            "recovery_records": [],
            "final_acceptance": manifest["final_acceptance"],
            "packages": manifest["packages"],
            "pgxn_archive": manifest["pgxn_archive"],
            "extension_rebuilt": False,
            "qualification_reexecuted_by_publication": False,
            "criterion_reexecuted_by_publication": False,
            "criterion_reexecuted_by_recovery": False,
        }
        existing = {
            **stable,
            "publication_tooling_commit": "2" * 40,
            "publication_authorization": {
                "issue": manifest["authorization"]["issue"], "comment_id": 9902, "approved_by": "grove",
                "approved_permission": "admin", "contract_sha256": "8" * 64,
                "created_at": "2026-12-25T00:00:00Z", "body_sha256": "9" * 64,
            },
            "publication_run": {
                "id": 9903, "run_attempt": 1,
                "workflow_path": pub.PUBLICATION_WORKFLOW, "head_sha": "4" * 40,
            },
        }
        staged = {
            **stable,
            "publication_tooling_commit": manifest["publication_tooling_commit"],
            "publication_authorization": {
                "issue": manifest["authorization"]["issue"],
                "comment_id": manifest["authorization"]["approval_comment_id"],
                "approved_by": manifest["authorization"]["approved_by"],
                "approved_permission": "admin",
                "contract_sha256": manifest["authorization"]["contract_sha256"],
                "created_at": "2026-12-25T01:00:00Z", "body_sha256": "b" * 64,
            },
            "publication_run": {
                "id": 9904, "run_attempt": 1,
                "workflow_path": pub.PUBLICATION_WORKFLOW, "head_sha": "5" * 40,
            },
        }
        run_doc = {
            "id": 9903, "run_attempt": 1, "path": pub.PUBLICATION_WORKFLOW,
            "head_sha": "4" * 40, "event": "workflow_dispatch", "status": "completed", "conclusion": "failure",
            "head_branch": "main", "repository": {"full_name": "trickle-labs/pg-trickle"},
        }
        run_jobs_doc = {"jobs": [{
            "name": pub.PUBLICATION_VALIDATE_JOB, "run_id": 9903, "run_attempt": 1,
            "head_sha": "4" * 40, "status": "completed", "conclusion": "success",
        }, {
            "name": pub.PUBLICATION_RELEASE_JOB, "run_id": 9903, "run_attempt": 1,
            "head_sha": "4" * 40, "status": "completed", "conclusion": "failure",
        }]}
        historical_manifest = {**manifest, "publication_tooling_commit": "2" * 40}
        with patch.object(pub.subprocess, "run", return_value=Mock(returncode=0)) as ancestry, \
             patch.object(pub, "verify_publication_tooling_revision") as verify_tooling:
            pub._verify_existing_publication_provenance(manifest, existing, staged, run_doc, run_jobs_doc)
        ancestry.assert_called_once_with(
            ["git", "merge-base", "--is-ancestor", "2" * 40, manifest["publication_tooling_commit"]],
            cwd=pub.ROOT, capture_output=True,
        )
        verify_tooling.assert_called_once_with(historical_manifest, "4" * 40, pub.ROOT)
        with patch.object(pub.subprocess, "run", return_value=Mock(returncode=1)), \
             self.assertRaisesRegex(ValueError, "not an ancestor"):
            pub._verify_existing_publication_provenance(manifest, existing, staged, run_doc, run_jobs_doc)
        with self.assertRaisesRegex(ValueError, "staged publication provenance"):
            pub._verify_existing_publication_provenance(
                manifest, existing, {**staged, "publication_tooling_commit": "2" * 40}, run_doc, run_jobs_doc,
            )
        run_doc["run_attempt"] = 2
        with self.assertRaisesRegex(ValueError, "official main-branch workflow attempt"):
            pub._verify_existing_publication_provenance(manifest, existing, staged, run_doc, run_jobs_doc)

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

        v2 = make_v2_manifest()
        v2_common = {
            **common, "manifest": v2, "pgxn_doc": v2["pgxn_archive"],
            "release_doc": {"tagName": v2["release_tag"], "isDraft": False},
        }
        v2_record = pub.write_final_record(**v2_common, pgxn_public_sha256=v2["pgxn_archive"]["sha256"])
        self.assertEqual(v2_record["publication_tooling_sha"], v2["publication_tooling_commit"])
        self.assertEqual(v2_record["publication_run"]["head_sha"], common["pub_commit"])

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
        self.assertIn("preflight-ghcr", pub_wf)
        self.assertIn("publish_pgxn.sh", pub_wf)
        self.assertIn("Dockerfile.ghcr-packaged", pub_wf)
        self.assertIn("cnpg/Dockerfile.ext", pub_wf)
        self.assertIn("check-github-release-conflict", pub_wf)
        self.assertIn("--existing-assets-dir pub-verified/existing-release-assets", pub_wf)
        self.assertIn("gh release download \"$TAG\"", pub_wf)
        self.assertIn("actions/runs/${OLD_PUB_RUN}/attempts/${OLD_PUB_ATTEMPT}/jobs?per_page=100", pub_wf)
        self.assertIn("--publication-run-jobs-json pub-verified/existing-publication-run-jobs.json", pub_wf)
        self.assertIn("CHECKSUM_FILE=\"pub-verified/release-files/$name\"", pub_wf)
        publisher = re.search(
            r"^      - name: Verify tag and publish release assets\n(.*?)(?=^  [a-zA-Z0-9_-]+:|\Z)",
            pub_wf, re.M | re.S,
        )
        self.assertIsNotNone(publisher)
        self.assertLess(
            publisher.group(1).index('gh release upload "$TAG" "${MISSING_FILES[@]}"'),
            publisher.group(1).index('gh release upload "$TAG" "$CHECKSUM_FILE"'),
        )
        self.assertIn("gh release upload \"$TAG\" pub-verified/release-files/SHA256SUMS.txt", publisher.group(1))
        self.assertIn("!cancelled()", pub_wf)
        self.assertIn("fetch-depth: 0", pub_wf)
        self.assertIn("stages:", pub_wf)
        self.assertIn("verify-only", pub_wf)
        self.assertIn("verify-packages", pub_wf)
        self.assertIn("inspect-image-index", pub_wf)
        self.assertIn("release-publication", pub_wf)
        self.assertNotIn("              --latest", pub_wf)
        self.assertNotIn("run_release_qualification_job.py", pub_wf)
        self.assertNotIn("run_release_criterion.py", pub_wf)
        self.assertNotIn("cargo pgrx", pub_wf)

        for step_name in (
            "Assemble and verify the pinned PGXN source archive",
            "Reproduce and verify historical schema v1 PGXN archive",
        ):
            pgxn_step = re.search(
                rf"^      - name: {re.escape(step_name)}\n(.*?)(?=^      - name:|\Z)",
                pub_wf,
                re.M | re.S,
            )
            self.assertIsNotNone(pgxn_step, f"missing PGXN verifier step {step_name}")
            runtime_worktree = re.search(
                r'\(\n\s+cd "\$RUNNER_TEMP/pgxn-src"\n(.*?)\n\s+\)',
                pgxn_step.group(1),
                re.S,
            )
            self.assertIsNotNone(runtime_worktree, f"{step_name} does not use a runtime worktree")
            self.assertIn("package_pgxn.py", runtime_worktree.group(1))
            self.assertIn("./scripts/check_version_sync.sh --expected-tag", runtime_worktree.group(1))

        legacy_verifier = re.search(
            r"^      - name: Verify maintainer authorization, evidence, and original packages\n(.*?)(?=^      - name:|\Z)",
            pub_wf,
            re.M | re.S,
        )
        self.assertIsNotNone(legacy_verifier, "missing historical publication verifier step")
        self.assertIn("GH_TOKEN: ${{ github.token }}", legacy_verifier.group(1))

        versioned_verifier = re.search(
            r"^      - name: Verify live approval, evidence, recovery, tooling, and packages\n(.*?)(?=^      - name:|\Z)",
            pub_wf,
            re.M | re.S,
        )
        self.assertIsNotNone(versioned_verifier, "missing versioned publication verifier step")
        self.assertIn("GH_TOKEN: ${{ github.token }}", versioned_verifier.group(1))

        self.assertIn("accepted-qualified-releases.json", rel_wf)
        self.assertIn("always() &&", rel_wf)
        self.assertIn("needs.publication-route.result == 'success'", rel_wf)
        self.assertIn("needs.publication-route.outputs.publication_only == 'false'", rel_wf)
        self.assertIn("needs.route-publication.outputs.publication_only != 'true'", ghcr_wf)
        self.assertIn("needs.route-publication.outputs.publication_only != 'true'", pgxn_wf)
        self.assertNotIn("v0.110.0", ghcr_wf)
        self.assertNotIn("v0.110.0", pgxn_wf)
        self.assertIn("release-publication-route-${{ github.run_id }}-${{ github.run_attempt }}", rel_wf)
        self.assertIn("verify-upstream-route", ghcr_wf)
        self.assertIn("verify-upstream-route", pgxn_wf)

        def job(workflow: str, name: str) -> str:
            match = re.search(rf"^  {re.escape(name)}:\n(.*?)(?=^  [a-zA-Z0-9_-]+:\n|\Z)", workflow, re.M | re.S)
            self.assertIsNotNone(match, f"missing job {name}")
            return match.group(1)

        # Ordinary and publication-only publishers hold the same per-target lock.
        self.assertIn("group: release-tag-${{ inputs.release_tag }}", job(pub_wf, "create-tag"))
        self.assertIn("group: release-github-release-${{ inputs.release_tag }}", job(pub_wf, "publish-github-release"))
        self.assertIn("group: release-github-release-${{ github.ref_name }}", job(rel_wf, "publish-release"))
        self.assertIn("group: release-cnpg-ext-${{ inputs.release_tag }}-${{ matrix.platform_tag }}", job(pub_wf, "publish-ghcr-ext-arch"))
        self.assertIn("group: release-cnpg-ext-${{ github.ref_name }}-${{ matrix.platform_tag }}", job(rel_wf, "publish-docker-arch"))
        self.assertIn("group: release-cnpg-ext-manifest-${{ inputs.release_tag }}", job(pub_wf, "publish-ghcr-ext-manifest"))
        self.assertIn("group: release-cnpg-ext-manifest-${{ github.ref_name }}", job(rel_wf, "publish-docker"))
        self.assertIn("group: release-ghcr-standard-${{ inputs.release_tag }}-${{ matrix.platform }}", job(pub_wf, "publish-ghcr-pg-arch"))
        self.assertIn("group: release-ghcr-standard-${{ github.event.workflow_run.head_branch }}-${{ matrix.platform }}", job(ghcr_wf, "build"))
        self.assertIn("group: release-ghcr-standard-manifest-${{ inputs.release_tag }}", job(pub_wf, "publish-ghcr-pg-manifest"))
        self.assertIn("group: release-ghcr-standard-manifest-${{ github.event.workflow_run.head_branch }}", job(ghcr_wf, "merge"))
        self.assertIn("group: release-pgxn-${{ inputs.release_tag }}", job(pub_wf, "publish-pgxn"))
        self.assertIn("group: release-pgxn-${{ github.event.workflow_run.head_branch || 'v0.109.0' }}", job(pgxn_wf, "pgxn"))
        self.assertNotRegex(ghcr_wf.split("jobs:", 1)[0], r"(?m)^concurrency:")
        self.assertNotRegex(pgxn_wf.split("jobs:", 1)[0], r"(?m)^concurrency:")
        self.assertIn("group: release-publication-${{ inputs.release_tag }}", pub_wf)

    def test_release_event_dependency_graph_and_serialization(self) -> None:
        release = RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")
        ghcr = GHCR_WORKFLOW_PATH.read_text(encoding="utf-8")
        pgxn = PGXN_WORKFLOW_PATH.read_text(encoding="utf-8")

        self.assertIn("tags:", release)
        self.assertIn("workflow_dispatch:", release)
        self.assertIn("publication-route:", release)
        self.assertIn("needs: [publication-route]", release)
        self.assertIn("always() &&", release)
        self.assertIn("needs.publication-route.result == 'success'", release)
        self.assertIn("needs.publication-route.outputs.publication_only == 'false'", release)
        for workflow in (ghcr, pgxn):
            self.assertIn("workflow_run:", workflow)
            self.assertIn("types: [completed]", workflow)
            self.assertIn("route-publication:", workflow)
            self.assertIn("needs.route-publication.outputs.publication_only != 'true'", workflow)
            self.assertIn("cancel-in-progress: false", workflow)
        self.assertIn("needs: preflight", ghcr)
        self.assertIn("needs: [build, smoke-test]", ghcr)
        self.assertIn("needs: route-publication", pgxn)
        self.assertIn("release-qualification-run-${{ github.ref_name }}", release)
        self.assertIn("publication-result", release)
        self.assertIn('PUBLICATION_ONLY" == "true"', release)
        self.assertIn("release-publication-route-${{ github.run_id }}-${{ github.run_attempt }}", release)
        self.assertIn("verify-upstream-route", ghcr)
        self.assertIn("verify-upstream-route", pgxn)
        self.assertNotRegex(ghcr.split("jobs:", 1)[0], r"(?m)^concurrency:")
        self.assertNotRegex(pgxn.split("jobs:", 1)[0], r"(?m)^concurrency:")
        groups = re.findall(r"^  group: (.+)$", "\n".join((release, ghcr, pgxn)), re.MULTILINE)
        self.assertEqual(groups, ["release-qualification-run-${{ github.ref_name }}"])
        self.assertIn("release-publication-${{ inputs.release_tag }}", PUB_WORKFLOW_PATH.read_text(encoding="utf-8"))


class TestPublicationEvidenceSizeLimit(unittest.TestCase):
    def test_v2_release_evidence_can_exceed_default_json_limit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            archive = Path(temporary) / "evidence.zip"
            payload = b'{"padding":"' + b'a' * (33 * 1024 * 1024) + b'"}'
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("RELEASE-EVIDENCE.json", payload)

            with self.assertRaisesRegex(ValueError, "too large"):
                pub._zip_json(archive, "RELEASE-EVIDENCE.json", "RELEASE-EVIDENCE.json")
            raw, document = pub._zip_json(
                archive, "RELEASE-EVIDENCE.json", "RELEASE-EVIDENCE.json", max_bytes=80 * 1024 * 1024,
            )

            self.assertEqual(len(raw), len(payload))
            self.assertEqual(len(document["padding"]), 33 * 1024 * 1024)

    def test_stage_v2_release_accepts_qualified_evidence_over_default_limit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            pgxn_archive = root / "pg_trickle-0.111.0.zip"
            pgxn_archive.write_bytes(b"source archive")
            evidence_zip = root / "evidence.zip"
            raw = json.dumps({"padding": "a" * (33 * 1024 * 1024)}).encode("utf-8")
            with zipfile.ZipFile(evidence_zip, "w", compression=zipfile.ZIP_DEFLATED) as archive:
                archive.writestr("RELEASE-EVIDENCE.json", raw)
                archive.writestr("qualification.log", b"retained qualification evidence")

            manifest = {
                "schema_version": 2,
                "release_version": "0.111.0",
                "release_tag": "v0.111.0",
                "runtime_candidate_commit": "a" * 40,
                "accepted_release_commit": "b" * 40,
                "publication_tooling_commit": "c" * 40,
                "qualification": {"evidence": {
                    "file_name": "RELEASE-EVIDENCE.json",
                    "file_sha256": pub.digest(raw),
                }},
                "final_acceptance": {"status": "passed"},
                "packages": [],
                "pgxn_archive": {
                    "filename": pgxn_archive.name,
                    "sha256": pub.file_digest(pgxn_archive),
                },
                "recovery_records": [],
            }
            changelog = root / "CHANGELOG.md"
            changelog.write_text("release notes", encoding="utf-8")
            output_dir = root / "release-files"
            notes_output = root / "release-notes.md"

            with patch.object(pub, "build_release_notes", return_value="release notes"):
                result = pub.stage_github_release_v2(
                    manifest, {"packages": {}}, pgxn_archive, evidence_zip, [],
                    changelog, {}, "d" * 40, {}, output_dir, notes_output,
                )

            self.assertEqual(result["status"], "passed")
            self.assertEqual(pub.file_digest(output_dir / "RELEASE-EVIDENCE.json"), pub.digest(raw))


class TestV2RecoveryInputsCli(unittest.TestCase):
    def test_verify_evidence_v2_accepts_empty_recovery_array(self) -> None:
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest_path = root / "publication.json"
            manifest_path.write_text(json.dumps(make_v2_manifest()), encoding="utf-8")
            source_run_path = root / "source-run.json"
            source_run_path.write_text("{}", encoding="utf-8")
            artifacts_path = root / "artifacts.json"
            artifacts_path.write_text("{}", encoding="utf-8")
            recovery_inputs_path = root / "recovery-inputs.json"
            recovery_inputs_path.write_text("[]\n", encoding="utf-8")
            output_dir = root / "verified"

            with patch.object(pub, "verify_evidence_v2", return_value={"status": "passed"}) as verify:
                with redirect_stdout(io.StringIO()):
                    result = pub.main([
                        "verify-evidence-v2",
                        "--manifest", str(manifest_path),
                        "--source-run-json", str(source_run_path),
                        "--source-artifacts-json", str(artifacts_path),
                        "--evidence-zip", str(root / "evidence.zip"),
                        "--recovery-inputs-json", str(recovery_inputs_path),
                        "--output-dir", str(output_dir),
                    ])

            self.assertEqual(result, 0)
            self.assertEqual(verify.call_args.args[4], [])


class TestV2JsonArrayCli(unittest.TestCase):
    def test_verify_packages_accepts_related_run_array_and_rejects_object(self) -> None:
        from contextlib import redirect_stderr, redirect_stdout

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest_path = root / "publication.json"
            manifest_path.write_text(json.dumps(make_v2_manifest()), encoding="utf-8")
            source_run_path = root / "source-run.json"
            source_run_path.write_text("{}", encoding="utf-8")
            artifacts_path = root / "artifacts.json"
            artifacts_path.write_text("{}", encoding="utf-8")
            related_runs_path = root / "related-runs.json"
            related_runs_path.write_text('[{"id": 1002}]\n', encoding="utf-8")
            args = [
                "verify-packages",
                "--manifest", str(manifest_path),
                "--source-run-json", str(source_run_path),
                "--source-artifacts-json", str(artifacts_path),
                "--related-runs-json", str(related_runs_path),
                "--input-dir", str(root / "packages"),
                "--output-dir", str(root / "verified"),
                "--output", str(root / "result.json"),
            ]

            with patch.object(pub, "verify_packages", return_value={"status": "passed"}) as verify:
                with redirect_stdout(io.StringIO()):
                    result = pub.main(args)

                self.assertEqual(result, 0)
                self.assertEqual(verify.call_args.args[5], [{"id": 1002}])

                related_runs_path.write_text("{}\n", encoding="utf-8")
                with redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
                    rejected = pub.main(args)

            self.assertEqual(rejected, 1)
            verify.assert_called_once()

    def test_stage_github_release_accepts_recovery_input_array_and_rejects_object(self) -> None:
        from contextlib import redirect_stderr, redirect_stdout

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest_path = root / "publication.json"
            manifest_path.write_text(json.dumps(make_v2_manifest()), encoding="utf-8")
            packages_path = root / "packages.json"
            packages_path.write_text("{}\n", encoding="utf-8")
            recovery_inputs_path = root / "recovery-inputs.json"
            recovery_inputs_path.write_text('[{"run_id": 1002}]\n', encoding="utf-8")
            authorization_path = root / "authorization.json"
            authorization_path.write_text("{}\n", encoding="utf-8")
            publication_run_path = root / "publication-run.json"
            publication_run_path.write_text("{}\n", encoding="utf-8")
            args = [
                "stage-github-release-v2",
                "--manifest", str(manifest_path),
                "--packages-json", str(packages_path),
                "--pgxn-archive", str(root / "pg_trickle-0.111.0.zip"),
                "--evidence-zip", str(root / "evidence.zip"),
                "--recovery-inputs-json", str(recovery_inputs_path),
                "--changelog", str(root / "CHANGELOG.md"),
                "--authorization-json", str(authorization_path),
                "--publication-commit", "d" * 40,
                "--publication-run-json", str(publication_run_path),
                "--output-dir", str(root / "release-files"),
                "--notes-output", str(root / "release-notes.md"),
            ]

            with patch.object(pub, "stage_github_release_v2", return_value={"status": "passed"}) as stage:
                with redirect_stdout(io.StringIO()):
                    result = pub.main(args)

                self.assertEqual(result, 0)
                self.assertEqual(stage.call_args.args[4], [{"run_id": 1002}])

                recovery_inputs_path.write_text("{}\n", encoding="utf-8")
                with redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
                    rejected = pub.main(args)

            self.assertEqual(rejected, 1)
            stage.assert_called_once()


class TestGhcrManifestAliasesCli(unittest.TestCase):
    def test_publish_ghcr_manifest_accepts_alias_array(self) -> None:
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as temporary:
            aliases_path = Path(temporary) / "aliases.json"
            aliases = [{"tag": "0.111", "minor": True}, {"tag": "latest", "minor": False}]
            aliases_path.write_text(json.dumps(aliases) + "\n", encoding="utf-8")

            with patch.object(pub, "publish_ghcr_manifest", return_value={"published_tags": []}) as publish:
                with redirect_stdout(io.StringIO()):
                    result = pub.main([
                        "publish-ghcr-manifest",
                        "--image", "ghcr.io/trickle-labs/pg_trickle-ext",
                        "--version", "0.111.0",
                        "--version-tag", "0.111.0",
                        "--amd64-digest", "sha256:" + "1" * 64,
                        "--arm64-digest", "sha256:" + "2" * 64,
                        "--aliases-json", str(aliases_path),
                        "--output", str(Path(temporary) / "result.json"),
                    ])

            self.assertEqual(result, 0)
            self.assertEqual(publish.call_args.args[-1], aliases)


class TestIncompleteEvidencePublicationConsumer(unittest.TestCase):
    """End-to-end non-publishing consumer tests for #1814 incomplete original evidence and recovered packages."""

    def _build_fixture(self, root: Path):
        version = "0.111.0"
        cand = "a" * 40
        tooling = "7" * 40
        rec_tooling = "8" * 40
        qual_path = Path(__file__).resolve().parents[1] / "tests/release/v0.111.0-qualification.json"
        qual_sha = pub.file_digest(qual_path)
        qual_contract = json.loads(qual_path.read_text(encoding="utf-8"))

        # Build valid package wrappers for all 4 platforms (macos-arm64 is recovered!)
        pkg_dir = root / "pkg-inputs"
        pkg_dir.mkdir(parents=True, exist_ok=True)
        orig_pkg_pins = []
        pub_pkg_pins = []
        orig_artifacts = []
        rec_artifacts = []
        recovered_pkg_records = []
        for idx, plat in enumerate(pub.REQUIRED_PLATFORMS, start=1):
            ext = ".zip" if plat == "windows-amd64" else ".tar.gz"
            pkg_root = f"pg_trickle-{version}-pg18-{plat}"
            pkg_name = f"{pkg_root}{ext}"
            pkg_path = root / pkg_name
            ident = json.dumps({
                "candidate_commit": cand,
                "build_kind": "exact-release",
                "feature_scope": "default-release",
                "build_provenance": {"workflow": "release.yml", "cargo_profile": "release", "instrumentation": "none"},
            }).encode("utf-8")
            lib_name = "pg_trickle.dll" if plat == "windows-amd64" else "pg_trickle.so"
            entries = [
                (f"{pkg_root}/release-candidate.json", ident),
                (f"{pkg_root}/lib/{lib_name}", b"lib"),
                (f"{pkg_root}/extension/pg_trickle.control", b"default_version='0.111.0'\n"),
            ]
            if ext == ".tar.gz":
                with tarfile.open(pkg_path, "w:gz") as tf:
                    for name, data in entries:
                        info = tarfile.TarInfo(name=name)
                        info.size = len(data)
                        tf.addfile(info, io.BytesIO(data))
            else:
                with zipfile.ZipFile(pkg_path, "w") as zf:
                    for name, data in entries:
                        zf.writestr(name, data)
            pkg_sha = pub.file_digest(pkg_path)
            payload = pub.release_evidence.archive_payload_manifest(pkg_path)
            art_id = 3000 + idx
            if plat == "macos-arm64":
                art_name = f"qualification-recovery-{version}-native-{plat}"
                rec_meta = {
                    "schema_version": 1, "publication_eligible": False,
                    "candidate_commit": cand, "platform": plat, "native_arch": "arm64",
                    "recovery_run_id": 1002, "recovery_run_attempt": 1,
                    "recovery_implementation_commit": tooling,
                    "package": pkg_name, "package_sha256": pkg_sha,
                    "payload_sha256": payload["sha256"], "payload_files": len(payload["files"]),
                }
                wrapper = pkg_dir / f"{art_id}.zip"
                with zipfile.ZipFile(wrapper, "w") as zf:
                    zf.write(pkg_path, arcname=pkg_name)
                    zf.writestr("recovered-package.json", json.dumps(rec_meta, indent=2) + "\n")
                wrap_sha = pub.file_digest(wrapper)
                rec_artifacts.append({
                    "id": art_id, "name": art_name, "expired": False,
                    "digest": f"sha256:{wrap_sha}",
                    "workflow_run": {"id": 1002, "head_sha": tooling, "head_branch": "main",
                                     "repository_id": 1164857056, "head_repository_id": 1164857056},
                })
                pub_pkg_pins.append({
                    "platform": plat, "id": art_id, "name": art_name,
                    "artifact_sha256": wrap_sha, "filename": pkg_name,
                    "package_sha256": pkg_sha, "run_id": 1002, "run_attempt": 1,
                    "origin": "recovered",
                })
                recovered_pkg_records.append({
                    "platform": plat, "origin": "recovered", "artifact_id": art_id,
                    "artifact_name": art_name, "artifact_sha256": wrap_sha,
                    "package_sha256": pkg_sha, "payload_sha256": payload["sha256"],
                    "payload_files": len(payload["files"]), "native_arch": "arm64",
                    "candidate_commit": cand, "source_run_id": 1002, "source_run_attempt": 1,
                    "recovery_implementation_commit": tooling,
                })
            else:
                art_name = f"release-{plat}"
                wrapper = pkg_dir / f"{art_id}.zip"
                with zipfile.ZipFile(wrapper, "w") as zf:
                    zf.write(pkg_path, arcname=pkg_name)
                wrap_sha = pub.file_digest(wrapper)
                orig_artifacts.append({
                    "id": art_id, "name": art_name, "expired": False,
                    "digest": f"sha256:{wrap_sha}",
                    "workflow_run": {"id": 1001, "head_sha": cand, "head_branch": "main",
                                     "repository_id": 1164857056, "head_repository_id": 1164857056},
                })
                orig_pkg_pins.append({
                    "platform": plat, "artifact_id": art_id, "artifact_name": art_name,
                    "artifact_sha256": wrap_sha, "package_sha256": pkg_sha,
                })
                pub_pkg_pins.append({
                    "platform": plat, "id": art_id, "name": art_name,
                    "artifact_sha256": wrap_sha, "filename": pkg_name, "package_sha256": pkg_sha,
                })

        # Build valid recovery contract (incomplete original evidence + missing macos-arm64 + ASan + Criterion)
        allowed_stages = [
            {"stage_id": "package-macos-arm64", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Native macOS ARM64 runner cancelled before executing steps."},
            {"stage_id": "unsafe-asan", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "ASan lane skipped after macOS cancellation."},
            {"stage_id": "criterion-diff-operators", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Criterion diff_operators shard skipped."},
            {"stage_id": "criterion-refresh-bench", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Criterion refresh_bench shard skipped."},
        ]
        rec_contract = {
            "schema_version": 2,
            "release_version": version,
            "runtime_candidate_commit": cand,
            "intended_release_commit": cand,
            "recovery_tooling_commit": rec_tooling,
            "source_run": {
                "repository": "trickle-labs/pg-trickle", "repository_id": 1164857056,
                "workflow_id": 237646172, "workflow_path": ".github/workflows/release.yml",
                "run_id": 1001, "run_attempt": 1, "event": "workflow_dispatch",
                "conclusion": "failure", "candidate_commit": cand,
            },
            "qualification_contract": {"path": "tests/release/v0.111.0-qualification.json", "sha256": qual_sha},
            "authorization": {
                "issue": 1814, "approval_comment_id": 9002, "approved_by": "grove",
                "approved_permission": "admin",
                "scope": "Recover missing macos-arm64, ASan, and Criterion without publication.",
                "preserves_runtime_candidate": True, "allows_publication": False,
                "allows_new_test_execution": True, "allows_criterion_reexecution": True,
                "allows_package_rebuild": False, "max_recovery_attempts": 2, "max_total_stage_runs": 8,
                "contract_sha256": "0" * 64,
            },
            "permitted_diff": {"paths": [], "tooling_paths": [], "justification": ""},
            "packages": orig_pkg_pins,
            "missing_platforms": ["macos-arm64"],
            "original_evidence_state": "incomplete",
            "incomplete_original_evidence": {
                "reason": "Original qualification campaign aborted before RELEASE-EVIDENCE.json.",
                "original_aggregate_status": "missing",
                "required_missing_stages": [s["stage_id"] for s in allowed_stages],
                "reusable_original_stages": [],
            },
            "evidence_artifacts": [],
            "allowed_stages": allowed_stages,
            "criterion_policy": {
                "baseline_version": "0.110.0", "baseline_commit": "8" * 40,
                "maximum_relative_regression_pct": 10, "minimum_absolute_delta_ns": 250,
                "methodology": "median-of-three-paired", "paired_repetitions": 3,
                "execution_order_strategy": pub.CRITERION_ORDER_STRATEGY,
            },
            "cnpg_platforms": ["linux/amd64", "linux/arm64"],
            "expected_cnpg_payload_files": 2,
        }
        rec_contract["authorization"]["contract_sha256"] = pub.approval_contract_sha256(rec_contract)
        rec_contract_path = root / "v0.111.0-recovery.json"
        rec_contract_path.write_text(json.dumps(rec_contract, indent=2) + "\n", encoding="utf-8")
        rec_contract_sha = rec_contract["authorization"]["contract_sha256"]

        rec_comment_body = (
            f"I have explicitly approved recovery for {version} run 1001 attempt `1`.\n"
            f"Runtime candidate: {cand}\nIntended release: {cand}\nRecovery tooling: {rec_tooling}\n"
            f"Approved stages: {', '.join(s['stage_id'] for s in allowed_stages)}\n"
            f"Recovery contract SHA-256: `{rec_contract_sha}`\n"
            "This approval does not authorize publication or any release tag.\n"
        )
        rec_comment = {
            "id": 9002,
            "issue_url": "https://api.github.com/repos/trickle-labs/pg-trickle/issues/1814",
            "user": {"login": "grove"}, "created_at": "2026-12-25T12:00:00Z", "body": rec_comment_body,
        }
        perm = {"user": {"login": "grove"}, "permission": "admin"}

        # Build Criterion paired shard comparisons matching recovery run 1002
        source_run = {
            "id": 1001, "run_id": 1001, "run_attempt": 1, "workflow_id": 237646172,
            "path": ".github/workflows/release.yml", "event": "workflow_dispatch",
            "conclusion": "failure", "head_sha": cand, "candidate_commit": cand, "head_branch": "main",
            "repository": {"id": 1164857056, "full_name": "trickle-labs/pg-trickle"},
            "head_repository": {"id": 1164857056, "full_name": "trickle-labs/pg-trickle"},
        }
        recovery_run = {
            "id": 1002, "run_id": 1002, "run_attempt": 1,
            "path": ".github/workflows/release-qualification-recovery.yml",
            "event": "workflow_dispatch", "conclusion": "success", "head_sha": tooling,
            "candidate_commit": cand, "head_branch": "main",
            "repository": {"id": 1164857056, "full_name": "trickle-labs/pg-trickle"},
            "head_repository": {"id": 1164857056, "full_name": "trickle-labs/pg-trickle"},
        }
        comp_diff, raw_diff = make_recovery_criterion_comparison(
            recovery_run, root / "criterion-diff.tar.gz", shard_id="criterion-diff-operators",
        )
        comp_ref, raw_ref = make_recovery_criterion_comparison(
            recovery_run, root / "criterion-refresh.tar.gz", shard_id="criterion-refresh-bench",
        )
        # Update provenance commit bindings to candidate=cand and build linux package digest
        all_pkgs_acc = [
            {**p, "origin": "original"} for p in orig_pkg_pins
        ] + recovered_pkg_records
        acceptance = {
            "schema_version": 2,
            "original_evidence_state": "incomplete",
            "status": "passed",
            "overall_verdict": "accepted",
            "release_disposition": f"GO — {version} recovered",
            "release_version": version,
            "runtime_candidate_commit": cand,
            "intended_release_commit": cand,
            "recovery_tooling_commit": rec_tooling,
            "recovery_implementation_commit": tooling,
            "qualification_contract": {"path": "tests/release/v0.111.0-qualification.json", "sha256": qual_sha},
            "original_qualification": {
                **rec_contract["source_run"],
                "qualification_result_artifact": None,
                "incomplete_evidence": {
                    **rec_contract["incomplete_original_evidence"],
                    "available_artifacts": [],
                },
            },
            "recovery_authorization": {
                "contract_path": f"tests/release/v{version}-recovery.json",
                "contract_sha256": rec_contract_sha,
                "issue": 1814, "comment_id": 9002, "approved_by": "grove",
                "approved_permission": "admin", "body_sha256": sha256(rec_comment_body.encode()),
            },
            "recovery_execution": {
                "repository": "trickle-labs/pg-trickle",
                "workflow_path": ".github/workflows/release-qualification-recovery.yml",
                "run_id": 1002, "run_attempt": 1, "event": "workflow_dispatch",
                "head_sha": tooling, "conclusion": "success",
            },
            "recovery_record_artifact": {"id": None, "name": "qualification-recovery-0.111.0-acceptance", "sha256": None},
            "recovered_stages": [{**s, "status": "passed"} for s in allowed_stages],
            "stage_dispositions": [{"stage_id": s["stage_id"], "disposition": "rerun", "status": "passed"} for s in allowed_stages],
            "source_equivalence": {"runtime_and_build_inputs_unchanged": True, "package_rebuild_required": False},
            "packages": all_pkgs_acc,
            "criterion": {
                "status": "passed", "methodology": "median-of-three-paired",
                "policy": rec_contract["criterion_policy"], "reexecuted": True,
                "comparisons": [comp_diff, comp_ref],
                "diagnostic_warnings": [],
            },
            "unsafe_asan": {
                "status": "passed", "lane": "unsafe-asan", "job_id": "unsafe-asan",
                "candidate_commit": cand, "instrumented": True,
                "features": ["pg18", "e2e-unsafe-test-hooks"],
                "dockerfile": "tests/Dockerfile.e2e-asan",
                "image_id": "sha256:" + "1" * 64, "image_tag": "pg_trickle_e2e_asan:contract",
                "workloads_log_sha256": "2" * 64, "image_build_log_sha256": "3" * 64,
                "exit_code": 0, "sanitizer_findings": 0,
                "passed_cases": ["case_asan_1"], "missing_cases": [], "reexecuted": True,
            },
            "suite_accounting": {
                "required_suites": ["criterion-regression"], "passed_suites": ["criterion-regression"],
                "missing_suites": [], "duplicate_suites": [], "failed_suites": [],
                "required_cases": [], "missing_cases": [], "duplicate_cases": [],
            },
            "requirements": [{"id": "package:macos-arm64", "status": "passed", "disposition": "rerun"}],
            "evidence_summary": "Complete recovery fixture.",
            "original_workflow_conclusion_preserved": True,
            "publication_performed": False,
            "artifact_publication_performed": False,
        }
        rec_zip = root / "recovery-acceptance.zip"
        with zipfile.ZipFile(rec_zip, "w") as zf:
            zf.writestr("QUALIFICATION-RECOVERY-ACCEPTANCE.json", json.dumps(acceptance, indent=2) + "\n")
            zf.writestr("criterion-raw/criterion-diff.tar.gz", raw_diff)
            zf.writestr("criterion-raw/criterion-refresh.tar.gz", raw_ref)
        rec_zip_sha = pub.file_digest(rec_zip)
        rec_artifacts.append({
            "id": 4001, "name": "qualification-recovery-0.111.0-acceptance", "expired": False,
            "digest": f"sha256:{rec_zip_sha}",
            "workflow_run": {"id": 1002, "head_sha": tooling, "head_branch": "main",
                             "repository_id": 1164857056, "head_repository_id": 1164857056},
        })

        pgxn = root / f"pg_trickle-{version}.zip"
        pgxn.write_bytes(b"pgxn-fixture")
        pub_manifest = resign({
            "schema_version": 2,
            "release_version": version,
            "release_tag": f"v{version}",
            "runtime_candidate_commit": cand,
            "accepted_release_commit": cand,
            "publication_tooling_commit": pub.ROOT.name and "9" * 40,
            "runtime_equivalence": {"allowed_changed_paths": []},
            "qualification": {
                "contract": {"path": "tests/release/v0.111.0-qualification.json", "sha256": qual_sha},
                "run": rec_contract["source_run"] | {"head_branch": "main"},
                "evidence": {
                    "status": "unavailable",
                    "original_aggregate_status": "missing",
                    "reason": "Original qualification campaign aborted before RELEASE-EVIDENCE.json.",
                },
            },
            "final_acceptance": {
                "status": "passed", "kind": "recovery", "run_id": 1002, "run_attempt": 1,
                "artifact_id": 4001, "artifact_name": "qualification-recovery-0.111.0-acceptance",
                "artifact_sha256": rec_zip_sha, "record_file_name": "QUALIFICATION-RECOVERY-ACCEPTANCE.json",
            },
            "recovery_records": [{
                "recovery_contract_path": f"tests/release/v{version}-recovery.json",
                "recovery_contract_sha256": rec_contract_sha,
                "approval": {
                    "issue": 1814, "comment_id": 9002, "approved_by": "grove",
                    "approved_permission": "admin", "body_sha256": sha256(rec_comment_body.encode()),
                },
                "recovery_workflow": {
                    "repository": "trickle-labs/pg-trickle",
                    "workflow_path": ".github/workflows/release-qualification-recovery.yml",
                    "run_id": 1002, "run_attempt": 1, "event": "workflow_dispatch",
                    "head_sha": tooling, "conclusion": "success",
                },
                "result_artifact": {
                    "id": 4001, "name": "qualification-recovery-0.111.0-acceptance", "sha256": rec_zip_sha,
                },
                "binds_to": {
                    "source_run_id": 1001, "source_run_attempt": 1, "original_workflow_conclusion": "failure",
                    "runtime_candidate_commit": cand, "intended_release_commit": cand,
                    "qualification_contract_path": "tests/release/v0.111.0-qualification.json",
                    "qualification_contract_sha256": qual_sha,
                    "qualification_result_artifact_id": None,
                    "unchanged_qualification_evidence_sha256": None,
                    "original_evidence_state": "incomplete",
                },
                "recovered_stage_ids": [s["stage_id"] for s in allowed_stages],
            }],
            "authorization": {
                "issue": 1784, "approval_comment_id": 9001, "approved_by": "grove",
                "approved_permission": "admin", "contract_sha256": "0" * 64,
                "expires_at": "2027-01-01T00:00:00Z", "allows_publication": True,
                "allows_new_test_execution": False, "allows_criterion_reexecution": False,
                "allows_extension_rebuild": False,
            },
            "packages": pub_pkg_pins,
            "pgxn_archive": {
                "filename": pgxn.name, "bytes": pgxn.stat().st_size,
                "sha256": pub.file_digest(pgxn), "source_commit": cand,
            },
            "expected_evidence": {"expected_cnpg_payload_files": 2},
        })
        return {
            "manifest": pub_manifest,
            "rec_contract_path": rec_contract_path,
            "source_run": source_run,
            "recovery_run": recovery_run,
            "orig_artifacts": orig_artifacts,
            "rec_artifacts": rec_artifacts,
            "rec_zip": rec_zip,
            "rec_comment": rec_comment,
            "perm": perm,
            "pkg_dir": pkg_dir,
            "pgxn": pgxn,
            "qual_contract": qual_contract,
        }

    def test_end_to_end_incomplete_evidence_recovery_consumed_without_fabricating_aggregate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fx = self._build_fixture(root)
            manifest = fx["manifest"]
            rec_inputs = [{
                "run_id": 1002,
                "run": fx["recovery_run"],
                "artifact_index": {"total_count": len(fx["rec_artifacts"]), "artifacts": fx["rec_artifacts"]},
                "artifact_zip": str(fx["rec_zip"]),
                "approval_comment": fx["rec_comment"],
                "permission": fx["perm"],
            }]
            # Resolve recovery contract path inside tmp via patched ROOT / read? Patch load_recovery_contract!
            real_load = pub.qualification_recovery.load_recovery_contract
            real_is_file = Path.is_file
            with patch.object(pub.qualification_recovery, "load_recovery_contract", side_effect=lambda _p: real_load(fx["rec_contract_path"])), \
                 patch.object(Path, "is_file", autospec=True, side_effect=lambda p: True if str(p).endswith("v0.111.0-recovery.json") else real_is_file(p)):
                ev_summary = pub.verify_evidence_v2(
                    manifest,
                    fx["source_run"],
                    {"total_count": len(fx["orig_artifacts"]), "artifacts": fx["orig_artifacts"]},
                    None,
                    rec_inputs,
                    root / "out-ev",
                )
            self.assertEqual(ev_summary["status"], "passed")
            self.assertEqual(ev_summary["original_evidence_state"], "incomplete")
            self.assertIsNone(ev_summary["release_evidence_sha256"])
            self.assertFalse((root / "out-ev" / "RELEASE-EVIDENCE.json").exists())
            self.assertTrue(ev_summary["criterion_reexecuted"])

            # Verify original + recovered packages separately
            all_arts = fx["orig_artifacts"] + fx["rec_artifacts"]
            pkg_res = pub.verify_packages(
                manifest,
                fx["source_run"],
                {"total_count": len(all_arts), "artifacts": all_arts},
                fx["pkg_dir"],
                root / "out-pkgs",
                related_runs=[fx["recovery_run"]],
            )
            self.assertEqual(pkg_res["status"], "passed")
            self.assertEqual(pkg_res["packages"]["macos-arm64"]["verified_api_run_id"], 1002)
            self.assertEqual(pkg_res["packages"]["linux-amd64"]["verified_api_run_id"], 1001)

            # Stage release without fabricating RELEASE-EVIDENCE.json or qualification-evidence.tar.gz
            changelog = Path(__file__).resolve().parents[1] / "CHANGELOG.md"
            auth_rec = pub.verify_publication_authorization(
                manifest, make_v2_auth_comment(manifest), fx["perm"],
                now=pub._parse_utc("2026-12-25T12:00:00Z", "now"),
            )
            staged = pub.stage_github_release_v2(
                manifest, pkg_res, fx["pgxn"], None, rec_inputs, changelog,
                auth_rec, "9" * 40, {"id": 5000, "run_attempt": 1},
                root / "staged", root / "notes.md",
            )
            self.assertNotIn("RELEASE-EVIDENCE.json", staged["files"])
            self.assertNotIn("qualification-evidence.tar.gz", staged["files"])
            self.assertIn("QUALIFICATION-RECOVERY-1002.json", staged["files"])
            self.assertIn("QUALIFICATION-RECOVERY-EVIDENCE-1002.zip", staged["files"])
            prov = json.loads((root / "staged" / "PUBLICATION-PROVENANCE.json").read_text())
            self.assertEqual(prov["original_evidence_state"], "incomplete")
            self.assertFalse(prov["release_evidence_staged"])

            # Recovery acceptance alone does NOT authorize publication!
            with self.assertRaises(ValueError):
                pub.verify_publication_authorization(
                    manifest, fx["rec_comment"], fx["perm"],
                    now=pub._parse_utc("2026-12-25T12:00:00Z", "now"),
                )

    def test_reject_unavailable_evidence_without_recovery_or_direct_acceptance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fx = self._build_fixture(Path(tmp))
            no_rec = copy.deepcopy(fx["manifest"])
            no_rec["recovery_records"] = []
            no_rec = resign(no_rec)
            with self.assertRaisesRegex(ValueError, "at least one verified recovery record"):
                pub._validate_publication_manifest_v2(no_rec)

            direct = copy.deepcopy(fx["manifest"])
            direct["final_acceptance"] = {
                "status": "passed", "kind": "qualification", "run_id": 1001, "run_attempt": 1,
                "artifact_id": 2001, "artifact_name": "ev", "artifact_sha256": "1" * 64,
                "file_name": "RELEASE-EVIDENCE.json", "file_sha256": "2" * 64,
            }
            direct = resign(direct)
            with self.assertRaisesRegex(ValueError, "cannot use unavailable evidence"):
                pub._validate_publication_manifest_v2(direct)

            bad_pkg_run = copy.deepcopy(fx["manifest"])
            for p in bad_pkg_run["packages"]:
                if p["platform"] == "macos-arm64":
                    p["run_id"] = 1001
            bad_pkg_run = resign(bad_pkg_run)
            with self.assertRaisesRegex(ValueError, "approved recovery run"):
                pub._validate_publication_manifest_v2(bad_pkg_run)

    def test_publication_rejects_in_progress_failed_and_cancelled_recovery_runs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fx = self._build_fixture(root)
            manifest = fx["manifest"]
            real_load = pub.qualification_recovery.load_recovery_contract
            real_is_file = Path.is_file
            for bad_status, bad_conclusion in (
                ("in_progress", None),
                ("completed", "failure"),
                ("completed", "cancelled"),
                ("completed", "timed_out"),
            ):
                with self.subTest(status=bad_status, conclusion=bad_conclusion):
                    bad_run = dict(fx["recovery_run"], status=bad_status, conclusion=bad_conclusion)
                    rec_inputs = [{
                        "run_id": 1002,
                        "run": bad_run,
                        "artifact_index": {"total_count": len(fx["rec_artifacts"]), "artifacts": fx["rec_artifacts"]},
                        "artifact_zip": str(fx["rec_zip"]),
                        "approval_comment": fx["rec_comment"],
                        "permission": fx["perm"],
                    }]
                    with patch.object(pub.qualification_recovery, "load_recovery_contract", side_effect=lambda _p: real_load(fx["rec_contract_path"])), \
                         patch.object(Path, "is_file", autospec=True, side_effect=lambda p: True if str(p).endswith("v0.111.0-recovery.json") else real_is_file(p)):
                        with self.assertRaises(ValueError):
                            pub.verify_evidence_v2(
                                manifest,
                                fx["source_run"],
                                {"total_count": len(fx["orig_artifacts"]), "artifacts": fx["orig_artifacts"]},
                                None,
                                rec_inputs,
                                root / f"out-{bad_status}-{bad_conclusion}",
                            )

    def test_repeated_publication_attempt_without_original_aggregate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fx = self._build_fixture(root)
            manifest = fx["manifest"]
            all_arts = fx["orig_artifacts"] + fx["rec_artifacts"]
            pkg_res = pub.verify_packages(
                manifest, fx["source_run"],
                {"total_count": len(all_arts), "artifacts": all_arts},
                fx["pkg_dir"], root / "out-pkgs",
                related_runs=[fx["recovery_run"]],
            )
            rec_inputs = [{
                "run_id": 1002, "run": fx["recovery_run"],
                "artifact_index": {"total_count": len(fx["rec_artifacts"]), "artifacts": fx["rec_artifacts"]},
                "artifact_zip": str(fx["rec_zip"]),
                "approval_comment": fx["rec_comment"], "permission": fx["perm"],
            }]
            changelog = Path(__file__).resolve().parents[1] / "CHANGELOG.md"
            auth_rec = pub.verify_publication_authorization(
                manifest, make_v2_auth_comment(manifest), fx["perm"],
                now=pub._parse_utc("2026-12-25T12:00:00Z", "now"),
            )
            staged_dir = root / "staged"
            pub.stage_github_release_v2(
                manifest, pkg_res, fx["pgxn"], None, rec_inputs, changelog,
                auth_rec, "9" * 40, {"id": 5000, "run_attempt": 1},
                staged_dir, root / "notes.md",
            )
            # 1. Existing release with unexpected qualification-evidence.tar.gz MUST be rejected!
            existing_dir = root / "existing-bad"
            existing_dir.mkdir()
            (existing_dir / "qualification-evidence.tar.gz").write_bytes(b"unexpected-fabricate")
            bad_doc = {
                "tagName": manifest["release_tag"],
                "isDraft": False,
                "assets": [{
                    "name": "qualification-evidence.tar.gz",
                    "digest": f"sha256:{pub.file_digest(existing_dir / 'qualification-evidence.tar.gz')}",
                }],
            }
            with self.assertRaisesRegex(ValueError, "unapproved asset"):
                pub.prepare_existing_github_release(
                    manifest, bad_doc, staged_dir, existing_dir, None, None, None,
                )
            # 2. Repeated release attempt with matching staged assets (no original aggregate) is idempotent!
            run_json = root / "pub-run.json"
            run_json.write_text(json.dumps({
                "id": 5000, "run_attempt": 1, "path": pub.PUBLICATION_WORKFLOW,
                "head_sha": "9" * 40, "event": "workflow_dispatch", "status": "completed", "conclusion": "failure",
                "head_branch": "main", "repository": {"full_name": "trickle-labs/pg-trickle"},
            }), encoding="utf-8")
            run_jobs_json = root / "pub-run-jobs.json"
            run_jobs_json.write_text(json.dumps({
                "total_count": 2,
                "jobs": [
                    {
                        "name": pub.PUBLICATION_VALIDATE_JOB,
                        "status": "completed",
                        "conclusion": "success",
                        "run_id": 5000,
                        "run_attempt": 1,
                        "head_sha": "9" * 40,
                    },
                    {
                        "name": pub.PUBLICATION_RELEASE_JOB,
                        "status": "completed",
                        "conclusion": "failure",
                        "run_id": 5000,
                        "run_attempt": 1,
                        "head_sha": "9" * 40,
                    },
                ],
            }), encoding="utf-8")
            existing_ok = root / "existing-ok"
            existing_ok.mkdir()
            assets_ok = []
            for path in sorted(staged_dir.iterdir()):
                if path.is_file():
                    (existing_ok / path.name).write_bytes(path.read_bytes())
                    assets_ok.append({"name": path.name, "digest": f"sha256:{pub.file_digest(path)}"})
            ok_doc = {"tagName": manifest["release_tag"], "isDraft": False, "url": "https://example/r", "assets": assets_ok}
            with patch.object(pub.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="", stderr="")):
                res = pub.prepare_existing_github_release(
                    manifest, ok_doc, staged_dir, existing_ok, None, run_json, run_jobs_json,
                )
            self.assertEqual(res["state"], "matches-existing")
            self.assertEqual(res["missing_assets"], [])


class TestWorkflowJobPrerequisites(unittest.TestCase):
    def test_workflow_jobs_invoking_publisher_checkout_and_setup_python(self) -> None:
        text = PUB_WORKFLOW_PATH.read_text(encoding="utf-8")
        jobs_section = text.split("\njobs:\n", 1)[1]
        parts = re.split(r"\n  ([a-z0-9_-]+):\n", "\n" + jobs_section)
        checked = 0
        for index in range(1, len(parts), 2):
            job_name, body = parts[index], parts[index + 1]
            if "scripts/publish_qualified_release.py" in body:
                checked += 1
                with self.subTest(job=job_name):
                    self.assertIn("actions/checkout@", body)
                    self.assertIn("actions/setup-python@", body)
        self.assertGreaterEqual(checked, 6)


if __name__ == "__main__":
    unittest.main()
