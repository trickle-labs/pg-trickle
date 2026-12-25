#!/usr/bin/env python3
"""Positive and negative controls for generalized qualification recovery (#1785)."""

from __future__ import annotations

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
from pathlib import Path
from unittest.mock import patch

from scripts import qualification_recovery as qr

ROOT = Path(__file__).resolve().parents[1]
QUAL_110_PATH = ROOT / "tests/release/v0.110.0-qualification.json"
WINDOW_FIXTURE_META = ROOT / "tests/fixtures/release-evidence/window-partition-matching-50746760657.json"
WINDOW_FIXTURE_ZIP = ROOT / "tests/fixtures/release-evidence/window-partition-matching-50746760657.zip"
WORKFLOW_PATH = ROOT / ".github/workflows/release-qualification-recovery.yml"

CAND_SHA = "a" * 40
INTENDED_SHA = "b" * 40
TOOLING_SHA = "c" * 40
BASELINE_SHA = "d" * 40
HEAD_SHA = "e" * 40
SHA_1 = "1" * 64
SHA_2 = "2" * 64
SHA_3 = "3" * 64
SHA_4 = "4" * 64
SHA_5 = "5" * 64
SHA_6 = "6" * 64


def _sign(contract: dict) -> dict:
    doc = copy.deepcopy(contract)
    doc["authorization"]["contract_sha256"] = qr.approval_contract_sha256(doc)
    return doc


def _base_contract(*, allowed_stages: list[dict] | None = None, **overrides) -> dict:
    stages = allowed_stages or [
        {
            "stage_id": "cnpg-linux-amd64",
            "action": "rerun",
            "failure_category": "cnpg_build_or_payload_verification_interruption",
            "reason": "Simulated AMD64 CNPG payload verification interruption.",
        }
    ]
    doc = {
        "schema_version": 2,
        "release_version": "0.111.0",
        "runtime_candidate_commit": CAND_SHA,
        "intended_release_commit": CAND_SHA,
        "recovery_tooling_commit": TOOLING_SHA,
        "source_run": {
            "repository": "trickle-labs/pg-trickle",
            "repository_id": 1164857056,
            "workflow_id": 237646172,
            "workflow_path": ".github/workflows/release.yml",
            "run_id": 90000000001,
            "run_attempt": 1,
            "event": "workflow_dispatch",
            "conclusion": "failure",
            "candidate_commit": CAND_SHA,
        },
        "qualification_contract": {
            "path": "tests/release/v0.110.0-qualification.json",
            "sha256": qr.file_digest(QUAL_110_PATH),
        },
        "authorization": {
            "issue": 1785,
            "approval_comment_id": 999001,
            "approved_by": "grove",
            "approved_permission": "admin",
            "scope": "Recover only the explicitly authorized stage(s) without publication.",
            "preserves_runtime_candidate": True,
            "allows_publication": False,
            "allows_new_test_execution": False,
            "allows_criterion_reexecution": False,
            "allows_package_rebuild": False,
            "max_recovery_attempts": 2,
            "max_total_stage_runs": 4,
            "contract_sha256": "0" * 64,
        },
        "permitted_diff": {
            "paths": [],
            "tooling_paths": [],
            "justification": "",
        },
        "packages": [
            {
                "platform": "linux-amd64",
                "artifact_id": 2001,
                "artifact_name": "release-linux-amd64",
                "artifact_sha256": SHA_1,
                "package_sha256": SHA_2,
            },
            {
                "platform": "linux-arm64",
                "artifact_id": 2002,
                "artifact_name": "release-linux-arm64",
                "artifact_sha256": SHA_3,
                "package_sha256": SHA_4,
            },
            {
                "platform": "macos-arm64",
                "artifact_id": 2003,
                "artifact_name": "release-macos-arm64",
                "artifact_sha256": SHA_5,
                "package_sha256": SHA_6,
            },
        ],
        "evidence_artifacts": [
            {
                "role": "aggregate-evidence",
                "id": 3001,
                "name": "qualification-evidence",
                "sha256": SHA_5,
                "release_evidence_sha256": SHA_6,
            }
        ],
        "allowed_stages": stages,
        "cnpg_platforms": ["linux/amd64", "linux/arm64"],
        "expected_cnpg_payload_files": 2,
        "criterion_policy": {
            "baseline_version": "0.110.0",
            "baseline_commit": BASELINE_SHA,
            "maximum_relative_regression_pct": 10,
            "minimum_absolute_delta_ns": 250,
            "methodology": "median-of-three-paired",
            "paired_repetitions": 3,
            "execution_order_strategy": qr.CRITERION_ORDER_STRATEGY,
        },
    }
    doc.update(overrides)
    return _sign(doc)


def _approval_comment(contract: dict) -> tuple[dict, dict]:
    stage_list = ", ".join(s["stage_id"] for s in contract["allowed_stages"])
    body = (
        f"I have explicitly approved recovery for {contract['release_version']} "
        f"run {contract['source_run']['run_id']} attempt `{contract['source_run']['run_attempt']}`.\n"
        f"Runtime candidate: {contract['runtime_candidate_commit']}\n"
        f"Intended release: {contract['intended_release_commit']}\n"
        f"Recovery tooling: {contract['recovery_tooling_commit']}\n"
        f"Approved stages: {stage_list}\n"
        f"Recovery contract SHA-256: `{contract['authorization']['contract_sha256']}`\n"
        "This approval does not authorize publication or any release tag.\n"
    )
    comment = {
        "id": contract["authorization"]["approval_comment_id"],
        "issue_url": f"https://api.github.com/repos/{contract['source_run']['repository']}/issues/{contract['authorization']['issue']}",
        "user": {"login": contract["authorization"]["approved_by"]},
        "created_at": "2026-12-23T12:00:00Z",
        "body": body,
    }
    permission = {
        "user": {"login": contract["authorization"]["approved_by"]},
        "permission": "admin",
    }
    return comment, permission


def _recovery_run(contract: dict, *, run_id: int = 90000000099, attempt: int = 1, commit: str = TOOLING_SHA) -> dict:
    return {
        "id": run_id,
        "run_attempt": attempt,
        "path": qr.RECOVERY_WORKFLOW,
        "event": "workflow_dispatch",
        "head_sha": commit,
        "head_branch": "main",
        "status": "in_progress",
        "conclusion": None,
        "repository": {
            "id": contract["source_run"]["repository_id"],
            "full_name": contract["source_run"]["repository"],
        },
        "head_repository": {
            "id": contract["source_run"]["repository_id"],
            "full_name": contract["source_run"]["repository"],
        },
    }


def _make_criterion_fixture(
    tmp_dir: Path,
    *,
    run_id: str = "90000000001",
    shard_id: str = "criterion-diff-operators",
    candidate_values: dict[str, tuple[float, float, float]] | None = None,
    baseline_value: float = 2000.0,
) -> tuple[dict, Path]:
    bench_bin = "refresh_bench" if shard_id == "criterion-refresh-bench" else "diff_operators"
    values = candidate_values or {"group/bench_a": (2010.0, 2005.0, 1995.0)}
    seed = qr.paired_order_seed(run_id, shard_id)
    order = qr.paired_order_for_seed(seed)
    preload = {"path": "/tmp/preload/pg_trickle.so", "size_bytes": 1024, "sha256": SHA_1}
    base_builds = {"criterion_version": "0.5.1", "binaries": {bench_bin: {"sha256": SHA_2}}, "preload_library": dict(preload)}
    cand_builds = {"criterion_version": "0.5.1", "binaries": {bench_bin: {"sha256": SHA_3}}, "preload_library": dict(preload)}
    environment = {
        "runner": {"os": "Linux", "architecture": "X64", "provider": "github-hosted", "image": "ubuntu-24.04"},
        "host": {
            "architecture": "x86_64",
            "cpu_model": "AMD EPYC",
            "topology": {"measurement_cpu_id": 0, "available_cpu_ids": [0, 1]},
        },
        "toolchain": {"rustc": "1.90.0", "criterion_version": "0.5.1"},
        "build": {"target": "x86_64-unknown-linux-gnu", "profile": "release"},
        "workflow": {"run_id": run_id, "run_attempt": "1", "job": shard_id},
    }
    samples = []
    side_idx = {"baseline": 0, "candidate": 0}
    for idx, side in enumerate(order, start=1):
        estimates = {}
        for label, cand_tuple in values.items():
            estimates[label] = cand_tuple[side_idx["candidate"]] if side == "candidate" else baseline_value
        side_idx[side] += 1
        samples.append(
            {
                "order": idx,
                "side": side,
                "source_commit": CAND_SHA if side == "candidate" else BASELINE_SHA,
                "measurement_cpu_id": 0,
                "estimates": estimates,
            }
        )
    recomputed = qr._recompute_paired_criterion(samples, execution_order=order)
    archive_path = tmp_dir / f"{shard_id}.tar.gz"
    with tarfile.open(archive_path, "w:gz") as tar:
        def _add_json(name: str, obj: object) -> None:
            data = (json.dumps(obj, indent=2) + "\n").encode("utf-8")
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))

        _add_json("environment.json", environment)
        _add_json("builds.json", {"baseline": base_builds, "candidate": cand_builds})
        for sample in samples:
            prefix = f"runs/{sample['order']:02d}-{sample['side']}"
            _add_json(f"{prefix}/run.json", {k: v for k, v in sample.items() if k != "estimates"})
            _add_json(f"{prefix}/build.json", cand_builds if sample["side"] == "candidate" else base_builds)
            for label, val in sample["estimates"].items():
                _add_json(f"{prefix}/criterion/{label}/new/estimates.json", {"mean": {"point_estimate": val}})

    raw_ref = {
        "path": str(archive_path.name),
        "size_bytes": archive_path.stat().st_size,
        "sha256": qr.file_digest(archive_path),
    }
    measurement = {
        "schema_version": 2,
        "status": recomputed["status"],
        "shard_id": shard_id,
        "benches": [bench_bin],
        "candidate_commit": CAND_SHA,
        "baseline_version": "0.110.0",
        "paired_repetitions": 3,
        "threshold_fraction": 0.10,
        "minimum_absolute_delta_ns": 250.0,
        "execution_order_strategy": qr.CRITERION_ORDER_STRATEGY,
        "execution_order_seed": seed,
        "execution_order": list(order),
        "criterion_settings": {
            "sample_size": 100,
            "measurement_time_seconds": 5,
            "warm_up_seconds": 1,
            "execution_context": qr.CRITERION_EXECUTION_CONTEXT,
        },
        "provenance": {
            "schema_version": 1,
            "baseline": {"release_version": "0.110.0", "ref": "v0.110.0", "commit": BASELINE_SHA, "builds": base_builds},
            "candidate": {"commit": CAND_SHA, "builds": cand_builds},
            "environment": environment,
        },
        "samples": samples,
        "compared_benchmarks": recomputed["compared_benchmarks"],
        "benchmarks": recomputed["benchmarks"],
        "diagnostic_warnings": recomputed["diagnostic_warnings"],
        "raw_evidence": [raw_ref],
        "raw_evidence_files": [raw_ref["path"]],
    }
    return measurement, archive_path


def _minimal_qual_contract() -> dict:
    return {
        "required_cases": ["case_a", "case_b"],
        "required_suites": [
            {"id": "suite-a", "required": True, "kind": "e2e"},
            {"id": "criterion-regression", "required": True, "kind": "measurement"},
        ],
    }


def _make_passing_acceptance(contract: dict, tmp_dir: Path) -> dict:
    qual = _minimal_qual_contract()
    comment, permission = _approval_comment(contract)
    approval = qr.verify_maintainer_approval(contract, comment, permission, contract_path="tests/release/test.json")
    rec_exec = qr.verify_recovery_run(contract, _recovery_run(contract), TOOLING_SHA)
    rec_exec["status"] = "completed"
    rec_exec["conclusion"] = "success"
    verified_crits = []
    for shard_id in ("criterion-diff-operators", "criterion-refresh-bench"):
        meas, archive = _make_criterion_fixture(tmp_dir, shard_id=shard_id)
        verified_crits.append(
            qr.verify_criterion_paired_report(
                meas,
                expected_candidate_commit=CAND_SHA,
                expected_baseline_version="0.110.0",
                expected_baseline_commit=BASELINE_SHA,
                expected_shard_id=shard_id,
                raw_archive_path=archive,
            )
        )
    cnpg_records = []
    for plat in ("linux/amd64", "linux/arm64"):
        pkg_plat = plat.replace("linux/", "linux-")
        pkg = next(p for p in contract["packages"] if p["platform"] == pkg_plat)
        cnpg_records.append(
            {
                "status": "passed",
                "platform": plat,
                "runtime_candidate_commit": CAND_SHA,
                "source_run_id": contract["source_run"]["run_id"],
                "source_run_attempt": contract["source_run"]["run_attempt"],
                "recovery_contract_sha256": contract["authorization"]["contract_sha256"],
                "recovery_execution": rec_exec,
                "package": pkg,
                "image": {
                    "id": f"sha256:{SHA_1}",
                    "published": False,
                    "push_performed": False,
                    "payload_sha256": SHA_2,
                    "payload_files": 2,
                },
            }
        )
    suite_results = {
        "suite-a": {
            "status": "passed",
            "sha256": SHA_3,
            "observed_cases": [{"id": "case_a", "status": "passed"}, {"id": "case_b", "status": "passed"}],
        },
        "criterion-regression": {
            "status": "passed",
            "sha256": SHA_4,
            "observed_cases": [],
        },
    }
    dispositions = [
        {"stage_id": "cnpg-linux-amd64", "disposition": "rerun", "status": "passed"},
        {"stage_id": "cnpg-linux-arm64", "disposition": "reused", "status": "passed"},
        {"stage_id": "criterion-diff-operators", "disposition": "reused", "status": "passed"},
        {"stage_id": "criterion-refresh-bench", "disposition": "reused", "status": "passed"},
        {"stage_id": "suite-a", "disposition": "reused", "status": "passed"},
    ]
    return qr.finalize_acceptance(
        contract=contract,
        contract_path="tests/release/test.json",
        qualification_contract=qual,
        approval=approval,
        recovery_execution=rec_exec,
        source_equivalence={
            "candidate_to_intended_paths": [],
            "tooling_paths": [],
            "build_input_paths_changed": [],
            "runtime_and_build_inputs_unchanged": True,
            "package_rebuild_required": False,
            "invalidated_package_dependents": [],
        },
        qualification_result_artifact={
            "id": 3001,
            "name": "qualification-evidence",
            "sha256": SHA_5,
            "release_evidence_sha256": SHA_6,
        },
        packages=contract["packages"],
        suite_results=suite_results,
        stage_dispositions=dispositions,
        criterion={
            "status": "passed",
            "methodology": "median-of-three-paired",
            "policy": contract["criterion_policy"],
            "reexecuted": False,
            "comparisons": verified_crits,
            "diagnostic_warnings": [w for c in verified_crits for w in c["diagnostic_warnings"]],
            "evidence_sha256": SHA_4,
        },
        cnpg_records=cnpg_records,
    )


class TestQualificationRecoveryPositiveControls(unittest.TestCase):
    def test_historical_v0110_contracts_remain_compatible(self) -> None:
        ev = qr.load_any_recovery_contract(ROOT / "tests/release/v0.110.0-evidence-recovery.json")
        cnpg = qr.load_any_recovery_contract(ROOT / "tests/release/v0.110.0-cnpg-recovery.json")
        self.assertEqual(ev["adapted_from_schema_version"], 1)
        self.assertEqual(ev["historical_kind"], "v0.110.0-evidence")
        self.assertEqual(ev["criterion_policy"]["methodology"], "legacy-v0.110-single")
        self.assertEqual(cnpg["adapted_from_schema_version"], 1)
        self.assertEqual(cnpg["historical_kind"], "v0.110.0-cnpg")
        self.assertEqual(cnpg["release_version"], "0.110.0")

    def test_replay_legitimate_window_count_defect_from_retained_fixture(self) -> None:
        meta = qr.read_json(WINDOW_FIXTURE_META)
        qual_110 = qr.read_json(QUAL_110_PATH)
        suite_spec = next(s for s in qual_110["required_suites"] if s["id"] == "window-partition-matching")
        with zipfile.ZipFile(WINDOW_FIXTURE_ZIP) as z:
            result_bytes = z.read("results/window-partition-matching.json")
            log_bytes = z.read("logs/window-partition-matching.log")
            measurement_bytes = z.read("raw/window-partition-matching.json")
        replayed = qr.replay_machine_case_count(
            suite_spec=suite_spec,
            result_bytes=result_bytes,
            log_bytes=log_bytes,
            measurement_bytes=measurement_bytes,
            expected_candidate_commit=meta["candidate_commit"],
            expected_package_sha256=meta["candidate_package_sha256"],
        )
        self.assertFalse(replayed["reexecuted"])
        self.assertEqual(replayed["original_executed_tests"], 0)
        self.assertEqual(replayed["recovered_executed_tests"], len(suite_spec["required_cases"]))
        self.assertNotEqual(replayed["original_result_sha256"], replayed["derived_result_sha256"])

    def test_plan_independent_cnpg_amd64_and_arm64_and_shard_recovery(self) -> None:
        qual = qr.read_json(QUAL_110_PATH)
        # AMD64-only
        c_amd = _base_contract(
            allowed_stages=[
                {
                    "stage_id": "cnpg-linux-amd64",
                    "action": "rerun",
                    "failure_category": "cnpg_build_or_payload_verification_interruption",
                    "reason": "AMD64 runner lost network during payload copy.",
                }
            ]
        )
        p_amd = qr.plan_recovery(
            c_amd, qual, {"cnpg-linux-amd64": {"status": "failed"}}, assume_unaffected_passed=True
        )
        self.assertTrue(p_amd["can_proceed"])
        self.assertEqual(p_amd["cnpg_rerun_platforms"], ["linux/amd64"])
        self.assertIn("cnpg-linux-arm64", p_amd["summary"]["reused"])
        self.assertIn("criterion-diff-operators", p_amd["summary"]["reused"])
        self.assertIn("criterion-refresh-bench", p_amd["summary"]["reused"])

        # ARM64-only
        c_arm = _base_contract(
            allowed_stages=[
                {
                    "stage_id": "cnpg-linux-arm64",
                    "action": "rerun",
                    "failure_category": "cnpg_build_or_payload_verification_interruption",
                    "reason": "ARM64 build timed out before inspect.",
                }
            ]
        )
        p_arm = qr.plan_recovery(
            c_arm, qual, {"cnpg-linux-arm64": {"status": "cancelled"}}, assume_unaffected_passed=True
        )
        self.assertTrue(p_arm["can_proceed"])
        self.assertEqual(p_arm["cnpg_rerun_platforms"], ["linux/arm64"])
        self.assertIn("cnpg-linux-amd64", p_arm["summary"]["reused"])

        # Interrupted shard + CNPG together (multiple independently authorized stages)
        c_multi = _base_contract(
            allowed_stages=[
                {
                    "stage_id": "cnpg-linux-arm64",
                    "action": "rerun",
                    "failure_category": "cnpg_build_or_payload_verification_interruption",
                    "reason": "ARM64 build interrupted by runner reboot.",
                },
                {
                    "stage_id": "pgvector-1.0.0",
                    "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                    "reason": "Runner cancelled during Docker image pull.",
                },
            ]
        )
        c_multi["authorization"]["allows_new_test_execution"] = True
        c_multi = _sign(c_multi)
        p_multi = qr.plan_recovery(
            c_multi,
            qual,
            {
                "cnpg-linux-arm64": {"status": "cancelled"},
                "pgvector-1.0.0": {"status": "cancelled"},
            },
            assume_unaffected_passed=True,
        )
        self.assertTrue(p_multi["can_proceed"])
        self.assertEqual(p_multi["rerun_budget_used"], 2)
        self.assertEqual(p_multi["shard_reruns"], [{"lane": "regular", "job_id": "pgvector-1.0.0"}])
        self.assertIn("criterion-diff-operators", p_multi["summary"]["reused"])
        self.assertIn("contract-candidate-e2e", p_multi["summary"]["reused"])

    def test_reuse_criterion_paired_evidence_preserves_warnings_and_provenance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # One outlier pair >10% & >=250 ns, median passes -> warning must be preserved!
            meas, archive = _make_criterion_fixture(
                Path(tmp), candidate_values={"group/bench_outlier": (2350.0, 2005.0, 2000.0)}
            )
            verified = qr.verify_criterion_paired_report(
                meas,
                expected_candidate_commit=CAND_SHA,
                expected_baseline_version="0.110.0",
                expected_baseline_commit=BASELINE_SHA,
                expected_shard_id="criterion-diff-operators",
                raw_archive_path=archive,
            )
            self.assertEqual(verified["status"], "pass")
            self.assertFalse(verified["reexecuted"])
            self.assertEqual(len(verified["diagnostic_warnings"]), 1)
            self.assertEqual(verified["diagnostic_warnings"][0]["code"], "material_pair_outliers_below_median_gate")
            self.assertEqual(verified["provenance"]["environment"]["host"]["topology"]["measurement_cpu_id"], 0)

    def test_finalize_acceptance_and_1784_publication_entry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            contract = _base_contract()
            acceptance = _make_passing_acceptance(contract, Path(tmp))
            self.assertEqual(acceptance["status"], "passed")
            self.assertEqual(acceptance["overall_verdict"], "accepted")
            self.assertTrue(acceptance["original_workflow_conclusion_preserved"])
            self.assertEqual(acceptance["original_qualification"]["conclusion"], "failure")
            self.assertFalse(acceptance["publication_performed"])

            validated = qr.validate_acceptance_record(
                acceptance,
                expected_release_version="0.111.0",
                expected_runtime_candidate=CAND_SHA,
                expected_intended_commit=CAND_SHA,
                expected_source_run_id=contract["source_run"]["run_id"],
                expected_source_run_attempt=1,
                expected_qualification_evidence_sha256=SHA_6,
                expected_recovery_contract_sha256=contract["authorization"]["contract_sha256"],
            )
            entry = qr.build_publication_recovery_entry(
                validated, result_artifact_id=4001, result_artifact_sha256=SHA_5
            )
            self.assertEqual(entry["result_artifact"]["id"], 4001)
            self.assertEqual(entry["binds_to"]["unchanged_qualification_evidence_sha256"], SHA_6)
            self.assertEqual(entry["binds_to"]["runtime_candidate_commit"], CAND_SHA)
            self.assertEqual(entry["recovery_workflow"]["run_id"], 90000000099)

    def test_workflow_is_non_publishing_and_main_guarded(self) -> None:
        raw = WORKFLOW_PATH.read_text(encoding="utf-8")
        # Top-level and every job permission block must grant only read access.
        self.assertIsNone(re.search(r"^\s+[a-z-]+:\s*write\b", raw, flags=re.MULTILINE))
        self.assertIn("refs/heads/main", raw)
        self.assertNotIn("docker/login-action", raw)
        self.assertNotIn("action-gh-release", raw)
        self.assertNotIn("docker push", raw)
        self.assertIn("scripts/qualification_recovery.py validate-contract", raw)
        self.assertIn("scripts/qualification_recovery.py plan", raw)
        self.assertIn("scripts/qualification_recovery.py verify-approval", raw)
        self.assertIn("scripts/qualification_recovery.py extract-package", raw)
        self.assertIn('scripts/qualification_recovery.py "${CNPG_ARGS[@]}"', raw)
        self.assertIn("verify-cnpg", raw)
        self.assertIn("\n  replay:\n", raw)
        self.assertIn('scripts/qualification_recovery.py "${REPLAY_ARGS[@]}"', raw)
        self.assertIn("--verify-git", raw)
        self.assertIn("--paginate --slurp", raw)
        self.assertNotIn("source recovery-input/ids.env", raw)
        self.assertIn("cancel-in-progress: false", raw)

    def test_cli_validate_and_dry_run_plan_on_historical_v0110_contract(self) -> None:
        proc_val = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/qualification_recovery.py"),
                "validate-contract",
                "--contract",
                str(ROOT / "tests/release/v0.110.0-cnpg-recovery.json"),
            ],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=True,
        )
        val_out = json.loads(proc_val.stdout)
        self.assertEqual(val_out["status"], "valid")
        self.assertEqual(val_out["release_version"], "0.110.0")

        proc_plan = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/qualification_recovery.py"),
                "plan",
                "--contract",
                str(ROOT / "tests/release/v0.110.0-cnpg-recovery.json"),
                "--assume-unaffected-passed",
            ],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=True,
        )
        plan_out = json.loads(proc_plan.stdout)
        self.assertTrue(plan_out["can_proceed"])
        self.assertEqual(plan_out["cnpg_rerun_platforms"], ["linux/amd64", "linux/arm64"])
        self.assertIn("criterion-diff-operators", plan_out["summary"]["reused"])
        self.assertIn("criterion-refresh-bench", plan_out["summary"]["reused"])
        self.assertFalse(plan_out["has_replay"])


class TestInterruptedPlatformRecovery(unittest.TestCase):
    def _contract(self):
        c = _base_contract(allowed_stages=[{
            "stage_id": "package-macos-arm64", "action": "rerun",
            "failure_category": "runner_cancellation_or_infra_interruption",
            "reason": "Native runner cancelled before any build step.",
        }])
        c["packages"] = [p for p in c["packages"] if p["platform"] != "macos-arm64"]
        c["missing_platforms"] = ["macos-arm64"]
        c["authorization"]["allows_new_test_execution"] = True
        return _sign(c)

    def test_explicit_missing_platform_and_no_replay_of_missing_package(self):
        c = self._contract()
        qual = qr.read_json(QUAL_110_PATH)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "contract.json"
            path.write_text(json.dumps(c))
            qr.load_recovery_contract(path)
        observed = {"package-macos-arm64": {
            "status": "cancelled", "failure_category": "runner_cancellation_or_infra_interruption",
        }}
        plan = qr.plan_recovery(c, qual, observed, assume_unaffected_passed=True)
        self.assertTrue(plan["can_proceed"])
        self.assertEqual(plan["native_package_reruns"], ["macos-arm64"])
        self.assertIn("criterion-diff-operators", plan["summary"]["reused"])
        self.assertIn("criterion-refresh-bench", plan["summary"]["reused"])
        bad = qr.plan_recovery(c, qual, {}, assume_unaffected_passed=True)
        self.assertFalse(bad["can_proceed"])
        self.assertIn("package-macos-arm64", bad["summary"]["blocked"])

    def test_original_build_must_be_cancelled_before_steps(self):
        c = self._contract()
        source = c["source_run"]
        job = {"name": "Build (macos-arm64)", "run_id": source["run_id"],
               "run_attempt": source["run_attempt"], "head_sha": source["candidate_commit"],
               "conclusion": "cancelled", "steps": []}
        qr.verify_missing_native_jobs(c, {"total_count": 1, "jobs": [job]})
        for changes in ({"run_attempt": 2}, {"conclusion": "failure"}, {"steps": [{"name": "Build"}]}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                qr.verify_missing_native_jobs(c, {"total_count": 1, "jobs": [dict(job, **changes)]})
        with self.assertRaises(ValueError):
            qr.verify_missing_native_jobs(c, {"total_count": 2, "jobs": [job]})

    def test_missing_aggregate_never_accepts(self):
        c = _base_contract()
        c["evidence_artifacts"][0]["role"] = "other-evidence"
        c = _sign(c)
        with tempfile.TemporaryDirectory() as tmp:
            result = _make_passing_acceptance(c, Path(tmp))
        self.assertEqual(result["overall_verdict"], "rejected")
        with self.assertRaises(ValueError):
            qr.validate_acceptance_record(result)

    def test_planned_stage_is_not_a_pass(self):
        original = qr.finalize_acceptance
        def unfinished(**kwargs):
            kwargs["stage_dispositions"][0]["status"] = "planned"
            return original(**kwargs)
        with tempfile.TemporaryDirectory() as tmp, patch.object(qr, "finalize_acceptance", side_effect=unfinished):
            result = _make_passing_acceptance(_base_contract(), Path(tmp))
        self.assertEqual(result["overall_verdict"], "rejected")

    def test_workflow_has_native_and_instrumented_workers(self):
        raw = WORKFLOW_PATH.read_text()
        self.assertIn("native-package:", raw)
        self.assertIn("rerun-unsafe-asan:", raw)
        self.assertIn("tests/Dockerfile.e2e-asan", raw)
        self.assertIn("--features pg18,e2e-unsafe-test-hooks", raw)
        self.assertIn("--unsafe-asan-log qualification-logs/unsafe-asan/workloads.log", raw)
        self.assertIn("scripts/qualification_recovery.py verify-asan", raw)
        self.assertIn("scripts/qualification_recovery.py verify-recovered-package", raw)
        self.assertIn("finalize-bundle", raw)
        self.assertIn("QUALIFICATION-RECOVERY-ACCEPTANCE.json", raw)
        self.assertIn("source-jobs-json", raw)
        self.assertIn("RECOVERY-DIAGNOSTIC.json", raw)
        self.assertIn("has_linux_amd64_package_rerun", raw)
        self.assertIn("has_linux_arm64_package_rerun", raw)
        self.assertIn("Initialize failure diagnostic record before artifact downloads", raw)
        self.assertIn("write_terminal_failure", raw)
        self.assertIn("--output-dir extracted-pkg", raw)
        self.assertIn("--output-dir verified-pkg", raw)
        self.assertNotIn('cp "pkg-native/${NATIVE_NAME}/"*.tar.gz extracted-pkg/', raw)
        self.assertIn("if: steps.verify_and_finalize.outputs.accepted == 'true'", raw)
        self.assertIn("if: failure()", raw)

    def test_mixed_macos_and_shard_recovery_does_not_request_linux_artifact(self):
        c = _base_contract(allowed_stages=[
            {
                "stage_id": "package-macos-arm64", "action": "rerun",
                "failure_category": "runner_cancellation_or_infra_interruption",
                "reason": "Native macOS runner cancelled before any build step.",
            },
            {
                "stage_id": "pgvector-1.0.0", "action": "rerun",
                "failure_category": "runner_cancellation_or_infra_interruption",
                "reason": "Shard cancelled during image pull.",
            },
        ])
        c["packages"] = [p for p in c["packages"] if p["platform"] != "macos-arm64"]
        c["missing_platforms"] = ["macos-arm64"]
        c["authorization"]["allows_new_test_execution"] = True
        c = _sign(c)
        qual = qr.read_json(QUAL_110_PATH)
        observed = {
            "package-macos-arm64": {"status": "cancelled", "failure_category": "runner_cancellation_or_infra_interruption"},
            "pgvector-1.0.0": {"status": "cancelled", "failure_category": "runner_cancellation_or_infra_interruption"},
        }
        plan = qr.plan_recovery(c, qual, observed, assume_unaffected_passed=True)
        self.assertTrue(plan["can_proceed"])
        self.assertEqual(plan["native_package_reruns"], ["macos-arm64"])
        self.assertNotIn("linux-amd64", plan["native_package_reruns"])
        self.assertNotIn("linux-arm64", plan["native_package_reruns"])
        self.assertEqual(plan["shard_reruns"], [{"lane": "regular", "job_id": "pgvector-1.0.0"}])

    def test_terminal_failure_diagnostic_trap_overwrites_in_progress(self):
        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            diag_dir = tdir / "diagnostic-out"
            acc_dir = tdir / "acceptance-out"
            diag_dir.mkdir()
            acc_dir.mkdir()
            diag_path = diag_dir / "RECOVERY-DIAGNOSTIC.json"
            acc_path = acc_dir / "QUALIFICATION-RECOVERY-ACCEPTANCE.json"
            diag_path.write_text(json.dumps({
                "schema_version": 1, "publication_eligible": False,
                "status": "in_progress", "stage": "download_artifacts",
                "failed_stage": None, "error": None,
            }), encoding="utf-8")
            acc_path.write_text('{"partial": true}', encoding="utf-8")
            script = (
                "set -euo pipefail\n"
                "CURRENT_STAGE=download_original_aggregate\n"
                "write_terminal_failure() {\n"
                "  local rc=$?\n"
                "  if [[ $rc -ne 0 ]]; then\n"
                "    rm -f acceptance-out/QUALIFICATION-RECOVERY-ACCEPTANCE.json\n"
                "    python3 - \"$CURRENT_STAGE\" \"$rc\" <<'PY'\n"
                "import json, sys\n"
                "from pathlib import Path\n"
                "path = Path('diagnostic-out/RECOVERY-DIAGNOSTIC.json')\n"
                "stage, rc = sys.argv[1], int(sys.argv[2])\n"
                "data = json.loads(path.read_text(encoding='utf-8'))\n"
                "if data.get('status') != 'failed':\n"
                "    data['status'] = 'failed'\n"
                "    data['failed_stage'] = stage\n"
                "    data['error'] = f'finalization shell step exited with status {rc} during {stage}'\n"
                "data['exit_code'] = rc\n"
                "path.write_text(json.dumps(data, indent=2) + '\\n', encoding='utf-8')\n"
                "PY\n"
                "  fi\n"
                "}\n"
                "trap write_terminal_failure EXIT\n"
                "exit 22\n"
            )
            proc = subprocess.run(["bash", "-c", script], cwd=tdir, check=False)
            self.assertEqual(proc.returncode, 22)
            self.assertFalse(acc_path.exists())
            diag = json.loads(diag_path.read_text(encoding="utf-8"))
            self.assertEqual(diag["status"], "failed")
            self.assertEqual(diag["failed_stage"], "download_original_aggregate")
            self.assertEqual(diag["exit_code"], 22)
            self.assertIn("download_original_aggregate", diag["error"])


def _make_package_wrapper(
    tmp_dir: Path,
    *,
    platform: str,
    version: str = "0.111.0",
    candidate: str = CAND_SHA,
    native_arch: str | None = None,
    run_id: int = 90000000099,
    run_attempt: int = 1,
    tooling_sha: str = TOOLING_SHA,
    include_deferred: bool = False,
    artifact_id: int = 5001,
) -> tuple[Path, dict, dict]:
    arch_map = {
        "linux-amd64": "x86_64",
        "linux-arm64": "aarch64",
        "macos-arm64": "arm64",
        "windows-amd64": "AMD64",
    }
    ext = ".zip" if platform == "windows-amd64" else ".tar.gz"
    pkg_root = f"pg_trickle-{version}-pg18-{platform}"
    pkg_name = f"{pkg_root}{ext}"
    pkg_path = tmp_dir / pkg_name
    ident_json = json.dumps(
        {
            "candidate_commit": candidate,
            "build_kind": "exact-release",
            "feature_scope": "default-release",
            "build_provenance": {"workflow": "release.yml", "cargo_profile": "release", "instrumentation": "none"},
        }
    ).encode("utf-8")
    extra_entries = [
        (f"{pkg_root}/lib/pg_trickle.so", b"binary-payload"),
        (f"{pkg_root}/extension/pg_trickle.control", b"default_version = '0.111.0'\n"),
    ]
    if include_deferred:
        extra_entries.append((f"{pkg_root}/extension/deferred_test.sql", b"-- leaked\n"))
    if ext == ".tar.gz":
        with tarfile.open(pkg_path, "w:gz") as tf:
            for name, data in [(f"{pkg_root}/release-candidate.json", ident_json), *extra_entries]:
                info = tarfile.TarInfo(name=name)
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
    else:
        with zipfile.ZipFile(pkg_path, "w") as zf:
            for name, data in [(f"{pkg_root}/release-candidate.json", ident_json), *extra_entries]:
                zf.writestr(name, data)
    payload = qr.release_evidence.archive_payload_manifest(pkg_path)
    identity_record = {
        "schema_version": 1,
        "publication_eligible": False,
        "candidate_commit": candidate,
        "platform": platform,
        "native_arch": native_arch or arch_map[platform],
        "recovery_run_id": run_id,
        "recovery_run_attempt": run_attempt,
        "recovery_implementation_commit": tooling_sha,
        "package": pkg_name,
        "package_sha256": qr.file_digest(pkg_path),
        "payload_sha256": payload["sha256"],
        "payload_files": len(payload["files"]),
    }
    wrapper_path = tmp_dir / f"wrapper-{platform}.zip"
    with zipfile.ZipFile(wrapper_path, "w") as zf:
        zf.write(pkg_path, arcname=pkg_name)
        zf.writestr("recovered-package.json", json.dumps(identity_record, indent=2) + "\n")
    artifact_meta = {
        "id": artifact_id,
        "name": f"qualification-recovery-{version}-native-{platform}",
        "expired": False,
        "digest": f"sha256:{qr.file_digest(wrapper_path)}",
        "workflow_run": {"id": run_id, "head_sha": tooling_sha},
    }
    return wrapper_path, identity_record, artifact_meta


def _make_asan_fixture(
    tmp_dir: Path,
    *,
    cases: set[str] | None = None,
    candidate: str = CAND_SHA,
    include_finding: bool = False,
    instrumented: bool = True,
    features: list[str] | None = None,
    dockerfile: str = qr.ASAN_DOCKERFILE,
    omit_case: str | None = None,
    fail_case: str | None = None,
    corrupt_build_log: bool = False,
    image_tag: str = "pg_trickle_e2e_asan:contract",
) -> tuple[Path, Path, Path, dict]:
    req_cases = sorted(cases or qr.required_unsafe_asan_cases())
    lines = ["running {} tests".format(len(req_cases))]
    passed_count = 0
    failed_count = 0
    for case in req_cases:
        if case == omit_case:
            continue
        if case == fail_case:
            lines.append(f"test {case} ... FAILED")
            failed_count += 1
        else:
            lines.append(f"test {case} ... ok")
            passed_count += 1
    if include_finding:
        lines.append("==12345==ERROR: AddressSanitizer: heap-buffer-overflow on address 0x602000000010")
    status_word = "FAILED" if failed_count else "ok"
    lines.append(f"test result: {status_word}. {passed_count} passed; {failed_count} failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.23s")
    wl_path = tmp_dir / "workloads.log"
    wl_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    bl_path = tmp_dir / "image-build.log"
    if corrupt_build_log:
        bl_path.write_text("Step 1/4 : FROM postgres:18\nSuccessfully built regular image\n", encoding="utf-8")
    else:
        bl_path.write_text("Step 1/4 : FROM tests/Dockerfile.e2e-asan\nRUSTFLAGS=-Zsanitizer=address\n", encoding="utf-8")

    image_id = f"sha256:{SHA_1}"
    ii_path = tmp_dir / "image-inspect.json"
    ii_path.write_text(json.dumps([{"Id": image_id, "RepoTags": [image_tag]}]), encoding="utf-8")
    timing = {
        "lane": "unsafe-asan",
        "job_id": "unsafe-asan",
        "candidate_commit": candidate,
        "status": "passed",
        "exit_code": 0,
        "instrumented": instrumented,
        "features": features if features is not None else ["pg18", "e2e-unsafe-test-hooks"],
        "dockerfile": dockerfile,
        "image_tag": image_tag,
        "image_id": image_id,
        "workloads_log_sha256": qr.file_digest(wl_path),
        "image_build_log_sha256": qr.file_digest(bl_path),
    }
    return wl_path, bl_path, ii_path, timing


class TestIssue1814CompleteRecovery(unittest.TestCase):
    def _missing_platform_contract(self, platform: str = "macos-arm64", *, incomplete: bool = False) -> dict:
        stages = [
            {
                "stage_id": f"package-{platform}",
                "action": "rerun",
                "failure_category": "runner_cancellation_or_infra_interruption",
                "reason": f"Native {platform} runner cancelled before any build step.",
            }
        ]
        if incomplete:
            stages.extend([
                {
                    "stage_id": "unsafe-asan",
                    "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                    "reason": "ASan lane skipped after package build cancellation.",
                },
                {
                    "stage_id": "suite-a",
                    "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                    "reason": "Suite A skipped due to upstream cancellation.",
                },
                {
                    "stage_id": "criterion-diff-operators",
                    "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                    "reason": "Criterion diff_operators shard skipped.",
                },
                {
                    "stage_id": "criterion-refresh-bench",
                    "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                    "reason": "Criterion refresh_bench shard skipped.",
                },
                {
                    "stage_id": "cnpg-linux-amd64",
                    "action": "rerun",
                    "failure_category": "cnpg_build_or_payload_verification_interruption",
                    "reason": "CNPG AMD64 skipped due to incomplete campaign.",
                },
                {
                    "stage_id": "cnpg-linux-arm64",
                    "action": "rerun",
                    "failure_category": "cnpg_build_or_payload_verification_interruption",
                    "reason": "CNPG ARM64 skipped due to incomplete campaign.",
                },
            ])
            if platform == "linux-arm64":
                stages.append({
                    "stage_id": "s1-release",
                    "action": "rerun",
                    "failure_category": "runner_cancellation_or_infra_interruption",
                    "reason": "S1 depends on linux-arm64 package.",
                })
        c = _base_contract(allowed_stages=stages)
        c["packages"] = [p for p in c["packages"] if p["platform"] != platform]
        c["missing_platforms"] = [platform]
        c["authorization"]["allows_new_test_execution"] = True
        c["authorization"]["max_total_stage_runs"] = len(stages)
        if incomplete:
            c["authorization"]["allows_criterion_reexecution"] = True
            c["original_evidence_state"] = "incomplete"
            c["evidence_artifacts"] = []
            c["incomplete_original_evidence"] = {
                "reason": "Original campaign aborted before aggregate evidence was generated.",
                "original_aggregate_status": "missing",
                "required_missing_stages": [s["stage_id"] for s in stages],
                "reusable_original_stages": [],
            }
        return _sign(c)

    def test_recover_missing_macos_and_other_platforms_end_to_end(self) -> None:
        for plat in ("macos-arm64", "windows-amd64", "linux-arm64"):
            with self.subTest(platform=plat), tempfile.TemporaryDirectory() as tmp:
                tmp_dir = Path(tmp)
                c = self._missing_platform_contract(plat)
                # Verify contract loads cleanly
                c_path = tmp_dir / "contract.json"
                c_path.write_text(json.dumps(c), encoding="utf-8")
                qr.load_recovery_contract(c_path)
                wrapper, ident, art_meta = _make_package_wrapper(tmp_dir, platform=plat, artifact_id=5010)
                rec_exec = qr.verify_recovery_run(c, _recovery_run(c), TOOLING_SHA)
                rec_exec["conclusion"] = "success"
                verified_pkg = qr.verify_recovered_package_record(
                    c,
                    platform=plat,
                    package_wrapper=wrapper,
                    identity_record=ident,
                    artifact_meta=art_meta,
                    recovery_execution=rec_exec,
                )
                self.assertEqual(verified_pkg["origin"], "recovered")
                self.assertEqual(verified_pkg["platform"], plat)
                self.assertEqual(verified_pkg["candidate_commit"], CAND_SHA)
                self.assertEqual(verified_pkg["source_run_id"], 90000000099)
                self.assertEqual(verified_pkg["original_source_run_id"], c["source_run"]["run_id"])

                # Reject wrong architecture
                bad_ident = dict(ident, native_arch="sparc64")
                with self.assertRaises(ValueError):
                    qr.verify_recovered_package_record(
                        c, platform=plat, package_path=None, package_wrapper=wrapper,
                        identity_record=bad_ident, artifact_meta=art_meta, recovery_execution=rec_exec,
                    )
                # Reject leaked deferred file
                bad_wrap, bad_id2, bad_meta = _make_package_wrapper(
                    tmp_dir, platform=plat, include_deferred=True, artifact_id=5011,
                )
                with self.assertRaisesRegex(ValueError, "leaked"):
                    qr.verify_recovered_package_record(
                        c, platform=plat, package_wrapper=bad_wrap,
                        identity_record=bad_id2, artifact_meta=bad_meta, recovery_execution=rec_exec,
                    )
                # Reject wrong candidate commit inside archive
                bad_wrap3, bad_id3, bad_meta3 = _make_package_wrapper(
                    tmp_dir, platform=plat, candidate="f" * 40, artifact_id=5012,
                )
                with self.assertRaises(ValueError):
                    qr.verify_recovered_package_record(
                        c, platform=plat, package_wrapper=bad_wrap3,
                        identity_record=bad_id3, artifact_meta=bad_meta3, recovery_execution=rec_exec,
                    )

    def test_reject_replacing_existing_valid_package_or_missing_authorization(self) -> None:
        c = self._missing_platform_contract("macos-arm64")
        source_run = {
            "id": c["source_run"]["run_id"],
            "run_attempt": c["source_run"]["run_attempt"],
            "workflow_id": c["source_run"]["workflow_id"],
            "path": c["source_run"]["workflow_path"],
            "event": c["source_run"]["event"],
            "conclusion": c["source_run"]["conclusion"],
            "head_sha": c["source_run"]["candidate_commit"],
            "head_branch": "main",
            "repository": {"id": c["source_run"]["repository_id"], "full_name": c["source_run"]["repository"]},
            "head_repository": {"id": c["source_run"]["repository_id"], "full_name": c["source_run"]["repository"]},
        }
        # Source run still has a live release-macos-arm64 artifact -> MUST refuse replacement!
        live_art = {
            "id": 9999,
            "name": "release-macos-arm64",
            "expired": False,
            "digest": f"sha256:{SHA_1}",
            "workflow_run": {"id": source_run["id"], "head_sha": CAND_SHA},
        }
        job = {"name": "Build (macos-arm64)", "run_id": source_run["id"], "run_attempt": 1,
               "head_sha": CAND_SHA, "conclusion": "cancelled", "steps": []}
        with self.assertRaisesRegex(ValueError, "already has a live macos-arm64 artifact|live release artifact"):
            qr.verify_missing_native_jobs(
                c, {"total_count": 1, "jobs": [job]}, {"total_count": 1, "artifacts": [live_art]},
            )
        # Contract missing explicit authorization for macos-arm64 -> rejected!
        bad_c = copy.deepcopy(c)
        bad_c["allowed_stages"] = [{
            "stage_id": "cnpg-linux-amd64", "action": "rerun",
            "failure_category": "cnpg_build_or_payload_verification_interruption",
            "reason": "Unrelated CNPG authorization.",
        }]
        bad_c = _sign(bad_c)
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "bad.json"
            p.write_text(json.dumps(bad_c), encoding="utf-8")
            with self.assertRaises(ValueError):
                qr.load_recovery_contract(p)

    def test_invalidation_matrix_closure_for_linux_and_build_inputs(self) -> None:
        qual = _minimal_qual_contract()
        # macOS missing leaves Linux/ASan/Criterion/CNPG/S1 intact
        mac = qr.compute_invalidation_closure(qualification_contract=qual, missing_platforms=["macos-arm64"])
        self.assertEqual(mac["invalidated_stages"], ["package-macos-arm64"])
        # windows missing leaves Linux intact
        win = qr.compute_invalidation_closure(qualification_contract=qual, missing_platforms=["windows-amd64"])
        self.assertEqual(win["invalidated_stages"], ["package-windows-amd64"])
        # linux-arm64 missing invalidates cnpg-linux-arm64 and s1-release
        arm = qr.compute_invalidation_closure(qualification_contract=qual, missing_platforms=["linux-arm64"])
        self.assertEqual(arm["invalidated_stages"], ["cnpg-linux-arm64", "package-linux-arm64", "s1-release"])
        # linux-amd64 missing invalidates ASan, Criterion, cnpg-linux-amd64, and linux-amd64 suites
        amd = qr.compute_invalidation_closure(qualification_contract=qual, missing_platforms=["linux-amd64"])
        for expected in ("package-linux-amd64", "cnpg-linux-amd64", "unsafe-asan", "criterion-diff-operators", "criterion-refresh-bench", "suite-a"):
            self.assertIn(expected, amd["invalidated_stages"])
        # Build input change invalidates EVERYTHING including s1-release and all packages
        reb = qr.compute_invalidation_closure(qualification_contract=qual, package_rebuild_required=True)
        for expected in ("package-linux-amd64", "package-linux-arm64", "package-macos-arm64", "package-windows-amd64",
                         "cnpg-linux-amd64", "cnpg-linux-arm64", "unsafe-asan", "criterion-diff-operators",
                         "criterion-refresh-bench", "criterion-regression", "s1-release", "suite-a"):
            self.assertIn(expected, reb["invalidated_stages"])

    def test_instrumented_asan_positive_and_negative_controls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            wl, bl, ii, timing = _make_asan_fixture(tmp_dir)
            verified = qr.verify_unsafe_asan_evidence(
                expected_candidate_commit=CAND_SHA,
                workloads_log_path=wl,
                image_build_log_path=bl,
                image_inspect_path=ii,
                timing_record=timing,
            )
            self.assertEqual(verified["status"], "passed")
            self.assertTrue(verified["instrumented"])
            self.assertEqual(verified["sanitizer_findings"], 0)
            self.assertEqual(verified["missing_cases"], [])

            # Real sanitizer finding MUST block even when timing claims passed!
            finding_dir = tmp_dir / "finding"
            finding_dir.mkdir(exist_ok=True)
            wl_f, bl_f, ii_f, timing_f = _make_asan_fixture(finding_dir, include_finding=True)
            with self.assertRaisesRegex(ValueError, "sanitizer finding"):
                qr.verify_unsafe_asan_evidence(
                    expected_candidate_commit=CAND_SHA,
                    workloads_log_path=wl_f,
                    image_build_log_path=bl_f,
                    image_inspect_path=ii_f,
                    timing_record=timing_f,
                )
            self.assertEqual(
                qr.classify_unsafe_asan_failure(wl_f.read_text(), exit_code=1),
                "security_failure",
            )

    def test_instrumented_asan_rejects_uninstrumented_missing_hooks_and_partial(self) -> None:
        cases = sorted(qr.required_unsafe_asan_cases())
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            # 1. Sanitizer finding
            d1 = tmp_dir / "c1"; d1.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d1, include_finding=True)
            with self.assertRaisesRegex(ValueError, "sanitizer finding"):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 2. Uninstrumented flag
            d2 = tmp_dir / "c2"; d2.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d2, instrumented=False)
            with self.assertRaises(ValueError):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 3. Missing test hooks
            d3 = tmp_dir / "c3"; d3.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d3, features=["pg18"])
            with self.assertRaisesRegex(ValueError, "test-hook"):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 4. Partial case execution
            d4 = tmp_dir / "c4"; d4.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d4, omit_case=cases[0])
            with self.assertRaisesRegex(ValueError, "missing or not passed"):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 5. Failed case
            d5 = tmp_dir / "c5"; d5.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d5, fail_case=cases[0])
            with self.assertRaises(ValueError):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 6. Uninstrumented build log
            d6 = tmp_dir / "c6"; d6.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d6, corrupt_build_log=True)
            with self.assertRaisesRegex(ValueError, "uninstrumented"):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 7. Missing image_id / log hash in timing record
            d7 = tmp_dir / "c7"; d7.mkdir()
            wl, bl, ii, t = _make_asan_fixture(d7)
            del t["image_id"]
            with self.assertRaisesRegex(ValueError, "image_id"):
                qr.verify_unsafe_asan_evidence(expected_candidate_commit=CAND_SHA, workloads_log_path=wl, image_build_log_path=bl, image_inspect_path=ii, timing_record=t)
            # 8. Infra cancellation classification stays distinct from sanitizer defect
            self.assertEqual(
                qr.classify_unsafe_asan_failure("", exit_code=None, job_conclusion="cancelled"),
                "runner_cancellation_or_infra_interruption",
            )

    def test_incomplete_original_evidence_with_missing_package_and_asan_accepted_only_when_complete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            c = self._missing_platform_contract("macos-arm64", incomplete=True)
            qual = _minimal_qual_contract()
            c_path = tmp_dir / "contract.json"
            c_path.write_text(json.dumps(c), encoding="utf-8")
            qr.load_recovery_contract(c_path)

            comment, permission = _approval_comment(c)
            approval = qr.verify_maintainer_approval(c, comment, permission, contract_path="tests/release/test.json")
            rec_exec = qr.verify_recovery_run(c, _recovery_run(c), TOOLING_SHA)
            rec_exec["status"] = "completed"
            rec_exec["conclusion"] = "success"
            wrapper, ident, art_meta = _make_package_wrapper(tmp_dir, platform="macos-arm64", artifact_id=5099)
            rec_pkg = qr.verify_recovered_package_record(
                c, platform="macos-arm64", package_wrapper=wrapper,
                identity_record=ident, artifact_meta=art_meta, recovery_execution=rec_exec,
            )
            wl, bl, ii, t = _make_asan_fixture(tmp_dir)
            asan_rec = qr.verify_unsafe_asan_evidence(
                expected_candidate_commit=CAND_SHA, workloads_log_path=wl,
                image_build_log_path=bl, image_inspect_path=ii, timing_record=t,
            )
            verified_crits = []
            for shard_id in ("criterion-diff-operators", "criterion-refresh-bench"):
                meas, arch = _make_criterion_fixture(tmp_dir, run_id=str(rec_exec["run_id"]), shard_id=shard_id)
                vc = qr.verify_criterion_paired_report(
                    meas, expected_candidate_commit=CAND_SHA, expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA, expected_shard_id=shard_id, raw_archive_path=arch,
                )
                vc["reexecuted"] = True
                verified_crits.append(vc)
            cnpg_records = []
            for plat in ("linux/amd64", "linux/arm64"):
                pkg = next(p for p in c["packages"] if p["platform"] == plat.replace("linux/", "linux-"))
                cnpg_records.append({
                    "status": "passed", "platform": plat, "runtime_candidate_commit": CAND_SHA,
                    "source_run_id": c["source_run"]["run_id"], "source_run_attempt": 1,
                    "recovery_contract_sha256": c["authorization"]["contract_sha256"],
                    "recovery_execution": rec_exec, "package": pkg,
                    "image": {"id": f"sha256:{SHA_1}", "published": False, "push_performed": False,
                              "payload_sha256": SHA_2, "payload_files": 2},
                })
            suite_results = {
                "suite-a": {"status": "passed", "sha256": SHA_3,
                            "observed_cases": [{"id": "case_a", "status": "passed"}, {"id": "case_b", "status": "passed"}]},
                "criterion-regression": {"status": "passed", "sha256": SHA_4, "observed_cases": []},
            }
            disps = [{"stage_id": s["stage_id"], "disposition": "rerun", "status": "passed"} for s in c["allowed_stages"]]

            acc = qr.finalize_acceptance(
                contract=c, contract_path="tests/release/test.json", qualification_contract=qual,
                approval=approval, recovery_execution=rec_exec,
                source_equivalence={"candidate_to_intended_paths": [], "tooling_paths": [],
                                    "build_input_paths_changed": [], "runtime_and_build_inputs_unchanged": True,
                                    "package_rebuild_required": False, "invalidated_package_dependents": []},
                qualification_result_artifact=None,
                packages=c["packages"],
                recovered_packages=[rec_pkg],
                suite_results=suite_results,
                stage_dispositions=disps,
                criterion={"status": "passed", "methodology": "median-of-three-paired",
                           "policy": c["criterion_policy"], "reexecuted": True,
                           "comparisons": verified_crits, "diagnostic_warnings": [], "evidence_sha256": SHA_4},
                cnpg_records=cnpg_records,
                unsafe_asan_record=asan_rec,
            )
            self.assertEqual(acc["status"], "passed")
            self.assertEqual(acc["overall_verdict"], "accepted")
            self.assertEqual(acc["original_evidence_state"], "incomplete")
            self.assertIsNone(acc["original_qualification"]["qualification_result_artifact"])
            qr.validate_acceptance_record(acc)
            entry = qr.build_publication_recovery_entry(acc, result_artifact_id=7001, result_artifact_sha256=SHA_5)
            self.assertEqual(entry["binds_to"]["original_evidence_state"], "incomplete")
            self.assertIsNone(entry["binds_to"]["qualification_result_artifact_id"])
            self.assertIsNone(entry["binds_to"]["unchanged_qualification_evidence_sha256"])

            # Omitting recovered macos-arm64 package -> MUST reject!
            rej_no_pkg = qr.finalize_acceptance(
                contract=c, contract_path="tests/release/test.json", qualification_contract=qual,
                approval=approval, recovery_execution=rec_exec,
                source_equivalence={"candidate_to_intended_paths": [], "tooling_paths": [],
                                    "build_input_paths_changed": [], "runtime_and_build_inputs_unchanged": True,
                                    "package_rebuild_required": False, "invalidated_package_dependents": []},
                qualification_result_artifact=None, packages=c["packages"], recovered_packages=[],
                suite_results=suite_results, stage_dispositions=disps,
                criterion={"status": "passed", "methodology": "median-of-three-paired",
                           "policy": c["criterion_policy"], "reexecuted": True,
                           "comparisons": verified_crits, "diagnostic_warnings": [], "evidence_sha256": SHA_4},
                cnpg_records=cnpg_records, unsafe_asan_record=asan_rec,
            )
            self.assertEqual(rej_no_pkg["overall_verdict"], "rejected")

            # Omitting ASan record -> MUST reject!
            rej_no_asan = qr.finalize_acceptance(
                contract=c, contract_path="tests/release/test.json", qualification_contract=qual,
                approval=approval, recovery_execution=rec_exec,
                source_equivalence={"candidate_to_intended_paths": [], "tooling_paths": [],
                                    "build_input_paths_changed": [], "runtime_and_build_inputs_unchanged": True,
                                    "package_rebuild_required": False, "invalidated_package_dependents": []},
                qualification_result_artifact=None, packages=c["packages"], recovered_packages=[rec_pkg],
                suite_results=suite_results, stage_dispositions=disps,
                criterion={"status": "passed", "methodology": "median-of-three-paired",
                           "policy": c["criterion_policy"], "reexecuted": True,
                           "comparisons": verified_crits, "diagnostic_warnings": [], "evidence_sha256": SHA_4},
                cnpg_records=cnpg_records, unsafe_asan_record=None,
            )
            self.assertEqual(rej_no_asan["overall_verdict"], "rejected")

            # Missing one Criterion shard -> MUST reject!
            rej_crit = qr.finalize_acceptance(
                contract=c, contract_path="tests/release/test.json", qualification_contract=qual,
                approval=approval, recovery_execution=rec_exec,
                source_equivalence={"candidate_to_intended_paths": [], "tooling_paths": [],
                                    "build_input_paths_changed": [], "runtime_and_build_inputs_unchanged": True,
                                    "package_rebuild_required": False, "invalidated_package_dependents": []},
                qualification_result_artifact=None, packages=c["packages"], recovered_packages=[rec_pkg],
                suite_results=suite_results, stage_dispositions=disps,
                criterion={"status": "passed", "methodology": "median-of-three-paired",
                           "policy": c["criterion_policy"], "reexecuted": True,
                           "comparisons": verified_crits[:1], "diagnostic_warnings": [], "evidence_sha256": SHA_4},
                cnpg_records=cnpg_records, unsafe_asan_record=asan_rec,
            )
            self.assertEqual(rej_crit["overall_verdict"], "rejected")

            # Trying to fabricate qualification_result_artifact under incomplete state -> MUST reject!
            rej_fab = qr.finalize_acceptance(
                contract=c, contract_path="tests/release/test.json", qualification_contract=qual,
                approval=approval, recovery_execution=rec_exec,
                source_equivalence={"candidate_to_intended_paths": [], "tooling_paths": [],
                                    "build_input_paths_changed": [], "runtime_and_build_inputs_unchanged": True,
                                    "package_rebuild_required": False, "invalidated_package_dependents": []},
                qualification_result_artifact={"id": 1, "name": "fake", "sha256": SHA_1, "release_evidence_sha256": SHA_2},
                packages=c["packages"], recovered_packages=[rec_pkg],
                suite_results=suite_results, stage_dispositions=disps,
                criterion={"status": "passed", "methodology": "median-of-three-paired",
                           "policy": c["criterion_policy"], "reexecuted": True,
                           "comparisons": verified_crits, "diagnostic_warnings": [], "evidence_sha256": SHA_4},
                cnpg_records=cnpg_records, unsafe_asan_record=asan_rec,
            )
            self.assertEqual(rej_fab["overall_verdict"], "rejected")

    def test_missing_linux_package_rejects_stale_dependent_reuse_and_cli_verifiers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            c = self._missing_platform_contract("linux-arm64")
            qual = _minimal_qual_contract()
            # Reusing cnpg-linux-arm64 or s1-release when linux-arm64 is missing MUST be blocked by plan_recovery!
            plan_bad = qr.plan_recovery(
                c,
                qual,
                {
                    "package-linux-arm64": {"status": "cancelled", "failure_category": "runner_cancellation_or_infra_interruption"},
                    "cnpg-linux-arm64": {"status": "passed"},
                    "s1-release": {"status": "passed"},
                },
                assume_unaffected_passed=True,
            )
            self.assertFalse(plan_bad["can_proceed"])
            self.assertIn("cnpg-linux-arm64", plan_bad["summary"]["blocked"])
            self.assertIn("s1-release", plan_bad["summary"]["blocked"])
            self.assertIn("package-linux-arm64", plan_bad["summary"]["rerun"])

            # Exercise CLI verify-asan subprocess (positive + sanitizer finding negative)
            wl, bl, ii, timing = _make_asan_fixture(tmp_dir)
            timing_path = tmp_dir / "timing.json"
            timing_path.write_text(json.dumps(timing), encoding="utf-8")
            asan_out = tmp_dir / "asan-out.json"
            proc_ok = subprocess.run(
                [
                    sys.executable, str(ROOT / "scripts/qualification_recovery.py"), "verify-asan",
                    "--candidate-commit", CAND_SHA,
                    "--workloads-log", str(wl),
                    "--image-build-log", str(bl),
                    "--image-inspect", str(ii),
                    "--timing-json", str(timing_path),
                    "--output", str(asan_out),
                ],
                cwd=ROOT, text=True, capture_output=True, check=False,
            )
            self.assertEqual(proc_ok.returncode, 0, proc_ok.stderr)
            self.assertEqual(json.loads(asan_out.read_text())["sanitizer_findings"], 0)

            bad_dir = tmp_dir / "bad-asan"
            bad_dir.mkdir()
            wl_b, bl_b, ii_b, timing_b = _make_asan_fixture(bad_dir, include_finding=True)
            timing_b_path = bad_dir / "timing.json"
            timing_b_path.write_text(json.dumps(timing_b), encoding="utf-8")
            proc_bad = subprocess.run(
                [
                    sys.executable, str(ROOT / "scripts/qualification_recovery.py"), "verify-asan",
                    "--candidate-commit", CAND_SHA,
                    "--workloads-log", str(wl_b),
                    "--image-build-log", str(bl_b),
                    "--image-inspect", str(ii_b),
                    "--timing-json", str(timing_b_path),
                ],
                cwd=ROOT, text=True, capture_output=True, check=False,
            )
            self.assertNotEqual(proc_bad.returncode, 0)
            self.assertIn("sanitizer finding", proc_bad.stderr)

            # Exercise CLI verify-recovered-package subprocess
            c_path = tmp_dir / "contract.json"
            c_path.write_text(json.dumps(c), encoding="utf-8")
            rec_run_path = tmp_dir / "rec-run.json"
            rec_run_path.write_text(json.dumps(_recovery_run(c)), encoding="utf-8")
            wrapper, ident, art_meta = _make_package_wrapper(tmp_dir, platform="linux-arm64", artifact_id=5123)
            ident_path = tmp_dir / "recovered-package.json"
            ident_path.write_text(json.dumps(ident), encoding="utf-8")
            meta_path = tmp_dir / "art-meta.json"
            meta_path.write_text(json.dumps(art_meta), encoding="utf-8")
            rpkg_out = tmp_dir / "rpkg-out.json"
            proc_pkg = subprocess.run(
                [
                    sys.executable, str(ROOT / "scripts/qualification_recovery.py"), "verify-recovered-package",
                    "--contract", str(c_path),
                    "--platform", "linux-arm64",
                    "--package-wrapper", str(wrapper),
                    "--identity-record", str(ident_path),
                    "--artifact-meta-json", str(meta_path),
                    "--recovery-run-json", str(rec_run_path),
                    "--recovery-commit", TOOLING_SHA,
                    "--output", str(rpkg_out),
                ],
                cwd=ROOT, text=True, capture_output=True, check=False,
            )
            self.assertEqual(proc_pkg.returncode, 0, proc_pkg.stderr)
            self.assertEqual(json.loads(rpkg_out.read_text())["origin"], "recovered")

    def test_invalidation_closure_cannot_be_bypassed_by_omitting_stage_dispositions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            c = _base_contract()
            acc = _make_passing_acceptance(c, tmp_dir)
            self.assertEqual(acc["overall_verdict"], "accepted")
            # Now force package_rebuild_required=True while omitting invalidated dependents -> MUST reject!
            qual = _minimal_qual_contract()
            comment, perm = _approval_comment(c)
            approval = qr.verify_maintainer_approval(c, comment, perm, contract_path="tests/release/test.json")
            rec_exec = qr.verify_recovery_run(c, _recovery_run(c), TOOLING_SHA)
            rec_exec["conclusion"] = "success"
            rej = qr.finalize_acceptance(
                contract=c, contract_path="tests/release/test.json", qualification_contract=qual,
                approval=approval, recovery_execution=rec_exec,
                source_equivalence={"candidate_to_intended_paths": ["src/lib.rs"], "tooling_paths": [],
                                    "build_input_paths_changed": ["src/lib.rs"], "runtime_and_build_inputs_unchanged": False,
                                    "package_rebuild_required": True, "invalidated_package_dependents": ["s1-release"]},
                qualification_result_artifact={"id": 3001, "name": "qualification-evidence",
                                               "sha256": SHA_5, "release_evidence_sha256": SHA_6},
                packages=c["packages"],
                suite_results={"suite-a": {"status": "passed", "sha256": SHA_3,
                                           "observed_cases": [{"id": "case_a", "status": "passed"}, {"id": "case_b", "status": "passed"}]},
                               "criterion-regression": {"status": "passed", "sha256": SHA_4, "observed_cases": []}},
                stage_dispositions=[{"stage_id": "cnpg-linux-amd64", "disposition": "rerun", "status": "passed"}],
                criterion=acc["criterion"],
            )
            self.assertEqual(rej["overall_verdict"], "rejected")


class TestEndToEndRecoveryBundlePipeline(unittest.TestCase):
    """Executable workflow-layout integration tests addressing PR #1841 review findings."""

    def _build_workflow_layout(
        self,
        tmp_dir: Path,
        *,
        run_status: str = "in_progress",
        run_conclusion: str | None = None,
        multi_shard_fail_second: bool = False,
        omit_validation: bool = False,
        corrupt_asan_log: bool = False,
    ) -> dict:
        stages = [
            {"stage_id": "package-macos-arm64", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Native macOS ARM64 runner cancelled before any build step."},
            {"stage_id": "unsafe-asan", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "ASan lane skipped after cancellation."},
            {"stage_id": "criterion-diff-operators", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Criterion diff_operators shard skipped."},
            {"stage_id": "criterion-refresh-bench", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Criterion refresh_bench shard skipped."},
            {"stage_id": "suite-a", "action": "rerun",
             "failure_category": "runner_cancellation_or_infra_interruption",
             "reason": "Multi-shard suite-a skipped."},
            {"stage_id": "cnpg-linux-amd64", "action": "rerun",
             "failure_category": "cnpg_build_or_payload_verification_interruption",
             "reason": "CNPG AMD64 skipped."},
            {"stage_id": "cnpg-linux-arm64", "action": "rerun",
             "failure_category": "cnpg_build_or_payload_verification_interruption",
             "reason": "CNPG ARM64 skipped."},
        ]
        contract = _base_contract(allowed_stages=stages)
        contract["packages"] = [p for p in contract["packages"] if p["platform"] != "macos-arm64"]
        contract["missing_platforms"] = ["macos-arm64"]
        contract["authorization"]["allows_new_test_execution"] = True
        contract["authorization"]["allows_criterion_reexecution"] = True
        contract["authorization"]["max_total_stage_runs"] = len(stages)
        contract["original_evidence_state"] = "incomplete"
        contract["evidence_artifacts"] = []
        contract["incomplete_original_evidence"] = {
            "reason": "Original qualification aborted before aggregate evidence.",
            "original_aggregate_status": "missing",
            "required_missing_stages": [s["stage_id"] for s in stages],
            "reusable_original_stages": [],
        }
        qual = _minimal_qual_contract()
        qual_path = tmp_dir / "qual.json"
        qual_path.write_text(json.dumps(qual), encoding="utf-8")
        contract["qualification_contract"] = {
            "path": "tests/release/v0.110.0-qualification.json",
            "sha256": qr.file_digest(qual_path),
        }
        contract = _sign(contract)
        contract_path = tmp_dir / "contract.json"
        contract_path.write_text(json.dumps(contract, indent=2) + "\n", encoding="utf-8")

        prefix = f"qualification-recovery-{contract['release_version']}"
        input_dir = tmp_dir / "final-input"
        (input_dir / "plan").mkdir(parents=True)
        comment, perm = _approval_comment(contract)
        approval = qr.verify_maintainer_approval(contract, comment, perm, contract_path=str(contract_path))
        rec_run = _recovery_run(contract)
        rec_run["status"] = run_status
        rec_run["conclusion"] = run_conclusion
        rec_run_path = tmp_dir / "recovery-run.json"
        rec_run_path.write_text(json.dumps(rec_run), encoding="utf-8")
        rec_exec = qr.verify_recovery_run(contract, rec_run, TOOLING_SHA, require_in_progress=False)

        if not omit_validation:
            (input_dir / "plan" / "VALIDATION.json").write_text(json.dumps({
                "status": "validated",
                "authorization": approval,
                "recovery_execution": rec_exec,
                "source_equivalence": {
                    "candidate_to_intended_paths": [],
                    "tooling_paths": [],
                    "build_input_paths_changed": [],
                    "runtime_and_build_inputs_unchanged": True,
                    "package_rebuild_required": False,
                    "invalidated_package_dependents": [],
                },
            }), encoding="utf-8")

        disps = [{"stage_id": s["stage_id"], "disposition": "rerun", "status": "passed"} for s in stages]
        (input_dir / "plan" / "RECOVERY-PLAN.json").write_text(json.dumps({
            "schema_version": 2,
            "summary": {"reused": [], "replayed": [], "rerun": [s["stage_id"] for s in stages], "blocked": []},
            "cnpg_rerun_platforms": ["linux/amd64", "linux/arm64"],
            "native_package_reruns": ["macos-arm64"],
            "asan_rerun": True,
            "shard_reruns": [
                {"lane": "regular", "job_id": "suite-a"},
                {"lane": "regular", "job_id": "criterion-diff-operators"},
                {"lane": "regular", "job_id": "criterion-refresh-bench"},
            ],
            "dispositions": disps,
        }), encoding="utf-8")

        # CNPG records
        for plat in ("linux/amd64", "linux/arm64"):
            suffix = plat.replace("/", "-")
            d = input_dir / "cnpg" / f"{prefix}-cnpg-{suffix}"
            d.mkdir(parents=True)
            pkg = next(p for p in contract["packages"] if p["platform"] == suffix)
            (d / "cnpg-build.json").write_text(json.dumps({
                "status": "passed", "platform": plat, "runtime_candidate_commit": CAND_SHA,
                "source_run_id": contract["source_run"]["run_id"], "source_run_attempt": 1,
                "recovery_contract_sha256": contract["authorization"]["contract_sha256"],
                "recovery_execution": rec_exec, "package": pkg,
                "image": {"id": f"sha256:{SHA_1}", "published": False, "push_performed": False,
                          "payload_sha256": SHA_2, "payload_files": 2},
            }), encoding="utf-8")

        # Multi-shard suite-a (two distinct shards carrying case_a and case_b!)
        suite_dir = input_dir / "shards" / f"{prefix}-shard-suite-a"
        (suite_dir / "timings").mkdir(parents=True)
        (suite_dir / "timings" / "regular--suite-a.json").write_text(json.dumps({"status": "passed"}), encoding="utf-8")
        sh_dir = suite_dir / "shards" / "suite-a"
        sh_dir.mkdir(parents=True)
        (sh_dir / "shard-1.json").write_text(json.dumps({
            "suite_id": "suite-a", "execution_shard": {"shard_id": "shard-1"},
            "status": "passed", "observed_cases": [{"id": "case_a", "status": "passed"}],
        }), encoding="utf-8")
        (sh_dir / "shard-2.json").write_text(json.dumps({
            "suite_id": "suite-a", "execution_shard": {"shard_id": "shard-2"},
            "status": "failed" if multi_shard_fail_second else "passed",
            "observed_cases": [{"id": "case_b", "status": "failed" if multi_shard_fail_second else "passed"}],
        }), encoding="utf-8")

        # Criterion shards with matching raw archives
        for shard_id in ("criterion-diff-operators", "criterion-refresh-bench"):
            sdir = input_dir / "shards" / f"{prefix}-shard-{shard_id}"
            (sdir / "timings").mkdir(parents=True)
            (sdir / "raw").mkdir(parents=True)
            (sdir / "timings" / f"regular--{shard_id}.json").write_text(json.dumps({"status": "passed"}), encoding="utf-8")
            meas, arch = _make_criterion_fixture(sdir / "raw", run_id=str(rec_run["id"]), shard_id=shard_id)
            (sdir / "raw" / f"criterion--{shard_id}.json").write_text(json.dumps(meas), encoding="utf-8")
            # Ensure shard_root / raw_evidence[0].path resolves cleanly
            target_arch = sdir / meas["raw_evidence"][0]["path"]
            target_arch.write_bytes(arch.read_bytes())

        # ASan worker directory layout
        asan_root = input_dir / "shards" / f"{prefix}-shard-unsafe-asan"
        (asan_root / "unsafe-asan").mkdir(parents=True)
        (asan_root / "timings").mkdir(parents=True)
        wl, bl, ii, timing = _make_asan_fixture(asan_root / "unsafe-asan", include_finding=corrupt_asan_log)
        (asan_root / "timings" / "unsafe-asan--unsafe-asan.json").write_text(json.dumps(timing), encoding="utf-8")

        # Recovered native macOS ARM64 package layout
        nat_dir = input_dir / "native" / f"{prefix}-native-macos-arm64"
        nat_dir.mkdir(parents=True)
        wrapper, ident, art_meta = _make_package_wrapper(tmp_dir, platform="macos-arm64", artifact_id=5501)
        (nat_dir / "recovered-package.json").write_text(json.dumps(ident), encoding="utf-8")
        meta_path = tmp_dir / "meta-macos-arm64.json"
        meta_path.write_text(json.dumps(art_meta), encoding="utf-8")

        return {
            "contract": contract,
            "contract_path": contract_path,
            "qual_path": qual_path,
            "input_dir": input_dir,
            "rec_run_path": rec_run_path,
            "prefix": prefix,
            "wrapper": wrapper,
            "meta_path": meta_path,
            "out_acc": tmp_dir / "acceptance-out" / "QUALIFICATION-RECOVERY-ACCEPTANCE.json",
            "out_ver": tmp_dir / "final-verified",
            "out_diag": tmp_dir / "diagnostic-out" / "RECOVERY-DIAGNOSTIC.json",
        }

    def _run_cli(self, fx: dict) -> subprocess.CompletedProcess:
        rel_contract = fx["contract_path"].relative_to(ROOT).as_posix()
        return subprocess.run(
            [
                sys.executable, str(ROOT / "scripts/qualification_recovery.py"), "finalize-bundle",
                "--contract", rel_contract,
                "--qualification-contract", str(fx["qual_path"]),
                "--input-dir", str(fx["input_dir"]),
                "--recovery-run-json", str(fx["rec_run_path"]),
                "--recovery-commit", TOOLING_SHA,
                "--artifact-prefix", fx["prefix"],
                "--recovered-wrapper", f"macos-arm64={fx['wrapper']}={fx['meta_path']}",
                "--verified-dir", str(fx["out_ver"]),
                "--diagnostic-output", str(fx["out_diag"]),
                "--artifact-name", f"{fx['prefix']}-acceptance",
                "--output", str(fx["out_acc"]),
            ],
            cwd=ROOT, text=True, capture_output=True, check=False,
        )

    def test_finalize_bundle_cli_end_to_end_provisional_vs_final_lifecycle(self) -> None:
        (ROOT / "target").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
            # 1. Active workflow (in_progress, conclusion=None): emits provisional acceptance,
            #    which build_publication_recovery_entry MUST reject!
            fx = self._build_workflow_layout(Path(tmp), run_status="in_progress", run_conclusion=None)
            proc = self._run_cli(fx)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            acc = json.loads(fx["out_acc"].read_text(encoding="utf-8"))
            self.assertEqual(acc["overall_verdict"], "accepted")
            self.assertEqual(acc["acceptance_stage"], "provisional")
            self.assertEqual(acc["original_evidence_state"], "incomplete")
            self.assertIsNone(acc["original_qualification"]["qualification_result_artifact"])
            # Both shards' cases survived reconciliation!
            self.assertEqual(acc["suite_accounting"]["missing_cases"], [])
            self.assertEqual(acc["suite_accounting"]["duplicate_cases"], [])
            diag = json.loads(fx["out_diag"].read_text(encoding="utf-8"))
            self.assertEqual(diag["status"], "accepted")
            self.assertEqual(diag["acceptance_stage"], "provisional")
            self.assertTrue(diag["asan_verified"])
            self.assertEqual(diag["recovered_packages"], ["macos-arm64"])
            with self.assertRaisesRegex(ValueError, "incomplete or non-success recovery run"):
                qr.build_publication_recovery_entry(acc, result_artifact_id=9001, result_artifact_sha256=SHA_1)

        with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
            # 2. Completed successful run: emits final acceptance usable for publication entry!
            fx2 = self._build_workflow_layout(Path(tmp), run_status="completed", run_conclusion="success")
            proc2 = self._run_cli(fx2)
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            acc2 = json.loads(fx2["out_acc"].read_text(encoding="utf-8"))
            self.assertEqual(acc2["acceptance_stage"], "final")
            entry = qr.build_publication_recovery_entry(acc2, result_artifact_id=9001, result_artifact_sha256=SHA_1)
            self.assertEqual(entry["recovery_workflow"]["conclusion"], "success")
            self.assertEqual(entry["binds_to"]["original_evidence_state"], "incomplete")

    def test_multi_shard_reconciliation_preserves_all_cases_and_fails_closed(self) -> None:
        # Both pass -> all cases preserved
        ok = qr.reconcile_shard_suite_results([
            ("suite-a", "s1", {"status": "passed", "observed_cases": [{"id": "c1", "status": "passed"}]}, SHA_1),
            ("suite-a", "s2", {"status": "passed", "observed_cases": [{"id": "c2", "status": "passed"}]}, SHA_2),
        ])
        self.assertEqual(ok["suite-a"]["status"], "passed")
        self.assertEqual([c["id"] for c in ok["suite-a"]["observed_cases"]], ["c1", "c2"])
        # One shard fails -> aggregate status MUST fail!
        bad = qr.reconcile_shard_suite_results([
            ("suite-a", "s1", {"status": "passed", "observed_cases": [{"id": "c1", "status": "passed"}]}, SHA_1),
            ("suite-a", "s2", {"status": "failed", "observed_cases": [{"id": "c2", "status": "failed"}]}, SHA_2),
        ])
        self.assertEqual(bad["suite-a"]["status"], "failed")
        # Duplicate shard -> rejected!
        with self.assertRaisesRegex(ValueError, "duplicate recovered result"):
            qr.reconcile_shard_suite_results([
                ("suite-a", "s1", {"status": "passed", "observed_cases": []}, SHA_1),
                ("suite-a", "s1", {"status": "passed", "observed_cases": []}, SHA_2),
            ])
        # Duplicate case across shards -> rejected!
        with self.assertRaisesRegex(ValueError, "duplicate observed case"):
            qr.reconcile_shard_suite_results([
                ("suite-a", "s1", {"status": "passed", "observed_cases": [{"id": "c1", "status": "passed"}]}, SHA_1),
                ("suite-a", "s2", {"status": "passed", "observed_cases": [{"id": "c1", "status": "passed"}]}, SHA_2),
            ])
        # Contradictory unsharded + sharded -> rejected!
        with self.assertRaisesRegex(ValueError, "contradictory"):
            qr.reconcile_shard_suite_results([
                ("suite-a", None, {"status": "passed", "observed_cases": []}, SHA_1),
                ("suite-a", "s1", {"status": "passed", "observed_cases": []}, SHA_2),
            ])
        # Full finalize-bundle rejects when shard 2 failed!
        (ROOT / "target").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
            fx = self._build_workflow_layout(Path(tmp), multi_shard_fail_second=True)
            proc = self._run_cli(fx)
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(fx["out_acc"].exists())
            diag = json.loads(fx["out_diag"].read_text(encoding="utf-8"))
            self.assertEqual(diag["status"], "failed")
            self.assertEqual(diag["failed_stage"], "invoke_finalize_cli")

    def test_early_finalization_failure_always_writes_diagnostic_and_no_acceptance(self) -> None:
        (ROOT / "target").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
            fx = self._build_workflow_layout(Path(tmp), omit_validation=True)
            proc = self._run_cli(fx)
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(fx["out_acc"].exists())
            diag = json.loads(fx["out_diag"].read_text(encoding="utf-8"))
            self.assertEqual(diag["status"], "failed")
            self.assertEqual(diag["failed_stage"], "load_plan_and_validation")
            self.assertIn("VALIDATION.json", diag["error"])

        with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
            fx = self._build_workflow_layout(Path(tmp), corrupt_asan_log=True)
            proc = self._run_cli(fx)
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(fx["out_acc"].exists())
            diag = json.loads(fx["out_diag"].read_text(encoding="utf-8"))
            self.assertEqual(diag["status"], "failed")
            self.assertEqual(diag["failed_stage"], "verify_asan")
            self.assertIn("sanitizer finding", diag["error"])

    def test_upstream_job_outcome_evaluation_and_workflow_scheduling_invariants(self) -> None:
        # 1. All planned jobs succeeded, unplanned jobs skipped -> OK
        ev_ok = qr.evaluate_upstream_recovery_jobs(
            job_results={
                "replay": "skipped",
                "cnpg-build": "success",
                "rerun-shards": "success",
                "native-package": "success",
                "rerun-unsafe-asan": "skipped",
            },
            expected_jobs={
                "replay": False,
                "cnpg-build": True,
                "rerun-shards": True,
                "native-package": True,
                "rerun-unsafe-asan": False,
            },
        )
        self.assertTrue(ev_ok["ok"])
        self.assertEqual(ev_ok["upstream_failures"], [])

        # 2. Failed native package, cancelled ASan, unexpectedly skipped shard -> diagnostic-only failure
        with tempfile.TemporaryDirectory() as tmp:
            diag_path = Path(tmp) / "RECOVERY-DIAGNOSTIC.json"
            diag_path.write_text(json.dumps({
                "schema_version": 1, "publication_eligible": False,
                "status": "in_progress", "stage": "check_upstream_jobs",
            }), encoding="utf-8")
            proc = subprocess.run(
                [
                    sys.executable, str(ROOT / "scripts/qualification_recovery.py"), "check-upstream",
                    "--job", "replay=false=skipped",
                    "--job", "cnpg-build=true=success",
                    "--job", "rerun-shards=true=skipped",
                    "--job", "native-package=true=failure",
                    "--job", "rerun-unsafe-asan=true=cancelled",
                    "--diagnostic-output", str(diag_path),
                ],
                cwd=ROOT, text=True, capture_output=True, check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out = json.loads(proc.stdout)
            self.assertFalse(out["ok"])
            self.assertEqual(out["upstream_jobs"]["rerun-shards"]["state"], "unexpectedly_skipped")
            self.assertEqual(out["upstream_jobs"]["native-package"]["state"], "failed")
            self.assertEqual(out["upstream_jobs"]["rerun-unsafe-asan"]["state"], "failed")
            diag = json.loads(diag_path.read_text(encoding="utf-8"))
            self.assertEqual(diag["status"], "failed")
            self.assertEqual(diag["failed_stage"], "upstream_recovery_workers")
            self.assertEqual(len(diag["upstream_failures"]), 3)

        # 3. Unplanned job finishing with unexpected failure -> rejected!
        ev_unplanned = qr.evaluate_upstream_recovery_jobs(
            job_results={"replay": "failure"},
            expected_jobs={"replay": False},
        )
        self.assertFalse(ev_unplanned["ok"])

        # 4. Verify workflow-level scheduling invariants directly from YAML text
        wf = WORKFLOW_PATH.read_text(encoding="utf-8")
        # finalize must NOT skip when upstream workers fail or cancel
        finalize_section = wf.split("\n  finalize:\n", 1)[1]
        finalize_if = finalize_section.split("\n    runs-on:", 1)[0]
        self.assertNotIn("needs.native-package.result == 'success'", finalize_if)
        self.assertNotIn("needs.rerun-shards.result == 'success'", finalize_if)
        self.assertNotIn("needs.rerun-unsafe-asan.result == 'success'", finalize_if)
        self.assertIn("check-upstream", finalize_section)
        self.assertIn("if: steps.upstream.outputs.ok == 'true'", finalize_section)

        # Independent Linux workers must NOT be blocked solely by non-Linux native-package failure
        cnpg_section = wf.split("\n  cnpg-build:\n", 1)[1].split("\n    runs-on:", 1)[0]
        shards_section = wf.split("\n  rerun-shards:\n", 1)[1].split("\n    runs-on:", 1)[0]
        self.assertIn("has_linux_amd64_package_rerun != 'true' && needs.plan-and-validate.outputs.has_linux_arm64_package_rerun != 'true'", cnpg_section)
        self.assertIn("has_linux_amd64_package_rerun != 'true'", shards_section)
        self.assertNotIn("needs.native-package.result == 'success'", cnpg_section)
        self.assertNotIn("needs.native-package.result == 'success'", shards_section)

        # Simulate scheduling matrix outcomes matching the workflow conditions
        def _runs_shards(has_linux_amd64: bool, native_result: str) -> bool:
            return (not has_linux_amd64) or (native_result != "skipped")

        def _runs_cnpg(has_linux_amd64: bool, has_linux_arm64: bool, native_result: str) -> bool:
            return (not has_linux_amd64 and not has_linux_arm64) or (native_result != "skipped")

        # Scenario A: macos-arm64 fails while linux-amd64 is pinned -> Linux work proceeds, finalize reports failure
        self.assertTrue(_runs_shards(False, "failure"))
        self.assertTrue(_runs_cnpg(False, False, "failure"))
        # Scenario B: linux-amd64 missing and native-package unexpectedly skipped -> shards blocked, finalize reports failure
        self.assertFalse(_runs_shards(True, "skipped"))
        # Scenario C: both macos-arm64 and linux-amd64 missing, macos fails while linux succeeds -> shards still verify linux artifact, finalize rejects overall
        self.assertTrue(_runs_shards(True, "failure"))


class TestQualificationRecoveryNegativeControls(unittest.TestCase):
    def _assert_contract_rejected(self, contract: dict) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "contract.json"
            path.write_text(json.dumps(contract), encoding="utf-8")
            with self.assertRaises(ValueError):
                qr.load_recovery_contract(path)

    def test_reject_unauthorized_or_changed_runtime_source_and_build_inputs(self) -> None:
        c = _base_contract()
        # Different intended commit without permitted_diff
        c2 = copy.deepcopy(c)
        c2["intended_release_commit"] = INTENDED_SHA
        self._assert_contract_rejected(_sign(c2))

        # Build input in permitted_diff without allows_package_rebuild
        c3 = copy.deepcopy(c)
        c3["intended_release_commit"] = INTENDED_SHA
        c3["permitted_diff"] = {"paths": ["src/refresh/mod.rs"], "tooling_paths": [], "justification": "test"}
        self._assert_contract_rejected(_sign(c3))

        # Unexpected diff detected via verify_source_equivalence
        with self.assertRaises(ValueError):
            qr.verify_source_equivalence(
                c,
                TOOLING_SHA,
                candidate_to_intended_paths=["src/lib.rs"],
                intended_to_tooling_paths=[],
                tooling_to_head_paths=[],
            )
        # Tooling revision modifying build input
        c4 = copy.deepcopy(c)
        c4["permitted_diff"] = {"paths": [], "tooling_paths": ["Cargo.toml"], "justification": "bad"}
        c4 = _sign(c4)
        with self.assertRaises(ValueError):
            qr.verify_source_equivalence(
                c4,
                TOOLING_SHA,
                candidate_to_intended_paths=[],
                intended_to_tooling_paths=["Cargo.toml"],
                tooling_to_head_paths=[],
            )

    def test_reject_wrong_checksums_corrupted_or_mismatched_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            contract = _base_contract()
            # Wrong package checksum in finalize_acceptance
            acc = _make_passing_acceptance(contract, Path(tmp))
            bad_pkgs = copy.deepcopy(contract["packages"])
            bad_pkgs[0]["package_sha256"] = "f" * 64
            bad_acc = copy.deepcopy(acc)
            bad_acc["packages"] = bad_pkgs
            with self.assertRaises(ValueError):
                qr.validate_acceptance_record(
                    bad_acc, expected_qualification_evidence_sha256="f" * 64
                )
            # Corrupted Criterion raw archive checksum
            meas, archive = _make_criterion_fixture(Path(tmp))
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    meas,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    raw_archive_path=archive,
                    expected_raw_sha256="f" * 64,
                )

    def test_reject_wrong_workflow_attempt_stale_or_non_admin_approval(self) -> None:
        c = _base_contract()
        c_wf = copy.deepcopy(c)
        c_wf["source_run"]["workflow_path"] = ".github/workflows/other.yml"
        self._assert_contract_rejected(_sign(c_wf))

        c_ok = copy.deepcopy(c)
        c_ok["source_run"]["conclusion"] = "success"
        self._assert_contract_rejected(_sign(c_ok))

        c_stale = copy.deepcopy(c)
        c_stale["authorization"]["contract_sha256"] = "f" * 64
        self._assert_contract_rejected(c_stale)

        comment, perm = _approval_comment(c)
        perm_bad = copy.deepcopy(perm)
        perm_bad["permission"] = "write"
        with self.assertRaises(ValueError):
            qr.verify_maintainer_approval(c, comment, perm_bad)

        comment_missing_stage = copy.deepcopy(comment)
        comment_missing_stage["body"] = comment["body"].replace("cnpg-linux-amd64", "other-stage")
        with self.assertRaises(ValueError):
            qr.verify_maintainer_approval(c, comment_missing_stage, perm)

    def test_reject_non_recoverable_categories_and_unauthorized_stages(self) -> None:
        for cat in (
            "correctness_failure",
            "durability_failure",
            "security_failure",
            "performance_regression",
            "unknown_or_ambiguous_failure",
            "made_up_category",
        ):
            c = _base_contract(
                allowed_stages=[
                    {
                        "stage_id": "cnpg-linux-amd64",
                        "action": "rerun",
                        "failure_category": cat,
                        "reason": "Attempting to waive a blocking failure.",
                    }
                ]
            )
            self._assert_contract_rejected(c)

        # Failed stage NOT in allowed_stages remains blocked
        qual = _minimal_qual_contract()
        c = _base_contract()
        plan = qr.plan_recovery(
            c,
            qual,
            {
                "cnpg-linux-amd64": {"status": "failed"},
                "suite-a": {"status": "failed", "failure_category": "correctness_failure"},
            },
        )
        self.assertFalse(plan["can_proceed"])
        self.assertIn("suite-a", plan["summary"]["blocked"])

        # Observed non-recoverable failure overrides contract authorization
        plan2 = qr.plan_recovery(
            c,
            qual,
            {"cnpg-linux-amd64": {"status": "failed", "failure_category": "security_failure"}},
        )
        self.assertFalse(plan2["can_proceed"])
        self.assertIn("cnpg-linux-amd64", plan2["summary"]["blocked"])

    def test_reject_missing_logs_fabricated_counts_and_failed_replay(self) -> None:
        meta = qr.read_json(WINDOW_FIXTURE_META)
        qual_110 = qr.read_json(QUAL_110_PATH)
        suite_spec = next(s for s in qual_110["required_suites"] if s["id"] == "window-partition-matching")
        with zipfile.ZipFile(WINDOW_FIXTURE_ZIP) as z:
            result_bytes = z.read("results/window-partition-matching.json")
            log_bytes = z.read("logs/window-partition-matching.log")
            measurement_bytes = z.read("raw/window-partition-matching.json")

        # Tampered empty log -> cannot invent count
        with self.assertRaises(ValueError):
            qr.replay_machine_case_count(
                suite_spec=suite_spec,
                result_bytes=result_bytes,
                log_bytes=b"",
                measurement_bytes=measurement_bytes,
                expected_candidate_commit=meta["candidate_commit"],
                expected_package_sha256=meta["candidate_package_sha256"],
            )
        # Failed result status cannot be replayed
        bad_res = json.loads(result_bytes)
        bad_res["status"] = "failed"
        with self.assertRaises(ValueError):
            qr.replay_machine_case_count(
                suite_spec=suite_spec,
                result_bytes=json.dumps(bad_res).encode(),
                log_bytes=log_bytes,
                measurement_bytes=measurement_bytes,
                expected_candidate_commit=meta["candidate_commit"],
                expected_package_sha256=meta["candidate_package_sha256"],
            )

    def test_reject_duplicate_or_omitted_cases_in_acceptance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            contract = _base_contract()
            acc = _make_passing_acceptance(contract, Path(tmp))
            acc_missing = copy.deepcopy(acc)
            acc_missing["suite_accounting"]["missing_cases"] = ["case_b"]
            with self.assertRaises(ValueError):
                qr.validate_acceptance_record(acc_missing)

            acc_dup = copy.deepcopy(acc)
            acc_dup["suite_accounting"]["duplicate_cases"] = ["case_a"]
            with self.assertRaises(ValueError):
                qr.validate_acceptance_record(acc_dup)

            acc_suite = copy.deepcopy(acc)
            acc_suite["suite_accounting"]["missing_suites"] = ["suite-a"]
            with self.assertRaises(ValueError):
                qr.validate_acceptance_record(acc_suite)

    def test_reject_incomplete_altered_or_regressing_criterion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # Genuine regression: median delta >= 250 ns AND median relative > 10%
            reg_meas, reg_arch = _make_criterion_fixture(
                Path(tmp), candidate_values={"group/bench_reg": (2300.0, 2310.0, 2320.0)}
            )
            self.assertEqual(reg_meas["status"], "regression")
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    reg_meas,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    raw_archive_path=reg_arch,
                )

            # Valid outlier report with warning stripped -> rejected!
            meas, arch = _make_criterion_fixture(
                Path(tmp), candidate_values={"group/bench_outlier": (2350.0, 2005.0, 2000.0)}
            )
            no_warn = copy.deepcopy(meas)
            no_warn["diagnostic_warnings"] = []
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    no_warn,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    raw_archive_path=arch,
                )

            # Incomplete pairs -> rejected!
            incomplete = copy.deepcopy(meas)
            incomplete["samples"] = incomplete["samples"][:4]
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    incomplete,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                )

            # Altered CPU provenance -> rejected!
            bad_cpu = copy.deepcopy(meas)
            bad_cpu["provenance"]["environment"]["host"]["topology"]["measurement_cpu_id"] = 1
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    bad_cpu,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    raw_archive_path=arch,
                )

            # Altered preload library -> rejected!
            bad_preload = copy.deepcopy(meas)
            bad_preload["provenance"]["candidate"]["builds"]["preload_library"]["sha256"] = "9" * 64
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    bad_preload,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                )

    def test_reject_recursive_unbounded_and_scope_widening_recovery(self) -> None:
        c = _base_contract()
        c_rec = copy.deepcopy(c)
        c_rec["parent_recovery_run_id"] = 888888
        self._assert_contract_rejected(c_rec)

        c_pub = copy.deepcopy(c)
        c_pub["authorization"]["allows_publication"] = True
        self._assert_contract_rejected(_sign(c_pub))

        c_unbounded = copy.deepcopy(c)
        c_unbounded["authorization"]["max_recovery_attempts"] = 99
        self._assert_contract_rejected(_sign(c_unbounded))

        c_crit_scope = copy.deepcopy(c)
        c_crit_scope["authorization"]["allows_criterion_reexecution"] = True
        self._assert_contract_rejected(_sign(c_crit_scope))

        # Recovery attempt exceeding max_recovery_attempts
        with self.assertRaises(ValueError):
            qr.verify_recovery_run(c, _recovery_run(c, attempt=3), TOOLING_SHA)

        # Aliasing source run ID
        with self.assertRaises(ValueError):
            qr.verify_recovery_run(c, _recovery_run(c, run_id=c["source_run"]["run_id"]), TOOLING_SHA)

    def test_package_rebuild_invalidates_dependents_and_blocks_replay(self) -> None:
        qual = _minimal_qual_contract()
        c = _base_contract(
            allowed_stages=[
                {
                    "stage_id": "cnpg-linux-amd64",
                    "action": "rerun",
                    "failure_category": "packaging_verification_tooling_failure",
                    "reason": "Package rebuild invalidated AMD64 CNPG image.",
                }
            ]
        )
        c["intended_release_commit"] = INTENDED_SHA
        c["permitted_diff"] = {"paths": ["src/lib.rs"], "tooling_paths": [], "justification": "Test rebuild invalidation."}
        c["authorization"]["allows_package_rebuild"] = True
        c = _sign(c)
        plan = qr.plan_recovery(c, qual, {}, package_rebuild_required=True, assume_unaffected_passed=True)
        self.assertFalse(plan["can_proceed"])
        self.assertIn("package-linux-amd64", plan["summary"]["blocked"])
        self.assertIn("cnpg-linux-arm64", plan["summary"]["blocked"])
        self.assertIn("contract-light-and-upgrade", plan["summary"]["blocked"])
        self.assertIn("criterion-diff-operators", plan["summary"]["blocked"])
        self.assertIn("s1-release", plan["summary"]["blocked"])
        self.assertIn("cnpg-linux-amd64", plan["summary"]["rerun"])

        # Replay of a package-dependent stage must be blocked after package rebuild.
        c_replay = _base_contract(
            allowed_stages=[
                {
                    "stage_id": "suite-a",
                    "action": "replay",
                    "failure_category": "execution_count_extraction_defect",
                    "reason": "Attempted replay of package-dependent suite after rebuild.",
                }
            ]
        )
        c_replay["intended_release_commit"] = INTENDED_SHA
        c_replay["permitted_diff"] = {"paths": ["src/lib.rs"], "tooling_paths": [], "justification": "Test rebuild invalidation."}
        c_replay["authorization"]["allows_package_rebuild"] = True
        c_replay = _sign(c_replay)
        plan_replay = qr.plan_recovery(c_replay, qual, {}, package_rebuild_required=True, assume_unaffected_passed=True)
        self.assertFalse(plan_replay["can_proceed"])
        self.assertIn("suite-a", plan_replay["summary"]["blocked"])

    def test_reviewer_hardening_negative_controls(self) -> None:
        qual = _minimal_qual_contract()
        # 1. Missing stage statuses fail closed by default.
        c = _base_contract()
        p_missing = qr.plan_recovery(c, qual, {"cnpg-linux-amd64": {"status": "failed"}})
        self.assertFalse(p_missing["can_proceed"])
        self.assertIn("cnpg-linux-arm64", p_missing["summary"]["blocked"])

        # 2. Replay of a failed suite MUST remain blocked (no bypass).
        c_rep = _base_contract(
            allowed_stages=[
                {
                    "stage_id": "suite-a",
                    "action": "replay",
                    "failure_category": "execution_count_extraction_defect",
                    "reason": "Attempting to replay a genuinely failed suite.",
                }
            ]
        )
        p_rep = qr.plan_recovery(
            c_rep, qual, {"suite-a": {"status": "failed"}}, assume_unaffected_passed=True
        )
        self.assertFalse(p_rep["can_proceed"])
        self.assertIn("suite-a", p_rep["summary"]["blocked"])

        # 3. Shell-unsafe approved_by login rejected.
        c_login = _base_contract()
        c_login["authorization"]["approved_by"] = "grove; id"
        self._assert_contract_rejected(_sign(c_login))

        # 4. allows_package_rebuild without build-input paths rejected.
        c_reb = _base_contract()
        c_reb["authorization"]["allows_package_rebuild"] = True
        self._assert_contract_rejected(_sign(c_reb))

        # 5. Negated approval phrase rejected.
        comment, perm = _approval_comment(c)
        neg_comment = copy.deepcopy(comment)
        neg_comment["body"] = neg_comment["body"].replace("explicitly approved", "not explicitly approved")
        with self.assertRaises(ValueError):
            qr.verify_maintainer_approval(c, neg_comment, perm)

        # 6. build_publication_recovery_entry refuses non-success conclusion and null artifact identity.
        with tempfile.TemporaryDirectory() as tmp:
            acc = _make_passing_acceptance(c, Path(tmp))
            with self.assertRaises(ValueError):
                qr.build_publication_recovery_entry(acc)  # missing artifact id/sha256
            acc_in_prog = copy.deepcopy(acc)
            acc_in_prog["recovery_execution"]["conclusion"] = None
            with self.assertRaises(ValueError):
                qr.build_publication_recovery_entry(
                    acc_in_prog, result_artifact_id=4001, result_artifact_sha256=SHA_5
                )

            # 7. validate_acceptance_record catches malformed packages & empty Criterion comparisons.
            bad_pkgs = copy.deepcopy(acc)
            bad_pkgs["packages"][0]["package_sha256"] = "not-a-sha"
            with self.assertRaises(ValueError):
                qr.validate_acceptance_record(bad_pkgs)
            bad_crit = copy.deepcopy(acc)
            bad_crit["criterion"]["comparisons"] = []
            with self.assertRaises(ValueError):
                qr.validate_acceptance_record(bad_crit)

            # 8. Criterion rejects mismatched source run_id and missing raw archive when required.
            meas, arch = _make_criterion_fixture(Path(tmp))
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    meas,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    expected_source_run_id="99999999999",
                    raw_archive_path=arch,
                )
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    meas,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    require_raw_archive=True,
                )

        # 9. Replay rejects omitted measurement when expected_measurement_sha256 is pinned.
        meta = qr.read_json(WINDOW_FIXTURE_META)
        qual_110 = qr.read_json(QUAL_110_PATH)
        suite_spec = next(s for s in qual_110["required_suites"] if s["id"] == "window-partition-matching")
        with zipfile.ZipFile(WINDOW_FIXTURE_ZIP) as z:
            result_bytes = z.read("results/window-partition-matching.json")
            log_bytes = z.read("logs/window-partition-matching.log")
        with self.assertRaises(ValueError):
            qr.replay_machine_case_count(
                suite_spec=suite_spec,
                result_bytes=result_bytes,
                log_bytes=log_bytes,
                measurement_bytes=None,
                expected_candidate_commit=meta["candidate_commit"],
                expected_package_sha256=meta["candidate_package_sha256"],
                expected_measurement_sha256=SHA_1,
            )

    def test_reject_altered_execution_order_seed_and_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            meas, arch = _make_criterion_fixture(Path(tmp))
            bad_seed = copy.deepcopy(meas)
            bad_seed["execution_order_seed"] += 1
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    bad_seed,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    raw_archive_path=arch,
                )
            bad_thresh = copy.deepcopy(meas)
            bad_thresh["threshold_fraction"] = 0.25
            with self.assertRaises(ValueError):
                qr.verify_criterion_paired_report(
                    bad_thresh,
                    expected_candidate_commit=CAND_SHA,
                    expected_baseline_version="0.110.0",
                    expected_baseline_commit=BASELINE_SHA,
                    expected_shard_id="criterion-diff-operators",
                    raw_archive_path=arch,
                )


if __name__ == "__main__":
    unittest.main()
