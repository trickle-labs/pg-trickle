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
    values = candidate_values or {"group/bench_a": (2010.0, 2005.0, 1995.0)}
    seed = qr.paired_order_seed(run_id, shard_id)
    order = qr.paired_order_for_seed(seed)
    preload = {"path": "/tmp/preload/pg_trickle.so", "size_bytes": 1024, "sha256": SHA_1}
    base_builds = {"criterion_version": "0.5.1", "binaries": {"diff_operators": {"sha256": SHA_2}}, "preload_library": dict(preload)}
    cand_builds = {"criterion_version": "0.5.1", "binaries": {"diff_operators": {"sha256": SHA_3}}, "preload_library": dict(preload)}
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
    rec_exec["conclusion"] = "success"
    meas, archive = _make_criterion_fixture(tmp_dir)
    verified_crit = qr.verify_criterion_paired_report(
        meas,
        expected_candidate_commit=CAND_SHA,
        expected_baseline_version="0.110.0",
        expected_baseline_commit=BASELINE_SHA,
        expected_shard_id="criterion-diff-operators",
        raw_archive_path=archive,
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
            "comparisons": [verified_crit],
            "diagnostic_warnings": verified_crit["diagnostic_warnings"],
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
        self.assertIn("scripts/qualification_recovery.py verify-cnpg", raw)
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
        self.assertIn("source-jobs-json", raw)
        self.assertIn("NO-GO: no original aggregate evidence", raw)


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
