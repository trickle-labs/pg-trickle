#!/usr/bin/env python3
"""Assemble, validate, and deterministically merge parallel release qualification artifacts."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tarfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))
if str(ROOT / "benchmarks/pgvector") not in sys.path:
    sys.path.insert(0, str(ROOT / "benchmarks/pgvector"))

import release_evidence  # noqa: E402
import release_qualification_plan as plan_mod  # noqa: E402
import run_release_centroid_cost as centroid_runner  # noqa: E402
import run_release_criterion as criterion_runner  # noqa: E402
import run_release_live_rag as live_rag_runner  # noqa: E402


BASELINE_QUALIFICATION_MIN_LOW = 368.0
BASELINE_QUALIFICATION_MIN_HIGH = 444.0
PRIMARY_TARGET_MINUTES = 120.0
STRETCH_TARGET_MIN_LOW = 60.0
STRETCH_TARGET_MIN_HIGH = 90.0


def file_reference(path: Path, *, workspace: Path = ROOT) -> dict[str, Any]:
    resolved = path.resolve()
    workspace = workspace.resolve()
    if not resolved.is_relative_to(workspace) or not resolved.is_file():
        raise ValueError(f"evidence file is missing or outside workspace: {path}")
    data = resolved.read_bytes()
    if not data:
        raise ValueError(f"evidence file is empty: {resolved.relative_to(workspace).as_posix()}")
    return {
        "path": resolved.relative_to(workspace).as_posix(),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def verify_file_reference(reference: Any, *, label: str, workspace: Path = ROOT) -> Path:
    if not isinstance(reference, dict) or not isinstance(reference.get("path"), str):
        raise ValueError(f"{label} has no valid path")
    workspace = workspace.resolve()
    path = (workspace / reference["path"]).resolve()
    if not path.is_relative_to(workspace) or not path.is_file():
        raise ValueError(f"{label} is missing or outside workspace: {reference['path']}")
    data = path.read_bytes()
    if (
        not data
        or reference.get("bytes") != len(data)
        or reference.get("sha256") != hashlib.sha256(data).hexdigest()
    ):
        raise ValueError(f"{label} is empty or has a mismatched size/digest: {reference['path']}")
    return path


def stage_downloaded_artifacts(
    artifacts_dir: Path,
    output_dir: Path,
    expected_artifacts: list[str],
) -> tuple[list[str], list[str], list[str]]:
    """Copy per-job artifact directories into output_dir while detecting missing, unexpected, or colliding files."""
    artifacts_dir = artifacts_dir.resolve()
    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    if not artifacts_dir.is_dir():
        return sorted(expected_artifacts), [], [f"artifacts directory does not exist: {artifacts_dir}"]

    observed_dirs = sorted(path for path in artifacts_dir.iterdir() if path.is_dir())
    observed_names = {path.name for path in observed_dirs}
    expected_set = set(expected_artifacts)
    missing = sorted(expected_set - observed_names)
    unexpected = sorted(observed_names - expected_set)

    collisions: list[str] = []
    written_by: dict[str, str] = {}
    for artifact_root in observed_dirs:
        artifact_name = artifact_root.name
        for source in sorted(artifact_root.rglob("*")):
            if source.is_symlink():
                collisions.append(f"artifact {artifact_name!r} contains disallowed symlink {source.relative_to(artifact_root).as_posix()!r}")
                continue
            if not source.is_file():
                continue
            relative = source.relative_to(artifact_root).as_posix()
            # Keep backward compatibility if unsafe-asan files were uploaded at artifact root.
            if artifact_name == "qualification-evidence-unsafe-asan" and not (
                relative.startswith("unsafe-asan/") or relative.startswith("timings/")
            ):
                relative = f"unsafe-asan/{relative}"
            if relative in written_by:
                collisions.append(
                    f"file collision on {relative!r} between artifacts {written_by[relative]!r} and {artifact_name!r}"
                )
                continue
            destination = (output_dir / relative).resolve()
            if not destination.is_relative_to(output_dir):
                collisions.append(f"artifact {artifact_name!r} attempts path traversal via {relative!r}")
                continue
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
            written_by[relative] = artifact_name
    return missing, unexpected, collisions


def _validate_common_shard(
    record: dict[str, Any],
    *,
    suite_spec: dict[str, Any],
    shard_spec: dict[str, Any],
    contract: dict[str, Any],
    candidate_commit: str,
    artifact_digest: str,
    artifact_identity: dict[str, Any] | None,
    payload_manifest: dict[str, Any] | None,
    workspace: Path,
) -> tuple[Path, Path]:
    suite_id = suite_spec["id"]
    shard_id = shard_spec["shard_id"]
    if record.get("suite_id") != suite_id:
        raise ValueError(f"shard {shard_id!r} belongs to wrong suite {record.get('suite_id')!r}")
    exec_shard = record.get("execution_shard")
    expected_exec_shard = {
        "suite_id": suite_id,
        "shard_id": shard_id,
        "index": shard_spec["index"],
        "count": shard_spec["count"],
        "selector": shard_spec["selector"],
    }
    if exec_shard != expected_exec_shard:
        raise ValueError(f"shard {shard_id!r} execution_shard metadata does not match the qualification plan")
    if record.get("candidate_commit") != candidate_commit:
        raise ValueError(f"shard {shard_id!r} belongs to a different candidate commit")
    if record.get("artifact_id") != suite_spec["artifact_id"] or record.get("platform") != "linux-amd64":
        raise ValueError(f"shard {shard_id!r} ran against the wrong artifact or platform")
    if record.get("artifact_digest") != artifact_digest:
        raise ValueError(f"shard {shard_id!r} artifact digest does not match the candidate package")
    if record.get("build_kind") != contract.get("build_kind", "exact-release"):
        raise ValueError(f"shard {shard_id!r} has the wrong build_kind")
    if record.get("feature_scope") != contract.get("feature_scope", "default-release"):
        raise ValueError(f"shard {shard_id!r} has the wrong feature_scope")
    if contract.get("candidate_identity", {}).get("required") and record.get("candidate_identity") != artifact_identity:
        raise ValueError(f"shard {shard_id!r} candidate_identity does not match the candidate artifact")
    if record.get("command_argv") != shard_spec["command_argv"]:
        raise ValueError(f"shard {shard_id!r} command_argv does not match the qualification plan")
    if record.get("suite_version") != suite_spec.get("suite_version"):
        raise ValueError(f"shard {shard_id!r} suite_version does not match the contract")
    if record.get("effective_workload") != suite_spec.get("workload"):
        raise ValueError(f"shard {shard_id!r} effective_workload does not match the contract")
    if record.get("status") != "passed":
        raise ValueError(f"shard {shard_id!r} did not pass (status={record.get('status')!r})")
    if record.get("retry_count") != 0:
        raise ValueError(f"shard {shard_id!r} recorded retries (retry_count={record.get('retry_count')!r})")
    attempts = record.get("attempts")
    if not isinstance(attempts, list) or len(attempts) != 1 or attempts[0].get("status") != "passed":
        raise ValueError(f"shard {shard_id!r} retained a non-passing or invalid attempt")
    verify_file_reference(attempts[0].get("log"), label=f"shard {shard_id} attempt log", workspace=workspace)
    log_path = verify_file_reference(record.get("log"), label=f"shard {shard_id} log", workspace=workspace)

    if suite_spec.get("runtime"):
        artifact_stub = {"sha256": artifact_digest, "payload_manifest": payload_manifest}
        expected_upgrade_case = "published-v0.109.0-upgrade"
        if suite_spec.get("runtime_payload_source") == "pgxn-source-build":
            expected_upgrade_case = f"published-v{release_evidence._expected_pgxn_upgrade_version(contract)}-upgrade"
        release_evidence.validate_installation(
            record,
            suite_spec,
            artifact_stub,
            contract.get("database_settings", {}),
            expected_upgrade_case=expected_upgrade_case,
        )
    if suite_spec.get("requires_postgresql"):
        pg_ver = record.get("postgresql_version")
        if not isinstance(pg_ver, str) or not pg_ver.startswith(f"{contract['postgresql_major']}."):
            raise ValueError(f"shard {shard_id!r} has invalid PostgreSQL version {pg_ver!r}")

    measurement_ev = record.get("measurement_evidence")
    measurement_path = verify_file_reference(
        measurement_ev, label=f"shard {shard_id} measurement", workspace=workspace
    )
    loaded_measurement = json.loads(measurement_path.read_text(encoding="utf-8"))
    if loaded_measurement != record.get("measurement"):
        raise ValueError(f"shard {shard_id!r} raw measurement differs from its structured result")
    if loaded_measurement.get("candidate_commit") != candidate_commit:
        raise ValueError(f"shard {shard_id!r} measurement belongs to a different candidate commit")
    if loaded_measurement.get("artifact_digest") != artifact_digest:
        raise ValueError(f"shard {shard_id!r} measurement artifact_digest does not match candidate")
    attachments = measurement_ev.get("attachments", [])
    if not isinstance(attachments, list):
        raise ValueError(f"shard {shard_id!r} has invalid measurement attachments")
    for attachment in attachments:
        verify_file_reference(
            attachment, label=f"shard {shard_id} raw attachment", workspace=workspace
        )
    return log_path, measurement_path


def _merge_live_rag_measurements(
    ordered_shards: list[tuple[dict[str, Any], dict[str, Any], Path, Path]],
    *,
    canonical_measurement_path: Path,
    candidate_commit: str,
    artifact_digest: str,
    postgres_version: str,
    workspace: Path,
) -> tuple[dict[str, Any], int]:
    cases_by_key: dict[tuple[int, int], dict[str, Any]] = {}
    evidence_paths: list[Path] = []
    shard_summaries: list[dict[str, Any]] = []

    for shard_spec, record, log_path, _ in ordered_shards:
        shard_id = shard_spec["shard_id"]
        measurement = record["measurement"]
        if measurement.get("status") != "complete":
            raise ValueError(f"live-rag-100k shard {shard_id!r} measurement did not complete")
        if measurement.get("shard_id") != shard_id:
            raise ValueError(f"live-rag-100k shard {shard_id!r} measurement shard_id mismatch")
        if measurement.get("postgresql_version") != postgres_version:
            raise ValueError(f"live-rag-100k shard {shard_id!r} PostgreSQL version mismatch")
        expected_pairs = {(int(r), int(d)) for r, d in shard_spec["selector"]["cases"]}
        shard_cases = measurement.get("cases")
        if not isinstance(shard_cases, list) or not shard_cases:
            raise ValueError(f"live-rag-100k shard {shard_id!r} recorded zero cases")
        observed_pairs: set[tuple[int, int]] = set()
        for case in shard_cases:
            if not isinstance(case, dict):
                raise ValueError(f"live-rag-100k shard {shard_id!r} contains an invalid case record")
            if case.get("candidate_commit") != candidate_commit or case.get("package_sha256") != artifact_digest:
                raise ValueError(f"live-rag-100k shard {shard_id!r} case is bound to a different candidate")
            key = (int(case["rows"]), int(case["dimensions"]))
            if key in observed_pairs or key in cases_by_key:
                raise ValueError(f"live-rag-100k duplicate case {key!r} in shard {shard_id!r}")
            observed_pairs.add(key)
            cases_by_key[key] = case
        if observed_pairs != expected_pairs:
            raise ValueError(
                f"live-rag-100k shard {shard_id!r} cases {sorted(observed_pairs)} != assigned {sorted(expected_pairs)}"
            )
        for rel in measurement.get("raw_evidence_files", []):
            path = (workspace / rel).resolve()
            if not path.is_relative_to(workspace) or not path.is_file():
                raise ValueError(f"live-rag-100k shard {shard_id!r} raw evidence file missing: {rel!r}")
            evidence_paths.append(path)
        evidence_paths.append(log_path)
        shard_summaries.append(
            {
                "shard_id": shard_id,
                "index": shard_spec["index"],
                "count": shard_spec["count"],
                "cases": shard_spec["selector"]["cases"],
                "log": record["log"],
                "started_at_utc": record.get("started_at_utc"),
                "completed_at_utc": record.get("completed_at_utc"),
                "duration_seconds": record.get("duration_seconds"),
            }
        )

    expected_all = list(plan_mod.LIVE_RAG_CASES)
    if set(cases_by_key) != set(expected_all):
        raise ValueError(
            "live-rag-100k merged cases do not match the declared matrix: "
            f"missing={sorted(set(expected_all) - set(cases_by_key))}, "
            f"unexpected={sorted(set(cases_by_key) - set(expected_all))}"
        )

    ordered_cases = [cases_by_key[key] for key in expected_all]
    merged: dict[str, Any] = {
        "status": "complete",
        "rows": list(plan_mod.LIVE_RAG_ROWS),
        "dimensions": list(plan_mod.LIVE_RAG_DIMENSIONS),
        "cases": ordered_cases,
        "raw_evidence_files": [],
        "candidate_commit": candidate_commit,
        "artifact_digest": artifact_digest,
        "package_sha256": artifact_digest,
        "postgresql_version": postgres_version,
        "workload": "10,000/100,000-document mixed update/insert/delete corpus, 384/768/1536 dimensions",
        "merged_shards": shard_summaries,
    }
    previous_root = live_rag_runner.ROOT
    live_rag_runner.ROOT = workspace
    try:
        live_rag_runner.write_report_artifacts(canonical_measurement_path, merged, evidence_paths)
    finally:
        live_rag_runner.ROOT = previous_root
    return merged, len(ordered_cases)


def _merge_centroid_cost_measurements(
    ordered_shards: list[tuple[dict[str, Any], dict[str, Any], Path, Path]],
    *,
    canonical_measurement_path: Path,
    candidate_commit: str,
    artifact_digest: str,
    postgres_version: str,
    workspace: Path,
) -> tuple[dict[str, Any], int]:
    cases_by_key: dict[tuple[int, int, str, bool], dict[str, Any]] = {}
    raw_evidence: set[str] = set()
    pgvector_versions: set[str] = set()
    shard_summaries: list[dict[str, Any]] = []

    for shard_spec, record, log_path, _ in ordered_shards:
        shard_id = shard_spec["shard_id"]
        measurement = record["measurement"]
        if measurement.get("status") != "complete":
            raise ValueError(f"centroid-cost-matrix shard {shard_id!r} measurement did not complete")
        if measurement.get("shard_id") != shard_id:
            raise ValueError(f"centroid-cost-matrix shard {shard_id!r} measurement shard_id mismatch")
        if measurement.get("postgresql_version") != postgres_version:
            raise ValueError(f"centroid-cost-matrix shard {shard_id!r} PostgreSQL version mismatch")
        if measurement.get("rows") != 5000 or measurement.get("warmup_rounds") != 3 or measurement.get("measured_rounds") != 20:
            raise ValueError(f"centroid-cost-matrix shard {shard_id!r} parameters drifted from frozen contract")
        if measurement.get("pgvector_version"):
            pgvector_versions.add(str(measurement["pgvector_version"]))
        selector = shard_spec["selector"]
        expected_keys = {
            (int(dim), int(rew), str(mode["cache_mode"]), bool(mode["concurrent_writer"]))
            for dim in selector["dimensions"]
            for rew in selector["rewrites"]
            for mode in selector["modes"]
        }
        shard_cases = measurement.get("cases")
        if not isinstance(shard_cases, list) or not shard_cases:
            raise ValueError(f"centroid-cost-matrix shard {shard_id!r} recorded zero cases")
        observed_keys: set[tuple[int, int, str, bool]] = set()
        for case in shard_cases:
            if not isinstance(case, dict):
                raise ValueError(f"centroid-cost-matrix shard {shard_id!r} contains an invalid case")
            key = (
                int(case["dimensions"]),
                int(case["changed_rows_per_round"]),
                str(case["cache_mode"]),
                bool(case["concurrent_writer"]),
            )
            report = case.get("measurement")
            centroid_runner.validate_measurement(report, *key)
            if (
                case.get("rows") != centroid_runner.ROWS
                or report.get("pgvector") != measurement.get("pgvector_version")
                or not isinstance(report.get("postgres"), str)
                or not re.match(rf"^PostgreSQL {re.escape(postgres_version)}(?:\s|$)", report["postgres"])
            ):
                raise ValueError(f"centroid-cost-matrix shard {shard_id!r} case metadata mismatch")
            if key in observed_keys or key in cases_by_key:
                raise ValueError(f"centroid-cost-matrix duplicate case {key!r} in shard {shard_id!r}")
            observed_keys.add(key)
            cases_by_key[key] = case
        if observed_keys != expected_keys:
            raise ValueError(
                f"centroid-cost-matrix shard {shard_id!r} cases {sorted(observed_keys)} != assigned {sorted(expected_keys)}"
            )
        for rel in measurement.get("raw_evidence_files", []):
            path = (workspace / rel).resolve()
            if not path.is_relative_to(workspace) or not path.is_file():
                raise ValueError(f"centroid-cost-matrix shard {shard_id!r} raw evidence file missing: {rel!r}")
            raw_evidence.add(path.relative_to(workspace).as_posix())
        raw_evidence.add(log_path.relative_to(workspace).as_posix())
        shard_summaries.append(
            {
                "shard_id": shard_id,
                "index": shard_spec["index"],
                "count": shard_spec["count"],
                "selector": selector,
                "log": record["log"],
                "started_at_utc": record.get("started_at_utc"),
                "completed_at_utc": record.get("completed_at_utc"),
                "duration_seconds": record.get("duration_seconds"),
            }
        )

    if len(pgvector_versions) != 1:
        raise ValueError(f"centroid-cost-matrix shards disagreed on pgvector_version: {sorted(pgvector_versions)}")

    canonical_order = [
        (dimensions, changed_rows, cache_mode, concurrent_writer)
        for dimensions in plan_mod.CENTROID_DIMENSIONS
        for changed_rows in plan_mod.CENTROID_REWRITES
        for cache_mode, concurrent_writer in plan_mod.CENTROID_MODES
    ]
    if set(cases_by_key) != set(canonical_order):
        raise ValueError(
            "centroid-cost-matrix merged cases do not match the declared 18-case matrix: "
            f"missing={sorted(set(canonical_order) - set(cases_by_key))}, "
            f"unexpected={sorted(set(cases_by_key) - set(canonical_order))}"
        )

    ordered_cases = [cases_by_key[key] for key in canonical_order]
    merged: dict[str, Any] = {
        "status": "complete",
        "pgvector_version": pgvector_versions.pop(),
        "rows": 5000,
        "dimensions": list(plan_mod.CENTROID_DIMENSIONS),
        "warmup_rounds": 3,
        "measured_rounds": 20,
        "modes": [
            {"cache_mode": cache_mode, "concurrent_writer": concurrent_writer}
            for cache_mode, concurrent_writer in plan_mod.CENTROID_MODES
        ],
        "workloads": ordered_cases,
        "cases": ordered_cases,
        "raw_evidence_files": sorted(raw_evidence),
        "candidate_commit": candidate_commit,
        "artifact_digest": artifact_digest,
        "artifact_sha256": artifact_digest,
        "postgresql_version": postgres_version,
        "workload": "5,000-row centroid comparison across 384/768/1536 dimensions, four group shapes, warmups, repeated one-row and group-scale rewrites, warm/cold cache, and a controlled writer-lock case",
        "merged_shards": shard_summaries,
    }
    canonical_measurement_path.parent.mkdir(parents=True, exist_ok=True)
    canonical_measurement_path.write_text(json.dumps(merged, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return merged, len(ordered_cases)


def _criterion_archive_json(archive: tarfile.TarFile, members: dict[str, tarfile.TarInfo], name: str) -> Any:
    member = members.get(name)
    if member is None or not member.isfile() or member.size > 8 * 1024 * 1024:
        raise ValueError(f"Criterion raw archive is missing or has an invalid JSON member: {name}")
    stream = archive.extractfile(member)
    if stream is None:
        raise ValueError(f"Criterion raw archive member cannot be read: {name}")
    try:
        return json.loads(stream.read())
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"Criterion raw archive has malformed JSON: {name}") from error


def _verify_criterion_archive(
    archive_path: Path,
    measurement: dict[str, Any],
    *,
    baseline_build: dict[str, Any],
    candidate_build: dict[str, Any],
) -> None:
    try:
        with tarfile.open(fileobj=io.BytesIO(archive_path.read_bytes()), mode="r:gz") as archive:
            archive_members = archive.getmembers()
            names = [member.name for member in archive_members]
            if len(names) != len(set(names)) or any(name.startswith("/") or ".." in Path(name).parts for name in names):
                raise ValueError("Criterion raw archive has duplicate or unsafe member paths")
            members = {member.name: member for member in archive_members}
            environment = measurement["provenance"]["environment"]
            if _criterion_archive_json(archive, members, "environment.json") != environment:
                raise ValueError("Criterion raw archive environment does not match provenance")
            expected_builds = {"baseline": baseline_build, "candidate": candidate_build}
            if _criterion_archive_json(archive, members, "builds.json") != expected_builds:
                raise ValueError("Criterion raw archive build manifests do not match provenance")

            samples = measurement["samples"]
            for sample in samples:
                order = sample["order"]
                side = sample["side"]
                prefix = f"runs/{order:02d}-{side}/criterion/"
                estimates: dict[str, float] = {}
                for name, member in members.items():
                    if not name.startswith(prefix) or not name.endswith("/new/estimates.json"):
                        continue
                    label = "/".join(name[len(prefix) :].split("/")[:-2])
                    estimate_data = _criterion_archive_json(archive, members, name)
                    mean = estimate_data.get("mean") if isinstance(estimate_data, dict) else None
                    value = mean.get("estimate", mean.get("point_estimate")) if isinstance(mean, dict) else None
                    if (
                        not label
                        or isinstance(value, bool)
                        or not isinstance(value, (int, float))
                        or not math.isfinite(value)
                        or value <= 0
                        or label in estimates
                    ):
                        raise ValueError(f"Criterion raw archive has an invalid estimate: {name}")
                    estimates[label] = float(value)
                if not estimates or estimates != sample.get("estimates"):
                    raise ValueError(
                        f"Criterion raw archive estimates do not match measurement sample {order}"
                    )
                run_metadata = _criterion_archive_json(archive, members, f"runs/{order:02d}-{side}/run.json")
                sample_metadata = {key: value for key, value in sample.items() if key != "estimates"}
                side_build = baseline_build if side == "baseline" else candidate_build
                run_build = _criterion_archive_json(archive, members, f"runs/{order:02d}-{side}/build.json")
                if run_metadata != sample_metadata or run_build != side_build:
                    raise ValueError(f"Criterion raw archive metadata does not match measurement sample {order}")
    except (OSError, tarfile.TarError) as error:
        raise ValueError("Criterion raw evidence is not a readable gzip tar archive") from error

    recomputed = criterion_runner.compare_paired_estimates(
        samples,
        threshold=float(measurement["threshold_fraction"]),
        minimum_delta_ns=float(measurement["minimum_absolute_delta_ns"]),
        execution_order=tuple(measurement["execution_order"]),
    )
    warnings = measurement.get("diagnostic_warnings")
    if not isinstance(warnings, list) or any(
        not isinstance(warning, dict)
        or set(warning) != {"code", "benchmark", "pairs"}
        or warning.get("code") != "material_pair_outliers_below_median_gate"
        or not isinstance(warning.get("benchmark"), str)
        or not warning["benchmark"]
        or not isinstance(warning.get("pairs"), list)
        or not warning["pairs"]
        or any(type(pair) is not int or pair not in (1, 2, 3) for pair in warning["pairs"])
        or warning["pairs"] != sorted(set(warning["pairs"]))
        for warning in warnings
    ):
        raise ValueError("Criterion diagnostic warnings are missing or malformed")
    for key in (
        "status",
        "benchmarks",
        "candidate_only_benchmarks",
        "compared_benchmarks",
        "diagnostic_warnings",
    ):
        if measurement.get(key) != recomputed.get(key):
            raise ValueError(f"Criterion structured comparison does not match raw estimates ({key})")


def _merge_criterion_measurements(
    ordered_shards: list[tuple[dict[str, Any], dict[str, Any], Path, Path]],
    *,
    contract: dict[str, Any],
    canonical_measurement_path: Path,
    candidate_commit: str,
    artifact_digest: str,
    workspace: Path,
) -> tuple[dict[str, Any], int]:
    criterion_budget = next(
        item for item in contract["performance_budgets"] if item["id"] == "criterion-regression"
    )
    expected_floor = float(criterion_budget["minimum_absolute_delta_ns"])
    expected_threshold_pct = float(criterion_budget["threshold"])
    expected_baseline = max(
        contract.get("source_versions", []),
        key=lambda version: tuple(map(int, version.split("."))),
    )

    benchmarks_by_label: dict[str, dict[str, Any]] = {}
    subfloor_by_label: dict[str, dict[str, Any]] = {}
    raw_evidence: set[str] = set()
    diagnostic_warnings: list[dict[str, Any]] = []
    executed_benches: set[str] = set()
    shard_summaries: list[dict[str, Any]] = []

    for shard_spec, record, log_path, _ in ordered_shards:
        shard_id = shard_spec["shard_id"]
        measurement = record["measurement"]
        if measurement.get("kind") != "criterion":
            raise ValueError(f"criterion-regression shard {shard_id!r} has wrong measurement kind")
        if measurement.get("status") != "pass":
            raise ValueError(
                f"criterion-regression shard {shard_id!r} status is {measurement.get('status')!r}; only pass is acceptable"
            )
        diagnostic_warnings.extend(
            {"shard_id": shard_id, **warning}
            for warning in measurement.get("diagnostic_warnings", [])
        )
        if measurement.get("shard_id") != shard_id:
            raise ValueError(f"criterion-regression shard {shard_id!r} measurement shard_id mismatch")
        if measurement.get("baseline_version") != expected_baseline:
            raise ValueError(
                f"criterion-regression shard {shard_id!r} baseline {measurement.get('baseline_version')!r} != {expected_baseline!r}"
            )
        if float(measurement.get("minimum_absolute_delta_ns", -1.0)) != expected_floor:
            raise ValueError(f"criterion-regression shard {shard_id!r} materiality floor drifted")
        if float(measurement.get("threshold_fraction", -1.0)) * 100 != expected_threshold_pct:
            raise ValueError(f"criterion-regression shard {shard_id!r} relative threshold drifted")
        if (
            measurement.get("paired_repetitions") != 3
            or measurement.get("execution_order_strategy") != criterion_runner.PAIRED_ORDER_STRATEGY
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} paired protocol drifted")
        criterion_settings = measurement.get("criterion_settings")
        if (
            not isinstance(criterion_settings, dict)
            or any(
                type(criterion_settings.get(field)) is not int
                for field in ("sample_size", "measurement_time_seconds", "warm_up_seconds")
            )
            or criterion_settings
            != {
                "sample_size": 100,
                "measurement_time_seconds": 5,
                "warm_up_seconds": 1,
                "execution_context": "shared-per-shard-binary-working-directory-and-preload-path",
            }
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} Criterion sampling settings are missing or mismatched")
        provenance = measurement.get("provenance")
        if not isinstance(provenance, dict) or provenance.get("schema_version") != 1:
            raise ValueError(f"criterion-regression shard {shard_id!r} has missing provenance")
        baseline_provenance = provenance.get("baseline")
        candidate_provenance = provenance.get("candidate")
        environment = provenance.get("environment")
        if (
            not isinstance(baseline_provenance, dict)
            or baseline_provenance.get("release_version") != expected_baseline
            or baseline_provenance.get("ref") != f"v{expected_baseline}"
            or not isinstance(baseline_provenance.get("commit"), str)
            or not isinstance(candidate_provenance, dict)
            or candidate_provenance.get("commit") != candidate_commit
            or not isinstance(environment, dict)
            or not isinstance(environment.get("runner"), dict)
            or not isinstance(environment.get("host"), dict)
            or not isinstance(environment.get("toolchain"), dict)
            or not isinstance(environment.get("build"), dict)
            or not isinstance(environment.get("workflow"), dict)
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} provenance identities are incomplete or mismatched")
        runner = environment["runner"]
        host = environment["host"]
        target = environment["build"].get("target")
        if (
            runner.get("os") != "Linux"
            or str(runner.get("architecture", "")).lower() not in {"x64", "amd64"}
            or str(host.get("architecture", "")).lower() not in {"x86_64", "amd64"}
            or not isinstance(target, str)
            or not target.startswith("x86_64-")
            or "-linux-" not in target
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} must use a native Linux/AMD64 runner")
        topology = host.get("topology")
        measurement_cpu_id = topology.get("measurement_cpu_id") if isinstance(topology, dict) else None
        available_cpu_ids = topology.get("available_cpu_ids") if isinstance(topology, dict) else None
        if (
            type(measurement_cpu_id) is not int
            or measurement_cpu_id < 0
            or not isinstance(available_cpu_ids, list)
            or not any(type(cpu_id) is int and cpu_id == measurement_cpu_id for cpu_id in available_cpu_ids)
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} measurement CPU affinity is missing or invalid")
        run_id = environment["workflow"].get("run_id")
        if run_id is not None and not isinstance(run_id, str):
            raise ValueError(f"criterion-regression shard {shard_id!r} workflow run ID is malformed")
        expected_order_seed = criterion_runner.paired_order_seed(run_id, shard_id)
        if type(measurement.get("execution_order_seed")) is not int or measurement["execution_order_seed"] != expected_order_seed:
            raise ValueError(f"criterion-regression shard {shard_id!r} execution-order seed is missing or mismatched")
        sample_sides = list(criterion_runner.paired_order_for_seed(expected_order_seed))
        if measurement.get("execution_order") != sample_sides:
            raise ValueError(f"criterion-regression shard {shard_id!r} execution order does not match its seed")
        samples = measurement.get("samples")
        if (
            not isinstance(samples, list)
            or len(samples) != len(sample_sides)
            or [sample.get("side") for sample in samples if isinstance(sample, dict)] != sample_sides
            or [sample.get("order") for sample in samples if isinstance(sample, dict)] != list(range(1, 7))
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} sample order is incomplete or mismatched")
        for sample, side in zip(samples, sample_sides, strict=True):
            if type(sample.get("measurement_cpu_id")) is not int or sample["measurement_cpu_id"] != measurement_cpu_id:
                raise ValueError(f"criterion-regression shard {shard_id!r} sample measurement CPU affinity is mismatched")
            expected_commit = candidate_commit if side == "candidate" else baseline_provenance["commit"]
            if sample.get("source_commit") != expected_commit:
                raise ValueError(f"criterion-regression shard {shard_id!r} sample source commit is mismatched")
        for side, source in (("baseline", baseline_provenance), ("candidate", candidate_provenance)):
            builds = source.get("builds")
            if not isinstance(builds, dict) or not isinstance(builds.get("binaries"), dict):
                raise ValueError(f"criterion-regression shard {shard_id!r} {side} build identity is missing")
            if set(builds["binaries"]) != set(shard_spec["selector"]["benches"]):
                raise ValueError(f"criterion-regression shard {shard_id!r} {side} binary inventory is incomplete")
            preload = builds.get("preload_library")
            if (
                not isinstance(preload, dict)
                or not isinstance(preload.get("path"), str)
                or not preload["path"]
                or isinstance(preload.get("size_bytes"), bool)
                or not isinstance(preload.get("size_bytes"), int)
                or preload["size_bytes"] <= 0
                or not isinstance(preload.get("sha256"), str)
                or re.fullmatch(r"[0-9a-f]{64}", preload["sha256"]) is None
            ):
                raise ValueError(f"criterion-regression shard {shard_id!r} {side} preload library identity is missing or malformed")
        baseline_preload = baseline_provenance["builds"]["preload_library"]
        candidate_preload = candidate_provenance["builds"]["preload_library"]
        if any(baseline_preload[field] != candidate_preload[field] for field in ("size_bytes", "sha256")):
            raise ValueError(f"criterion-regression shard {shard_id!r} baseline and candidate preload libraries differ")
        baseline_criterion = baseline_provenance["builds"].get("criterion_version")
        candidate_criterion = candidate_provenance["builds"].get("criterion_version")
        if (
            not isinstance(baseline_criterion, str)
            or baseline_criterion != candidate_criterion
            or environment["toolchain"].get("criterion_version") != candidate_criterion
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} used mismatched Criterion versions")
        shard_benches = measurement.get("benches")
        if shard_benches != shard_spec["selector"]["benches"]:
            raise ValueError(
                f"criterion-regression shard {shard_id!r} benches {shard_benches!r} != assigned {shard_spec['selector']['benches']!r}"
            )
        executed_benches.update(shard_benches)
        benchmarks = measurement.get("benchmarks")
        if not isinstance(benchmarks, list) or not benchmarks:
            raise ValueError(f"criterion-regression shard {shard_id!r} compared zero benchmarks")
        plan_mod.validate_criterion_count(contract, shard_id, len(benchmarks))
        if measurement.get("compared_benchmarks") != len(benchmarks):
            raise ValueError(f"criterion-regression shard {shard_id!r} compared_benchmarks count mismatch")
        for item in benchmarks:
            if not isinstance(item, dict) or not isinstance(item.get("label"), str):
                raise ValueError(f"criterion-regression shard {shard_id!r} has invalid benchmark entry")
            label = item["label"]
            if item.get("status") != "pass" or len(item.get("pairs", [])) != 3:
                raise ValueError(f"criterion-regression shard {shard_id!r} benchmark {label!r} has non-passing or incomplete pairs")
            if label in benchmarks_by_label:
                raise ValueError(f"criterion-regression duplicate benchmark label {label!r} across shards")
            delta_ns = item.get("delta_ns")
            regression_pct = item.get("regression_pct")
            if (
                not isinstance(delta_ns, (int, float))
                or not math.isfinite(delta_ns)
                or not isinstance(regression_pct, (int, float))
                or not math.isfinite(regression_pct)
            ):
                raise ValueError(f"criterion-regression shard {shard_id!r} benchmark {label!r} has invalid metrics")
            if delta_ns >= expected_floor and regression_pct > expected_threshold_pct:
                raise ValueError(
                    f"criterion-regression shard {shard_id!r} benchmark {label!r} regressed by "
                    f"{regression_pct:.2f}% (threshold {expected_threshold_pct:.2f}%)"
                )
            benchmarks_by_label[label] = item
        for item in measurement.get("subfloor_regressions", []):
            if not isinstance(item, dict) or not isinstance(item.get("label"), str):
                raise ValueError(f"criterion-regression shard {shard_id!r} has invalid subfloor entry")
            subfloor_by_label[item["label"]] = item
        for rel in measurement.get("raw_evidence_files", []):
            path = (workspace / rel).resolve()
            if not path.is_relative_to(workspace) or not path.is_file():
                raise ValueError(f"criterion-regression shard {shard_id!r} raw evidence file missing: {rel!r}")
            raw_evidence.add(path.relative_to(workspace).as_posix())
        raw_records = measurement.get("raw_evidence")
        raw_files = measurement.get("raw_evidence_files")
        if (
            not isinstance(raw_files, list)
            or len(raw_files) != 1
            or not isinstance(raw_records, list)
            or len(raw_records) != 1
            or not isinstance(raw_records[0], dict)
            or raw_records[0].get("path") != raw_files[0]
        ):
            raise ValueError(f"criterion-regression shard {shard_id!r} must have one checksummed raw archive")
        for raw_record in raw_records:
            if not isinstance(raw_record, dict) or raw_record.get("path") not in raw_files:
                raise ValueError(f"criterion-regression shard {shard_id!r} has invalid raw evidence record")
            path = (workspace / raw_record["path"]).resolve()
            data = path.read_bytes()
            if len(data) != raw_record.get("size_bytes") or hashlib.sha256(data).hexdigest() != raw_record.get("sha256"):
                raise ValueError(f"criterion-regression shard {shard_id!r} raw evidence digest mismatch")
            _verify_criterion_archive(
                path,
                measurement,
                baseline_build=baseline_provenance["builds"],
                candidate_build=candidate_provenance["builds"],
            )
        raw_evidence.add(log_path.relative_to(workspace).as_posix())
        shard_summaries.append(
            {
                "shard_id": shard_id,
                "index": shard_spec["index"],
                "count": shard_spec["count"],
                "benches": shard_benches,
                "compared_benchmarks": len(benchmarks),
                "log": record["log"],
                "started_at_utc": record.get("started_at_utc"),
                "completed_at_utc": record.get("completed_at_utc"),
                "duration_seconds": record.get("duration_seconds"),
                "provenance": provenance,
            }
        )

    if executed_benches != set(plan_mod.CRITERION_BENCHES):
        raise ValueError(
            f"criterion-regression shards missed bench targets: executed={sorted(executed_benches)}, "
            f"expected={sorted(plan_mod.CRITERION_BENCHES)}"
        )

    ordered_benchmarks = [benchmarks_by_label[label] for label in sorted(benchmarks_by_label)]
    ordered_subfloor = [subfloor_by_label[label] for label in sorted(subfloor_by_label)]
    material_changes = [
        item["regression_pct"] for item in ordered_benchmarks if item["delta_ns"] >= expected_floor
    ]
    merged: dict[str, Any] = {
        "kind": "criterion",
        "status": "pass",
        "threshold_fraction": expected_threshold_pct / 100,
        "paired_repetitions": 3,
        "baseline_version": expected_baseline,
        "compared_benchmarks": len(ordered_benchmarks),
        "minimum_absolute_delta_ns": expected_floor,
        "maximum_mean_regression_pct": max([0.0, *material_changes]),
        "maximum_raw_mean_regression_pct": max(
            [0.0, *(pair["regression_pct"] for item in ordered_benchmarks for pair in item["pairs"])]
        ),
        "subfloor_regressions": ordered_subfloor,
        "benchmarks": ordered_benchmarks,
        "diagnostic_warnings": diagnostic_warnings,
        "provenance_by_shard": [item["provenance"] for item in shard_summaries],
        "candidate_only_benchmarks": sorted(
            {label for _, record, _, _ in ordered_shards for label in record["measurement"].get("candidate_only_benchmarks", [])}
        ),
        "raw_evidence_files": sorted(raw_evidence),
        "candidate_commit": candidate_commit,
        "artifact_digest": artifact_digest,
        "postgresql_version": None,
        "merged_shards": shard_summaries,
    }
    canonical_measurement_path.parent.mkdir(parents=True, exist_ok=True)
    canonical_measurement_path.write_text(json.dumps(merged, indent=2) + "\n", encoding="utf-8")
    return merged, len(ordered_benchmarks)


def merge_sharded_suite(
    suite_id: str,
    *,
    contract: dict[str, Any],
    output_dir: Path,
    candidate_commit: str,
    artifact_digest: str,
    artifact_identity: dict[str, Any] | None,
    payload_manifest: dict[str, Any] | None,
    workspace: Path = ROOT,
) -> Path:
    """Deterministically validate and merge all execution shards for one sharded suite."""
    workspace = workspace.resolve()
    output_dir = output_dir.resolve()
    suite_spec = next(item for item in contract["required_suites"] if item["id"] == suite_id)
    expected_shards = plan_mod.get_suite_shards(suite_id)
    if not expected_shards:
        raise ValueError(f"suite {suite_id!r} is not configured as a sharded suite")

    # Refuse ambiguity if an unsharded suite result already exists alongside shards.
    canonical_result_path = output_dir / "results" / f"{suite_id}.json"
    if canonical_result_path.exists():
        raise ValueError(
            f"duplicate suite result for sharded suite {suite_id!r}: {canonical_result_path} already exists"
        )

    shard_dir = output_dir / "shards" / suite_id
    if not shard_dir.is_dir():
        raise ValueError(f"sharded suite {suite_id!r} has no shard results directory: {shard_dir}")
    shard_files = sorted(
        path
        for path in shard_dir.glob("*.json")
        if not path.name.endswith(".installation.json")
    )
    if not shard_files:
        raise ValueError(f"sharded suite {suite_id!r} produced zero shard result records")

    expected_by_id = {item["shard_id"]: item for item in expected_shards}
    observed_records: dict[str, dict[str, Any]] = {}
    for path in shard_files:
        record = json.loads(path.read_text(encoding="utf-8"))
        exec_shard = record.get("execution_shard")
        shard_id = exec_shard.get("shard_id") if isinstance(exec_shard, dict) else None
        if not isinstance(shard_id, str) or shard_id not in expected_by_id:
            raise ValueError(f"unexpected shard result {shard_id!r} in {path.name} for suite {suite_id!r}")
        if shard_id in observed_records:
            raise ValueError(f"duplicate shard result {shard_id!r} for suite {suite_id!r}")
        observed_records[shard_id] = record

    missing = sorted(set(expected_by_id) - set(observed_records))
    if missing:
        raise ValueError(f"sharded suite {suite_id!r} is missing required shards: {missing}")

    ordered_shards: list[tuple[dict[str, Any], dict[str, Any], Path, Path]] = []
    postgres_versions: set[str] = set()
    installation_observations: list[dict[str, Any]] = []
    server_configuration: list[dict[str, Any]] = []
    start_times: list[str] = []
    end_times: list[str] = []
    total_duration = 0.0

    for shard_spec in sorted(expected_shards, key=lambda item: item["index"]):
        record = observed_records[shard_spec["shard_id"]]
        log_path, measurement_path = _validate_common_shard(
            record,
            suite_spec=suite_spec,
            shard_spec=shard_spec,
            contract=contract,
            candidate_commit=candidate_commit,
            artifact_digest=artifact_digest,
            artifact_identity=artifact_identity,
            payload_manifest=payload_manifest,
            workspace=workspace,
        )
        ordered_shards.append((shard_spec, record, log_path, measurement_path))
        if suite_spec.get("requires_postgresql"):
            postgres_versions.add(str(record["postgresql_version"]))
        installation_observations.extend(record.get("installation_observations", []))
        server_configuration.extend(record.get("server_configuration", []))
        if isinstance(record.get("started_at_utc"), str):
            start_times.append(record["started_at_utc"])
        if isinstance(record.get("completed_at_utc"), str):
            end_times.append(record["completed_at_utc"])
        if isinstance(record.get("duration_seconds"), (int, float)):
            total_duration += float(record["duration_seconds"])

    postgres_version: str | None = None
    if suite_spec.get("requires_postgresql"):
        if len(postgres_versions) != 1:
            raise ValueError(
                f"sharded suite {suite_id!r} shards ran on different PostgreSQL versions: {sorted(postgres_versions)}"
            )
        postgres_version = postgres_versions.pop()

    canonical_measurement_path = (workspace / suite_spec["measurement_file"]).resolve()
    if suite_id == "live-rag-100k":
        assert postgres_version is not None
        merged_measurement, executed_tests = _merge_live_rag_measurements(
            ordered_shards,
            canonical_measurement_path=canonical_measurement_path,
            candidate_commit=candidate_commit,
            artifact_digest=artifact_digest,
            postgres_version=postgres_version,
            workspace=workspace,
        )
    elif suite_id == "centroid-cost-matrix":
        assert postgres_version is not None
        merged_measurement, executed_tests = _merge_centroid_cost_measurements(
            ordered_shards,
            canonical_measurement_path=canonical_measurement_path,
            candidate_commit=candidate_commit,
            artifact_digest=artifact_digest,
            postgres_version=postgres_version,
            workspace=workspace,
        )
    elif suite_id == "criterion-regression":
        merged_measurement, executed_tests = _merge_criterion_measurements(
            ordered_shards,
            contract=contract,
            canonical_measurement_path=canonical_measurement_path,
            candidate_commit=candidate_commit,
            artifact_digest=artifact_digest,
            workspace=workspace,
        )
    else:
        raise ValueError(f"no deterministic merger defined for sharded suite {suite_id!r}")

    # Combine shard logs deterministically into the canonical suite log.
    combined_log_path = output_dir / "logs" / f"{suite_id}.log"
    combined_log_path.parent.mkdir(parents=True, exist_ok=True)
    log_chunks: list[str] = []
    for shard_spec, _, log_path, _ in ordered_shards:
        header = (
            f"=== Merged shard {shard_spec['index']}/{shard_spec['count']}: "
            f"{shard_spec['shard_id']} ({log_path.relative_to(workspace).as_posix()}) ===\n"
        )
        log_chunks.append(header + log_path.read_text(encoding="utf-8", errors="replace").rstrip("\n") + "\n")
    combined_log_path.write_text("\n".join(log_chunks), encoding="utf-8")
    combined_log_ref = file_reference(combined_log_path, workspace=workspace)

    measurement_ref = file_reference(canonical_measurement_path, workspace=workspace)
    attachments = [
        file_reference((workspace / rel), workspace=workspace)
        for rel in merged_measurement.get("raw_evidence_files", [])
    ]
    measurement_evidence = {**measurement_ref, "attachments": attachments}

    first_record = ordered_shards[0][1]
    canonical_record: dict[str, Any] = {
        "suite_id": suite_id,
        "candidate_commit": candidate_commit,
        "artifact_id": suite_spec["artifact_id"],
        "artifact_digest": artifact_digest,
        "platform": first_record["platform"],
        "candidate_identity": artifact_identity,
        "build_kind": contract.get("build_kind", "exact-release"),
        "feature_scope": contract.get("feature_scope", "default-release"),
        "postgresql_version": postgres_version,
        "suite_version": suite_spec["suite_version"],
        "command": suite_spec["command"],
        "command_argv": suite_spec["command_argv"],
        "effective_workload": suite_spec["workload"],
        "executed_tests": executed_tests,
        "skipped_tests": 0,
        "selected_cases": suite_spec.get("required_cases", []),
        "observed_cases": [],
        "shard": suite_spec.get("shard", {"id": suite_id, "index": 1, "count": 1}),
        "attempts": [
            {
                "attempt": 1,
                "status": "passed",
                "exit_code": 0,
                "log": combined_log_ref,
                "cases": [],
            }
        ],
        "retry_count": 0,
        "candidate_payload": first_record["candidate_payload"],
        "installation_observations": installation_observations,
        "server_configuration": server_configuration,
        "status": "passed",
        "log": combined_log_ref,
        "measurement": merged_measurement,
        "measurement_evidence": measurement_evidence,
        "merged_shards": merged_measurement["merged_shards"],
    }
    if start_times:
        canonical_record["started_at_utc"] = min(start_times)
    if end_times:
        canonical_record["completed_at_utc"] = max(end_times)
    canonical_record["duration_seconds"] = round(total_duration, 3)

    canonical_result_path.parent.mkdir(parents=True, exist_ok=True)
    canonical_result_path.write_text(json.dumps(canonical_record, indent=2) + "\n", encoding="utf-8")
    return canonical_result_path


def _parse_iso(timestamp: str | None) -> datetime | None:
    if not timestamp or timestamp.startswith("0001-01-01"):
        return None
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))


def _fetch_github_jobs(repo: str, run_id: str) -> list[dict[str, Any]]:
    try:
        completed = subprocess.run(
            ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/actions/runs/{run_id}/jobs?per_page=100"],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if completed.returncode != 0 or not completed.stdout.strip():
            return []
        pages = json.loads(completed.stdout)
        if isinstance(pages, dict):
            pages = [pages]
        return [job for page in pages for job in page.get("jobs", [])]
    except (OSError, json.JSONDecodeError):
        return []


def build_timing_summary(
    output_dir: Path,
    *,
    github_jobs: list[dict[str, Any]] | None = None,
    assembly_completed_utc: str | None = None,
) -> dict[str, Any]:
    """Build critical-path, queue-time, and runner-minute metrics from timings + optional Actions job metadata."""
    timings_dir = output_dir / "timings"
    job_timings: list[dict[str, Any]] = []
    if timings_dir.is_dir():
        for path in sorted(timings_dir.glob("*.json")):
            try:
                job_timings.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, json.JSONDecodeError):
                continue

    suite_rows: list[dict[str, Any]] = []
    for entry in job_timings:
        for unit in entry.get("units", []):
            suite_rows.append(
                {
                    "lane": entry.get("lane"),
                    "job_id": entry.get("job_id"),
                    "suite_id": unit.get("suite_id"),
                    "shard_id": unit.get("shard_id"),
                    "started_at_utc": unit.get("started_at_utc"),
                    "completed_at_utc": unit.get("completed_at_utc"),
                    "duration_minutes": round(float(unit.get("duration_seconds", 0.0)) / 60.0, 2),
                    "status": unit.get("status"),
                }
            )

    # Compute local timing summary across qualification jobs.
    job_durations_min = [round(float(entry.get("duration_seconds", 0.0)) / 60.0, 2) for entry in job_timings]
    starts = [_parse_iso(entry.get("started_at_utc")) for entry in job_timings]
    ends = [_parse_iso(entry.get("completed_at_utc")) for entry in job_timings]
    valid_starts = [ts for ts in starts if ts is not None]
    valid_ends = [ts for ts in ends if ts is not None]
    if assembly_completed_utc:
        parsed_end = _parse_iso(assembly_completed_utc)
        if parsed_end is not None:
            valid_ends.append(parsed_end)

    wall_from_artifacts_min = (
        round((max(valid_ends) - min(valid_starts)).total_seconds() / 60.0, 2)
        if valid_starts and valid_ends
        else None
    )
    aggregate_exec_from_artifacts_min = round(sum(job_durations_min), 2)
    slowest_artifact_job = (
        max(job_timings, key=lambda item: float(item.get("duration_seconds", 0.0)))
        if job_timings
        else None
    )

    actions_summary: dict[str, Any] | None = None
    if github_jobs:
        qual_pattern = re.compile(
            r"^(Packaged release qualification|Unsafe-boundary ASan qualification|Field regression qualification)"
        )
        smoke_job = next((job for job in github_jobs if job.get("name") == "Test release artifact"), None)
        qual_jobs = [job for job in github_jobs if qual_pattern.match(str(job.get("name", "")))]
        now_dt = _parse_iso(assembly_completed_utc) or datetime.now(timezone.utc)
        smoke_completed = _parse_iso(smoke_job.get("completed_at")) if smoke_job else None
        per_job_metrics: list[dict[str, Any]] = []
        for job in qual_jobs:
            created = _parse_iso(job.get("created_at"))
            started = _parse_iso(job.get("started_at"))
            completed = _parse_iso(job.get("completed_at")) or now_dt
            queue_min = round(max(0.0, (started - created).total_seconds() / 60.0), 2) if created and started else 0.0
            exec_min = round(max(0.0, (completed - started).total_seconds() / 60.0), 2) if started else 0.0
            per_job_metrics.append(
                {
                    "name": job.get("name"),
                    "conclusion": job.get("conclusion") or job.get("status"),
                    "created_at": job.get("created_at"),
                    "started_at": job.get("started_at"),
                    "completed_at": job.get("completed_at") or now_dt.isoformat(),
                    "queue_minutes": queue_min,
                    "execution_minutes": exec_min,
                }
            )
        worker_jobs = [item for item in per_job_metrics if item["name"] != "Packaged release qualification"]
        fanin_job = next((item for item in per_job_metrics if item["name"] == "Packaged release qualification"), None)
        max_worker_exec = max((item["execution_minutes"] for item in worker_jobs), default=0.0)
        fanin_exec = fanin_job["execution_minutes"] if fanin_job else 0.0
        critical_path_excl_queue = round(max_worker_exec + fanin_exec, 2)
        earliest_worker_start = min(
            (_parse_iso(item["started_at"]) for item in worker_jobs if _parse_iso(item["started_at"]) is not None),
            default=None,
        )
        end_to_end_incl_queue = (
            round((now_dt - smoke_completed).total_seconds() / 60.0, 2)
            if smoke_completed is not None
            else (
                round((now_dt - earliest_worker_start).total_seconds() / 60.0, 2)
                if earliest_worker_start is not None
                else None
            )
        )
        actions_summary = {
            "smoke_completed_at": smoke_job.get("completed_at") if smoke_job else None,
            "qualification_jobs_count": len(per_job_metrics),
            "critical_path_excl_queue_minutes": critical_path_excl_queue,
            "end_to_end_incl_queue_minutes": end_to_end_incl_queue,
            "max_job_queue_minutes": round(max((item["queue_minutes"] for item in per_job_metrics), default=0.0), 2),
            "total_queue_minutes": round(sum(item["queue_minutes"] for item in per_job_metrics), 2),
            "aggregate_runner_minutes": round(sum(item["execution_minutes"] for item in per_job_metrics), 2),
            "slowest_worker_job": max(worker_jobs, key=lambda item: item["execution_minutes"], default=None),
            "jobs": sorted(per_job_metrics, key=lambda item: item["execution_minutes"], reverse=True),
        }

    return {
        "generated_at_utc": assembly_completed_utc or datetime.now(timezone.utc).isoformat(),
        "baseline_wall_minutes_range": [BASELINE_QUALIFICATION_MIN_LOW, BASELINE_QUALIFICATION_MIN_HIGH],
        "targets": {
            "primary_critical_path_minutes_max": PRIMARY_TARGET_MINUTES,
            "stretch_critical_path_minutes_range": [STRETCH_TARGET_MIN_LOW, STRETCH_TARGET_MIN_HIGH],
        },
        "artifact_timings": {
            "jobs_reported": len(job_timings),
            "wall_minutes_span": wall_from_artifacts_min,
            "aggregate_execution_minutes": aggregate_exec_from_artifacts_min,
            "slowest_job": (
                {
                    "lane": slowest_artifact_job.get("lane"),
                    "job_id": slowest_artifact_job.get("job_id"),
                    "duration_minutes": round(float(slowest_artifact_job.get("duration_seconds", 0.0)) / 60.0, 2),
                }
                if slowest_artifact_job
                else None
            ),
            "jobs": sorted(
                [
                    {
                        "lane": entry.get("lane"),
                        "job_id": entry.get("job_id"),
                        "started_at_utc": entry.get("started_at_utc"),
                        "completed_at_utc": entry.get("completed_at_utc"),
                        "duration_minutes": round(float(entry.get("duration_seconds", 0.0)) / 60.0, 2),
                        "status": entry.get("status"),
                    }
                    for entry in job_timings
                ],
                key=lambda item: item["duration_minutes"],
                reverse=True,
            ),
            "suites": sorted(suite_rows, key=lambda item: item["duration_minutes"], reverse=True),
        },
        "github_actions": actions_summary,
    }


def format_timing_markdown(summary: dict[str, Any]) -> str:
    lines = [
        "## Packaged Release Qualification Timing Summary",
        "",
    ]
    gha = summary.get("github_actions")
    art = summary["artifact_timings"]
    if gha:
        cp = gha["critical_path_excl_queue_minutes"]
        e2e = gha["end_to_end_incl_queue_minutes"]
        lines.extend(
            [
                f"- **Critical path (excl. queueing):** `{cp:.2f} min` (primary target `<= 120 min`, stretch `60-90 min`, baseline `368-444 min`)",
                f"- **End-to-end qualification elapsed (incl. queueing):** `{e2e:.2f} min`" if e2e is not None else "- **End-to-end qualification elapsed (incl. queueing):** `n/a`",
                f"- **Queue time:** max `{gha['max_job_queue_minutes']:.2f} min`, total `{gha['total_queue_minutes']:.2f} min` across `{gha['qualification_jobs_count']}` jobs",
                f"- **Aggregate runner minutes:** `{gha['aggregate_runner_minutes']:.2f} min`",
                "",
                "### Qualification Jobs (sorted by execution time)",
                "",
                "| Job | Status | Queue (min) | Exec (min) |",
                "|---|---|---:|---:|",
            ]
        )
        for job in gha["jobs"]:
            lines.append(
                f"| {job['name']} | {job['conclusion']} | {job['queue_minutes']:.2f} | {job['execution_minutes']:.2f} |"
            )
    else:
        lines.extend(
            [
                f"- **Reported qualification jobs:** `{art['jobs_reported']}`",
                f"- **Observed job span:** `{art['wall_minutes_span']} min`",
                f"- **Aggregate suite execution minutes:** `{art['aggregate_execution_minutes']:.2f} min`",
            ]
        )
    if art["suites"]:
        lines.extend(
            [
                "",
                "### Suite / Shard Timings",
                "",
                "| Lane | Job | Suite | Shard | Status | Duration (min) | Started (UTC) | Completed (UTC) |",
                "|---|---|---|---|---|---:|---|---|",
            ]
        )
        for row in art["suites"]:
            shard = row["shard_id"] or "-"
            lines.append(
                f"| {row['lane']} | `{row['job_id']}` | `{row['suite_id']}` | `{shard}` | "
                f"{row['status']} | {row['duration_minutes']:.2f} | {row['started_at_utc']} | {row['completed_at_utc']} |"
            )
    lines.append("")
    return "\n".join(lines)


def assemble_qualification(
    *,
    qualification_path: Path,
    artifacts_dir: Path,
    output_dir: Path,
    candidate_commit: str,
    linux_artifact_path: Path,
    workspace: Path = ROOT,
    github_jobs: list[dict[str, Any]] | None = None,
    step_summary_path: Path | None = None,
) -> dict[str, Any]:
    """Stage all downloaded artifacts, deterministically merge sharded suites, and validate fail-closed."""
    workspace = workspace.resolve()
    output_dir = output_dir.resolve()
    contract = json.loads(qualification_path.read_text(encoding="utf-8"))
    plan = plan_mod.build_plan(contract)

    linux_artifact = linux_artifact_path.resolve()
    artifact_digest = hashlib.sha256(linux_artifact.read_bytes()).hexdigest()
    artifact_identity = release_evidence.archive_identity(linux_artifact)
    payload_manifest = (
        release_evidence.archive_payload_manifest(linux_artifact)
        if contract.get("candidate_identity", {}).get("required")
        else None
    )

    expected_artifacts = [job["artifact_name"] for job in plan["jobs"]]
    missing_artifacts, unexpected_artifacts, collisions = stage_downloaded_artifacts(
        artifacts_dir, output_dir, expected_artifacts
    )

    errors: list[str] = []
    if missing_artifacts:
        errors.append(f"missing expected qualification artifacts: {missing_artifacts}")
    if unexpected_artifacts:
        errors.append(f"unexpected qualification artifacts: {unexpected_artifacts}")
    errors.extend(collisions)

    merged_suites: list[str] = []
    for suite_id in plan["sharded_suites"]:
        try:
            merge_sharded_suite(
                suite_id,
                contract=contract,
                output_dir=output_dir,
                candidate_commit=candidate_commit,
                artifact_digest=artifact_digest,
                artifact_identity=artifact_identity,
                payload_manifest=payload_manifest,
                workspace=workspace,
            )
            merged_suites.append(suite_id)
        except ValueError as error:
            errors.append(str(error))

    # Validate candidate/artifact binding across every non-sharded result record too.
    results_dir = output_dir / "results"
    if results_dir.is_dir():
        for result_path in sorted(results_dir.glob("*.json")):
            if result_path.name.endswith(".installation.json"):
                continue
            try:
                record = json.loads(result_path.read_text(encoding="utf-8"))
                sid = record.get("suite_id", result_path.stem)
                if record.get("candidate_commit") != candidate_commit:
                    errors.append(f"suite {sid!r} belongs to a different candidate commit")
                if record.get("artifact_digest") != artifact_digest:
                    errors.append(f"suite {sid!r} artifact_digest does not match candidate package")
            except (OSError, json.JSONDecodeError) as error:
                errors.append(f"corrupt suite result {result_path.name}: {error}")

    timing_summary = build_timing_summary(
        output_dir,
        github_jobs=github_jobs,
        assembly_completed_utc=datetime.now(timezone.utc).isoformat(),
    )
    timing_path = output_dir / "TIMING-SUMMARY.json"
    timing_path.write_text(json.dumps(timing_summary, indent=2) + "\n", encoding="utf-8")
    markdown = format_timing_markdown(timing_summary)
    if step_summary_path is not None:
        step_summary_path.parent.mkdir(parents=True, exist_ok=True)
        with step_summary_path.open("a", encoding="utf-8") as handle:
            handle.write("\n" + markdown + "\n")

    if errors:
        raise ValueError("release qualification assembly failed:\n- " + "\n- ".join(errors))
    return {
        "status": "assembled",
        "merged_suites": merged_suites,
        "timing_summary": timing_summary,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qualification", type=Path, required=True)
    parser.add_argument("--artifacts-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("qualification-logs"))
    parser.add_argument("--candidate-commit", required=True)
    parser.add_argument("--linux-artifact", type=Path, required=True)
    parser.add_argument("--github-repo", default=os.environ.get("GITHUB_REPOSITORY"))
    parser.add_argument("--github-run-id", default=os.environ.get("GITHUB_RUN_ID"))
    parser.add_argument("--jobs-json", type=Path, help="Optional offline Actions jobs JSON for summary generation")
    args = parser.parse_args()

    github_jobs: list[dict[str, Any]] | None = None
    if args.jobs_json is not None and args.jobs_json.is_file():
        payload = json.loads(args.jobs_json.read_text(encoding="utf-8"))
        if isinstance(payload, list):
            github_jobs = [job for page in payload for job in (page.get("jobs", []) if isinstance(page, dict) else [])]
        elif isinstance(payload, dict):
            github_jobs = payload.get("jobs", [])
    elif args.github_repo and args.github_run_id:
        github_jobs = _fetch_github_jobs(args.github_repo, args.github_run_id)

    summary_env = os.environ.get("GITHUB_STEP_SUMMARY")
    step_summary_path = Path(summary_env) if summary_env else None

    try:
        outcome = assemble_qualification(
            qualification_path=args.qualification,
            artifacts_dir=args.artifacts_dir,
            output_dir=args.output_dir,
            candidate_commit=args.candidate_commit,
            linux_artifact_path=args.linux_artifact,
            workspace=ROOT,
            github_jobs=github_jobs,
            step_summary_path=step_summary_path,
        )
        print(
            f"Assembled and verified parallel release qualification evidence "
            f"(merged sharded suites: {', '.join(outcome['merged_suites'])})"
        )
        return 0
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
