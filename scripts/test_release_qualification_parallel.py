import copy
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))
if str(ROOT / "benchmarks/pgvector") not in sys.path:
    sys.path.insert(0, str(ROOT / "benchmarks/pgvector"))

import assemble_release_qualification as assembler
import publish_qualified_release as publication
import release_evidence
import release_qualification_plan as plan_mod
import run_release_centroid_cost as centroid_runner
import run_release_criterion as criterion_runner
import run_release_live_rag as live_rag_runner
import run_release_qualification_job as job_runner
import stage_release_assets as stager
import v0_109_0_release_gate as gate
import v0_110_0_release_gate as gate_110
import v0_111_0_release_gate as gate_111
import timescaledb_compatibility as timescaledb_compatibility


CANDIDATE_COMMIT = "a" * 40
OTHER_COMMIT = "b" * 40


def _make_candidate_archive(directory: Path, contract: dict, commit: str = CANDIDATE_COMMIT) -> tuple[Path, str, dict, dict]:
    package = directory / "pg_trickle-0.109.0-pg18-linux-amd64"
    (package / "lib").mkdir(parents=True)
    (package / "extension").mkdir(parents=True)
    (package / "lib/pg_trickle.so").write_bytes(b"candidate-so-bytes")
    (package / "extension/pg_trickle.control").write_text("default_version = '0.109.0'\n", encoding="utf-8")
    identity = {
        "candidate_commit": commit,
        "build_kind": contract["build_kind"],
        "feature_scope": contract["feature_scope"],
        "build_provenance": contract["build_provenance"],
    }
    (package / "release-candidate.json").write_text(json.dumps(identity), encoding="utf-8")
    archive_path = directory / "pg_trickle-0.109.0-pg18-linux-amd64.tar.gz"
    with tarfile.open(archive_path, "w:gz") as archive:
        archive.add(package, arcname=package.name)
    digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    payload = release_evidence.archive_payload_manifest(archive_path)
    return archive_path, digest, identity, payload


def _file_ref(path: Path, workspace: Path) -> dict:
    data = path.read_bytes()
    return {
        "path": path.relative_to(workspace).as_posix(),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def _write_criterion_archive(path: Path, samples: list[dict], environment: dict, builds: dict) -> None:
    with tarfile.open(path, "w:gz") as archive:
        entries = {"environment.json": environment, "builds.json": builds}
        for sample in samples:
            order = sample["order"]
            side = sample["side"]
            root = f"runs/{order:02d}-{side}"
            entries[f"{root}/run.json"] = {key: value for key, value in sample.items() if key != "estimates"}
            entries[f"{root}/build.json"] = builds[side]
            for label, estimate in sample["estimates"].items():
                entries[f"{root}/criterion/{label}/new/estimates.json"] = {"mean": {"estimate": estimate}}
        for name, value in entries.items():
            data = json.dumps(value).encode()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))


def _installation_observation(
    *,
    commit: str,
    digest: str,
    payload: dict,
    pg_version: str = "18.6",
) -> dict:
    return {
        "candidate_commit": commit,
        "artifact_id": "linux-amd64",
        "artifact_digest": digest,
        "platform": "linux-amd64",
        "build_kind": "exact-release",
        "feature_scope": "default-release",
        "payload_digest": payload["sha256"],
        "installed_payload_digest": payload["sha256"],
        "candidate_files": payload["files"],
        "installed_files": payload["files"],
        "server": {
            "container_id": "c" * 64,
            "server_version": pg_version,
            "postmaster_start_epoch": 1700000100.0,
            "minimum_postmaster_start_epoch": 1700000000.0,
            "fresh_postmaster": True,
            "settings": {
                "fsync": "on",
                "synchronous_commit": "on",
                "full_page_writes": "on",
                "shared_preload_libraries": "pg_trickle",
            },
        },
    }


def _live_rag_case(rows: int, dimensions: int, commit: str, digest: str) -> dict:
    metrics = {
        "recall_at_k": 0.9,
        "forced_recall_at_k": 0.85,
        "hybrid_recall_at_10": 1.0,
        "hybrid_underfill": 0,
    }
    return {
        "rows": rows,
        "dimensions": dimensions,
        "cycles": 3,
        "candidate_commit": commit,
        "package_sha256": digest,
        "metadata": {"postgres": "18.6", "pgvector": "1.0.0", "pg_trickle": "0.109.0"},
        "initial_corpora_exact": {"application": True, "periodic_full": True, "differential": True},
        "batch_latency_seconds": {
            "application": {"p50": 1.0},
            "differential": {"p50": 0.8},
            "periodic_full": {"p50": 5.0},
        },
        "samples": [
            {
                "corpora_exact": {"application": True, "periodic_full": True, "differential": True},
                "retrieval": {
                    name: {
                        "metrics": metrics,
                        "planner_used_ann_index": name == "differential",
                        "forced_plan_used_ann_index": name == "differential",
                    }
                    for name in ("application", "differential", "periodic_full")
                },
            }
        ],
    }


def _build_synthetic_parallel_workspace(
    workspace: Path,
    contract: dict,
    *,
    commit: str = CANDIDATE_COMMIT,
    pg_version: str = "18.6",
    criterion_outlier: bool = False,
) -> tuple[Path, Path, Path, str]:
    contract_path = workspace / "tests/release/v0.109.0-qualification.json"
    contract_path.parent.mkdir(parents=True, exist_ok=True)
    contract_path.write_text(json.dumps(contract, indent=2), encoding="utf-8")

    dist_dir = workspace / "dist"
    dist_dir.mkdir(parents=True, exist_ok=True)
    archive_path, digest, identity, payload = _make_candidate_archive(dist_dir, contract, commit=commit)
    artifacts_dir = workspace / "qualification-artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    plan = plan_mod.build_plan(contract)
    suites_by_id = {suite["id"]: suite for suite in contract["required_suites"]}

    for job in plan["jobs"]:
        art_root = artifacts_dir / job["artifact_name"]
        art_root.mkdir(parents=True, exist_ok=True)

        if job["lane"] == "unsafe-asan":
            (art_root / "unsafe-asan").mkdir(parents=True, exist_ok=True)
            (art_root / "unsafe-asan/workloads.log").write_text("asan ok\n", encoding="utf-8")
            (art_root / "timings").mkdir(parents=True, exist_ok=True)
            (art_root / "timings/unsafe-asan--unsafe-asan.json").write_text(
                json.dumps(
                    {
                        "lane": "unsafe-asan",
                        "job_id": "unsafe-asan",
                        "started_at_utc": "2026-12-13T17:00:00+00:00",
                        "completed_at_utc": "2026-12-13T17:20:00+00:00",
                        "duration_seconds": 1200.0,
                        "status": "passed",
                        "units": [
                            {
                                "suite_id": "unsafe-boundary-asan",
                                "shard_id": None,
                                "started_at_utc": "2026-12-13T17:00:00+00:00",
                                "completed_at_utc": "2026-12-13T17:20:00+00:00",
                                "duration_seconds": 1200.0,
                                "status": "passed",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            continue

        unit_timings = []
        for unit in job["units"]:
            suite_id = unit["suite_id"]
            shard_id = unit["shard_id"]
            spec = suites_by_id[suite_id]
            obs = _installation_observation(commit=commit, digest=digest, payload=payload, pg_version=pg_version)
            if shard_id is None:
                log_rel = Path("logs") / f"{suite_id}.log"
                res_rel = Path("results") / f"{suite_id}.json"
                log_file = art_root / log_rel
                log_file.parent.mkdir(parents=True, exist_ok=True)
                log_file.write_text(f"suite {suite_id} passed\n", encoding="utf-8")
                log_ref = {
                    "path": f"qualification-logs/{log_rel.as_posix()}",
                    "bytes": log_file.stat().st_size,
                    "sha256": hashlib.sha256(log_file.read_bytes()).hexdigest(),
                }
                rec = {
                    "suite_id": suite_id,
                    "candidate_commit": commit,
                    "artifact_id": "linux-amd64",
                    "artifact_digest": digest,
                    "platform": "linux-amd64",
                    "candidate_identity": identity,
                    "build_kind": contract["build_kind"],
                    "feature_scope": contract["feature_scope"],
                    "postgresql_version": pg_version if spec.get("requires_postgresql") else None,
                    "suite_version": spec["suite_version"],
                    "command": spec["command"],
                    "command_argv": spec["command_argv"],
                    "effective_workload": spec["workload"],
                    "executed_tests": 1,
                    "skipped_tests": 0,
                    "selected_cases": spec.get("required_cases", []),
                    "observed_cases": [{"id": c, "status": "passed"} for c in spec.get("required_cases", [])],
                    "shard": spec.get("shard", {"id": suite_id, "index": 1, "count": 1}),
                    "attempts": [{"attempt": 1, "status": "passed", "exit_code": 0, "log": log_ref, "cases": []}],
                    "retry_count": 0,
                    "candidate_payload": payload,
                    "installation_observations": [obs] if spec.get("runtime") else [],
                    "server_configuration": [obs["server"]["settings"]] if spec.get("runtime") else [],
                    "status": "passed",
                    "log": log_ref,
                }
                res_file = art_root / res_rel
                res_file.parent.mkdir(parents=True, exist_ok=True)
                res_file.write_text(json.dumps(rec, indent=2), encoding="utf-8")
            else:
                shard_spec = plan_mod.get_suite_shard(contract, suite_id, shard_id)
                log_rel = Path("shards") / suite_id / f"{shard_id}.log"
                res_rel = Path("shards") / suite_id / f"{shard_id}.json"
                log_file = art_root / log_rel
                log_file.parent.mkdir(parents=True, exist_ok=True)
                log_file.write_text(f"shard {shard_id} passed\n", encoding="utf-8")
                log_ref = {
                    "path": f"qualification-logs/{log_rel.as_posix()}",
                    "bytes": log_file.stat().st_size,
                    "sha256": hashlib.sha256(log_file.read_bytes()).hexdigest(),
                }
                meas_rel = Path(shard_spec["measurement_file"]).relative_to("qualification-logs")
                meas_file = art_root / meas_rel
                meas_file.parent.mkdir(parents=True, exist_ok=True)
                attachments = []
                raw_files = []

                if suite_id == "live-rag-100k":
                    cases = []
                    for rows, dims in shard_spec["selector"]["cases"]:
                        size = f"{rows // 1000}k"
                        for suffix in ("docker-stats.jsonl", "checkpoint.json"):
                            att_rel = Path("raw") / f"live-rag-{size}-{dims}-{suffix}"
                            att_file = art_root / att_rel
                            att_file.parent.mkdir(parents=True, exist_ok=True)
                            att_file.write_text("{}\n", encoding="utf-8")
                            qpath = f"qualification-logs/{att_rel.as_posix()}"
                            raw_files.append(qpath)
                            attachments.append(
                                {
                                    "path": qpath,
                                    "bytes": att_file.stat().st_size,
                                    "sha256": hashlib.sha256(att_file.read_bytes()).hexdigest(),
                                }
                            )
                        cases.append(_live_rag_case(rows, dims, commit, digest))
                    measurement = {
                        "status": "complete",
                        "shard_id": shard_id,
                        "selected_cases": shard_spec["selector"]["cases"],
                        "rows": sorted({r for r, _ in shard_spec["selector"]["cases"]}),
                        "dimensions": sorted({d for _, d in shard_spec["selector"]["cases"]}),
                        "cases": cases,
                        "raw_evidence_files": sorted(raw_files),
                        "candidate_commit": commit,
                        "artifact_digest": digest,
                        "package_sha256": digest,
                        "postgresql_version": pg_version,
                    }
                    executed = len(cases)
                elif suite_id == "centroid-cost-matrix":
                    cases = []
                    for dim in shard_spec["selector"]["dimensions"]:
                        for rew in shard_spec["selector"]["rewrites"]:
                            for mode in shard_spec["selector"]["modes"]:
                                cm = mode["cache_mode"]
                                cw = mode["concurrent_writer"]
                                wm = "concurrent" if cw else "serial"
                                stem = f"centroid-cost-{cm}-{wm}-{dim}-batch-{rew}"
                                for ext in (".log", "-docker-stats.jsonl"):
                                    att_rel = Path("raw") / f"{stem}{ext}"
                                    att_file = art_root / att_rel
                                    att_file.parent.mkdir(parents=True, exist_ok=True)
                                    att_file.write_text("sample\n", encoding="utf-8")
                                    qpath = f"qualification-logs/{att_rel.as_posix()}"
                                    raw_files.append(qpath)
                                    attachments.append(
                                        {
                                            "path": qpath,
                                            "bytes": att_file.stat().st_size,
                                            "sha256": hashlib.sha256(att_file.read_bytes()).hexdigest(),
                                        }
                                    )
                                cases.append(
                                    {
                                        "dimensions": dim,
                                        "rows": 5000,
                                        "changed_rows_per_round": rew,
                                        "cache_mode": cm,
                                        "concurrent_writer": cw,
                                        "measurement": {
                                            "dimensions": dim,
                                            "rows": 5000,
                                            "postgres": f"PostgreSQL {pg_version} (test)",
                                            "pgvector": "1.0.0",
                                            "centroid_repeated": {
                                                "measured_rounds": centroid_runner.SAMPLES,
                                                "warmup_rounds": centroid_runner.WARMUP,
                                                "changed_rows_per_round": rew,
                                                "cache_mode": cm,
                                                "concurrent_writer": cw,
                                                "lock_wait_ms": {"p50": 1} if cw else None,
                                                "cache_reset_ms": {"p50": 1} if cm == "cold" else None,
                                                "observations": [
                                                    {
                                                        "group_shape": group,
                                                        "strategy": strategy,
                                                        "sample": sample,
                                                        "changed_rows": rew,
                                                        "cache_mode": cm,
                                                        "concurrent_writer": cw,
                                                        "writer_lock_wait_ms": 1 if cw else None,
                                                        "writer_transaction_ms": 1 if cw else None,
                                                        "cache_reset_ms": 1 if cm == "cold" else None,
                                                        "actual_strategy": "merge",
                                                        "buffer_usage": {field: 0 for field in centroid_runner.BUFFER_METRICS},
                                                        "fallback_reason": None,
                                                        "rebase": None,
                                                        "centroid_decision_timings_ms": None,
                                                        **{field: 0 for field in centroid_runner.OBSERVATION_METRICS},
                                                    }
                                                    for group in centroid_runner.GROUP_SHAPES
                                                    for strategy in centroid_runner.STRATEGIES
                                                    for sample in range(centroid_runner.SAMPLES)
                                                ],
                                            },
                                        },
                                        "resource_samples": 10,
                                        "resource_file": f"qualification-logs/raw/{stem}-docker-stats.jsonl",
                                        "test_log": f"qualification-logs/raw/{stem}.log",
                                    }
                                )
                    measurement = {
                        "status": "complete",
                        "shard_id": shard_id,
                        "pgvector_version": "1.0.0",
                        "rows": 5000,
                        "dimensions": shard_spec["selector"]["dimensions"],
                        "rewrites": shard_spec["selector"]["rewrites"],
                        "warmup_rounds": 3,
                        "measured_rounds": 20,
                        "modes": shard_spec["selector"]["modes"],
                        "workloads": cases,
                        "cases": cases,
                        "raw_evidence_files": sorted(raw_files),
                        "candidate_commit": commit,
                        "artifact_digest": digest,
                        "artifact_sha256": digest,
                        "postgresql_version": pg_version,
                    }
                    executed = len(cases)
                else:
                    assert suite_id == "criterion-regression"
                    bench = shard_spec["selector"]["benches"][0]
                    att_rel = Path("raw") / f"criterion-raw-{shard_id}" / f"criterion-estimates-{shard_id}.tar.gz"
                    att_file = art_root / att_rel
                    att_file.parent.mkdir(parents=True, exist_ok=True)
                    build = {
                        "profile": "bench",
                        "features": "pg18",
                        "rustflags": "",
                        "cargo_encoded_rustflags": "",
                        "cargo_lock_sha256": "c" * 64,
                        "criterion_version": "0.5.1",
                        "preload_library": {
                            "path": "target/libpg_stub.so",
                            "size_bytes": 128,
                            "sha256": "e" * 64,
                        },
                        "binaries": {
                            bench: {"path": "target/bench", "size_bytes": 1024, "sha256": "d" * 64}
                        },
                    }
                    builds = {"baseline": build, "candidate": build}
                    provenance = {
                        "schema_version": 1,
                        "baseline": {
                            "release_version": "0.108.3",
                            "ref": "v0.108.3",
                            "commit": "b" * 40,
                            "builds": build,
                        },
                        "candidate": {"commit": commit, "builds": build},
                        "environment": {
                            "schema_version": 1,
                            "runner": {"class": "ubuntu-24.04", "os": "Linux", "architecture": "X64",
                                       "provider": "github", "environment": "github-hosted",
                                       "image_os": "ubuntu24", "image_version": "test"},
                            "host": {
                                "cpu_model": "synthetic cpu", "os": "Linux", "kernel": "test",
                                "architecture": "x86_64",
                                "topology": {
                                    "logical_cpu_count": 2,
                                    "available_cpu_ids": [0, 1],
                                    "measurement_cpu_id": 0,
                                },
                            },
                            "toolchain": {"rustc_verbose": "rustc test", "criterion_version": "0.5.1",
                                          "python_version": "3.12", "cargo": "cargo test",
                                          "rustc_target": "x86_64-unknown-linux-gnu"},
                            "build": {"profile": "bench", "target": "x86_64-unknown-linux-gnu",
                                      "cargo_lock_sha256": "c" * 64},
                            "workflow": {"run_id": "1", "run_attempt": "1", "job": "qualification-regular"},
                        },
                    }
                    execution_order_seed = criterion_runner.paired_order_seed("1", shard_id)
                    execution_order = list(criterion_runner.paired_order_for_seed(execution_order_seed))
                    outlier_order = next(
                        order for order, side in enumerate(execution_order, start=1) if side == "candidate"
                    )
                    label_values = {
                        f"{bench}/case_a": (1000.0, 1020.0),
                        f"{bench}/case_subfloor": (100.0, 115.0),
                    }
                    samples = []
                    for order, side in enumerate(execution_order, start=1):
                        samples.append(
                            {
                                "order": order,
                                "side": side,
                                "measurement_cpu_id": 0,
                                "source_commit": commit if side == "candidate" else "b" * 40,
                                "started_at_utc": "2026-12-22T00:00:00+00:00",
                                "duration_seconds": 1.0,
                                "command": ["scripts/run_benchmarks.sh", bench],
                                "estimates": {
                                    label: (
                                        values[0] + 301.0
                                        if criterion_outlier
                                        and bench == "refresh_bench"
                                        and label.endswith("/case_a")
                                        and side == "candidate"
                                        and order == outlier_order
                                        else values[1] if side == "candidate" else values[0]
                                    )
                                    for label, values in label_values.items()
                                },
                            }
                        )
                    comparison = criterion_runner.compare_paired_estimates(
                        samples,
                        execution_order=tuple(execution_order),
                    )
                    _write_criterion_archive(att_file, samples, provenance["environment"], builds)
                    qpath = f"qualification-logs/{att_rel.as_posix()}"
                    raw_files.append(qpath)
                    archive_record = {
                        "path": qpath,
                        "size_bytes": att_file.stat().st_size,
                        "sha256": hashlib.sha256(att_file.read_bytes()).hexdigest(),
                    }
                    attachments.append(
                        {
                            "path": qpath,
                            "bytes": att_file.stat().st_size,
                            "sha256": archive_record["sha256"],
                        }
                    )
                    measurement = {
                        "kind": "criterion",
                        "schema_version": 2,
                        "status": "pass",
                        "shard_id": shard_id,
                        "benches": [bench],
                        "baseline_version": "0.108.3",
                        "compared_benchmarks": len(comparison["benchmarks"]),
                        "minimum_absolute_delta_ns": 250.0,
                        "threshold_fraction": 0.10,
                        "paired_repetitions": 3,
                        "execution_order_strategy": criterion_runner.PAIRED_ORDER_STRATEGY,
                        "execution_order_seed": execution_order_seed,
                        "execution_order": execution_order,
                        "criterion_settings": {
                            "sample_size": 100,
                            "measurement_time_seconds": 5,
                            "warm_up_seconds": 1,
                            "execution_context": "shared-per-shard-binary-working-directory-and-preload-path"
                        },
                        "samples": samples,
                        "candidate_only_benchmarks": comparison["candidate_only_benchmarks"],
                        "maximum_mean_regression_pct": max(
                            [0.0, *(
                                item["regression_pct"]
                                for item in comparison["benchmarks"]
                                if item["delta_ns"] >= 250.0
                            )]
                        ),
                        "maximum_raw_mean_regression_pct": max(
                            [0.0, *(
                                pair["regression_pct"]
                                for item in comparison["benchmarks"]
                                for pair in item["pairs"]
                            )]
                        ),
                        "subfloor_regressions": [comparison["benchmarks"][1]],
                        "benchmarks": comparison["benchmarks"],
                        "diagnostic_warnings": comparison["diagnostic_warnings"],
                        "raw_evidence_files": [qpath],
                        "raw_evidence": [archive_record],
                        "provenance": provenance,
                        "candidate_commit": commit,
                        "artifact_digest": digest,
                        "postgresql_version": None,
                    }
                    executed = len(comparison["benchmarks"])

                meas_file.write_text(json.dumps(measurement, indent=2) + "\n", encoding="utf-8")
                meas_bytes = meas_file.read_bytes()
                rec = {
                    "suite_id": suite_id,
                    "candidate_commit": commit,
                    "artifact_id": "linux-amd64",
                    "artifact_digest": digest,
                    "platform": "linux-amd64",
                    "candidate_identity": identity,
                    "build_kind": contract["build_kind"],
                    "feature_scope": contract["feature_scope"],
                    "postgresql_version": pg_version if spec.get("requires_postgresql") else None,
                    "suite_version": spec["suite_version"],
                    "command": " ".join(shard_spec["command_argv"]),
                    "command_argv": shard_spec["command_argv"],
                    "effective_workload": spec["workload"],
                    "executed_tests": executed,
                    "skipped_tests": 0,
                    "selected_cases": [],
                    "observed_cases": [],
                    "shard": spec.get("shard", {"id": suite_id, "index": 1, "count": 1}),
                    "execution_shard": {
                        "suite_id": suite_id,
                        "shard_id": shard_id,
                        "index": shard_spec["index"],
                        "count": shard_spec["count"],
                        "selector": shard_spec["selector"],
                    },
                    "attempts": [{"attempt": 1, "status": "passed", "exit_code": 0, "log": log_ref, "cases": []}],
                    "retry_count": 0,
                    "candidate_payload": payload,
                    "installation_observations": [obs] if spec.get("runtime") else [],
                    "server_configuration": [obs["server"]["settings"]] if spec.get("runtime") else [],
                    "status": "passed",
                    "log": log_ref,
                    "measurement": measurement,
                    "measurement_evidence": {
                        "path": f"qualification-logs/{meas_rel.as_posix()}",
                        "bytes": len(meas_bytes),
                        "sha256": hashlib.sha256(meas_bytes).hexdigest(),
                        "attachments": attachments,
                    },
                    "started_at_utc": "2026-12-13T17:00:00+00:00",
                    "completed_at_utc": "2026-12-13T17:30:00+00:00",
                    "duration_seconds": 1800.0,
                }
                res_file = art_root / res_rel
                res_file.parent.mkdir(parents=True, exist_ok=True)
                res_file.write_text(json.dumps(rec, indent=2), encoding="utf-8")

            unit_timings.append(
                {
                    "suite_id": suite_id,
                    "shard_id": shard_id,
                    "started_at_utc": "2026-12-13T17:00:00+00:00",
                    "completed_at_utc": "2026-12-13T17:30:00+00:00",
                    "duration_seconds": 1800.0,
                    "status": "passed",
                }
            )

        timing_file = art_root / "timings" / f"{job['lane']}--{job['id']}.json"
        timing_file.parent.mkdir(parents=True, exist_ok=True)
        timing_file.write_text(
            json.dumps(
                {
                    "lane": job["lane"],
                    "job_id": job["id"],
                    "artifact_name": job["artifact_name"],
                    "candidate_commit": commit,
                    "artifact_digest": digest,
                    "started_at_utc": "2026-12-13T17:00:00+00:00",
                    "completed_at_utc": "2026-12-13T17:30:00+00:00",
                    "duration_seconds": 1800.0,
                    "status": "passed",
                    "units": unit_timings,
                }
            ),
            encoding="utf-8",
        )

    return contract_path, artifacts_dir, archive_path, digest


class ParallelQualificationPlanTests(unittest.TestCase):
    def setUp(self) -> None:
        self.contract = json.loads(
            (ROOT / "tests/release/v0.109.0-qualification.json").read_text(encoding="utf-8")
        )
        self.workflow = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")

    def test_plan_covers_all_v0109_suites_exactly_once(self) -> None:
        plan = plan_mod.build_plan(self.contract)
        self.assertEqual(plan["required_suite_count"], 40)
        self.assertEqual(len(plan["jobs"]), 17)
        self.assertEqual(
            plan["sharded_suites"],
            ["centroid-cost-matrix", "criterion-regression", "live-rag-100k"],
        )
        artifacts = [job["artifact_name"] for job in plan["jobs"]]
        self.assertEqual(len(artifacts), len(set(artifacts)))

    def test_newly_added_functional_suite_cannot_be_silently_omitted(self) -> None:
        extended = copy.deepcopy(self.contract)
        extended["required_suites"].append(
            {
                "id": "new-functional-contract-suite",
                "kind": "test",
                "artifact_id": "linux-amd64",
                "required": True,
                "runtime": True,
                "upgrade": False,
                "requires_postgresql": True,
                "suite_version": "0.109.0",
                "command": "bash scripts/run_light_e2e_tests.sh --test e2e_smoke_tests",
                "command_argv": ["bash", "scripts/run_light_e2e_tests.sh", "--test", "e2e_smoke_tests"],
                "workload": "newly added contract test",
            }
        )
        plan = plan_mod.build_plan(extended)
        light_job = next(job for job in plan["jobs"] if job["id"] == "contract-light-and-upgrade")
        self.assertIn("new-functional-contract-suite", [u["suite_id"] for u in light_job["units"]])

    def test_resource_boundaries_gets_candidate_image(self) -> None:
        suite = next(s for s in self.contract["required_suites"] if s["id"] == "resource-boundaries")
        self.assertEqual(suite["e2e_image"], "pg_trickle_release_candidate:local")
        plan = plan_mod.build_plan(self.contract)
        job = next(j for j in plan["jobs"] if any(u["suite_id"] == suite["id"] for u in j["units"]))
        self.assertEqual(job["image_mode"], "candidate")

    def test_plan_assigns_each_declared_timescaledb_and_native_control_suite(self) -> None:
        extended = copy.deepcopy(self.contract)
        compatibility_matrix = timescaledb_compatibility.load_matrix()
        configs = compatibility_matrix["configurations"]
        for config in configs:
            suite_id = config["release_suite_id"]
            if any(suite["id"] == suite_id for suite in extended["required_suites"]):
                continue
            extended["required_suites"].append({
                "id": suite_id,
                "artifact_id": "linux-amd64",
                "required": True,
                "kind": "test",
                "runtime": True,
                "upgrade": False,
                "requires_postgresql": True,
                "suite_version": "0.112.0",
                "command": "python3 scripts/run_release_timescaledb_suite.py --configuration-id " + config["id"],
                "command_argv": ["python3", "scripts/run_release_timescaledb_suite.py", "--configuration-id", config["id"]],
                "e2e_image": config["e2e_image"],
                "required_cases": timescaledb_compatibility.required_cases(compatibility_matrix, config),
                "workload": "declared TimescaleDB compatibility configuration",
            })
        planned = plan_mod.build_plan(extended)
        ids = {job["id"] for job in planned["jobs"]}
        self.assertTrue({"timescaledb-2.31.2", "timescaledb-2.32.1", "timescaledb-2.32.3", "native-postgresql-controls"} <= ids)
        configs_by_suite = {config["release_suite_id"]: config for config in configs}
        for suite_id in ids & configs_by_suite.keys():
            planned_job = next(job for job in planned["jobs"] if job["id"] == suite_id)
            self.assertEqual(
                planned_job["compatibility_configuration_id"], configs_by_suite[suite_id]["id"]
            )

    def test_unallocated_measurement_or_pgvector_suite_fails_closed(self) -> None:
        for extra_id, extra_fields, expected_msg in (
            ("new-perf-bench", {"kind": "measurement"}, "dedicated runner"),
            ("new-pgvector-suite", {"kind": "test", "e2e_image": "pg_trickle_e2e_pgvector:1.0.0"}, "pgvector job"),
            ("new-timescaledb-suite", {"kind": "test", "e2e_image": "pg_trickle_e2e_timescaledb:2.32.3"}, "timescaledb job"),
        ):
            with self.subTest(extra=extra_id):
                extended = copy.deepcopy(self.contract)
                extended["required_suites"].append(
                    {
                        "id": extra_id,
                        "artifact_id": "linux-amd64",
                        "required": True,
                        "runtime": True,
                        "upgrade": False,
                        "requires_postgresql": True,
                        "suite_version": "0.109.0",
                        "command": "true",
                        "command_argv": ["true"],
                        "workload": "test",
                        **extra_fields,
                    }
                )
                with self.assertRaisesRegex(ValueError, expected_msg):
                    plan_mod.build_plan(extended)

    def test_dispatch_requires_route_success_before_build(self) -> None:
        route = plan_mod._job_block(self.workflow, "publication-route")
        for invalid in (
            # The original skipped ancestor also skipped S1 and build after green preflight.
            "    if: github.event_name == 'push' && github.ref_type == 'tag'\n",
            route.replace("||", "&&", 1),
            route.replace("inputs.qualification_only == true", "inputs.qualification_only == false"),
        ):
            with self.assertRaisesRegex(ValueError, "publication-route must run"):
                plan_mod.validate_workflow_dag(self.contract, self.workflow.replace(route, invalid))
        with self.assertRaisesRegex(ValueError, "preflight must require"):
            plan_mod.validate_workflow_dag(
                self.contract, self.workflow.replace("result == 'success'", "result != 'cancelled'", 1)
            )

    def test_release_result_distinguishes_manual_and_tag_routes(self) -> None:
        result = plan_mod._job_block(self.workflow, "publication-result")
        script = textwrap.dedent(result.split("        run: |\n", 1)[1])
        stages = "BUILD_LINUX BUILD SMOKE QUALIFICATION_HEAVY QUALIFICATION_REGULAR QUALIFICATION_ASAN QUALIFICATION_FIELD QUALIFICATION CNPG_IMAGES GITHUB_RELEASE CNPG_MANIFEST".split()
        passed = dict.fromkeys(stages, "success")
        skipped = dict.fromkeys(stages, "skipped")
        manual = dict(passed, GITHUB_RELEASE="skipped", CNPG_MANIFEST="skipped")

        for event, qualify, publish, outcomes, ok in (
            ("workflow_dispatch", "true", "false", manual, True),
            ("workflow_dispatch", "true", "", skipped, False),
            ("workflow_dispatch", "true", "true", skipped, False),
            ("workflow_dispatch", "", "false", passed, False),
            ("workflow_dispatch", "false", "false", passed, False),
            ("workflow_dispatch", "invalid", "false", passed, False),
            ("workflow_dispatch", "true", "false", passed, False),
            ("workflow_dispatch", "true", "false", dict(manual, BUILD="skipped"), False),
            ("workflow_dispatch", "true", "false", dict(manual, BUILD_LINUX="failure"), False),
            ("push", "", "false", passed, True),
            ("push", "", "true", skipped, True),
        ):
            with self.subTest(event=event, qualify=qualify, publish=publish, outcomes=outcomes):
                run = subprocess.run(
                    ["bash", "-ec", script], capture_output=True,
                    env=dict(outcomes, GITHUB_EVENT_NAME=event, QUALIFICATION_ONLY=qualify, PUBLICATION_ONLY=publish),
                )
                self.assertEqual(run.returncode, 0 if ok else 1, run)

    def test_workflow_dag_validation_and_negative_mutations(self) -> None:
        plan_mod.validate_workflow_dag(self.contract, self.workflow)
        gate.check_parallel_qualification_dag(self.contract, self.workflow)

        unconditional_versioned_jobs = self.workflow.replace(
            'elif [[ "$REF_NAME" == v* ]] && version_le "$MATRIX_RELEASE_VERSION" "${REF_NAME#v}"; then',
            'elif [[ "$REF_NAME" == v* ]]; then',
            1,
        )
        with self.assertRaisesRegex(ValueError, "does not gate version-specific matrix entries"):
            plan_mod.validate_workflow_dag(self.contract, unconditional_versioned_jobs)

        # Serializing regular on heavy must fail closed.
        serialized = self.workflow.replace(
            "  qualification-regular:\n"
            "    name: Packaged release qualification (regular / ${{ matrix.id }})\n"
            "    needs: [build-linux-amd64, test-release]",
            "  qualification-regular:\n"
            "    name: Packaged release qualification (regular / ${{ matrix.id }})\n"
            "    needs: [build-linux-amd64, test-release, qualification-heavy]",
            1,
        )
        with self.assertRaisesRegex(ValueError, "run concurrently"):
            plan_mod.validate_workflow_dag(self.contract, serialized)

        # Turning on fail-fast must fail closed.
        fail_fast = self.workflow.replace("fail-fast: false", "fail-fast: true")
        with self.assertRaisesRegex(ValueError, "fail-fast: false"):
            plan_mod.validate_workflow_dag(self.contract, fail_fast)

        # Dropping a matrix shard must fail closed.
        missing_shard = self.workflow.replace(
            "          - id: live-rag-100k-1536\n"
            "            artifact_name: qualification-evidence-heavy-live-rag-100k-1536\n"
            "            image_mode: pgvector\n"
            '            pgvector_version: "1.0.0"\n',
            "",
            1,
        )
        with self.assertRaisesRegex(ValueError, "matrix size"):
            plan_mod.validate_workflow_dag(self.contract, missing_shard)

        # Bypassing aggregate qualification before publish must fail closed.
        bypass_publish = self.workflow.replace(
            "  publish-release:\n"
            "    if: ${{ github.event_name != 'workflow_dispatch' || inputs.qualification_only != true }}\n"
            "    name: Publish GitHub Release\n"
            "    needs: [build-linux-amd64, build-release, test-release, qualification-heavy, qualification-regular, qualification-unsafe-asan, qualification-field-regressions, qualification]",
            "  publish-release:\n"
            "    if: ${{ github.event_name != 'workflow_dispatch' || inputs.qualification_only != true }}\n"
            "    name: Publish GitHub Release\n"
            "    needs: [build-linux-amd64, test-release]",
            1,
        )
        with self.assertRaisesRegex(ValueError, "depend on build-linux-amd64, build-release, test-release, and qualification"):
            plan_mod.validate_workflow_dag(self.contract, bypass_publish)

        # Altering S1 exact-image release policy must fail closed.
        broken_s1 = self.workflow.replace("qualification_mode: release", "qualification_mode: pr")
        with self.assertRaisesRegex(ValueError, "s1-release"):
            plan_mod.validate_workflow_dag(self.contract, broken_s1)

    def test_v0110_error_transparency_suite_fails_closed(self) -> None:
        contract = json.loads(
            (ROOT / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8")
        )
        gate_110.check_focused_suites(contract)
        for field, value in (("required_cases", []), ("e2e_image", "other"),
                             ("nextest_retries", 1), ("command_argv", ["true"])):
            weakened = copy.deepcopy(contract)
            suite = next(s for s in weakened["required_suites"] if s["id"] == "error-transparency")
            suite[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate_110.check_focused_suites(weakened)
        for field, value in (("required_cases", []), ("artifact_id", "other"),
                             ("nextest_retries", 1), ("command_argv", ["true"])):
            weakened = copy.deepcopy(contract)
            suite = next(s for s in weakened["required_suites"] if s["id"] == "error-transparency-pg186")
            suite[field] = value
            with self.subTest(light_field=field), self.assertRaises(ValueError):
                gate_110.check_focused_suites(weakened)

    def test_v0110_regression_1762_and_1763_suites_fail_closed(self) -> None:
        contract = json.loads(
            (ROOT / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8")
        )
        gate_110.check_focused_suites(contract)
        for suite_id in ("immediate-nested-join-1762", "covering-index-migration-1763"):
            for field, value in (("required_cases", []), ("e2e_image", "other"),
                                 ("nextest_retries", 1), ("command_argv", ["true"])):
                weakened = copy.deepcopy(contract)
                suite = next(s for s in weakened["required_suites"] if s["id"] == suite_id)
                suite[field] = value
                with self.subTest(suite_id=suite_id, field=field), self.assertRaises(ValueError):
                    gate_110.check_focused_suites(weakened)

    def test_v0110_apple_silicon_only_and_cnpg_arch_build_runs_for_qualification(self) -> None:
        contract = json.loads(
            (ROOT / "tests/release/v0.110.0-qualification.json").read_text(encoding="utf-8")
        )
        ghcr_workflow = (ROOT / ".github/workflows/ghcr.yml").read_text(encoding="utf-8")
        gate_110.check_workflow_and_preserved_policy(contract, self.workflow, ghcr_workflow)
        intel_macos_added = self.workflow.replace(
            "          - os: windows-2022\n",
            "          - os: macos-15-intel\n"
            "            artifact_suffix: macos-amd64\n"
            "            archive_ext: tar.gz\n"
            "          - os: windows-2022\n",
            1,
        )
        with self.assertRaisesRegex(ValueError, "macOS release matrix must exclude Intel artifacts"):
            gate_110.check_workflow_and_preserved_policy(contract, intel_macos_added, ghcr_workflow)
        skipped_for_manual_publication = self.workflow.replace(
            "  publish-docker-arch:\n",
            "  publish-docker-arch:\n"
            "    if: ${{ github.event_name != 'workflow_dispatch' || inputs.qualification_only == true }}\n",
            1,
        )
        with self.assertRaisesRegex(ValueError, "CNPG arch jobs must build"):
            gate_110.check_workflow_and_preserved_policy(contract, skipped_for_manual_publication, ghcr_workflow)
        missing_copy_cmd = self.workflow.replace(" /__pg_trickle_copy_only__", "", 1)
        with self.assertRaisesRegex(ValueError, "CNPG arch jobs must build"):
            gate_110.check_workflow_and_preserved_policy(contract, missing_copy_cmd, ghcr_workflow)
        release_named_branch_allowed = self.workflow.replace(
            ' || "$GITHUB_REF_NAME" == v*', "", 1
        )
        with self.assertRaisesRegex(ValueError, "release-named branches"):
            gate_110.check_workflow_and_preserved_policy(contract, release_named_branch_allowed, ghcr_workflow)
        preflight = plan_mod._job_block(ghcr_workflow, "preflight")
        ghcr_workflow_run_publish = ghcr_workflow.replace(
            preflight,
            preflight.replace("      github.event.workflow_run.event == 'push' &&\n", "", 1),
            1,
        )
        with self.assertRaisesRegex(ValueError, "GHCR job preflight"):
            gate_110.check_workflow_and_preserved_policy(contract, self.workflow, ghcr_workflow_run_publish)

    def test_v0111_release_contract_and_negative_controls(self) -> None:
        contract = json.loads(
            (ROOT / "tests/release/v0.111.0-qualification.json").read_text(encoding="utf-8")
        )
        ghcr_workflow = (ROOT / ".github/workflows/ghcr.yml").read_text(encoding="utf-8")
        plan_mod.validate_workflow_dag(contract, self.workflow)
        gate_111.check_v0111_focused_suites(contract)
        gate_111.check_upgrade_baseline_and_criterion(contract)
        gate_111.check_workflow_and_preserved_policy(contract, self.workflow, ghcr_workflow)

        for shard, count in (("criterion-diff-operators", 46), ("criterion-refresh-bench", 67)):
            plan_mod.validate_criterion_count(contract, shard, count)
            with self.assertRaisesRegex(ValueError, "comparison count"):
                plan_mod.validate_criterion_count(contract, shard, count - 1)

        # Dropping a new focused witness suite must fail closed.
        missing_suite = copy.deepcopy(contract)
        missing_suite["required_suites"] = [
            s for s in missing_suite["required_suites"] if s["id"] != "scheduler-eligibility-1681"
        ]
        with self.assertRaises(ValueError):
            gate_111.check_v0111_focused_suites(missing_suite)

        # Dropping a #1791 centroid probe case from pgvector-1.0.0 must fail closed.
        missing_pgv = copy.deepcopy(contract)
        pgv = next(s for s in missing_pgv["required_suites"] if s["id"] == "pgvector-1.0.0")
        pgv["required_cases"] = [
            c for c in pgv["required_cases"] if "change_limit_probe" not in c
        ]
        with self.assertRaises(ValueError):
            gate_111.check_v0111_focused_suites(missing_pgv)

        # Stale version-sync tag or release-gate script must fail closed.
        bad_sync = copy.deepcopy(contract)
        sync_suite = next(s for s in bad_sync["required_suites"] if s["id"] == "version-sync")
        sync_suite["command_argv"] = ["scripts/check_version_sync.sh", "--expected-tag", "v0.110.0"]
        with self.assertRaisesRegex(ValueError, "version-sync"):
            gate_111.check_v0111_focused_suites(bad_sync)

        bad_gate = copy.deepcopy(contract)
        gate_suite = next(s for s in bad_gate["required_suites"] if s["id"] == "release-gate")
        gate_suite["command_argv"] = ["python3", "scripts/v0_110_0_release_gate.py"]
        with self.assertRaisesRegex(ValueError, "release-gate"):
            gate_111.check_v0111_focused_suites(bad_gate)

        # Weakening Criterion thresholds or baseline identity must fail closed.
        bad_crit = copy.deepcopy(contract)
        budget = next(b for b in bad_crit["performance_budgets"] if b["id"] == "criterion-regression")
        budget["threshold"] = 15.0
        with self.assertRaises(ValueError):
            gate_111.check_upgrade_baseline_and_criterion(bad_crit)

        bad_runtime = copy.deepcopy(contract)
        bad_runtime["performance_baseline"]["qualified_runtime_commit"] = bad_runtime["performance_baseline"]["release_tag_commit"]
        with self.assertRaises(ValueError):
            gate_111.check_upgrade_baseline_and_criterion(bad_runtime)

        # Allowing unsupported v0.106.0 upgrade source must fail closed.
        bad_floor = copy.deepcopy(contract)
        bad_floor["source_versions"].append("0.106.0")
        with self.assertRaises(ValueError):
            gate_111.check_upgrade_baseline_and_criterion(bad_floor)

        # Adding Intel macOS artifact or dropping CNPG/ref/GHCR guards must fail closed.
        intel_macos = self.workflow.replace(
            "          - os: windows-2022\n",
            "          - os: macos-15-intel\n"
            "            artifact_suffix: macos-amd64\n"
            "            archive_ext: tar.gz\n"
            "          - os: windows-2022\n",
            1,
        )
        with self.assertRaisesRegex(ValueError, "macOS release matrix must exclude Intel artifacts"):
            gate_111.check_workflow_and_preserved_policy(contract, intel_macos, ghcr_workflow)
        skipped_for_manual_publication = self.workflow.replace(
            "  publish-docker-arch:\n",
            "  publish-docker-arch:\n"
            "    if: ${{ github.event_name != 'workflow_dispatch' || inputs.qualification_only == true }}\n",
            1,
        )
        with self.assertRaisesRegex(ValueError, "CNPG arch jobs must build"):
            gate_111.check_workflow_and_preserved_policy(contract, skipped_for_manual_publication, ghcr_workflow)
        missing_copy_cmd = self.workflow.replace(" /__pg_trickle_copy_only__", "", 1)
        with self.assertRaisesRegex(ValueError, "CNPG arch jobs must build"):
            gate_111.check_workflow_and_preserved_policy(contract, missing_copy_cmd, ghcr_workflow)
        release_named_branch_allowed = self.workflow.replace(
            ' || "$GITHUB_REF_NAME" == v*', "", 1
        )
        with self.assertRaisesRegex(ValueError, "release-named branches"):
            gate_111.check_workflow_and_preserved_policy(contract, release_named_branch_allowed, ghcr_workflow)
        ghcr_workflow_run_publish = ghcr_workflow.replace(
            "      github.event.workflow_run.event == 'push' &&\n", "", 1
        )
        with self.assertRaisesRegex(ValueError, "GHCR job preflight"):
            gate_111.check_workflow_and_preserved_policy(contract, self.workflow, ghcr_workflow_run_publish)


class ShardedRunnerTests(unittest.TestCase):
    def test_live_rag_shard_mode_runs_requested_cases_only_and_rejects_invalid(self) -> None:
        with tempfile.TemporaryDirectory(dir=live_rag_runner.ROOT) as directory:
            measurement = Path(directory) / "raw/live-rag-100k--live-rag-100k-768.json"

            def fake_run_case(rows, dims, path):
                size = f"{rows // 1000}k"
                for suffix in ("docker-stats.jsonl", "checkpoint.json"):
                    path.with_name(f"live-rag-{size}-{dims}-{suffix}").write_text("{}\n", encoding="utf-8")
                return _live_rag_case(rows, dims, CANDIDATE_COMMIT, "b" * 64)

            with patch.dict(
                os.environ,
                {
                    "PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                    "PGT_RELEASE_CANDIDATE_COMMIT": CANDIDATE_COMMIT,
                    "PGT_RELEASE_ARTIFACT_SHA256": "b" * 64,
                },
            ), patch(
                "sys.argv",
                ["runner", "--shard-id", "live-rag-100k-768", "--case", "100000:768"],
            ), patch.object(live_rag_runner, "run_case", side_effect=fake_run_case) as mocked:
                self.assertEqual(live_rag_runner.main(), 0)

            self.assertEqual([(c.args[0], c.args[1]) for c in mocked.call_args_list], [(100_000, 768)])
            report = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(report["status"], "complete")
            self.assertEqual(report["shard_id"], "live-rag-100k-768")
            self.assertEqual(report["selected_cases"], [[100_000, 768]])
            self.assertEqual(len(report["raw_evidence_files"]), 2)
            self.assertFalse(measurement.with_name("live-rag-100k-decision-table.md").exists())

        for bad_argv in (
            ["--shard-id", "bad", "--case", "1000000:384"],
            ["--shard-id", "dup", "--case", "10000:384", "--case", "10000:384"],
            ["--shard-id", "mix", "--case", "10000:384", "--rows", "10000", "--dimensions", "384"],
        ):
            with self.subTest(bad_argv=bad_argv), patch("sys.argv", ["runner", *bad_argv]):
                with self.assertRaises(SystemExit):
                    live_rag_runner.main()

    def test_centroid_cost_shard_mode_runs_single_dimension(self) -> None:
        with tempfile.TemporaryDirectory(dir=centroid_runner.ROOT) as directory:
            measurement = Path(directory) / "centroid-cost-matrix--centroid-cost-384.json"
            seen = []

            def fake_run_case(dims, rew, cache_mode, concurrent_writer, path):
                seen.append((dims, rew, cache_mode, concurrent_writer))
                wm = "concurrent" if concurrent_writer else "serial"
                stem = f"centroid-cost-{cache_mode}-{wm}-{dims}-batch-{rew}"
                path.with_name(f"{stem}.log").write_text("ok\n", encoding="utf-8")
                path.with_name(f"{stem}-docker-stats.jsonl").write_text("{}\n", encoding="utf-8")
                return {
                    "dimensions": dims,
                    "rows": centroid_runner.ROWS,
                    "changed_rows_per_round": rew,
                    "cache_mode": cache_mode,
                    "concurrent_writer": concurrent_writer,
                }

            with patch.dict(
                os.environ,
                {
                    "PGS_RELEASE_MEASUREMENT_JSON": str(measurement),
                    "PGT_RELEASE_CANDIDATE_COMMIT": CANDIDATE_COMMIT,
                    "PGT_RELEASE_ARTIFACT_SHA256": "b" * 64,
                },
            ), patch.object(centroid_runner, "run_case", side_effect=fake_run_case):
                self.assertEqual(
                    centroid_runner.main(["--shard-id", "centroid-cost-384", "--dimensions", "384"]),
                    0,
                )

            self.assertEqual(len(seen), 6)
            self.assertTrue(all(dims == 384 for dims, *_ in seen))
            report = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(report["status"], "complete")
            self.assertEqual(report["shard_id"], "centroid-cost-384")
            self.assertEqual(report["dimensions"], [384])
            self.assertEqual(len(report["raw_evidence_files"]), 12)

    def test_criterion_shard_mode_runs_fixed_pairs_and_archives_raw_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            contract = root / "tests/release/v0.109.0-qualification.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(
                json.dumps(
                    {
                        "source_versions": ["0.108.3"],
                        "performance_budgets": [
                            {"id": "criterion-regression", "threshold": 10, "minimum_absolute_delta_ns": 250}
                        ],
                    }
                ),
                encoding="utf-8",
            )
            measurement = root / "qualification-logs/raw/criterion--criterion-refresh-bench.json"
            measurement.parent.mkdir(parents=True)
            calls = []

            def fake_run(command, *, cwd, env=None, log_path=None):
                calls.append((command, cwd, env))
                if command[:2] == ["git", "worktree"]:
                    Path(command[-2]).mkdir(parents=True)
                elif command[0] == "bash":
                    estimate_path = Path(env["BENCH_EXEC_DIR"]) / "target/criterion/refresh_bench/case/new/estimates.json"
                    estimate_path.parent.mkdir(parents=True, exist_ok=True)
                    estimate_path.write_text(json.dumps({"mean": {"estimate": 2_000.0}}), encoding="utf-8")
                    manifest = {
                        "profile": "bench",
                        "features": "pg18",
                        "cargo_lock_sha256": "c" * 64,
                        "criterion_version": "0.5.1",
                        "preload_library": {
                            "path": "target/libpg_stub.so",
                            "size_bytes": 128,
                            "sha256": "e" * 64,
                        },
                        "binaries": {
                            "refresh_bench": {"path": "target/bench", "size_bytes": 1024, "sha256": "d" * 64}
                        },
                    }
                    Path(env["BENCH_BINARY_MANIFEST"]).write_text(json.dumps(manifest), encoding="utf-8")
                    if log_path:
                        log_path.write_text("synthetic runner log\n", encoding="utf-8")

            with (
                patch.object(criterion_runner, "PACKAGE_VERSION", "0.109.0"),
                patch.object(criterion_runner, "ROOT", root),
                patch.object(criterion_runner, "run", side_effect=fake_run),
                patch.object(criterion_runner, "git_commit", return_value="a" * 40),
                patch.object(
                    criterion_runner,
                    "collect_environment",
                    return_value={
                        "runner": {},
                        "host": {"topology": {"available_cpu_ids": [0], "measurement_cpu_id": 0}},
                    },
                ),
                patch.object(criterion_runner.subprocess, "run"),
                patch.dict(os.environ, {"PGS_RELEASE_MEASUREMENT_JSON": str(measurement)}),
            ):
                rc = criterion_runner.main(
                    ["--same-source", "--shard-id", "criterion-refresh-bench", "--bench", "refresh_bench"]
                )
            self.assertEqual(rc, 0)
            bench_calls = [cmd for cmd, _, _ in calls if cmd[0] == "bash"]
            self.assertEqual(len(bench_calls), 6)
            for cmd in bench_calls:
                self.assertIn("refresh_bench", cmd)
                self.assertNotIn("diff_operators", cmd)
            result = json.loads(measurement.read_text(encoding="utf-8"))
            self.assertEqual(result["shard_id"], "criterion-refresh-bench")
            self.assertEqual(result["benches"], ["refresh_bench"])
            self.assertEqual(result["status"], "pass")
            self.assertEqual(result["paired_repetitions"], 3)
            archive_rel = result["raw_evidence_files"][0]
            self.assertTrue(archive_rel.endswith("criterion-estimates-criterion-refresh-bench.tar.gz"))
            self.assertTrue((root / archive_rel).is_file())
            self.assertFalse((root / "qualification-logs/raw/criterion-raw-criterion-refresh-bench/runs").exists())

    def test_run_release_suite_rejects_unknown_shard_id(self) -> None:
        contract = json.loads(
            (ROOT / "tests/release/v0.109.0-qualification.json").read_text(encoding="utf-8")
        )
        (ROOT / "target").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="pgt-bad-shard-", dir=ROOT / "target") as directory:
            temp = Path(directory)
            archive, _, _, _ = _make_candidate_archive(temp, contract)
            completed = subprocess.run(
                [
                    sys.executable,
                    "scripts/run_release_suite.py",
                    "--qualification",
                    str(ROOT / "tests/release/v0.109.0-qualification.json"),
                    "--suite",
                    "live-rag-100k",
                    "--shard-id",
                    "nonexistent-shard",
                    "--artifact",
                    str(archive),
                    "--candidate-commit",
                    CANDIDATE_COMMIT,
                    "--log",
                    str(temp / "shard.log"),
                    "--result",
                    str(temp / "shard.json"),
                ],
                cwd=ROOT,
                text=True,
                capture_output=True,
                check=False,
            )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("unknown shard", completed.stderr)


class ParallelEvidenceAssemblyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.contract = json.loads(
            (ROOT / "tests/release/v0.109.0-qualification.json").read_text(encoding="utf-8")
        )

    def test_full_parallel_assembly_succeeds_and_is_deterministic(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            contract_path, artifacts_dir, archive_path, digest = _build_synthetic_parallel_workspace(
                workspace, self.contract, criterion_outlier=True
            )
            output_dir = workspace / "qualification-logs"
            step_summary = workspace / "step-summary.md"
            github_jobs = [
                {
                    "name": "Test release artifact",
                    "conclusion": "success",
                    "created_at": "2026-12-13T16:54:00Z",
                    "started_at": "2026-12-13T16:54:10Z",
                    "completed_at": "2026-12-13T16:55:00Z",
                },
                {
                    "name": "Packaged release qualification (heavy / live-rag-100k-1536)",
                    "conclusion": "success",
                    "created_at": "2026-12-13T16:55:05Z",
                    "started_at": "2026-12-13T16:55:35Z",
                    "completed_at": "2026-12-13T17:50:35Z",
                },
                {
                    "name": "Packaged release qualification (regular / pgvector-1.0.0)",
                    "conclusion": "success",
                    "created_at": "2026-12-13T16:55:05Z",
                    "started_at": "2026-12-13T16:55:20Z",
                    "completed_at": "2026-12-13T17:40:20Z",
                },
                {
                    "name": "Packaged release qualification",
                    "status": "in_progress",
                    "created_at": "2026-12-13T17:50:40Z",
                    "started_at": "2026-12-13T17:50:50Z",
                    "completed_at": None,
                },
            ]
            outcome = assembler.assemble_qualification(
                qualification_path=contract_path,
                artifacts_dir=artifacts_dir,
                output_dir=output_dir,
                candidate_commit=CANDIDATE_COMMIT,
                linux_artifact_path=archive_path,
                workspace=workspace,
                github_jobs=github_jobs,
                step_summary_path=step_summary,
            )
            self.assertEqual(outcome["status"], "assembled")
            self.assertEqual(
                outcome["merged_suites"],
                ["centroid-cost-matrix", "criterion-regression", "live-rag-100k"],
            )

            # Verify live-rag-100k canonical output, decision table, SVG plots, and validation.
            rag_result = json.loads((output_dir / "results/live-rag-100k.json").read_text(encoding="utf-8"))
            self.assertEqual(rag_result["status"], "passed")
            self.assertEqual(rag_result["executed_tests"], 6)
            self.assertEqual(
                [(c["rows"], c["dimensions"]) for c in rag_result["measurement"]["cases"]],
                list(plan_mod.LIVE_RAG_CASES),
            )
            self.assertTrue((output_dir / "raw/live-rag-100k-decision-table.md").is_file())
            self.assertTrue((output_dir / "raw/live-rag-100k-maintenance-p50.svg").is_file())
            self.assertTrue((output_dir / "raw/live-rag-100k-hybrid-recall.svg").is_file())
            self.assertEqual(len(rag_result["installation_observations"]), 3)
            release_evidence.validate_pgvector_measurement(
                "live-rag-100k", rag_result["measurement"], [rag_result], self.contract
            )

            # Verify centroid-cost-matrix merged all 18 combinations in canonical order.
            centroid_result = json.loads((output_dir / "results/centroid-cost-matrix.json").read_text(encoding="utf-8"))
            self.assertEqual(centroid_result["executed_tests"], 18)
            self.assertEqual(len(centroid_result["measurement"]["cases"]), 18)
            expected_centroid_order = [
                (dim, rew, cm, cw)
                for dim in plan_mod.CENTROID_DIMENSIONS
                for rew in plan_mod.CENTROID_REWRITES
                for cm, cw in plan_mod.CENTROID_MODES
            ]
            self.assertEqual(
                [
                    (c["dimensions"], c["changed_rows_per_round"], c["cache_mode"], c["concurrent_writer"])
                    for c in centroid_result["measurement"]["cases"]
                ],
                expected_centroid_order,
            )
            release_evidence.validate_pgvector_measurement(
                "centroid-cost-matrix", centroid_result["measurement"], [centroid_result], self.contract
            )

            # Verify criterion-regression merged both bench targets cleanly.
            criterion_result = json.loads((output_dir / "results/criterion-regression.json").read_text(encoding="utf-8"))
            self.assertEqual(criterion_result["executed_tests"], 4)
            self.assertEqual(criterion_result["measurement"]["compared_benchmarks"], 4)
            self.assertEqual(criterion_result["measurement"]["maximum_mean_regression_pct"], 0.0)
            self.assertAlmostEqual(criterion_result["measurement"]["maximum_raw_mean_regression_pct"], 30.1)
            self.assertEqual(len(criterion_result["measurement"]["diagnostic_warnings"]), 1)
            self.assertEqual(
                criterion_result["measurement"]["diagnostic_warnings"][0]["code"],
                "material_pair_outliers_below_median_gate",
            )
            self.assertEqual(
                [b["label"] for b in criterion_result["measurement"]["benchmarks"]],
                [
                    "diff_operators/case_a",
                    "diff_operators/case_subfloor",
                    "refresh_bench/case_a",
                    "refresh_bench/case_subfloor",
                ],
            )
            self.assertEqual(len(criterion_result["measurement_evidence"]["attachments"]), 4)

            # Verify timing summary & step summary output.
            timing_summary = json.loads((output_dir / "TIMING-SUMMARY.json").read_text(encoding="utf-8"))
            self.assertEqual(timing_summary["artifact_timings"]["jobs_reported"], 17)
            self.assertIsNotNone(timing_summary["github_actions"])
            self.assertIn("Packaged Release Qualification Timing Summary", step_summary.read_text(encoding="utf-8"))
            self.assertIn("Critical path (excl. queueing)", step_summary.read_text(encoding="utf-8"))

            # All 40 contract suite results exist in qualification-logs/results/.
            result_ids = {
                path.stem
                for path in (output_dir / "results").glob("*.json")
                if not path.name.endswith(".installation.json")
            }
            expected_ids = {suite["id"] for suite in self.contract["required_suites"]}
            self.assertEqual(result_ids, expected_ids)

    def test_negative_controls_block_assembly_and_publication(self) -> None:
        scenarios = [
            "missing-artifact",
            "unexpected-artifact",
            "file-collision",
            "missing-shard",
            "duplicate-shard",
            "failed-shard",
            "retried-shard",
            "mixed-candidate-commit",
            "mixed-artifact-digest",
            "mismatched-postgres-version",
            "missing-live-rag-case",
            "duplicate-criterion-label",
            "criterion-invalid-status",
            "criterion-missing-diagnostic-warning",
            "criterion-malformed-diagnostic-warning",
            "criterion-float-diagnostic-warning-pair",
            "criterion-mismatched-diagnostic-warning",
            "criterion-incomplete-pairs",
            "criterion-mismatched-provenance",
            "criterion-mismatched-criterion-version",
            "criterion-mismatched-samples",
            "criterion-missing-measurement-cpu",
            "criterion-mismatched-measurement-cpu",
            "criterion-non-native-runner",
            "criterion-missing-execution-order-seed",
            "criterion-mismatched-execution-order-seed",
            "criterion-mismatched-execution-order",
            "criterion-mismatched-execution-order-strategy",
            "criterion-missing-provenance",
            "criterion-missing-preload-identity",
            "criterion-missing-sample-size",
            "criterion-mismatched-sample-size",
            "criterion-missing-measurement-time",
            "criterion-mismatched-measurement-time",
            "criterion-missing-warm-up",
            "criterion-mismatched-warm-up",
            "criterion-malformed-settings",
            "criterion-boolean-numeric-setting",
            "criterion-float-numeric-setting",
            "criterion-missing-raw-evidence",
            "criterion-raw-digest",
            "criterion-archive-estimate-mismatch",
            "criterion-archive-incomplete",
            "criterion-malformed-archive",
            "criterion-material-regression",
            "tampered-attachment",
            "unsharded-and-sharded-duplicate",
        ]
        for scenario in scenarios:
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                workspace = Path(directory)
                contract_path, artifacts_dir, archive_path, _ = _build_synthetic_parallel_workspace(
                    workspace, self.contract
                )
                output_dir = workspace / "qualification-logs"

                if scenario == "missing-artifact":
                    import shutil
                    shutil.rmtree(artifacts_dir / "qualification-evidence-heavy-live-rag-100k-1536")
                    expected_error = "missing expected qualification artifacts"
                elif scenario == "unexpected-artifact":
                    extra = artifacts_dir / "qualification-evidence-rogue"
                    extra.mkdir()
                    (extra / "rogue.txt").write_text("rogue\n", encoding="utf-8")
                    expected_error = "unexpected qualification artifacts"
                elif scenario == "file-collision":
                    dup = artifacts_dir / "qualification-evidence-heavy-centroid-cost-384/results/package-smoke.json"
                    dup.parent.mkdir(parents=True, exist_ok=True)
                    dup.write_text("{}\n", encoding="utf-8")
                    expected_error = "file collision"
                elif scenario == "missing-shard":
                    (
                        artifacts_dir
                        / "qualification-evidence-heavy-centroid-cost-1536/shards/centroid-cost-matrix/centroid-cost-1536.json"
                    ).unlink()
                    expected_error = "missing required shards"
                elif scenario == "duplicate-shard":
                    src = (
                        artifacts_dir
                        / "qualification-evidence-heavy-centroid-cost-768/shards/centroid-cost-matrix/centroid-cost-768.json"
                    )
                    dst = (
                        artifacts_dir
                        / "qualification-evidence-heavy-centroid-cost-768/shards/centroid-cost-matrix/centroid-cost-768-copy.json"
                    )
                    dst.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
                    expected_error = "duplicate shard result"
                elif scenario == "failed-shard":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-100k-768/shards/live-rag-100k/live-rag-100k-768.json"
                    )
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["status"] = "failed"
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "did not pass"
                elif scenario == "retried-shard":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-100k-768/shards/live-rag-100k/live-rag-100k-768.json"
                    )
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["retry_count"] = 1
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "recorded retries"
                elif scenario == "mixed-candidate-commit":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-heavy-centroid-cost-768/shards/centroid-cost-matrix/centroid-cost-768.json"
                    )
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["candidate_commit"] = OTHER_COMMIT
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "different candidate commit"
                elif scenario == "mixed-artifact-digest":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-regular-pgvector-1.0.0/results/pgvector-1.0.0.json"
                    )
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["artifact_digest"] = "0" * 64
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "artifact_digest does not match"
                elif scenario == "mismatched-postgres-version":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-100k-768/shards/live-rag-100k/live-rag-100k-768.json"
                    )
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["postgresql_version"] = "18.7"
                    rec["installation_observations"][0]["server"]["server_version"] = "18.7"
                    mp = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-100k-768/raw/live-rag-100k--live-rag-100k-768.json"
                    )
                    meas = json.loads(mp.read_text(encoding="utf-8"))
                    meas["postgresql_version"] = "18.7"
                    mp.write_text(json.dumps(meas, indent=2) + "\n", encoding="utf-8")
                    mb = mp.read_bytes()
                    rec["measurement"] = meas
                    rec["measurement_evidence"]["bytes"] = len(mb)
                    rec["measurement_evidence"]["sha256"] = hashlib.sha256(mb).hexdigest()
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "different PostgreSQL versions"
                elif scenario == "missing-live-rag-case":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-10k-100k-384/shards/live-rag-100k/live-rag-10k-100k-384.json"
                    )
                    mp = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-10k-100k-384/raw/live-rag-100k--live-rag-10k-100k-384.json"
                    )
                    meas = json.loads(mp.read_text(encoding="utf-8"))
                    meas["cases"].pop()
                    mp.write_text(json.dumps(meas, indent=2) + "\n", encoding="utf-8")
                    mb = mp.read_bytes()
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["measurement"] = meas
                    rec["measurement_evidence"]["bytes"] = len(mb)
                    rec["measurement_evidence"]["sha256"] = hashlib.sha256(mb).hexdigest()
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "assigned"
                elif scenario == "duplicate-criterion-label":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-regular-criterion-diff-operators/shards/criterion-regression/criterion-diff-operators.json"
                    )
                    mp = (
                        artifacts_dir
                        / "qualification-evidence-regular-criterion-diff-operators/raw/criterion--criterion-diff-operators.json"
                    )
                    meas = json.loads(mp.read_text(encoding="utf-8"))
                    meas["benchmarks"][0]["label"] = "refresh_bench/case_a"
                    mp.write_text(json.dumps(meas, indent=2) + "\n", encoding="utf-8")
                    mb = mp.read_bytes()
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["measurement"] = meas
                    rec["measurement_evidence"]["bytes"] = len(mb)
                    rec["measurement_evidence"]["sha256"] = hashlib.sha256(mb).hexdigest()
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "duplicate benchmark label"
                elif scenario == "criterion-material-regression":
                    p = (
                        artifacts_dir
                        / "qualification-evidence-regular-criterion-refresh-bench/shards/criterion-regression/criterion-refresh-bench.json"
                    )
                    mp = (
                        artifacts_dir
                        / "qualification-evidence-regular-criterion-refresh-bench/raw/criterion--criterion-refresh-bench.json"
                    )
                    meas = json.loads(mp.read_text(encoding="utf-8"))
                    meas["benchmarks"][0]["delta_ns"] = 500.0
                    meas["benchmarks"][0]["regression_pct"] = 25.0
                    mp.write_text(json.dumps(meas, indent=2) + "\n", encoding="utf-8")
                    mb = mp.read_bytes()
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["measurement"] = meas
                    rec["measurement_evidence"]["bytes"] = len(mb)
                    rec["measurement_evidence"]["sha256"] = hashlib.sha256(mb).hexdigest()
                    p.write_text(json.dumps(rec), encoding="utf-8")
                    expected_error = "regressed by"
                elif scenario in {
                    "criterion-invalid-status",
                    "criterion-missing-diagnostic-warning",
                    "criterion-malformed-diagnostic-warning",
                    "criterion-float-diagnostic-warning-pair",
                    "criterion-mismatched-diagnostic-warning",
                    "criterion-incomplete-pairs",
                    "criterion-mismatched-provenance",
                    "criterion-mismatched-criterion-version",
                    "criterion-mismatched-preload-identity",
                    "criterion-mismatched-samples",
                    "criterion-missing-measurement-cpu",
                    "criterion-mismatched-measurement-cpu",
                    "criterion-non-native-runner",
                    "criterion-missing-execution-order-seed",
                    "criterion-mismatched-execution-order-seed",
                    "criterion-mismatched-execution-order",
                    "criterion-mismatched-execution-order-strategy",
                    "criterion-missing-execution-context",
                    "criterion-missing-sample-size",
                    "criterion-mismatched-sample-size",
                    "criterion-missing-measurement-time",
                    "criterion-mismatched-measurement-time",
                    "criterion-missing-warm-up",
                    "criterion-mismatched-warm-up",
                    "criterion-malformed-settings",
                    "criterion-boolean-numeric-setting",
                    "criterion-float-numeric-setting",
                    "criterion-missing-provenance",
                    "criterion-missing-preload-identity",
                    "criterion-missing-raw-evidence",
                    "criterion-raw-digest",
                    "criterion-archive-estimate-mismatch",
                    "criterion-archive-incomplete",
                    "criterion-malformed-archive",
                }:
                    p = (
                        artifacts_dir
                        / "qualification-evidence-regular-criterion-refresh-bench/shards/criterion-regression/criterion-refresh-bench.json"
                    )
                    mp = (
                        artifacts_dir
                        / "qualification-evidence-regular-criterion-refresh-bench/raw/criterion--criterion-refresh-bench.json"
                    )
                    meas = json.loads(mp.read_text(encoding="utf-8"))
                    if scenario == "criterion-invalid-status":
                        meas["status"] = "inconclusive"
                        expected_error = "only pass is acceptable"
                    elif scenario == "criterion-missing-diagnostic-warning":
                        del meas["diagnostic_warnings"]
                        expected_error = "Criterion diagnostic warnings are missing or malformed"
                    elif scenario == "criterion-malformed-diagnostic-warning":
                        meas["diagnostic_warnings"] = [
                            {
                                "code": "material_pair_outliers_below_median_gate",
                                "benchmark": "refresh_bench/case_a",
                                "pairs": [True],
                            }
                        ]
                        expected_error = "Criterion diagnostic warnings are missing or malformed"
                    elif scenario == "criterion-float-diagnostic-warning-pair":
                        meas["diagnostic_warnings"] = [
                            {
                                "code": "material_pair_outliers_below_median_gate",
                                "benchmark": "refresh_bench/case_a",
                                "pairs": [1.0],
                            }
                        ]
                        expected_error = "Criterion diagnostic warnings are missing or malformed"
                    elif scenario == "criterion-mismatched-diagnostic-warning":
                        meas["diagnostic_warnings"] = [
                            {
                                "code": "material_pair_outliers_below_median_gate",
                                "benchmark": "bad",
                                "pairs": [1],
                            }
                        ]
                        expected_error = "structured comparison does not match raw estimates"
                    elif scenario == "criterion-incomplete-pairs":
                        meas["benchmarks"][0]["pairs"].pop()
                        expected_error = "non-passing or incomplete pairs"
                    elif scenario == "criterion-mismatched-provenance":
                        meas["provenance"]["candidate"]["commit"] = OTHER_COMMIT
                        expected_error = "provenance identities are incomplete or mismatched"
                    elif scenario == "criterion-mismatched-criterion-version":
                        meas["provenance"]["baseline"]["builds"]["criterion_version"] = "0.6.0"
                        expected_error = "used mismatched Criterion versions"
                    elif scenario == "criterion-mismatched-preload-identity":
                        meas["provenance"]["candidate"]["builds"]["preload_library"]["sha256"] = "f" * 64
                        expected_error = "baseline and candidate preload libraries differ"
                    elif scenario == "criterion-mismatched-samples":
                        next(sample for sample in meas["samples"] if sample["side"] == "candidate")[
                            "source_commit"
                        ] = OTHER_COMMIT
                        expected_error = "sample source commit is mismatched"
                    elif scenario == "criterion-missing-measurement-cpu":
                        del meas["provenance"]["environment"]["host"]["topology"]["measurement_cpu_id"]
                        expected_error = "measurement CPU affinity is missing or invalid"
                    elif scenario == "criterion-mismatched-measurement-cpu":
                        meas["samples"][0]["measurement_cpu_id"] = 1
                        expected_error = "sample measurement CPU affinity is mismatched"
                    elif scenario == "criterion-non-native-runner":
                        meas["provenance"]["environment"]["runner"]["architecture"] = "ARM64"
                        meas["provenance"]["environment"]["host"]["architecture"] = "aarch64"
                        meas["provenance"]["environment"]["build"]["target"] = "aarch64-unknown-linux-gnu"
                        expected_error = "must use a native Linux/AMD64 runner"
                    elif scenario == "criterion-missing-execution-order-seed":
                        del meas["execution_order_seed"]
                        expected_error = "execution-order seed is missing or mismatched"
                    elif scenario == "criterion-mismatched-execution-order-seed":
                        meas["execution_order_seed"] += 1
                        expected_error = "execution-order seed is missing or mismatched"
                    elif scenario == "criterion-mismatched-execution-order":
                        meas["execution_order"][0], meas["execution_order"][1] = (
                            meas["execution_order"][1],
                            meas["execution_order"][0],
                        )
                        expected_error = "execution order does not match its seed"
                    elif scenario == "criterion-mismatched-execution-order-strategy":
                        meas["execution_order_strategy"] = "fixed"
                        expected_error = "paired protocol drifted"
                    elif scenario == "criterion-missing-execution-context":
                        del meas["criterion_settings"]
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-missing-sample-size":
                        del meas["criterion_settings"]["sample_size"]
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-mismatched-sample-size":
                        meas["criterion_settings"]["sample_size"] = 99
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-missing-measurement-time":
                        del meas["criterion_settings"]["measurement_time_seconds"]
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-mismatched-measurement-time":
                        meas["criterion_settings"]["measurement_time_seconds"] = 6
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-missing-warm-up":
                        del meas["criterion_settings"]["warm_up_seconds"]
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-mismatched-warm-up":
                        meas["criterion_settings"]["warm_up_seconds"] = 2
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-malformed-settings":
                        meas["criterion_settings"]["measurement_time_seconds"] = "5"
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-boolean-numeric-setting":
                        meas["criterion_settings"]["warm_up_seconds"] = True
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-float-numeric-setting":
                        meas["criterion_settings"]["measurement_time_seconds"] = 5.0
                        expected_error = "Criterion sampling settings are missing or mismatched"
                    elif scenario == "criterion-missing-provenance":
                        del meas["provenance"]
                        expected_error = "missing provenance"
                    elif scenario == "criterion-missing-preload-identity":
                        del meas["provenance"]["baseline"]["builds"]["preload_library"]
                        expected_error = "baseline preload library identity is missing or malformed"
                    elif scenario == "criterion-missing-raw-evidence":
                        meas["raw_evidence_files"] = []
                        meas["raw_evidence"] = []
                        expected_error = "must have one checksummed raw archive"
                    elif scenario == "criterion-raw-digest":
                        meas["raw_evidence"][0]["sha256"] = "0" * 64
                        expected_error = "raw evidence digest mismatch"
                    elif scenario == "criterion-malformed-archive":
                        criterion_archive_path = (
                            artifacts_dir
                            / "qualification-evidence-regular-criterion-refresh-bench/raw/criterion-raw-criterion-refresh-bench/criterion-estimates-criterion-refresh-bench.tar.gz"
                        )
                        criterion_archive_path.write_bytes(b"not a gzip tar archive")
                        archive_bytes = criterion_archive_path.read_bytes()
                        meas["raw_evidence"][0]["size_bytes"] = len(archive_bytes)
                        meas["raw_evidence"][0]["sha256"] = hashlib.sha256(archive_bytes).hexdigest()
                        expected_error = "not a readable gzip tar archive"
                    else:
                        criterion_archive_path = (
                            artifacts_dir
                            / "qualification-evidence-regular-criterion-refresh-bench/raw/criterion-raw-criterion-refresh-bench/criterion-estimates-criterion-refresh-bench.tar.gz"
                        )
                        with tarfile.open(criterion_archive_path, "r:gz") as archive:
                            entries = {
                                member.name: archive.extractfile(member).read()
                                for member in archive.getmembers()
                                if member.isfile()
                            }
                        estimate_path = (
                            f"runs/01-{meas['execution_order'][0]}/criterion/refresh_bench/case_a/new/estimates.json"
                        )
                        if scenario == "criterion-archive-estimate-mismatch":
                            estimate = json.loads(entries[estimate_path])
                            estimate["mean"]["estimate"] = 9_999.0
                            entries[estimate_path] = json.dumps(estimate).encode()
                        else:
                            del entries[estimate_path]
                        with tarfile.open(criterion_archive_path, "w:gz") as archive:
                            for name, data in entries.items():
                                info = tarfile.TarInfo(name)
                                info.size = len(data)
                                archive.addfile(info, io.BytesIO(data))
                        archive_bytes = criterion_archive_path.read_bytes()
                        meas["raw_evidence"][0]["size_bytes"] = len(archive_bytes)
                        meas["raw_evidence"][0]["sha256"] = hashlib.sha256(archive_bytes).hexdigest()
                        expected_error = "raw archive estimates do not match measurement sample 1"
                    mp.write_text(json.dumps(meas, indent=2) + "\n", encoding="utf-8")
                    mb = mp.read_bytes()
                    rec = json.loads(p.read_text(encoding="utf-8"))
                    rec["measurement"] = meas
                    if scenario in {
                        "criterion-archive-estimate-mismatch",
                        "criterion-archive-incomplete",
                        "criterion-malformed-archive",
                    }:
                        for attachment in rec["measurement_evidence"]["attachments"]:
                            if attachment["path"] == meas["raw_evidence"][0]["path"]:
                                attachment["bytes"] = meas["raw_evidence"][0]["size_bytes"]
                                attachment["sha256"] = meas["raw_evidence"][0]["sha256"]
                    rec["measurement_evidence"]["bytes"] = len(mb)
                    rec["measurement_evidence"]["sha256"] = hashlib.sha256(mb).hexdigest()
                    p.write_text(json.dumps(rec), encoding="utf-8")
                elif scenario == "tampered-attachment":
                    att = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-100k-768/raw/live-rag-100k-768-checkpoint.json"
                    )
                    att.write_text('{"tampered": true}\n', encoding="utf-8")
                    expected_error = "mismatched size/digest"
                else:
                    assert scenario == "unsharded-and-sharded-duplicate"
                    dup = (
                        artifacts_dir
                        / "qualification-evidence-heavy-live-rag-100k-768/results/live-rag-100k.json"
                    )
                    dup.parent.mkdir(parents=True, exist_ok=True)
                    dup.write_text(json.dumps({"suite_id": "live-rag-100k"}), encoding="utf-8")
                    expected_error = "duplicate suite result for sharded suite"

                with self.assertRaisesRegex(ValueError, expected_error):
                    assembler.assemble_qualification(
                        qualification_path=contract_path,
                        artifacts_dir=artifacts_dir,
                        output_dir=output_dir,
                        candidate_commit=CANDIDATE_COMMIT,
                        linux_artifact_path=archive_path,
                        workspace=workspace,
                    )
                # Partial timing and diagnostic evidence must still be retained even on failure.
                self.assertTrue((output_dir / "TIMING-SUMMARY.json").is_file())

    def test_end_to_end_assembly_evidence_writer_and_asset_stager(self) -> None:
        """Exercise assemble -> release_evidence -> stage_release_assets with real CLI checks."""
        # Build a focused schema-v3 contract containing all 3 sharded suites + database-workloads + release-gate.
        sharded_ids = {
            "live-rag-100k",
            "centroid-cost-matrix",
            "criterion-regression",
            "database-workloads",
            "release-gate",
        }
        mini_contract = {
            "contract_version": 3,
            "release_version": "0.109.0",
            "source_versions": ["0.108.3", "0.106.1"],
            "postgresql_major": 18,
            "build_kind": "exact-release",
            "feature_scope": "default-release",
            "build_provenance": self.contract["build_provenance"],
            "candidate_identity": {"required": True},
            "database_settings": self.contract["database_settings"],
            "required_suites": [
                copy.deepcopy(s) for s in self.contract["required_suites"] if s["id"] in sharded_ids
            ],
            "artifacts": [
                {
                    "id": "linux-amd64",
                    "platform": "linux-amd64",
                    "support_tier": "build-only",
                    "required": True,
                    "postgresql_major": 18,
                    "version": "0.109.0",
                }
            ],
            "workloads": [copy.deepcopy(self.contract["workloads"][0])],
            "performance_budgets": copy.deepcopy(self.contract["performance_budgets"]),
            "evidence": self.contract["evidence"],
        }

        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            contract_path, artifacts_dir, archive_path, digest = _build_synthetic_parallel_workspace(
                workspace, mini_contract
            )
            # Attach valid database-workloads measurement so release_evidence validates both performance budgets.
            wl_spec = mini_contract["workloads"][0]
            base_case = {
                "source_write_p50_ms": 8.0,
                "source_write_p95_ms": 10.0,
                "source_write_p99_ms": 12.0,
                "throughput_rows_per_second": 1000.0,
                "write_errors": 0,
                **wl_spec["offered_load"],
                "refresh_p95_ms": 10.0,
                "freshness_p95_ms": 20.0,
                "cpu_percent_peak": 50.0,
                "memory_peak_bytes": 1024,
                "wal_bytes": 1024,
                "change_backlog_rows": 10,
                "temp_spill_bytes": 0,
                "output_log_bytes": 1024,
                "storage_growth_bytes": 1024,
                "exact_result": True,
                "effective_strategy": "DIFFERENTIAL",
                "full_fallback_count": 0,
            }
            db_meas = {
                "kind": "database-workloads",
                "postgresql_version": "18.6",
                "durability_settings": mini_contract["database_settings"],
                "candidate_commit": CANDIDATE_COMMIT,
                "artifact_digest": digest,
                "workloads": [
                    {
                        "id": wl_spec["id"],
                        "population_rows": wl_spec["population_rows"],
                        "batch_rows": wl_spec["batch_rows"],
                        "offered_load": wl_spec["offered_load"],
                        "cases": {
                            "no-maintenance": {**base_case, "effective_strategy": "NONE"},
                            "capture-only": dict(base_case),
                            "active-refresh": dict(base_case),
                        },
                    }
                ],
            }
            db_art = artifacts_dir / "qualification-evidence-regular-database-workloads"
            db_raw = db_art / "raw/database-workloads.json"
            db_raw.parent.mkdir(parents=True, exist_ok=True)
            db_raw.write_text(json.dumps(db_meas, indent=2) + "\n", encoding="utf-8")
            db_raw_bytes = db_raw.read_bytes()
            db_res_path = db_art / "results/database-workloads.json"
            db_res = json.loads(db_res_path.read_text(encoding="utf-8"))
            db_res["measurement"] = db_meas
            db_res["measurement_evidence"] = {
                "path": "qualification-logs/raw/database-workloads.json",
                "bytes": len(db_raw_bytes),
                "sha256": hashlib.sha256(db_raw_bytes).hexdigest(),
                "attachments": [],
            }
            db_res_path.write_text(json.dumps(db_res, indent=2), encoding="utf-8")

            output_dir = workspace / "qualification-logs"
            assembler.assemble_qualification(
                qualification_path=contract_path,
                artifacts_dir=artifacts_dir,
                output_dir=output_dir,
                candidate_commit=CANDIDATE_COMMIT,
                linux_artifact_path=archive_path,
                workspace=workspace,
            )

            # Run real scripts/release_evidence.py against the assembled results.
            suite_args = []
            for res in sorted((output_dir / "results").glob("*.json")):
                suite_args.extend(["--suite-result", str(res)])
            completed = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts/release_evidence.py"),
                    "--output",
                    str(output_dir / "RELEASE-EVIDENCE.json"),
                    "--version",
                    "0.109.0",
                    "--candidate-commit",
                    CANDIDATE_COMMIT,
                    "--qualification",
                    str(contract_path),
                    "--artifact",
                    str(archive_path),
                    *suite_args,
                ],
                cwd=workspace,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            manifest = json.loads((output_dir / "RELEASE-EVIDENCE.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["status"], "passed")
            self.assertEqual(manifest["missing_required_suites"], [])
            self.assertEqual(manifest["incomplete_required_suites"], [])

            # Actions uploads the contents of qualification-logs/, without the directory prefix.
            evidence_zip = workspace / "qualification-evidence.zip"
            with zipfile.ZipFile(evidence_zip, "w") as archive:
                for path in output_dir.rglob("*"):
                    if path.is_file():
                        archive.write(path, path.relative_to(output_dir))
            reports, raw = publication._criterion_shard_measurements(evidence_zip)
            pins = {
                "runtime_candidate_commit": CANDIDATE_COMMIT,
                "packages": [{"platform": "linux-amd64", "package_sha256": digest}],
                "qualification": {"run": {"run_id": 1, "run_attempt": 1}},
            }
            run = pins["qualification"]["run"]
            run.update(repository="trickle-labs/pg-trickle", repository_id=42, workflow_id=7,
                       workflow_path=".github/workflows/release.yml", event="workflow_dispatch",
                       head_branch="main", candidate_commit=CANDIDATE_COMMIT, conclusion="success")
            repository = {"id": 42, "full_name": run["repository"]}
            source = {
                "id": 1, "run_attempt": 1, "workflow_id": 7, "path": run["workflow_path"],
                "event": "workflow_dispatch", "conclusion": "success", "head_sha": CANDIDATE_COMMIT,
                "head_branch": "main", "repository": repository, "head_repository": repository,
            }
            evidence_sha = publication.file_digest(evidence_zip)
            artifact = {
                "id": 2, "name": "qualification-evidence", "expired": False, "digest": f"sha256:{evidence_sha}",
                "workflow_run": {"id": 1, "head_sha": CANDIDATE_COMMIT, "head_branch": "main",
                                 "repository_id": 42, "head_repository_id": 42},
            }
            index = {"total_count": 1, "artifacts": [artifact]}
            pins["qualification"]["contract"] = {
                "path": str(contract_path.relative_to(workspace)), "sha256": publication.file_digest(contract_path),
            }
            pins["qualification"]["evidence"] = {
                "artifact_id": 2, "artifact_name": artifact["name"], "artifact_sha256": evidence_sha,
                "file_name": "RELEASE-EVIDENCE.json",
                "file_sha256": publication.file_digest(output_dir / "RELEASE-EVIDENCE.json"),
            }
            pins.update(schema_version=2, release_version=mini_contract["release_version"],
                        accepted_release_commit=CANDIDATE_COMMIT,
                        final_acceptance={"kind": "qualification", "status": "passed"})
            with patch.object(publication, "ROOT", workspace):
                inputs = (pins, source, index, evidence_zip, [], workspace / "verified")
                summary = publication.verify_evidence_v2(*inputs)
                self.assertEqual(summary["criterion_shards"], ["criterion-diff-operators", "criterion-refresh-bench"])
                self.assertEqual(summary["criterion_benchmarks"], 4)
                artifact["workflow_run"]["repository_id"] = 99
                with self.assertRaisesRegex(ValueError, "different run/revision"):
                    publication.verify_evidence_v2(*inputs)

            args = (pins, mini_contract, manifest, reports, raw)
            with self.assertRaisesRegex(ValueError, "comparison count"):
                publication._verify_direct_criterion_evidence(
                    pins, {**mini_contract, "release_version": "0.111.0"}, manifest, reports, raw
                )
            with self.assertRaisesRegex(ValueError, "shard reports"):
                publication._verify_direct_criterion_evidence(pins, mini_contract, manifest, {}, raw)
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                publication._verify_direct_criterion_evidence(*args[:-1], {**raw, **{
                    f"qualification-logs/{key}": value for key, value in raw.items()
                }})
            report = reports["criterion-refresh-bench"]
            report["samples"][0]["estimates"].popitem()
            with self.assertRaisesRegex(ValueError, "inventory"):
                publication._verify_direct_criterion_evidence(*args)

            # Run real stage_release_assets to verify every merged log, measurement, and attachment digest.
            staged_dir = workspace / "release-files"
            stager.stage_release_assets(
                output_dir,
                workspace / "dist",
                staged_dir,
                workspace=workspace,
            )
            self.assertTrue((staged_dir / "qualification-evidence.tar.gz").is_file())

            # Negative control: if a sharded suite is omitted, release_evidence exits non-zero and stager refuses publication.
            (output_dir / "results/live-rag-100k.json").unlink()
            (output_dir / "RELEASE-EVIDENCE.json").unlink()
            blocked_args = []
            for res in sorted((output_dir / "results").glob("*.json")):
                blocked_args.extend(["--suite-result", str(res)])
            blocked_run = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts/release_evidence.py"),
                    "--output",
                    str(output_dir / "RELEASE-EVIDENCE.json"),
                    "--version",
                    "0.109.0",
                    "--candidate-commit",
                    CANDIDATE_COMMIT,
                    "--qualification",
                    str(contract_path),
                    "--artifact",
                    str(archive_path),
                    *blocked_args,
                ],
                cwd=workspace,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(blocked_run.returncode, 0)
            self.assertIn("live-rag-100k", blocked_run.stderr)
            self.assertFalse((output_dir / "RELEASE-EVIDENCE.json").exists())
            with self.assertRaises((FileNotFoundError, ValueError)):
                stager.stage_release_assets(
                    output_dir,
                    workspace / "dist",
                    workspace / "release-files-blocked",
                    workspace=workspace,
                )

    def test_job_runner_executes_all_units_without_fail_fast_and_records_timings(self) -> None:
        (ROOT / "target").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="pgt-job-runner-", dir=ROOT / "target") as directory:
            temp = Path(directory)
            archive, _, _, _ = _make_candidate_archive(temp, self.contract)
            out_dir = temp / "qualification-logs"
            invocations = []

            def fake_run(cmd, *, cwd, check):
                invocations.append(cmd)
                # Fail first unit, pass second unit to verify fail-fast is disabled within group.
                return SimpleNamespace(returncode=1 if len(invocations) == 1 else 0)

            with patch.object(job_runner.subprocess, "run", side_effect=fake_run), patch(
                "sys.argv",
                [
                    "runner",
                    "--qualification",
                    str(ROOT / "tests/release/v0.109.0-qualification.json"),
                    "--lane",
                    "regular",
                    "--job-id",
                    "pgvector-0.8.7",
                    "--artifact",
                    str(archive),
                    "--candidate-commit",
                    CANDIDATE_COMMIT,
                    "--output-dir",
                    str(out_dir),
                ],
            ):
                rc = job_runner.main()
                timing_path = out_dir / "timings/regular--pgvector-0.8.7.json"
                first_timing = timing_path.read_bytes()
                repeated_rc = job_runner.main()
                self.assertEqual(timing_path.read_bytes(), first_timing)
                timing_path.unlink()
                timing_path.symlink_to("missing-timing.json")
                dangling_rc = job_runner.main()

            self.assertEqual(rc, 1)
            self.assertEqual(repeated_rc, 2)
            self.assertEqual(dangling_rc, 2)
            self.assertEqual(len(invocations), 2)
            self.assertTrue(timing_path.is_symlink())
            self.assertFalse((timing_path.parent / "missing-timing.json").exists())
            timing = json.loads(first_timing)
            self.assertEqual(timing["status"], "failed")
            self.assertEqual([u["suite_id"] for u in timing["units"]], ["pgvector-0.8.7", "pgvector-catalog-upgrade"])
            self.assertEqual([u["status"] for u in timing["units"]], ["failed", "passed"])

    def test_timing_record_does_not_replace_existing_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "timing.json"
            path.write_text("previous timing\n", encoding="utf-8")
            with self.assertRaises(FileExistsError):
                job_runner.write_timing_record(path, {"status": "passed"})
            self.assertEqual(path.read_text(encoding="utf-8"), "previous timing\n")
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_failed_timing_serialization_cleans_only_its_temporary_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "timing.json"
            with patch.object(job_runner.json, "dumps", side_effect=TypeError("bad value")):
                with self.assertRaises(TypeError):
                    job_runner.write_timing_record(path, {})
            self.assertEqual(list(path.parent.iterdir()), [])

            temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
            temporary.write_text("previous temporary output\n", encoding="utf-8")
            with self.assertRaises(FileExistsError):
                job_runner.write_timing_record(path, {})
            self.assertEqual(temporary.read_text(encoding="utf-8"), "previous temporary output\n")
            self.assertFalse(path.exists())


if __name__ == "__main__":
    unittest.main()
