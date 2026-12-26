#!/usr/bin/env python3
"""Deterministic partition, shard planner, and workflow DAG validator for release qualification."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

try:
    from scripts.timescaledb_compatibility import load_matrix as load_timescaledb_matrix
except ModuleNotFoundError:
    from timescaledb_compatibility import load_matrix as load_timescaledb_matrix


ROOT = Path(__file__).resolve().parents[1]

LIVE_RAG_ROWS = (10_000, 100_000)
LIVE_RAG_DIMENSIONS = (384, 768, 1536)
LIVE_RAG_CASES: tuple[tuple[int, int], ...] = tuple(
    (rows, dimensions)
    for rows in LIVE_RAG_ROWS
    for dimensions in LIVE_RAG_DIMENSIONS
)

CENTROID_DIMENSIONS = (384, 768, 1536)
CENTROID_REWRITES = (1, 2500)
CENTROID_MODES: tuple[tuple[str, bool], ...] = (
    ("warm", False),
    ("cold", False),
    ("warm", True),
)

CRITERION_BENCHES = ("refresh_bench", "diff_operators")


def _live_rag_shards() -> list[dict[str, Any]]:
    definitions = [
        (
            "live-rag-10k-100k-384",
            [(10_000, 384), (10_000, 768), (10_000, 1536), (100_000, 384)],
        ),
        (
            "live-rag-100k-768",
            [(100_000, 768)],
        ),
        (
            "live-rag-100k-1536",
            [(100_000, 1536)],
        ),
    ]
    total = len(definitions)
    shards: list[dict[str, Any]] = []
    for index, (shard_id, cases) in enumerate(definitions, start=1):
        argv = [
            "python3",
            "benchmarks/pgvector/run_release_live_rag.py",
            "--shard-id",
            shard_id,
        ]
        for rows, dimensions in cases:
            argv.extend(["--case", f"{rows}:{dimensions}"])
        shards.append(
            {
                "suite_id": "live-rag-100k",
                "shard_id": shard_id,
                "index": index,
                "count": total,
                "command_argv": argv,
                "measurement_file": f"qualification-logs/raw/live-rag-100k--{shard_id}.json",
                "selector": {
                    "cases": [[rows, dimensions] for rows, dimensions in cases],
                },
            }
        )
    return shards


def _centroid_shards() -> list[dict[str, Any]]:
    total = len(CENTROID_DIMENSIONS)
    shards: list[dict[str, Any]] = []
    for index, dimensions in enumerate(CENTROID_DIMENSIONS, start=1):
        shard_id = f"centroid-cost-{dimensions}"
        shards.append(
            {
                "suite_id": "centroid-cost-matrix",
                "shard_id": shard_id,
                "index": index,
                "count": total,
                "command_argv": [
                    "python3",
                    "scripts/run_release_centroid_cost.py",
                    "--shard-id",
                    shard_id,
                    "--dimensions",
                    str(dimensions),
                ],
                "measurement_file": f"qualification-logs/raw/centroid-cost-matrix--{shard_id}.json",
                "selector": {
                    "dimensions": [dimensions],
                    "rewrites": list(CENTROID_REWRITES),
                    "modes": [
                        {"cache_mode": cache_mode, "concurrent_writer": concurrent_writer}
                        for cache_mode, concurrent_writer in CENTROID_MODES
                    ],
                },
            }
        )
    return shards


def validate_criterion_count(contract: dict[str, Any], shard_id: str, count: int) -> None:
    # The published v0.110.0 baseline fixes the comparison inventory for v0.111.0.
    if contract["release_version"] == "0.111.0":
        expected = {"criterion-diff-operators": 46, "criterion-refresh-bench": 67}
        if count != expected.get(shard_id):
            raise ValueError(f"unexpected v0.111.0 Criterion comparison count for {shard_id}: {count}")


def _criterion_shards() -> list[dict[str, Any]]:
    definitions = [
        ("criterion-refresh-bench", ["refresh_bench"]),
        ("criterion-diff-operators", ["diff_operators"]),
    ]
    total = len(definitions)
    shards: list[dict[str, Any]] = []
    for index, (shard_id, benches) in enumerate(definitions, start=1):
        argv = [
            "python3",
            "scripts/run_release_criterion.py",
            "--shard-id",
            shard_id,
        ]
        for bench in benches:
            argv.extend(["--bench", bench])
        shards.append(
            {
                "suite_id": "criterion-regression",
                "shard_id": shard_id,
                "index": index,
                "count": total,
                "command_argv": argv,
                "measurement_file": f"qualification-logs/raw/criterion--{shard_id}.json",
                "selector": {
                    "benches": benches,
                },
            }
        )
    return shards


SHARDED_SUITES: dict[str, list[dict[str, Any]]] = {
    "live-rag-100k": _live_rag_shards(),
    "centroid-cost-matrix": _centroid_shards(),
    "criterion-regression": _criterion_shards(),
}


CANDIDATE_E2E_SUITES: tuple[str, ...] = (
    "graph-v1",
    "delta-v1",
    "delta-qualification-default-off",
    "recovery",
    "publication-recovery",
    "auto-wal-transition",
    "error-transparency",
    "error-transparency-pg186",
    "immediate-nested-join-1762",
    "covering-index-migration-1763",
    "scheduler-eligibility-1681",
    "bounded-join-refresh-1671",
    "frontier-keys-1682",
    "shadow-full-containment",
    "wal-retirement",
    "partition-retention",
)

DEDICATED_MEASUREMENT_SUITES: tuple[str, ...] = (
    "polling-snapshot-witness",
    "window-partition-matching",
    "pgxn-source-preflight",
)


PGVECTOR_087_SUITES: tuple[str, ...] = (
    "pgvector-0.8.7",
    "pgvector-catalog-upgrade",
)


PGVECTOR_100_SUITES: tuple[str, ...] = ("pgvector-1.0.0",)



def get_suite_shards(suite_id: str) -> list[dict[str, Any]]:
    return [dict(item) for item in SHARDED_SUITES.get(suite_id, [])]


def get_suite_shard(contract: dict[str, Any], suite_id: str, shard_id: str) -> dict[str, Any]:
    suites = {suite["id"]: suite for suite in contract.get("required_suites", [])}
    if suite_id not in suites:
        raise ValueError(f"unknown contract suite {suite_id!r}")
    for shard in SHARDED_SUITES.get(suite_id, []):
        if shard["shard_id"] == shard_id:
            return dict(shard)
    raise ValueError(f"unknown shard {shard_id!r} for suite {suite_id!r}")


def _validate_sharded_suite_definitions(contract: dict[str, Any]) -> None:
    suites = {suite["id"]: suite for suite in contract.get("required_suites", [])}

    if "live-rag-100k" in suites:
        seen_cases: list[tuple[int, int]] = []
        shards = SHARDED_SUITES["live-rag-100k"]
        for expected_index, shard in enumerate(shards, start=1):
            if shard["index"] != expected_index or shard["count"] != len(shards):
                raise ValueError("live-rag-100k shard numbering is inconsistent")
            for pair in shard["selector"]["cases"]:
                seen_cases.append((int(pair[0]), int(pair[1])))
        if len(seen_cases) != len(set(seen_cases)) or set(seen_cases) != set(LIVE_RAG_CASES):
            raise ValueError(
                "live-rag-100k shards do not partition the exact 10k/100k x 384/768/1536 matrix"
            )

    if "centroid-cost-matrix" in suites:
        seen_combos: list[tuple[int, int, str, bool]] = []
        shards = SHARDED_SUITES["centroid-cost-matrix"]
        for expected_index, shard in enumerate(shards, start=1):
            if shard["index"] != expected_index or shard["count"] != len(shards):
                raise ValueError("centroid-cost-matrix shard numbering is inconsistent")
            selector = shard["selector"]
            for dimensions in selector["dimensions"]:
                for changed_rows in selector["rewrites"]:
                    for mode in selector["modes"]:
                        seen_combos.append(
                            (
                                int(dimensions),
                                int(changed_rows),
                                str(mode["cache_mode"]),
                                bool(mode["concurrent_writer"]),
                            )
                        )
        expected_combos = [
            (dimensions, changed_rows, cache_mode, concurrent_writer)
            for dimensions in CENTROID_DIMENSIONS
            for changed_rows in CENTROID_REWRITES
            for cache_mode, concurrent_writer in CENTROID_MODES
        ]
        if len(seen_combos) != len(set(seen_combos)) or set(seen_combos) != set(expected_combos):
            raise ValueError(
                "centroid-cost-matrix shards do not partition the exact 384/768/1536 x rewrite x mode matrix"
            )
        contract_modes = suites["centroid-cost-matrix"].get("required_modes", [])
        expected_mode_dicts = [
            {"cache_mode": cache_mode, "concurrent_writer": concurrent_writer}
            for cache_mode, concurrent_writer in CENTROID_MODES
        ]
        if contract_modes != expected_mode_dicts:
            raise ValueError("centroid-cost-matrix contract required_modes drifted from shard planner")

    if "criterion-regression" in suites:
        seen_benches: list[str] = []
        shards = SHARDED_SUITES["criterion-regression"]
        for expected_index, shard in enumerate(shards, start=1):
            if shard["index"] != expected_index or shard["count"] != len(shards):
                raise ValueError("criterion-regression shard numbering is inconsistent")
            seen_benches.extend(shard["selector"]["benches"])
        if len(seen_benches) != len(set(seen_benches)) or set(seen_benches) != set(CRITERION_BENCHES):
            raise ValueError(
                "criterion-regression shards do not partition the exact Criterion bench targets"
            )


def build_plan(contract: dict[str, Any]) -> dict[str, Any]:
    """Derive and validate the complete parallel qualification execution plan from a contract."""
    required_suites = [
        suite for suite in contract.get("required_suites", []) if suite.get("required", True)
    ]
    suites_by_id = {suite["id"]: suite for suite in required_suites}
    if len(suites_by_id) != len(required_suites):
        raise ValueError("qualification contract contains duplicate required_suites IDs")

    _validate_sharded_suite_definitions(contract)

    jobs: list[dict[str, Any]] = []
    assigned_suites: set[str] = set()

    # ── Heavy lane (7 dedicated performance-isolated jobs, LPT-ordered) ─────
    heavy_order = [
        ("live-rag-100k", "live-rag-100k-1536"),
        ("centroid-cost-matrix", "centroid-cost-1536"),
        ("centroid-cost-matrix", "centroid-cost-768"),
        ("centroid-cost-matrix", "centroid-cost-384"),
        ("live-rag-100k", "live-rag-10k-100k-384"),
        ("live-rag-100k", "live-rag-100k-768"),
        ("subscription-scale-100k", None),
    ]
    for suite_id, shard_id in heavy_order:
        if suite_id not in suites_by_id:
            continue
        assigned_suites.add(suite_id)
        job_id = shard_id or suite_id
        jobs.append(
            {
                "lane": "heavy",
                "id": job_id,
                "artifact_name": f"qualification-evidence-heavy-{job_id}",
                "image_mode": "pgvector",
                "pgvector_version": "1.0.0",
                "dedicated_perf": True,
                "units": [{"suite_id": suite_id, "shard_id": shard_id}],
            }
        )

    # Focused installed-package and source-package measurements run alone so
    # their timings are not polluted by another qualification workload.
    for suite_id in DEDICATED_MEASUREMENT_SUITES:
        if suite_id not in suites_by_id:
            continue
        suite = suites_by_id[suite_id]
        assigned_suites.add(suite_id)
        jobs.append(
            {
                "lane": "regular",
                "id": suite_id,
                "artifact_name": f"qualification-evidence-regular-{suite_id}",
                "image_mode": "candidate" if suite.get("e2e_image") else "none",
                "pgvector_version": "",
                "dedicated_perf": True,
                "units": [{"suite_id": suite_id, "shard_id": None}],
            }
        )

    # ── Field regression lane (1 dedicated job) ─────────────────────────────
    if "field-regressions" in suites_by_id:
        assigned_suites.add("field-regressions")
        jobs.append(
            {
                "lane": "field",
                "id": "field-regressions",
                "artifact_name": "qualification-evidence-field-regressions",
                "image_mode": "candidate",
                "pgvector_version": "",
                "dedicated_perf": True,
                "units": [{"suite_id": "field-regressions", "shard_id": None}],
            }
        )

    # ── Regular lane (7 parallel jobs, LPT-ordered) ─────────────────────────
    if "criterion-regression" in suites_by_id:
        assigned_suites.add("criterion-regression")
        for shard_id in ("criterion-diff-operators", "criterion-refresh-bench"):
            jobs.append(
                {
                    "lane": "regular",
                    "id": shard_id,
                    "artifact_name": f"qualification-evidence-regular-{shard_id}",
                    "image_mode": "none",
                    "pgvector_version": "",
                    "dedicated_perf": True,
                    "units": [{"suite_id": "criterion-regression", "shard_id": shard_id}],
                }
            )

    pgvector_087_present = [sid for sid in PGVECTOR_087_SUITES if sid in suites_by_id]
    if pgvector_087_present:
        assigned_suites.update(pgvector_087_present)
        jobs.append(
            {
                "lane": "regular",
                "id": "pgvector-0.8.7",
                "artifact_name": "qualification-evidence-regular-pgvector-0.8.7",
                "image_mode": "pgvector",
                "pgvector_version": "0.8.7",
                "dedicated_perf": False,
                "units": [{"suite_id": sid, "shard_id": None} for sid in pgvector_087_present],
            }
        )

    pgvector_100_present = [sid for sid in PGVECTOR_100_SUITES if sid in suites_by_id]
    if pgvector_100_present:
        assigned_suites.update(pgvector_100_present)
        jobs.append(
            {
                "lane": "regular",
                "id": "pgvector-1.0.0",
                "artifact_name": "qualification-evidence-regular-pgvector-1.0.0",
                "image_mode": "pgvector",
                "pgvector_version": "1.0.0",
                "dedicated_perf": False,
                "units": [{"suite_id": sid, "shard_id": None} for sid in pgvector_100_present],
            }
        )

    compatibility_configs = load_timescaledb_matrix()["configurations"]
    compatibility_by_suite = {config["release_suite_id"]: config for config in compatibility_configs}
    timescaledb_suites = sorted(
        sid for sid in suites_by_id
        if sid in compatibility_by_suite and compatibility_by_suite[sid]["kind"] == "timescaledb"
    )
    for suite_id in timescaledb_suites:
        config = compatibility_by_suite[suite_id]
        assigned_suites.add(suite_id)
        jobs.append(
            {
                "lane": "regular",
                "id": suite_id,
                "artifact_name": f"qualification-evidence-regular-{suite_id}",
                "image_mode": "timescaledb",
                "pgvector_version": "",
                "compatibility_configuration_id": config["id"],
                "dedicated_perf": False,
                "units": [{"suite_id": suite_id, "shard_id": None}],
            }
        )

    native_suite = next(
        (
            suite_id for suite_id, config in compatibility_by_suite.items()
            if config["kind"] == "postgres" and suite_id in suites_by_id
        ),
        None,
    )
    if native_suite:
        config = compatibility_by_suite[native_suite]
        assigned_suites.add(native_suite)
        jobs.append(
            {
                "lane": "regular",
                "id": native_suite,
                "artifact_name": f"qualification-evidence-regular-{native_suite}",
                "image_mode": "native-postgres",
                "compatibility_configuration_id": config["id"],
                "pgvector_version": "",
                "dedicated_perf": False,
                "units": [{"suite_id": native_suite, "shard_id": None}],
            }
        )

    candidate_e2e_present = [sid for sid in CANDIDATE_E2E_SUITES if sid in suites_by_id]
    if candidate_e2e_present:
        assigned_suites.update(candidate_e2e_present)
        jobs.append(
            {
                "lane": "regular",
                "id": "contract-candidate-e2e",
                "artifact_name": "qualification-evidence-regular-contract-candidate-e2e",
                "image_mode": "candidate",
                "pgvector_version": "",
                "dedicated_perf": False,
                "units": [{"suite_id": sid, "shard_id": None} for sid in candidate_e2e_present],
            }
        )

    # All remaining contract suites (preserves contract order so newly added
    # non-measurement, non-pgvector suites cannot silently be omitted).
    remaining = [
        suite["id"]
        for suite in required_suites
        if suite["id"] not in assigned_suites and suite["id"] != "database-workloads"
    ]
    for suite_id in remaining:
        spec = suites_by_id[suite_id]
        if spec.get("kind") == "measurement":
            raise ValueError(
                f"measurement suite {suite_id!r} must be explicitly allocated to a dedicated runner"
            )
        image = spec.get("e2e_image") or ""
        if "pgvector" in image:
            raise ValueError(
                f"pgvector suite {suite_id!r} ({image}) must be explicitly allocated to a pgvector job"
            )
        if "timescaledb" in image:
            raise ValueError(
                f"timescaledb suite {suite_id!r} ({image}) must be explicitly allocated to a timescaledb job"
            )
    if remaining:
        assigned_suites.update(remaining)
        jobs.append(
            {
                "lane": "regular",
                "id": "contract-light-and-upgrade",
                "artifact_name": "qualification-evidence-regular-contract-light-and-upgrade",
                "image_mode": "candidate",
                "pgvector_version": "",
                "dedicated_perf": False,
                "units": [{"suite_id": sid, "shard_id": None} for sid in remaining],
            }
        )

    if "database-workloads" in suites_by_id:
        assigned_suites.add("database-workloads")
        jobs.append(
            {
                "lane": "regular",
                "id": "database-workloads",
                "artifact_name": "qualification-evidence-regular-database-workloads",
                "image_mode": "candidate",
                "pgvector_version": "",
                "dedicated_perf": True,
                "units": [{"suite_id": "database-workloads", "shard_id": None}],
            }
        )

    # ── Separate instrumented ASan lane ─────────────────────────────────────
    jobs.append(
        {
            "lane": "unsafe-asan",
            "id": "unsafe-asan",
            "artifact_name": "qualification-evidence-unsafe-asan",
            "image_mode": "asan",
            "pgvector_version": "",
            "dedicated_perf": False,
            "units": [],
        }
    )

    # ── Invariant verification (fail-closed) ────────────────────────────────
    expected_suite_ids = set(suites_by_id)
    if assigned_suites != expected_suite_ids:
        raise ValueError(
            "qualification partition does not cover all contract suites: "
            f"missing={sorted(expected_suite_ids - assigned_suites)}, "
            f"unexpected={sorted(assigned_suites - expected_suite_ids)}"
        )

    artifact_names = [job["artifact_name"] for job in jobs]
    if len(artifact_names) != len(set(artifact_names)):
        raise ValueError("qualification plan has duplicate artifact names")

    seen_units: set[tuple[str, str | None]] = set()
    for job in jobs:
        if job["dedicated_perf"] and len(job["units"]) != 1:
            raise ValueError(f"dedicated perf job {job['id']!r} must execute exactly one unit")
        for unit in job["units"]:
            key = (unit["suite_id"], unit["shard_id"])
            if key in seen_units:
                raise ValueError(f"duplicate execution unit in qualification plan: {key!r}")
            seen_units.add(key)
            spec = suites_by_id[unit["suite_id"]]
            if spec.get("kind") == "measurement" and not job["dedicated_perf"]:
                raise ValueError(
                    f"measurement suite {unit['suite_id']!r} must run on a dedicated runner"
                )
            required_image = spec.get("e2e_image") or ""
            if required_image.startswith("pg_trickle_e2e_pgvector:"):
                version = required_image.split(":", 1)[1]
                if job["image_mode"] != "pgvector" or job["pgvector_version"] != version:
                    raise ValueError(
                        f"suite {unit['suite_id']!r} requires pgvector {version} but job {job['id']!r} "
                        f"builds {job['image_mode']}:{job['pgvector_version']}"
                    )
            elif required_image.startswith("pg_trickle_e2e_timescaledb:"):
                config = compatibility_by_suite.get(unit["suite_id"])
                if (
                    config is None
                    or config["kind"] != "timescaledb"
                    or job["image_mode"] != "timescaledb"
                    or job.get("compatibility_configuration_id") != config["id"]
                    or required_image not in {
                        config["e2e_image"],
                        f"pg_trickle_e2e_timescaledb:{config['timescaledb_version']}",
                    }
                ):
                    raise ValueError(
                        f"suite {unit['suite_id']!r} does not match its declared TimescaleDB compatibility "
                        f"configuration in job {job['id']!r}"
                    )
            elif required_image == "pg_trickle_release_candidate:local":
                if job["image_mode"] not in {"candidate", "pgvector"}:
                    raise ValueError(
                        f"suite {unit['suite_id']!r} requires candidate image but job {job['id']!r} "
                        f"builds {job['image_mode']!r}"
                    )
            elif required_image == "pg_trickle_e2e:latest":
                config = compatibility_by_suite.get(unit["suite_id"])
                if (
                    config is None
                    or config["kind"] != "postgres"
                    or job["image_mode"] != "native-postgres"
                    or job.get("compatibility_configuration_id") != config["id"]
                    or config["e2e_image"] != required_image
                ):
                    raise ValueError(
                        f"suite {unit['suite_id']!r} does not match its declared native PostgreSQL "
                        f"compatibility configuration in job {job['id']!r}"
                    )

    # Verify every sharded suite has all shards present and no unsharded copy.
    for suite_id, shards in SHARDED_SUITES.items():
        if suite_id not in expected_suite_ids:
            continue
        planned = {shard_id for sid, shard_id in seen_units if sid == suite_id}
        expected = {shard["shard_id"] for shard in shards}
        if planned != expected:
            raise ValueError(
                f"sharded suite {suite_id!r} plan mismatch: planned={sorted(map(str, planned))}, "
                f"expected={sorted(expected)}"
            )

    return {
        "release_version": contract.get("release_version"),
        "required_suite_count": len(required_suites),
        "sharded_suites": sorted(sid for sid in SHARDED_SUITES if sid in expected_suite_ids),
        "jobs": jobs,
    }


def _job_block(workflow: str, name: str) -> str:
    match = re.search(rf"(?ms)^  {re.escape(name)}:\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)", workflow)
    if match is None:
        raise ValueError(f"release workflow job {name!r} is missing")
    return match.group(1)


def _needs(block: str, job: str) -> set[str]:
    match = re.search(r"(?m)^    needs:\s*(.+)$", block)
    if match is None:
        raise ValueError(f"job {job!r} has no explicit needs dependency")
    return set(re.findall(r"[A-Za-z0-9_-]+", match.group(1)))


def _parse_matrix_include(block: str, job_name: str) -> list[dict[str, str]]:
    match = re.search(r"(?ms)^      matrix:\n        include:\n(.*?)(?=^    [a-zA-Z0-9_-]+:|\Z)", block)
    if match is None:
        raise ValueError(f"job {job_name!r} has no matrix.include section")
    entries: list[dict[str, str]] = []
    current: dict[str, str] | None = None
    for line in match.group(1).splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("- "):
            if current is not None:
                entries.append(current)
            current = {}
            rest = stripped[2:].strip()
            if ":" in rest:
                key, value = rest.split(":", 1)
                current[key.strip()] = value.strip().strip("'\"")
        elif current is not None and ":" in stripped:
            key, value = stripped.split(":", 1)
            current[key.strip()] = value.strip().strip("'\"")
    if current is not None:
        entries.append(current)
    return entries


def validate_workflow_dag(contract: dict[str, Any], workflow: str) -> None:
    """Verify .github/workflows/release.yml matches the parallel qualification plan fail-closed."""
    plan = build_plan(contract)

    route_block = _job_block(workflow, "publication-route")
    route = (
        "    if: >-\n"
        "      (github.event_name == 'push' && github.ref_type == 'tag') ||\n"
        "      (github.event_name == 'workflow_dispatch' && github.ref_type == 'branch' && inputs.qualification_only == true)\n"
    )
    if route + "    runs-on:" not in route_block:
        raise ValueError("publication-route must run for qualification-only workflow_dispatch and tag pushes")
    preflight = _job_block(workflow, "preflight")
    if _needs(preflight, "preflight") != {"publication-route"} or (
        "needs.publication-route.result == 'success' &&\n"
        "      needs.publication-route.outputs.publication_only == 'false'" not in preflight
    ):
        raise ValueError("preflight must require a successful qualification route")

    # S1 policy must remain intact.
    s1_block = _job_block(workflow, "s1-release")
    if "qualification_mode: release" not in s1_block or _needs(s1_block, "s1-release") != {"preflight"}:
        raise ValueError("s1-release exact-image qualification policy must remain unchanged")
    # The Linux AMD64 job is independent of the other native package builds.
    # Validate both matrices and their shared steps, not just their job names.
    build_block = _job_block(workflow, "build-release")
    linux_block = _job_block(workflow, "build-linux-amd64")
    for name, block in (("build-release", build_block), ("build-linux-amd64", linux_block)):
        if _needs(block, name) != {"preflight", "s1-release"}:
            raise ValueError(f"{name} must require preflight and s1-release independently")
        if "fail-fast: false" not in block:
            raise ValueError(f"{name} must set strategy.fail-fast: false")
        if re.search(r"(?m)^    if:", block):
            raise ValueError(f"{name} cannot conditionally omit an official package build")
    expected_linux = [{"os": "ubuntu-latest", "artifact_suffix": "linux-amd64", "archive_ext": "tar.gz"}]
    expected_other = [
        {"os": "ubuntu-24.04-arm", "artifact_suffix": "linux-arm64", "archive_ext": "tar.gz"},
        {"os": "macos-15", "artifact_suffix": "macos-arm64", "archive_ext": "tar.gz"},
        {"os": "windows-2022", "artifact_suffix": "windows-amd64", "archive_ext": "zip"},
    ]
    if _parse_matrix_include(linux_block, "build-linux-amd64") != expected_linux:
        raise ValueError("build-linux-amd64 must build exactly the native Linux AMD64 package")
    if _parse_matrix_include(build_block, "build-release") != expected_other:
        raise ValueError("build-release must build exactly the remaining three official platforms")
    if ("steps: &release_package_steps" not in build_block
            or "steps: *release_package_steps" not in linux_block
            or "continue-on-error:" in linux_block
            or "continue-on-error: ${{ matrix.os == 'windows-2022' }}" not in build_block):
        raise ValueError("package jobs must share the release build steps and retain the platform failure policy")
    smoke_block = _job_block(workflow, "test-release")
    if _needs(smoke_block, "test-release") != {"build-linux-amd64"}:
        raise ValueError("test-release must depend only on the Linux AMD64 package")
    if "name: release-linux-amd64" not in smoke_block or "--platform linux-amd64" not in smoke_block:
        raise ValueError("test-release must select the Linux AMD64 package")

    # All 4 qualification execution lanes must run concurrently immediately after Linux build + smoke.
    execution_jobs = (
        "qualification-heavy",
        "qualification-regular",
        "qualification-unsafe-asan",
        "qualification-field-regressions",
    )
    for job_name in execution_jobs:
        block = _job_block(workflow, job_name)
        deps = _needs(block, job_name)
        if deps != {"build-linux-amd64", "test-release"}:
            raise ValueError(
                f"{job_name} must depend only on build-linux-amd64 and test-release so lanes run concurrently "
                f"(found {sorted(deps)})"
            )

    # Heavy and regular matrices must set fail-fast: false and match the exact plan entries.
    for lane, job_name in (("heavy", "qualification-heavy"), ("regular", "qualification-regular")):
        block = _job_block(workflow, job_name)
        if "fail-fast: false" not in block:
            raise ValueError(f"{job_name} must set strategy.fail-fast: false")
        entries = _parse_matrix_include(block, job_name)
        versioned_entries = [entry for entry in entries if entry.get("release_version")]
        if any(not re.fullmatch(r"\d+\.\d+\.\d+", entry["release_version"]) for entry in versioned_entries):
            raise ValueError(f"{job_name} has an invalid release-version matrix entry")
        if versioned_entries:
            selector = re.search(
                r"(?ms)^      - name: Select this release-specific qualification row\n"
                r"(?P<step>.*?)(?=^      - name: |\Z)",
                block,
            )
            required_selector = (
                "id: matrix-row",
                "MATRIX_RELEASE_VERSION: ${{ matrix.release_version }}",
                "REF_NAME: ${{ github.ref_name }}",
                "QUALIFICATION_ONLY: ${{ inputs.qualification_only }}",
                "CURRENT_PACKAGE_VERSION: ${{ steps.release-version.outputs.version }}",
                "sort -V -C",
                "${REF_NAME#v}",
                'elif [[ "$REF_NAME" == v* ]] && version_le "$MATRIX_RELEASE_VERSION" "${REF_NAME#v}"; then',
                'elif [[ "$QUALIFICATION_ONLY" == "true" &&',
                "version_le \"$MATRIX_RELEASE_VERSION\" \"$CURRENT_PACKAGE_VERSION\"",
            )
            if selector is None or any(item not in selector.group("step") for item in required_selector):
                raise ValueError(f"{job_name} does not gate version-specific matrix entries")
            if block.count("steps.matrix-row.outputs.enabled == 'true'") < 4:
                raise ValueError(f"{job_name} does not apply the version gate to execution and evidence steps")
        contract_ver = tuple(map(int, str(contract["release_version"]).split(".")))
        entries = [
            entry for entry in entries
            if not entry.get("release_version")
            or contract_ver >= tuple(map(int, entry["release_version"].split(".")))
        ]
        expected_jobs = [job for job in plan["jobs"] if job["lane"] == lane]
        if len(entries) != len(expected_jobs):
            raise ValueError(
                f"{job_name} matrix size ({len(entries)}) does not match plan ({len(expected_jobs)})"
            )
        for entry, expected in zip(entries, expected_jobs):
            for field in (
                "id", "artifact_name", "image_mode", "pgvector_version",
                "compatibility_configuration_id",
            ):
                if entry.get(field, "") != expected.get(field, ""):
                    raise ValueError(
                        f"{job_name} matrix entry {entry.get('id')!r} field {field!r}="
                        f"{entry.get(field)!r} does not match plan {expected.get(field, '')!r}"
                    )
        if "scripts/run_release_qualification_job.py" not in block:
            raise ValueError(f"{job_name} must invoke scripts/run_release_qualification_job.py")
        if "if: always()" not in block or "uses: actions/upload-artifact@v7" not in block:
            raise ValueError(f"{job_name} must retain evidence artifacts with if: always()")
        if "overwrite: true" not in block:
            raise ValueError(f"{job_name} must set overwrite: true on artifact uploads for safe reruns")

    # Verify pgvector image builds in both heavy and regular derive from the exact candidate package.
    heavy_block = _job_block(workflow, "qualification-heavy")
    regular_block = _job_block(workflow, "qualification-regular")
    for job_name, block in (("qualification-heavy", heavy_block), ("qualification-regular", regular_block)):
        if "PGS_E2E_BASE_IMAGE=pg_trickle_release_candidate:local tests/build_e2e_pgvector_image.sh" not in block:
            raise ValueError(f"{job_name} must build pgvector images from pg_trickle_release_candidate:local")
    if 'tests/build_e2e_pgvector_image.sh 0.8.7' not in regular_block:
        raise ValueError(
            "qualification-regular must also build pgvector 0.8.7 for the pgvector-1.0.0 0.8.7->1.0.0 upgrade witness"
        )

    # Final aggregate gate job must wait on ALL execution lanes, assemble & validate evidence, and fail closed.
    qual_block = _job_block(workflow, "qualification")
    qual_deps = _needs(qual_block, "qualification")
    expected_qual_deps = {"build-linux-amd64", "build-release", "test-release", *execution_jobs}
    if qual_deps != expected_qual_deps:
        raise ValueError(
            f"qualification fan-in job must wait on all execution lanes: expected {sorted(expected_qual_deps)}, "
            f"found {sorted(qual_deps)}"
        )
    if (
        "if: always() && needs.build-linux-amd64.result == 'success' && needs.test-release.result == 'success'" not in qual_block
        or "id: evidence\n        if: always() && needs.build-release.result == 'success'" not in qual_block
    ):
        raise ValueError("qualification must retain partial Linux evidence but require the other packages for final evidence")
    for marker in (
        "needs.build-linux-amd64.result",
        "needs.build-release.result",
        "needs.test-release.result",
        "qualification-stage-dispositions.json",
        "pattern: qualification-evidence-*",
        "scripts/assemble_release_qualification.py",
        "scripts/release_evidence.py",
        "--suite-result",
        "scripts/v0_109_0_release_gate.py",
        "--unsafe-asan-log qualification-logs/unsafe-asan/workloads.log",
        "needs.qualification-heavy.result",
        "needs.qualification-regular.result",
        "needs.qualification-unsafe-asan.result",
        "needs.qualification-field-regressions.result",
    ):
        if marker not in qual_block:
            raise ValueError(f"qualification aggregate job is missing required gate marker: {marker!r}")

    # Publish jobs and final publication-result must depend on the aggregate qualification gate.
    for pub_job in ("publish-release", "publish-docker-arch"):
        pub_block = _job_block(workflow, pub_job)
        pub_deps = _needs(pub_block, pub_job)
        if not {"build-linux-amd64", "build-release", "test-release", "qualification"} <= pub_deps:
            raise ValueError(f"{pub_job} must depend on build-linux-amd64, build-release, test-release, and qualification")
    result_block = _job_block(workflow, "publication-result")
    result_deps = _needs(result_block, "publication-result")
    required_result_deps = {
        "build-linux-amd64",
        "build-release",
        "test-release",
        *execution_jobs,
        "qualification",
        "publish-release",
        "publish-docker-arch",
        "publish-docker",
    }
    if not required_result_deps <= result_deps:
        raise ValueError(
            f"publication-result is missing required dependencies: "
            f"{sorted(required_result_deps - result_deps)}"
        )
    if (
        "BUILD_LINUX: ${{ needs.build-linux-amd64.result }}" not in result_block
        or result_block.count('for stage in "$BUILD_LINUX" "$BUILD" "$SMOKE"') != 3
    ):
        raise ValueError("publication-result must independently check both package build jobs")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qualification", type=Path, required=True)
    parser.add_argument("--validate", action="store_true", help="Validate partition against contract")
    parser.add_argument("--validate-workflow", type=Path, help="Validate workflow YAML against contract plan")
    parser.add_argument("--lane", choices=("heavy", "regular", "field", "unsafe-asan"))
    parser.add_argument("--job-id", help="Emit execution units for one planned job")
    parser.add_argument("--expected-artifacts", action="store_true", help="Print expected artifact names as JSON")
    parser.add_argument("--dump-plan", action="store_true", help="Print the full validated plan as JSON")
    args = parser.parse_args()

    try:
        contract = json.loads(args.qualification.read_text(encoding="utf-8"))
        plan = build_plan(contract)
        if args.validate_workflow is not None:
            validate_workflow_dag(contract, args.validate_workflow.read_text(encoding="utf-8"))
        if args.job_id is not None:
            matches = [
                job
                for job in plan["jobs"]
                if job["id"] == args.job_id and (args.lane is None or job["lane"] == args.lane)
            ]
            if len(matches) != 1:
                raise ValueError(f"expected one planned job for lane={args.lane!r} id={args.job_id!r}, found {len(matches)}")
            print(json.dumps(matches[0], indent=2))
            return 0
        if args.expected_artifacts:
            print(json.dumps([job["artifact_name"] for job in plan["jobs"]], indent=2))
            return 0
        if args.dump_plan:
            print(json.dumps(plan, indent=2))
            return 0
        if args.validate or args.validate_workflow is not None:
            print(
                f"Release qualification plan valid: {plan['required_suite_count']} suites across "
                f"{len(plan['jobs'])} parallel jobs ({len(plan['sharded_suites'])} sharded suites)"
            )
            return 0
        parser.error("specify one of --validate, --validate-workflow, --job-id, --expected-artifacts, or --dump-plan")
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
