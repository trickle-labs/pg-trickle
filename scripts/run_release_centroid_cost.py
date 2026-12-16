#!/usr/bin/env python3
"""Measure centroid strategy costs against the exact release package."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DIMENSIONS = (384, 768, 1536)
REWRITES = (1, 2500)
MODES = (("warm", False), ("cold", False), ("warm", True))
ROWS = 5000
SAMPLES = 20
WARMUP = 3
GROUP_SHAPES = ("small", "medium", "large", "skewed")
STRATEGIES = ("differential", "algebraic", "full")
OBSERVATION_METRICS = (
    "affected_source_rows", "source_mutation_ms", "refresh_ms", "first_refresh_ms",
    "catchup_ms", "refresh_execution_after_lock_ms", "refresh_wal_bytes_cluster_wide",
    "source_sequential_tuples_returned", "source_index_tuples_fetched",
    "storage_bytes_including_indexes", "auxiliary_state_logical_bytes",
    "max_absolute_component_error",
)
BUFFER_METRICS = ("shared_hit_blocks", "shared_read_blocks", "shared_dirtied_blocks", "shared_written_blocks")
MARKER = "PGVECTOR_BENCHMARK_JSON="
DEFAULT_PGVECTOR_VERSION = "1.0.0"
SUPPORTED_PGVECTOR_VERSIONS = ("0.8.7", "1.0.0")


def nonnegative_number(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value >= 0


def expected_pgvector_version() -> str:
    version = os.environ.get("PGVECTOR_EXPECTED_VERSION", DEFAULT_PGVECTOR_VERSION)
    if version not in SUPPORTED_PGVECTOR_VERSIONS:
        raise ValueError(
            f"unsupported PGVECTOR_EXPECTED_VERSION {version!r}; "
            f"expected one of {', '.join(SUPPORTED_PGVECTOR_VERSIONS)}"
        )
    return version


def parse_measurement(
    output: str,
    dimensions: int,
    changed_rows: int,
    cache_mode: str = "warm",
    concurrent_writer: bool = False,
) -> dict:
    records = [line.partition(MARKER)[2] for line in output.splitlines() if MARKER in line]
    if len(records) != 1:
        raise ValueError(f"expected one {MARKER} result, found {len(records)}")
    report = json.loads(records[0])
    validate_measurement(report, dimensions, changed_rows, cache_mode, concurrent_writer)
    return report


def validate_measurement(
    report: dict, dimensions: int, changed_rows: int, cache_mode: str, concurrent_writer: bool
) -> None:
    if not isinstance(report, dict):
        raise ValueError("benchmark output must be an object")
    repeated = report.get("centroid_repeated", {})
    if not isinstance(repeated, dict):
        raise ValueError("benchmark output has an invalid centroid report")
    if report.get("dimensions") != dimensions or report.get("rows") != ROWS:
        raise ValueError("benchmark output does not match the requested dimensions and row count")
    if repeated.get("measured_rounds") != SAMPLES or repeated.get("warmup_rounds") != WARMUP:
        raise ValueError("benchmark output has the wrong warmup or sample count")
    if changed_rows not in REWRITES or repeated.get("changed_rows_per_round") != changed_rows:
        raise ValueError("benchmark output has an unexpected rewrite size")
    observations = repeated.get("observations", [])
    if not isinstance(observations, list) or len(observations) != len(GROUP_SHAPES) * len(STRATEGIES) * SAMPLES:
        raise ValueError("benchmark output is missing centroid observations")
    expected = {(group, strategy, sample) for group in GROUP_SHAPES for strategy in STRATEGIES for sample in range(SAMPLES)}
    seen = set()
    for item in observations:
        if (
            not isinstance(item, dict)
            or not isinstance(item.get("group_shape"), str)
            or not isinstance(item.get("strategy"), str)
            or type(item.get("sample")) is not int
            or type(item.get("changed_rows")) is not int
        ):
            raise ValueError("centroid observation has invalid sample identity")
        key = (item.get("group_shape"), item.get("strategy"), item["sample"])
        if key not in expected or key in seen or item.get("changed_rows") != changed_rows:
            raise ValueError("centroid observations have duplicate, unexpected, or mismatched sample identity")
        if not isinstance(item.get("actual_strategy"), str) or not item["actual_strategy"]:
            raise ValueError("centroid observation is missing its executed strategy")
        for field in OBSERVATION_METRICS:
            value = item.get(field)
            if not nonnegative_number(value):
                raise ValueError(f"centroid observation has invalid {field}")
        buffers = item.get("buffer_usage")
        if not isinstance(buffers, dict) or any(type(buffers.get(field)) is not int or buffers[field] < 0 for field in BUFFER_METRICS):
            raise ValueError("centroid observation has invalid buffer evidence")
        if any(field not in item for field in ("fallback_reason", "rebase", "centroid_decision_timings_ms")):
            raise ValueError("centroid observation is missing decision evidence")
        if (item["fallback_reason"] is not None and not isinstance(item["fallback_reason"], str)) or any(
            item[field] is not None and not isinstance(item[field], dict)
            for field in ("rebase", "centroid_decision_timings_ms")
        ):
            raise ValueError("centroid observation has invalid decision evidence")
        seen.add(key)
    if seen != expected:
        raise ValueError("centroid observations do not cover the complete matrix")
    if repeated.get("cache_mode") != cache_mode:
        raise ValueError("benchmark output has the wrong cache mode")
    if repeated.get("concurrent_writer") is not concurrent_writer:
        raise ValueError("benchmark output has the wrong concurrent-writer mode")
    if any(
        item.get("cache_mode") != cache_mode or item.get("concurrent_writer") is not concurrent_writer
        for item in observations
    ):
        raise ValueError("centroid observations do not match the requested cache/writer mode")
    if concurrent_writer:
        waits = [item.get("writer_lock_wait_ms") for item in observations]
        transactions = [item.get("writer_transaction_ms") for item in observations]
        if (
            not isinstance(repeated.get("lock_wait_ms"), dict)
            or len(waits) != 4 * 3 * SAMPLES
            or any(not nonnegative_number(wait) for wait in waits)
            or any(not nonnegative_number(duration) for duration in transactions)
        ):
            raise ValueError("concurrent-writer output is missing lock-wait or transaction evidence")
    if cache_mode == "cold":
        resets = [item.get("cache_reset_ms") for item in observations]
        if (
            not isinstance(repeated.get("cache_reset_ms"), dict)
            or any(not nonnegative_number(duration) for duration in resets)
        ):
            raise ValueError("cold-cache output is missing reset-time evidence")


class DockerStatsSampler:
    def __init__(self, path: Path):
        self.path = path
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.samples = 0

    def start(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=False)
        self.thread.start()

    def stop(self) -> None:
        self.stopped.set()
        if self.thread.ident is not None:
            self.thread.join(timeout=15)

    def _sample(self) -> None:
        with self.path.open("a", encoding="utf-8") as output:
            while not self.stopped.is_set():
                listed = subprocess.run(
                    ["docker", "ps", "--filter", "label=com.pgtrickle.repo=pg-stream", "--format", "{{.ID}}"],
                    check=False,
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                ids = listed.stdout.splitlines() if listed.returncode == 0 else []
                if listed.returncode != 0:
                    output.write(json.dumps({"error": listed.stderr.strip()}) + "\n")
                for container_id in ids:
                    result = subprocess.run(
                        ["docker", "stats", "--no-stream", "--format", "{{json .}}", container_id],
                        check=False,
                        text=True,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                    )
                    record = {
                        "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
                        "container_id": container_id,
                        "stats": result.stdout.strip() if result.returncode == 0 else None,
                        "error": result.stderr.strip() if result.returncode != 0 else None,
                    }
                    output.write(json.dumps(record, sort_keys=True) + "\n")
                    output.flush()
                    self.samples += result.returncode == 0
                self.stopped.wait(1)


def run_case(dimensions: int, changed_rows: int, cache_mode: str, concurrent_writer: bool, measurement_path: Path) -> dict:
    if cache_mode == "cold" and os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("cold-cache mode clears host page caches and is limited to GitHub Actions runners")
    writer_mode = "concurrent" if concurrent_writer else "serial"
    stem = f"centroid-cost-{cache_mode}-{writer_mode}-{dimensions}-batch-{changed_rows}"
    log_path = measurement_path.with_name(f"{stem}.log")
    stats_path = measurement_path.with_name(f"{stem}-docker-stats.jsonl")
    if log_path.exists() or stats_path.exists():
        raise FileExistsError(f"{stem} evidence already exists; use a new attempt directory")
    pgvector_version = expected_pgvector_version()
    environment = os.environ.copy()
    environment.update(
        {
            "PGT_E2E_MUTATION_PACKAGE_DIR": environment["PGT_EXTENSION_DIR"],
            "PGVECTOR_BENCH_DIM": str(dimensions),
            "PGVECTOR_BENCH_ROWS": str(ROWS),
            "PGVECTOR_BENCH_SAMPLES": "1",
            "PGVECTOR_CENTROID_SAMPLES": str(SAMPLES),
            "PGVECTOR_CENTROID_REWRITE_ROWS": str(changed_rows),
            "PGVECTOR_CENTROID_CACHE_MODE": cache_mode,
            "PGVECTOR_CENTROID_CONCURRENT_WRITER": "1" if concurrent_writer else "0",
            "PGVECTOR_EXPECTED_VERSION": pgvector_version,
            "PGT_RELEASE_NEXTEST_RETRIES": "0",
        }
    )
    command = [
        "bash",
        "scripts/run_e2e_tests.sh",
        "--no-capture",
        "--run-ignored",
        "all",
        "--test",
        "e2e_bench_tests",
        "-E",
        "test(test_pgvector_filtered_ann_workload)",
    ]
    if environment.get("PGT_RELEASE_MACHINE_FORMAT") != "1":
        command.extend(["--retries", "0"])
    sampler = DockerStatsSampler(stats_path)
    with log_path.open("x", encoding="utf-8") as log:
        try:
            sampler.start()
            completed = subprocess.run(
                command,
                cwd=ROOT,
                env=environment,
                check=False,
                text=True,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        finally:
            sampler.stop()
    output = log_path.read_text(encoding="utf-8")
    if completed.returncode != 0:
        raise RuntimeError(f"{stem} test failed; see {log_path}:\n{output[-4000:]}")
    report = parse_measurement(output, dimensions, changed_rows, cache_mode, concurrent_writer)
    if report.get("pgvector") != pgvector_version or not report.get("postgres", "").startswith("PostgreSQL 18."):
        raise ValueError(f"{stem} ran against an unsupported database image")
    if sampler.samples == 0:
        raise RuntimeError(f"{stem} produced no Docker CPU/memory samples; see {stats_path}")
    version = re.search(r"PostgreSQL ([0-9]+\.[0-9]+)", report["postgres"])
    if version:
        print(f"PGT_ACTUAL_POSTGRESQL_VERSION={version.group(1)}", flush=True)
    print(
        f"Centroid cost case {dimensions}D / {changed_rows} changed rows passed; "
        f"{sampler.samples} resource samples retained at {stats_path.relative_to(ROOT)}",
        flush=True,
    )
    return {
        "dimensions": dimensions,
        "rows": ROWS,
        "changed_rows_per_round": changed_rows,
        "cache_mode": cache_mode,
        "concurrent_writer": concurrent_writer,
        "measurement": report,
        "resource_samples": sampler.samples,
        "resource_file": stats_path.relative_to(ROOT).as_posix(),
        "test_log": log_path.relative_to(ROOT).as_posix(),
    }


def write_measurement(path: Path, report: dict) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def parse_mode_spec(value: str) -> tuple[str, bool]:
    mapping = {
        "warm:serial": ("warm", False),
        "cold:serial": ("cold", False),
        "warm:concurrent": ("warm", True),
    }
    if value not in mapping:
        raise argparse.ArgumentTypeError(
            f"unsupported mode {value!r}; choose from {', '.join(sorted(mapping))}"
        )
    return mapping[value]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shard-id", help="Optional execution shard identifier")
    parser.add_argument("--dimensions", type=int, nargs="+", choices=DIMENSIONS)
    parser.add_argument("--rewrites", type=int, nargs="+", choices=REWRITES)
    parser.add_argument("--modes", type=parse_mode_spec, nargs="+")
    return parser


def main(argv: list[str] | None = None) -> int:
    arg_parser = build_parser()
    args = arg_parser.parse_args([] if argv is None else argv)
    selected_dimensions = tuple(args.dimensions) if args.dimensions else DIMENSIONS
    selected_rewrites = tuple(args.rewrites) if args.rewrites else REWRITES
    selected_modes = tuple(args.modes) if args.modes else MODES
    if len(selected_dimensions) != len(set(selected_dimensions)):
        arg_parser.error("duplicate --dimensions values are not allowed")
    if len(selected_rewrites) != len(set(selected_rewrites)):
        arg_parser.error("duplicate --rewrites values are not allowed")
    if len(selected_modes) != len(set(selected_modes)):
        arg_parser.error("duplicate --modes values are not allowed")
    measurement_path = Path(os.environ["PGS_RELEASE_MEASUREMENT_JSON"]).resolve()
    if not measurement_path.is_relative_to(ROOT):
        raise ValueError("measurement output must stay inside the repository workspace")
    if measurement_path.exists():
        raise FileExistsError("measurement evidence already exists; use a new attempt directory")
    cases: list[dict] = []
    evidence: list[Path] = []
    result = {
        "status": "running",
        "pgvector_version": expected_pgvector_version(),
        "rows": ROWS,
        "dimensions": list(selected_dimensions),
        "warmup_rounds": WARMUP,
        "measured_rounds": SAMPLES,
        "modes": [
            {"cache_mode": cache_mode, "concurrent_writer": concurrent_writer}
            for cache_mode, concurrent_writer in selected_modes
        ],
        "workloads": cases,
        "cases": cases,
        "raw_evidence_files": [],
    }
    if args.shard_id:
        result["shard_id"] = args.shard_id
        result["rewrites"] = list(selected_rewrites)
    write_measurement(measurement_path, result)
    try:
        for dimensions in selected_dimensions:
            for changed_rows in selected_rewrites:
                for cache_mode, concurrent_writer in selected_modes:
                    writer_mode = "concurrent" if concurrent_writer else "serial"
                    print(
                        f"=== Exact-package centroid cost: {dimensions} dimensions, "
                        f"{changed_rows} changed rows, {cache_mode} cache, {writer_mode} writer ===",
                        flush=True,
                    )
                    stem = f"centroid-cost-{cache_mode}-{writer_mode}-{dimensions}-batch-{changed_rows}"
                    case_evidence = [
                        measurement_path.with_name(f"{stem}.log"),
                        measurement_path.with_name(f"{stem}-docker-stats.jsonl"),
                    ]
                    if any(path.exists() for path in case_evidence):
                        raise FileExistsError(f"{stem} evidence already exists; use a new attempt directory")
                    evidence.extend(case_evidence)
                    case = run_case(dimensions, changed_rows, cache_mode, concurrent_writer, measurement_path)
                    cases.append(case)
                    result["raw_evidence_files"] = sorted(
                        path.relative_to(ROOT).as_posix() for path in evidence if path.is_file()
                    )
                    write_measurement(measurement_path, result)
        result["status"] = "complete"
        result["candidate_commit"] = os.environ["PGT_RELEASE_CANDIDATE_COMMIT"]
        result["artifact_sha256"] = os.environ["PGT_RELEASE_ARTIFACT_SHA256"]
        result["workload"] = "5,000-row centroid comparison across 384/768/1536 dimensions, four group shapes, warmups, repeated one-row and group-scale rewrites, warm/cold cache, and a controlled writer-lock case"
        write_measurement(measurement_path, result)
        return 0
    except (Exception, KeyboardInterrupt) as error:
        result["status"] = "failed"
        result["error"] = f"{type(error).__name__}: {error}"
        result["raw_evidence_files"] = sorted(path.relative_to(ROOT).as_posix() for path in evidence if path.is_file())
        write_measurement(measurement_path, result)
        raise


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
