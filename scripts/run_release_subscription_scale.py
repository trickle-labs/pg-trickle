#!/usr/bin/env python3
"""Measure exact-package distance subscriptions through 100,000 source rows."""

from __future__ import annotations

import gzip
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

from run_release_centroid_cost import DockerStatsSampler, validate_resource_samples


ROOT = Path(__file__).resolve().parents[1]
PACKAGE_VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"]
ROW_COUNTS = (1_000, 10_000, 100_000)
DIMENSIONS = (384, 768)
SUBSCRIPTIONS = (0, 1, 10, 100, 1000)
STATISTICS = ("unanalyzed", "analyzed")
EXTRA_MUTATION_SHAPES = ("small_batch", "repeated_updates_delete")
BATCH_ROWS = 10
ROUNDS = 1
CASE_GROUPS = (
    (384, ROW_COUNTS, STATISTICS, True, SUBSCRIPTIONS),
    (384, (100_000,), ("analyzed",), False, SUBSCRIPTIONS),
    (768, (100_000,), ("analyzed",), False, SUBSCRIPTIONS),
)
PLAN_CASES = {
    (384, 100_000, 0, "unanalyzed", True),
    (384, 100_000, 1_000, "unanalyzed", True),
    *(
        (dimensions, 100_000, subscriptions, "analyzed", False)
        for dimensions in DIMENSIONS
        for subscriptions in SUBSCRIPTIONS
    ),
}
REPORT_MARKER = "PGVECTOR_SUBSCRIPTION_BENCHMARK_JSON="
DEFAULT_PGVECTOR_VERSION = "1.0.0"
SUPPORTED_PGVECTOR_VERSIONS = ("0.8.7", "1.0.0")


def expected_pgvector_version() -> str:
    version = os.environ.get("PGVECTOR_EXPECTED_VERSION", DEFAULT_PGVECTOR_VERSION)
    if version not in SUPPORTED_PGVECTOR_VERSIONS:
        raise ValueError(
            f"unsupported PGVECTOR_EXPECTED_VERSION {version!r}; "
            f"expected one of {', '.join(SUPPORTED_PGVECTOR_VERSIONS)}"
        )
    return version
TEST_COMMAND = [
    "bash",
    "scripts/run_e2e_tests.sh",
    "--test",
    "e2e_bench_tests",
    "--run-ignored",
    "ignored-only",
    "--no-capture",
    "-E",
    "test(test_pgvector_subscription_scaling_workload)",
]


SELECTED_TEST = "pg_trickle::e2e_bench_tests$pgvector_workload::test_pgvector_subscription_scaling_workload"


def validate_case_execution(output: str) -> None:
    """Require one successful selected test, ignoring unrelated discovery events."""
    events = []
    summaries = []
    for line in output.splitlines():
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") == "test" and event.get("name") == SELECTED_TEST:
            events.append(event.get("event"))
        if event.get("type") == "suite" and event.get("event") != "started":
            summaries.append(event)
    if events != ["started", "ok"] or len(summaries) != 1:
        raise ValueError("subscription benchmark did not execute its selected test exactly once")
    summary = summaries[0]
    if summary.get("event") != "ok" or summary.get("passed") != 1 or summary.get("failed") != 0:
        raise ValueError("subscription benchmark did not report one successful test")


def case_evidence_stem(
    dimensions: int,
    rows: int,
    subscriptions: int,
    statistics: str,
    force_explicit: bool,
    mutation_shape: str,
) -> str:
    mode = "explicit" if force_explicit else "trigger-free"
    return f"subscription-scale-{dimensions}-{rows}-{subscriptions}-{statistics}-{mode}-{mutation_shape}"


def parse_case(
    output: str,
    rows: int,
    subscriptions: int,
    analyzed: bool,
    plan_capture: bool = False,
    *,
    dimensions: int = 384,
    force_explicit: bool = True,
    pivots: int = 1,
    mutation_shape: str = "single_update",
    pgvector_version: str | None = None,
) -> dict:
    expected_pgvector = pgvector_version or expected_pgvector_version()
    if expected_pgvector not in SUPPORTED_PGVECTOR_VERSIONS:
        raise ValueError(f"unsupported pgvector version {expected_pgvector!r}")
    reports = [line.removeprefix(REPORT_MARKER) for line in output.splitlines() if line.startswith(REPORT_MARKER)]
    if len(reports) != 1:
        raise ValueError("subscription benchmark must emit exactly one JSON result")
    report = json.loads(reports[0])
    if not isinstance(report, dict):
        raise ValueError("subscription benchmark result must be a JSON object")
    postgres = report.get("postgres", "")
    if (
        report.get("pg_trickle") != PACKAGE_VERSION
        or report.get("pgvector") != expected_pgvector
        or not isinstance(postgres, str)
        or not re.match(r"^PostgreSQL 18(?:\.|\s)", postgres)
        or report.get("dimensions") != dimensions
        or report.get("distinct_pivots") != pivots
        or report.get("force_explicit_with_noop_trigger") is not force_explicit
        or report.get("nested_plan_capture") is not plan_capture
    ):
        raise ValueError("subscription benchmark used unexpected package, database, or plan-control settings")
    measurements = report.get("measurements")
    if not isinstance(measurements, list) or len(measurements) != 1:
        raise ValueError("subscription benchmark must contain exactly one isolated case")
    case = measurements[0]
    if (
        not isinstance(case, dict)
        or case.get("initial_rows") != rows
        or case.get("subscriptions") != subscriptions
        or case.get("analyzed") is not analyzed
        or case.get("mutation_shape") != mutation_shape
    ):
        raise ValueError("subscription benchmark case does not match its requested scale")
    samples = case.get("samples")
    if not isinstance(samples, list) or len(samples) != ROUNDS:
        raise ValueError("subscription benchmark did not record the required round")
    sample = samples[0]
    if not isinstance(sample, dict) or (
        force_explicit and sample.get("merge_strategy") != "explicit_dml"
    ):
        raise ValueError("subscription benchmark did not use the controlled merge strategy")
    if sample.get("mutation_shape") != mutation_shape:
        raise ValueError("subscription sample used an unexpected mutation shape")
    expected_changed_rows = {
        "single_update": 1,
        "small_batch": BATCH_ROWS,
        "repeated_updates_delete": 2,
    }[mutation_shape]
    if sample.get("changed_rows") != expected_changed_rows:
        raise ValueError("subscription sample used an unexpected changed-row count")
    for key in (
        "source_mutation_ms",
        "source_wal_bytes",
        "refresh_ms",
        "commit_ms",
        "refresh_wal_bytes",
        "stream_sequential_tuples_returned",
        "stream_index_tuples_fetched",
        "source_sequential_tuples_returned",
        "source_index_tuples_fetched",
        "stream_heap_blks_read",
        "stream_heap_blks_hit",
        "stream_idx_blks_read",
        "stream_idx_blks_hit",
        "source_heap_blks_read",
        "source_heap_blks_hit",
        "source_idx_blks_read",
        "source_idx_blks_hit",
    ):
        value = sample.get(key)
        if not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise ValueError(f"subscription benchmark is missing a valid {key}")
    return report


class SubscriptionStatsSampler(DockerStatsSampler):
    def __init__(self, path: Path):
        stem = path.name.removesuffix("-docker-stats.jsonl")
        super().__init__(
            path,
            target_path=path.with_name(f"{stem}-resource-target.json"),
            ready_path=path.with_name(f"{stem}-resource-ready.json"),
            finish_path=path.with_name(f"{stem}-resource-finish.json"),
            complete_path=path.with_name(f"{stem}-resource-complete.json"),
            workload_id=stem,
        )


def run_case(
    dimensions: int,
    rows: int,
    subscriptions: int,
    statistics: str,
    force_explicit: bool,
    pivots: int,
    plan_path: Path | None,
    mutation_shape: str = "single_update",
    created_evidence: list[Path] | None = None,
) -> dict:
    pgvector_version = expected_pgvector_version()
    environment = os.environ.copy()
    environment.update(
        {
            "PGT_RELEASE_MACHINE_FORMAT": "1",
            "PGT_RELEASE_NEXTEST_RETRIES": "0",
            "PGVECTOR_EXPECTED_VERSION": pgvector_version,
            "PGVECTOR_SUB_ROWS": str(rows),
            "PGVECTOR_SUB_COUNTS": str(subscriptions),
            "PGVECTOR_SUB_DIM": str(dimensions),
            "PGVECTOR_SUB_ROUNDS": str(ROUNDS),
            "PGVECTOR_SUB_STATISTICS": statistics,
            "PGVECTOR_SUB_FORCE_EXPLICIT": "1" if force_explicit else "0",
            "PGVECTOR_SUB_PIVOTS": str(pivots),
            "PGVECTOR_SUB_PIVOT_LAYOUT": "legacy",
            "PGVECTOR_SUB_BATCH_PROOF": "0",
            "PGVECTOR_SUB_MUTATION_SHAPE": mutation_shape,
            "PGVECTOR_SUB_BATCH_ROWS": str(BATCH_ROWS),
        }
    )
    environment.pop("PGVECTOR_SUB_PLAN_LOG", None)
    if plan_path is not None:
        environment["PGVECTOR_SUB_PLAN_LOG"] = str(plan_path)
    supplied_measurement_path = Path(environment["PGS_RELEASE_MEASUREMENT_JSON"])
    if supplied_measurement_path.is_symlink():
        raise FileExistsError(f"measurement evidence already exists: {supplied_measurement_path}")
    measurement_path = supplied_measurement_path.resolve()
    stem = case_evidence_stem(dimensions, rows, subscriptions, statistics, force_explicit, mutation_shape)
    log_path = measurement_path.with_name(f"{stem}.log")
    stats_path = measurement_path.with_name(f"{stem}-docker-stats.jsonl")
    control_paths = {
        phase: measurement_path.with_name(f"{stem}-resource-{phase}.json")
        for phase in ("target", "ready", "finish", "complete")
    }
    paths = [log_path, stats_path, *control_paths.values()]
    if plan_path is not None:
        paths.extend((plan_path, plan_path.with_suffix(plan_path.suffix + ".gz")))
    for path in paths:
        if path.exists() or path.is_symlink():
            raise FileExistsError(f"evidence already exists: {path}; use a new attempt directory")
    environment.update(
        {
            "PGT_RELEASE_RESOURCE_TARGET_FILE": str(control_paths["target"]),
            "PGT_RELEASE_RESOURCE_READY_FILE": str(control_paths["ready"]),
            "PGT_RELEASE_RESOURCE_FINISH_FILE": str(control_paths["finish"]),
            "PGT_RELEASE_RESOURCE_COMPLETE_FILE": str(control_paths["complete"]),
            "PGT_RELEASE_RESOURCE_WORKLOAD_ID": stem,
        }
    )
    sampler = SubscriptionStatsSampler(stats_path)
    with log_path.open("xb") as log:
        if created_evidence is not None:
            created_evidence.append(log_path)
        try:
            try:
                sampler.start()
            finally:
                if created_evidence is not None and sampler.created:
                    created_evidence.append(stats_path)
        except BaseException:
            try:
                sampler.stop()
            except BaseException:
                pass
            raise
        try:
            process = subprocess.Popen(
                TEST_COMMAND, cwd=ROOT, env=environment,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            try:
                assert process.stdout is not None
                while chunk := process.stdout.read1(65536):
                    log.write(chunk)
                    log.flush()
                returncode = process.wait()
            except BaseException:
                if process.poll() is None:
                    try:
                        process.terminate()
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=10)
                    except (OSError, subprocess.SubprocessError):
                        pass
                raise
        finally:
            sampler.stop()
            if created_evidence is not None:
                created_evidence.extend(paths[2:6])
    output = log_path.read_text(encoding="utf-8", errors="replace")
    if returncode != 0:
        raise RuntimeError(
            f"subscription case {rows}/{statistics}/{subscriptions}/{mutation_shape} "
            f"failed with exit {returncode}; see {log_path}:\n{output[-4000:]}"
        )
    validate_case_execution(output)
    sampler.raise_if_failed()
    try:
        target = json.loads(control_paths["target"].read_text(encoding="utf-8"))
        ready = json.loads(control_paths["ready"].read_text(encoding="utf-8"))
        complete = json.loads(control_paths["complete"].read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"subscription resource handshake is incomplete: {error}") from error
    if not isinstance(target, dict) or not isinstance(ready, dict) or not isinstance(complete, dict):
        raise ValueError("subscription resource handshake is malformed")
    if target.get("workload_id") != stem or not isinstance(target.get("container_id"), str):
        raise ValueError("subscription resource target does not identify this workload")
    attestation_path = Path(os.environ["PGT_RELEASE_ATTESTATION_PATH"])
    observations = json.loads(attestation_path.read_text(encoding="utf-8"))
    resource_samples = validate_resource_samples(
        stats_path,
        observations,
        expected_container_id=target.get("container_id"),
        expected_workload_id=stem,
        target_path=control_paths["target"],
        ready_path=control_paths["ready"],
        finish_path=control_paths["finish"],
        complete_path=control_paths["complete"],
        sampler_started_at_utc=sampler.started_at_utc,
        sampler_stopped_at_utc=sampler.stopped_at_utc,
    )
    if sampler.samples != len(resource_samples):
        raise ValueError("Docker stats sampler count differs from validated resource observations")
    report = parse_case(
        output,
        rows,
        subscriptions,
        statistics == "analyzed",
        plan_capture=plan_path is not None,
        dimensions=dimensions,
        force_explicit=force_explicit,
        pivots=pivots,
        mutation_shape=mutation_shape,
        pgvector_version=pgvector_version,
    )
    report["resource_samples"] = len(resource_samples)
    report["resource_cpu_percent_peak"] = max(sample["cpu_percent"] for sample in resource_samples)
    report["resource_memory_bytes_peak"] = max(sample["memory_bytes"] for sample in resource_samples)
    report["resource_measurement_started_at_utc"] = ready["sampled_at_utc"]
    report["resource_measurement_ended_at_utc"] = complete["sampled_at_utc"]
    report["resource_file"] = stats_path.relative_to(ROOT).as_posix()
    report["resource_control_files"] = [
        path.relative_to(ROOT).as_posix() for path in control_paths.values()
    ]
    report["log_file"] = log_path.relative_to(ROOT).as_posix()
    return report


def run_case_with_failure_evidence(result: dict, *args, created_evidence: list[Path] | None = None) -> dict:
    if created_evidence is None:
        created_evidence = []
    try:
        return run_case(*args, created_evidence=created_evidence)
    except (OSError, RuntimeError, ValueError, KeyboardInterrupt):
        result["raw_evidence_files"].extend(
            path.relative_to(ROOT).as_posix() for path in created_evidence if path.is_file()
        )
        raise


def validate_plan_log(output: str, rows: int, subscriptions: int, statistics: str) -> None:
    analyzed = statistics == "analyzed"
    case = f"rows={rows} subscriptions={subscriptions} analyzed={str(analyzed).lower()} round=0"
    if any(
        sum(
            re.search(rf"\bLOG:\s+PGVECTOR_SUB_{stage} {re.escape(case)}(?:\s|$)", line)
            is not None
            for line in output.splitlines()
        )
        != 1
        for stage in ("START", "END")
    ):
        raise ValueError("subscription plan log is missing the expected case markers")
    if '"Plan":' not in output:
        raise ValueError("subscription plan log contains no auto_explain plan")


def validate_trigger_free_strategies(cases: list[dict]) -> None:
    expected_subscriptions = set(SUBSCRIPTIONS)
    for dimensions in DIMENSIONS:
        selected = [
            case
            for case in cases
            if case["dimensions"] == dimensions
            and case["rows"] == 100_000
            and case["statistics"] == "analyzed"
            and not case["force_explicit_with_noop_trigger"]
            and case.get("mutation_shape", "single_update") == "single_update"
        ]
        if {case["subscriptions"] for case in selected} != expected_subscriptions:
            raise ValueError(
                f"trigger-free {dimensions}D matrix is missing subscription-count controls"
            )
        strategies = {
            case["report"]["measurements"][0]["samples"][0]["merge_strategy"]
            for case in selected
            if case["subscriptions"] > 0
        }
        if len(strategies) != 1:
            raise ValueError(
                f"trigger-free {dimensions}D controls changed merge strategy: {sorted(strategies)}"
            )


def archive_plan_log(path: Path, result: dict) -> str:
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"subscription plan log was not written: {path.name}")
    compressed_path = path.with_suffix(path.suffix + ".gz")
    with path.open("rb") as source, gzip.open(compressed_path, "xb") as target:
        shutil.copyfileobj(source, target)
    path.unlink()
    relative_path = compressed_path.relative_to(ROOT).as_posix()
    result["raw_evidence_files"].append(relative_path)
    return relative_path


def attach_plan_log(path: Path, rows: int, subscriptions: int, statistics: str, result: dict) -> str:
    validate_plan_log(path.read_text(encoding="utf-8", errors="replace"), rows, subscriptions, statistics)
    return archive_plan_log(path, result)


def write_measurement(path: Path, result: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def host_info() -> dict:
    try:
        memory_bytes = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError):
        memory_bytes = None
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor() or None,
        "logical_cpus": os.cpu_count(),
        "memory_bytes": memory_bytes,
    }


def main() -> int:
    owns_measurement = False
    try:
        supplied_measurement_path = Path(os.environ["PGS_RELEASE_MEASUREMENT_JSON"])
        if supplied_measurement_path.is_symlink():
            raise FileExistsError(f"measurement evidence already exists: {supplied_measurement_path}")
        measurement_path = supplied_measurement_path.resolve()
        if not measurement_path.is_relative_to(ROOT):
            raise ValueError("measurement output must stay inside the repository workspace")
        result = {
            "status": "running",
            "pgvector_version": expected_pgvector_version(),
            "candidate_commit": os.environ["PGT_RELEASE_CANDIDATE_COMMIT"],
            "package_sha256": os.environ["PGT_RELEASE_ARTIFACT_SHA256"],
            "workload": "distance-subscription scale; not a RAG benchmark",
            "case_groups": [
                {
                    "dimensions": dimensions,
                    "row_counts": list(row_counts),
                    "statistics": list(statistics),
                    "subscription_counts": list(subscriptions),
                    "force_explicit_with_noop_trigger": force_explicit,
                }
                for dimensions, row_counts, statistics, force_explicit, subscriptions in CASE_GROUPS
            ],
            "dimensions": list(DIMENSIONS),
            "subscription_counts": list(SUBSCRIPTIONS),
            "statistics": list(STATISTICS),
            "rounds_per_case": ROUNDS,
            "extra_mutation_shapes": list(EXTRA_MUTATION_SHAPES),
            "host": host_info(),
            "cases": [],
            "raw_evidence_files": [],
        }
        measurement_path.parent.mkdir(parents=True, exist_ok=True)
        with measurement_path.open("x", encoding="utf-8") as output:
            owns_measurement = True
            json.dump(result, output, indent=2, sort_keys=True)
            output.write("\n")
        postgres_version = None
        for dimensions, row_counts, statistics_values, force_explicit, subscription_counts in CASE_GROUPS:
            for rows in row_counts:
                for statistics in statistics_values:
                    for subscriptions in subscription_counts:
                        pivots = max(1, min(subscriptions, 10, dimensions - 1))
                        plan_path = None
                        case_id = (dimensions, rows, subscriptions, statistics, force_explicit)
                        if case_id in PLAN_CASES:
                            mode = "explicit" if force_explicit else "trigger-free"
                            plan_name = (
                                f"subscription-scale-{dimensions}-{rows}-{subscriptions}-"
                                f"{statistics}-{mode}.log"
                            )
                            plan_path = measurement_path.parent / plan_name
                            for path in (plan_path, plan_path.with_suffix(plan_path.suffix + ".gz")):
                                if path.exists() or path.is_symlink():
                                    raise FileExistsError(f"evidence already exists: {path}; use a new attempt directory")
                        mode = "forced explicit control" if force_explicit else "trigger-free"
                        print(
                            f"=== Exact-package subscriptions: {rows} rows, {dimensions} dimensions, "
                            f"{subscriptions} subscriptions, {statistics}, {mode} ===",
                            flush=True,
                        )
                        case_evidence: list[Path] = []
                        try:
                            report = run_case_with_failure_evidence(
                                result,
                                dimensions,
                                rows,
                                subscriptions,
                                statistics,
                                force_explicit,
                                pivots,
                                plan_path,
                                created_evidence=case_evidence,
                            )
                        except (OSError, RuntimeError, ValueError, KeyboardInterrupt):
                            if case_evidence and plan_path is not None and plan_path.is_file():
                                try:
                                    archive_plan_log(plan_path, result)
                                except (OSError, ValueError, KeyboardInterrupt) as archive_error:
                                    if plan_path.is_file():
                                        result["raw_evidence_files"].append(
                                            plan_path.relative_to(ROOT).as_posix()
                                        )
                                    if isinstance(archive_error, KeyboardInterrupt):
                                        raise
                                    print(
                                        f"WARNING: could not retain partial plan log {plan_path.name}: {archive_error}",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                            raise
                        postgres_version = report["postgres"]
                        case = {
                            "dimensions": dimensions,
                            "rows": rows,
                            "statistics": statistics,
                            "subscriptions": subscriptions,
                            "force_explicit_with_noop_trigger": force_explicit,
                            "distinct_pivots": pivots,
                            "mutation_shape": "single_update",
                            "report": report,
                        }
                        if plan_path is not None:
                            try:
                                plan_relative = attach_plan_log(
                                    plan_path, rows, subscriptions, statistics, result
                                )
                            except (OSError, RuntimeError, ValueError, KeyboardInterrupt):
                                result["raw_evidence_files"].extend(
                                    [report["resource_file"], report["log_file"], *report["resource_control_files"]]
                                )
                                if plan_path.is_file():
                                    result["raw_evidence_files"].append(
                                        plan_path.relative_to(ROOT).as_posix()
                                    )
                                raise
                            case["plan_log"] = plan_relative
                        result["cases"].append(case)
                        result["raw_evidence_files"].extend(
                            [report["resource_file"], report["log_file"], *report["resource_control_files"]]
                        )
                        write_measurement(measurement_path, result)
        for mutation_shape in EXTRA_MUTATION_SHAPES:
            dimensions, rows, subscriptions, statistics = 384, 100_000, 10, "analyzed"
            pivots = min(subscriptions, 10, dimensions - 1)
            print(
                f"=== Exact-package subscriptions: {rows} rows, {dimensions} dimensions, "
                f"{subscriptions} subscriptions, {statistics}, {mutation_shape} ===",
                flush=True,
            )
            report = run_case_with_failure_evidence(
                result,
                dimensions,
                rows,
                subscriptions,
                statistics,
                False,
                pivots,
                None,
                mutation_shape,
            )
            result["cases"].append(
                {
                    "dimensions": dimensions,
                    "rows": rows,
                    "statistics": statistics,
                    "subscriptions": subscriptions,
                    "force_explicit_with_noop_trigger": False,
                    "distinct_pivots": pivots,
                    "mutation_shape": mutation_shape,
                    "report": report,
                }
            )
            result["raw_evidence_files"].extend(
                [report["resource_file"], report["log_file"], *report["resource_control_files"]]
            )
            write_measurement(measurement_path, result)
        validate_trigger_free_strategies(result["cases"])
        match = re.match(r"^PostgreSQL (18(?:\.\d+){1,2})", postgres_version or "")
        if not match:
            raise ValueError("subscription measurement did not report a PostgreSQL 18 version")
        result["status"] = "complete"
        write_measurement(measurement_path, result)
        print(f"PGT_ACTUAL_POSTGRESQL_VERSION={match.group(1)}", flush=True)
        return 0
    except (OSError, KeyError, ValueError, RuntimeError, json.JSONDecodeError, KeyboardInterrupt) as error:
        try:
            if owns_measurement:
                result["status"] = "failed"
                result["error"] = f"{type(error).__name__}: {error}"
                write_measurement(measurement_path, result)
        except OSError:
            pass
        if isinstance(error, KeyboardInterrupt):
            raise
        print(f"ERROR: {type(error).__name__}: {error}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
