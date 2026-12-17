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
import uuid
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
RESOURCE_SAMPLE_INTERVAL_SECONDS = 1
RESOURCE_COMMAND_TIMEOUT_SECONDS = 2
RESOURCE_MAX_CONSECUTIVE_FAILURES = 3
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


def parse_docker_stats(raw: str) -> tuple[float, int]:
    try:
        stats = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("Docker stats output is not JSON") from error
    if not isinstance(stats, dict):
        raise ValueError("Docker stats output is not an object")
    cpu_match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)%\s*", str(stats.get("CPUPerc", "")))
    memory_usage = str(stats.get("MemUsage", "")).split("/", 1)[0].strip()
    memory_match = re.fullmatch(
        r"(\d+(?:\.\d+)?)\s*(B|kB|KB|KiB|MB|MiB|GB|GiB|TB|TiB)", memory_usage
    )
    if cpu_match is None or memory_match is None:
        raise ValueError("Docker stats output is missing a valid CPU percentage or memory usage")
    cpu_percent = float(cpu_match.group(1))
    memory_value = float(memory_match.group(1))
    if not math.isfinite(cpu_percent) or not math.isfinite(memory_value):
        raise ValueError("Docker stats output contains a non-finite resource value")
    multipliers = {
        "B": 1,
        "kB": 1_000,
        "KB": 1_000,
        "KiB": 1_024,
        "MB": 1_000_000,
        "MiB": 1_048_576,
        "GB": 1_000_000_000,
        "GiB": 1_073_741_824,
        "TB": 1_000_000_000_000,
        "TiB": 1_099_511_627_776,
    }
    return cpu_percent, int(memory_value * multipliers[memory_match.group(2)])


def _output_text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value if isinstance(value, str) else ""


def _utc_datetime(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("resource sample is missing its UTC timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("resource sample has an invalid UTC timestamp") from error
    if parsed.tzinfo is None:
        raise ValueError("resource sample timestamp is not timezone-aware")
    return parsed.astimezone(timezone.utc)


def validate_resource_samples(
    path: Path,
    observations: list[dict],
    *,
    expected_container_id: str | None = None,
    expected_workload_id: str | None = None,
    target_path: Path | None = None,
    ready_path: Path | None = None,
    finish_path: Path | None = None,
    complete_path: Path | None = None,
    sampler_started_at_utc: str | None = None,
    sampler_stopped_at_utc: str | None = None,
) -> list[dict]:
    if not isinstance(observations, list) or not observations:
        raise ValueError("installation attestation is missing server observations")
    if any(not isinstance(entry, dict) or not isinstance(entry.get("server"), dict) for entry in observations):
        raise ValueError("installation attestation is missing server metadata")
    containers = [entry["server"].get("container_id", "") for entry in observations]
    if any(not isinstance(container, str) or not container for container in containers):
        raise ValueError("installation attestation is missing a container identity")
    targeted = expected_container_id is not None
    if targeted and (
        not isinstance(expected_container_id, str)
        or re.fullmatch(r"[0-9a-f]{12,64}", expected_container_id) is None
        or not isinstance(expected_workload_id, str)
        or not expected_workload_id
    ):
        raise ValueError("resource target has an invalid container or workload identity")
    if expected_container_id is not None and not any(
        container.startswith(expected_container_id) or expected_container_id.startswith(container)
        for container in containers
    ):
        raise ValueError("resource target does not match the candidate container attestation")

    workload = expected_workload_id
    ready = complete = None
    if targeted:
        for control_path in (target_path, ready_path, finish_path, complete_path):
            if control_path is None or not control_path.is_file() or control_path.is_symlink():
                raise ValueError("resource sampler control evidence is missing or unsafe")
        try:
            target = json.loads(target_path.read_text(encoding="utf-8"))
            ready = json.loads(ready_path.read_text(encoding="utf-8"))
            finish = json.loads(finish_path.read_text(encoding="utf-8"))
            complete = json.loads(complete_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise ValueError(f"resource sampler control evidence is malformed: {error}") from error
        if not all(isinstance(item, dict) for item in (target, ready, finish, complete)):
            raise ValueError("resource sampler control evidence is not an object")
        identity = {"container_id": expected_container_id, "workload_id": workload}
        if target != identity or finish != identity:
            raise ValueError("resource sampler control evidence has an unrelated workload or container")
        if ready.get("status") != "ready" or complete.get("status") != "complete":
            raise ValueError("resource sampler did not acknowledge readiness and completion")
        if any(item.get("container_id") != expected_container_id or item.get("workload_id") != workload for item in (ready, complete)):
            raise ValueError("resource sampler acknowledgements do not match the candidate workload")

    start = _utc_datetime(sampler_started_at_utc) if sampler_started_at_utc is not None else None
    stop = _utc_datetime(sampler_stopped_at_utc) if sampler_stopped_at_utc is not None else None
    if targeted and (start is None or stop is None or stop < start):
        raise ValueError("resource sampler measurement interval is missing or invalid")

    samples = []
    last_timestamp = None
    last_attempt = 0
    consecutive_errors = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            entry = json.loads(line)
        except json.JSONDecodeError as error:
            raise ValueError("resource sample is malformed JSON") from error
        if not isinstance(entry, dict):
            raise ValueError("resource sample is not an object")
        status = entry.get("status")
        if targeted and (
            entry.get("container_id") != expected_container_id
            or entry.get("workload_id") != workload
        ):
            raise ValueError("resource attempt is bound to an unrelated container or workload")
        if targeted:
            attempt = entry.get("attempt")
            if type(attempt) is not int or attempt != last_attempt + 1:
                raise ValueError("resource attempts are missing or out of order")
            last_attempt = attempt
        timestamp = _utc_datetime(entry.get("sampled_at_utc"))
        if last_timestamp is not None and timestamp <= last_timestamp:
            raise ValueError("resource attempt timestamps are stale or out of order")
        if start is not None and (timestamp < start or timestamp > stop):
            raise ValueError("resource attempt falls outside the sampler measurement interval")
        last_timestamp = timestamp
        if status == "error":
            if not isinstance(entry.get("error"), str) or not entry["error"]:
                raise ValueError("resource error attempt is missing its diagnostic")
            consecutive_errors += 1
            if consecutive_errors >= RESOURCE_MAX_CONSECUTIVE_FAILURES:
                raise ValueError("resource sampler exhausted its bounded recovery attempts")
            continue
        if targeted and status != "sample":
            raise ValueError("targeted resource observation is missing its sample status")
        if status not in ("sample", None):
            raise ValueError("resource sample has an unknown status")
        raw = entry.get("stats")
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("resource sample is missing Docker CPU/memory output")
        cpu_percent, memory_bytes = parse_docker_stats(raw)
        container_id = entry.get("container_id")
        if not isinstance(container_id, str) or re.fullmatch(r"[0-9a-f]{12,64}", container_id) is None:
            raise ValueError("resource sample has an invalid container identity")
        if targeted:
            if container_id != expected_container_id or entry.get("workload_id") != workload:
                raise ValueError("resource sample is bound to an unrelated container or workload")
        elif not any(container.startswith(container_id) for container in containers):
            raise ValueError("resource samples include another labeled container")
        consecutive_errors = 0
        samples.append(
            {
                "container_id": container_id,
                "cpu_percent": cpu_percent,
                "memory_bytes": memory_bytes,
                "phase": entry.get("phase"),
                "sampled_at_utc": timestamp.isoformat(),
                "workload_id": entry.get("workload_id"),
            }
        )
    if not samples:
        raise ValueError("resource sample file contains no usable Docker CPU/memory observations")
    if targeted:
        ready_at = _utc_datetime(ready.get("sampled_at_utc"))
        complete_at = _utc_datetime(complete.get("sampled_at_utc"))
        if complete_at <= ready_at:
            raise ValueError("resource measurement interval is empty or reversed")
        if not any(sample["phase"] == "ready" and _utc_datetime(sample["sampled_at_utc"]) == ready_at for sample in samples):
            raise ValueError("resource sample file does not contain its readiness observation")
        if not any(sample["phase"] == "complete" and _utc_datetime(sample["sampled_at_utc"]) == complete_at for sample in samples):
            raise ValueError("resource sample file does not contain its completion observation")
    return samples


class DockerStatsSampler:
    def __init__(
        self,
        path: Path,
        *,
        target_path: Path | None = None,
        ready_path: Path | None = None,
        finish_path: Path | None = None,
        complete_path: Path | None = None,
        workload_id: str | None = None,
        run_id: str | None = None,
    ):
        self.path = path
        self.target_path = target_path
        self.ready_path = ready_path
        self.finish_path = finish_path
        self.complete_path = complete_path
        self.workload_id = workload_id
        self.run_id = run_id
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.samples = 0
        self.failure: str | None = None
        self.started_at_utc: str | None = None
        self.stopped_at_utc: str | None = None
        self.created = False
        self._ready = False

    def start(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=False)
        self.created = True
        self.started_at_utc = datetime.now(timezone.utc).isoformat()
        self.thread.start()

    def stop(self) -> None:
        self.stopped_at_utc = datetime.now(timezone.utc).isoformat()
        self.stopped.set()
        if self.thread.ident is not None:
            self.thread.join(timeout=15)
            if self.thread.is_alive():
                self.failure = self.failure or "Docker stats sampler did not stop within 15 seconds"

    def raise_if_failed(self) -> None:
        if self.failure is not None:
            raise RuntimeError(self.failure)

    def _write_record(self, output, record: dict) -> None:
        output.write(json.dumps(record, sort_keys=True) + "\n")
        output.flush()

    def _write_ack(self, path: Path | None, record: dict) -> None:
        if path is None:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        with temporary.open("x", encoding="utf-8") as ack:
            json.dump(record, ack, sort_keys=True)
            ack.write("\n")
            ack.flush()
        os.replace(temporary, path)

    def _collect(self, container_id: str, workload_id: str | None, phase: str, attempt: int) -> tuple[dict, tuple[float, int] | None]:
        result = None
        timeout_error = None
        error = None
        try:
            result = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", container_id],
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=RESOURCE_COMMAND_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired as timeout_exc:
            timeout_error = timeout_exc
            error = f"docker stats timed out after {RESOURCE_COMMAND_TIMEOUT_SECONDS}s"
            detail = _output_text(timeout_error.stderr).strip()
            if detail:
                error += f": {detail}"
        except OSError as command_error:
            error = f"could not run docker stats: {command_error}"
        raw = _output_text(result.stdout).strip() if result is not None else _output_text(getattr(timeout_error, "stdout", None)).strip()
        if result is not None and result.returncode != 0:
            error = _output_text(result.stderr).strip() or f"docker stats exited {result.returncode}"
        metrics = None
        if error is None:
            if not raw:
                error = "docker stats returned empty output"
            else:
                try:
                    metrics = parse_docker_stats(raw)
                except ValueError as parse_error:
                    error = str(parse_error)
        record = {
            "attempt": attempt,
            "container_id": container_id,
            "error": error,
            "phase": phase,
            "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
            "stats": raw or None,
            "status": "sample" if metrics is not None else "error",
            "workload_id": workload_id,
        }
        return record, metrics

    def _fail_targeted(self, error: str, target: dict | None, output) -> None:
        self.failure = error
        path = self.complete_path if self._ready else self.ready_path
        try:
            self._write_ack(
                path,
                {
                    **(target or {}),
                    "error": error,
                    "status": "failed",
                },
            )
        except OSError as write_error:
            self.failure = f"{error}; could not preserve sampler failure acknowledgement: {write_error}"

    def _sample_targeted(self, output) -> None:
        assert self.target_path is not None
        target = None
        while not self.stopped.is_set() and not self.target_path.exists():
            self.stopped.wait(0.1)
        if self.stopped.is_set():
            return
        try:
            target = json.loads(self.target_path.read_text(encoding="utf-8"))
            container_id = target["container_id"]
            workload_id = target["workload_id"]
            if (
                not isinstance(container_id, str)
                or re.fullmatch(r"[0-9a-f]{12,64}", container_id) is None
                or not isinstance(workload_id, str)
                or workload_id != self.workload_id
            ):
                raise ValueError("resource target has an invalid container or workload identity")
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            message = f"could not read the subscription resource target: {error}"
            self._write_record(output, {"error": message, "phase": "startup", "status": "error"})
            self._fail_targeted(message, target if isinstance(target, dict) else None, output)
            return

        consecutive_failures = 0
        attempt = 0
        while not self.stopped.is_set():
            if self.finish_path is not None and self.finish_path.exists():
                try:
                    finish = json.loads(self.finish_path.read_text(encoding="utf-8"))
                    if finish != {"container_id": container_id, "workload_id": workload_id}:
                        raise ValueError("resource completion request does not match its target")
                except (OSError, TypeError, ValueError, json.JSONDecodeError) as error:
                    message = f"could not read the resource completion request: {error}"
                    self._write_record(output, {"error": message, "phase": "complete", "status": "error"})
                    self._fail_targeted(message, target, output)
                    return
                for retry in range(RESOURCE_MAX_CONSECUTIVE_FAILURES):
                    if self.stopped.is_set():
                        return
                    attempt += 1
                    record, metrics = self._collect(container_id, workload_id, "complete", attempt)
                    self._write_record(output, record)
                    if metrics is not None:
                        self.samples += 1
                        try:
                            self._write_ack(
                                self.complete_path,
                                {
                                    "container_id": container_id,
                                    "sampled_at_utc": record["sampled_at_utc"],
                                    "status": "complete",
                                    "workload_id": workload_id,
                                },
                            )
                        except OSError as error:
                            self.failure = f"could not preserve final Docker stats readiness: {error}"
                        return
                    consecutive_failures += 1
                    if consecutive_failures >= RESOURCE_MAX_CONSECUTIVE_FAILURES:
                        break
                    self.stopped.wait(RESOURCE_SAMPLE_INTERVAL_SECONDS)
                message = f"final Docker stats sample failed {consecutive_failures} consecutive times"
                self._fail_targeted(message, target, output)
                return

            attempt += 1
            phase = "ready" if not self._ready else "sample"
            record, metrics = self._collect(container_id, workload_id, phase, attempt)
            if metrics is None and not self._ready:
                record["phase"] = "startup"
            self._write_record(output, record)
            if metrics is None:
                consecutive_failures += 1
                if consecutive_failures >= RESOURCE_MAX_CONSECUTIVE_FAILURES:
                    message = f"Docker stats failed {consecutive_failures} consecutive times: {record['error']}"
                    self._fail_targeted(message, target, output)
                    return
            else:
                self.samples += 1
                consecutive_failures = 0
                if not self._ready:
                    try:
                        self._write_ack(
                            self.ready_path,
                            {
                                "container_id": container_id,
                                "sampled_at_utc": record["sampled_at_utc"],
                                "status": "ready",
                                "workload_id": workload_id,
                            },
                        )
                    except OSError as error:
                        self._fail_targeted(f"could not preserve Docker stats readiness: {error}", target, output)
                        return
                    self._ready = True
            self.stopped.wait(RESOURCE_SAMPLE_INTERVAL_SECONDS)

    def _sample_labelled(self, output) -> None:
        consecutive_listing_failures = 0
        container_failures: dict[str, int] = {}
        attempt = 0
        while not self.stopped.is_set():
            try:
                command = ["docker", "ps", "--filter", "label=com.pgtrickle.repo=pg-stream"]
                if self.run_id is not None:
                    command.extend(["--filter", f"label=com.pgtrickle.run-id={self.run_id}"])
                command.extend(["--format", "{{.ID}}"])
                listed = subprocess.run(
                    command,
                    check=False,
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=RESOURCE_COMMAND_TIMEOUT_SECONDS,
                )
            except subprocess.TimeoutExpired as error:
                listed = None
                list_error = f"docker ps timed out after {RESOURCE_COMMAND_TIMEOUT_SECONDS}s: {_output_text(error.stderr).strip()}"
            except OSError as error:
                listed = None
                list_error = f"could not run docker ps: {error}"
            else:
                list_error = _output_text(listed.stderr).strip() if listed.returncode != 0 else None
            if list_error:
                self._write_record(
                    output,
                    {"error": list_error, "phase": "discovery", "sampled_at_utc": datetime.now(timezone.utc).isoformat(), "status": "error"},
                )
                consecutive_listing_failures += 1
                if consecutive_listing_failures >= RESOURCE_MAX_CONSECUTIVE_FAILURES:
                    self.failure = f"Docker container discovery failed {consecutive_listing_failures} consecutive times: {list_error}"
                    return
            else:
                consecutive_listing_failures = 0
                ids = listed.stdout.splitlines() if listed is not None else []
                for container_id in ids:
                    attempt += 1
                    record, metrics = self._collect(container_id, None, "sample", attempt)
                    self._write_record(output, record)
                    if metrics is None:
                        container_failures[container_id] = container_failures.get(container_id, 0) + 1
                        if container_failures[container_id] >= RESOURCE_MAX_CONSECUTIVE_FAILURES:
                            self.failure = f"Docker stats failed {container_failures[container_id]} consecutive times for {container_id}: {record['error']}"
                            return
                    else:
                        container_failures[container_id] = 0
                        self.samples += 1
            self.stopped.wait(RESOURCE_SAMPLE_INTERVAL_SECONDS)

    def _sample(self) -> None:
        try:
            with self.path.open("a", encoding="utf-8") as output:
                if self.target_path is not None:
                    self._sample_targeted(output)
                else:
                    self._sample_labelled(output)
        except Exception as error:
            self.failure = self.failure or f"Docker stats sampler stopped unexpectedly: {error}"
            if self.target_path is not None:
                self._fail_targeted(self.failure, None, None)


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
    run_id = f"centroid-cost-{uuid.uuid4().hex}"
    environment["PGT_E2E_RUN_ID"] = run_id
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
    sampler = DockerStatsSampler(stats_path, run_id=run_id)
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
    sampler.raise_if_failed()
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
