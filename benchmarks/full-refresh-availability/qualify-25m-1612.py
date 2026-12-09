#!/usr/bin/env python3
"""Run the bounded #1612 qualification sequence under one aggregate deadline."""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import os
import re
import signal
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / "benchmarks/full-refresh-availability/run.py"
PLAN = ROOT / "plans/PLAN_FULL_REFRESH_AVAILABILITY.md"
RESULTS = ROOT / "benchmarks/full-refresh-availability/results"
DEFAULT_LEDGER = RESULTS / "qualification-budget-1612.json"
LEDGER = DEFAULT_LEDGER
MEMORY_OVERRIDE_ENV = "PGTRICKLE_FFAVAIL_MEMORY_OVERRIDE_ONCE"
COORDINATOR_ID_ENV = "PGTRICKLE_FFAVAIL_COORDINATOR_ID"
AGGREGATE_SECONDS = 12 * 60 * 60
MAX_ATTEMPTS = 4
CLEANUP_RESERVE_SECONDS = 600
EARLY_DISK_RESERVE_BYTES = 11_000_000_000 * 115 * 25 // 1_000
LARGE_DIFF_IMAGE_LIMIT = 25_000_000
LARGE_DIFF_MIN_INITIAL_FREE_BYTES = 500_000_000_000
IMMUTABLE_IMAGE_ID_RE = re.compile(r"sha256:[0-9a-f]{64}")
ATTEMPTS = (
    ("insert shadow", "insert", "shadow", 1561),
    ("mixed shadow", "mixed", "shadow", 1662),
    ("mixed locked control", "mixed", "locked", 1662),
    ("insert locked control", "insert", "locked", 1561),
)
# The prior insert locked result used 10 rounds; the prior mixed control used a different seed and aborted.


def disk_watchdog_error(
    monitor_path: Path,
    samples_path: Path,
    lifecycle_path: Path | None = None,
    watch_path: Path | None = None,
) -> str | None:
    if not monitor_path.exists():
        return None
    try:
        minimum_free = int(json.loads(monitor_path.read_text(encoding="utf-8"))["minimum_free_bytes"])
        phase = "workload"
        if lifecycle_path and lifecycle_path.exists():
            phase = json.loads(lifecycle_path.read_text(encoding="utf-8"))["phase"]
        if phase in {"finalizing", "finished"}:
            if watch_path:
                disk_path = watch_path if watch_path.exists() else watch_path.parent
                free_bytes = shutil.disk_usage(disk_path).free
                if free_bytes < minimum_free:
                    return f"host free space {free_bytes} fell below the 2.5x reserve {minimum_free} during {phase}"
            return None
        if samples_path.exists():
            lines = samples_path.read_text(encoding="utf-8").splitlines()
        elif samples_path.with_name(samples_path.name + ".gz").exists():
            compressed = samples_path.with_name(samples_path.name + ".gz")
            with gzip.open(compressed, "rt", encoding="utf-8") as source:
                lines = source.read().splitlines()
        else:
            return "disk watchdog has no host free-space samples while the workload is active"
        sample = json.loads(lines[-1])
        sampled_at = dt.datetime.fromisoformat(sample["sampled_at"])
        if sampled_at.tzinfo is None:
            sampled_at = sampled_at.replace(tzinfo=dt.timezone.utc)
        age_seconds = (dt.datetime.now(dt.timezone.utc) - sampled_at).total_seconds()
        free_bytes = int(sample["free_bytes"])
    except (OSError, TypeError, ValueError, KeyError, IndexError, json.JSONDecodeError) as exc:
        return f"disk watchdog cannot read its threshold/sample: {exc}"
    if age_seconds > 25:
        return f"disk free-space sample is stale ({age_seconds:.1f}s old)"
    if free_bytes < minimum_free:
        return f"host free space {free_bytes} fell below the 2.5x reserve {minimum_free}"
    return None


def attempt_passed(
    summary: dict[str, object],
    mode: str,
    strategy: str,
    seed: int,
    large_diff_profile: bool = False,
) -> bool:
    runs = summary.get("runs")
    if not isinstance(runs, list) or len(runs) != 1 or not isinstance(runs[0], dict):
        return False
    run = runs[0]
    profile = summary.get("qualification_profile")
    limits = summary.get("container_resource_limits")
    topology = run.get("topology")
    workload_config = run.get("workload_config")
    headroom = run.get("headroom")
    setup_headroom = run.get("setup_headroom_preflight")
    workload = run.get("workload_coverage")
    oracle_immediate = run.get("oracle_immediate")
    oracle_after_five = run.get("oracle_after_five_cycles")
    cycles = run.get("differential_cycles")
    availability = run.get("availability_acceptance")
    catchup = run.get("catchup_telemetry")
    if not all(isinstance(value, dict) for value in (
        profile, limits, topology, workload_config, headroom, setup_headroom, workload,
        oracle_immediate, oracle_after_five, cycles, availability,
    )):
        return False
    disk_values = (
        summary.get("initial_disk_reserve_bytes"), summary.get("available_disk_bytes_before"),
        summary.get("headroom_2_5x_bytes"), setup_headroom.get("minimum_free_bytes"),
        setup_headroom.get("available_bytes_before_setup"),
    )
    if not all(isinstance(value, int) for value in disk_values):
        return False
    initial_reserve, available_before, refresh_reserve, setup_reserve, setup_free = disk_values
    expected_setup_reserve = (
        LARGE_DIFF_MIN_INITIAL_FREE_BYTES if large_diff_profile else initial_reserve
    )
    expected_initial_free = max(initial_reserve, expected_setup_reserve)
    if (initial_reserve != EARLY_DISK_RESERVE_BYTES or available_before < expected_initial_free
            or refresh_reserve > initial_reserve or setup_reserve != expected_setup_reserve
            or setup_free < expected_setup_reserve):
        return False
    if strategy == "shadow" and not isinstance(catchup, dict):
        return False
    return (
        summary.get("rows") == 25_000_000
        and summary.get("default_full_refresh_strategy") == "locked"
        and summary.get("silver_size_matches_11gb_within_15pct") is True
        and summary.get("headroom_2_5x_sufficient_each_run") is True
        and summary.get("evidence_complete") is True
        and summary.get("postgres_startup_profile_verified") is True
        and profile == {
            "default_strategy": "locked", "max_concurrent_builds": 1,
            "max_catchup_rounds": 20,
            "max_no_progress_rounds": 3, "cutover_rows_threshold": 10_000,
            "cutover_lock_wait_ms": 25, "cutover_deadline_ms": 10_000,
            "max_build_duration_s": 7200, "max_pin_buffer_bytes": 17_179_869_184,
            "max_diff_rows": LARGE_DIFF_IMAGE_LIMIT if large_diff_profile else 5_000_000,
            "disk_headroom_factor": 2.5,
        }
        and limits.get("cpus") == 10
        and limits.get("memory_bytes") == 8 * 1024**3
        and run.get("mode") == mode
        and run.get("strategy") == strategy
        and run.get("requested_refresh_strategy") == ("shadow_required" if strategy == "shadow" else "locked")
        and run.get("seed") == seed
        and run.get("rows") == 25_000_000
        and run.get("outcome") == "PASS"
        and topology.get("source_a_rows") == 23_000_000
        and topology.get("source_b_rows") == 2_000_000
        and topology.get("silver_refresh_mode") == "DIFFERENTIAL"
        and topology.get("gold_consumers") == 1
        and workload_config.get("cdc_trigger_mode") == "statement"
        and workload_config.get("source_writer_clients") == 2
        and workload_config.get("source_writer_target_tps") == 5.0
        and workload_config.get("other_writer_clients") == 1
        and workload_config.get("other_writer_target_tps") == 1.0
        and workload_config.get("silver_reader_clients") == 4
        and workload_config.get("gold_reader_clients") == 2
        and workload_config.get("batch_min_rows") == 1000
        and workload_config.get("batch_max_rows") == 1000
        and workload_config.get("host_disk_sampler_interval_seconds") == 2
        and run.get("resource_evidence_complete") is True
        and headroom.get("sufficient") is True
        and setup_headroom.get("sufficient") is True
        and setup_headroom.get("samples_during_setup", 0) > 0
        and workload.get("passed") is True
        and oracle_immediate.get("passed") is True
        and oracle_after_five.get("passed") is True
        and cycles.get("passed") is True
        and availability.get("assessed") is True
        and availability.get("passed") is True
        and (strategy != "shadow" or catchup.get("worker_configuration_verified") is True
             and catchup.get("pending_probe_telemetry_complete") is True)
    )


def attempt_outcome(database_outcome: object, exit_code: int, passed: bool) -> object:
    return "INCOMPLETE" if database_outcome == "PASS" and (exit_code or not passed) else database_outcome


def run_step(command: list[str], deadline: float,
             disk_watchdog: tuple[Path, Path, Path, Path] | None = None,
             watchdog_errors: list[str] | None = None,
             env: dict[str, str] | None = None) -> int:
    remaining = deadline - time.monotonic()
    if remaining <= CLEANUP_RESERVE_SECONDS:
        raise RuntimeError("less than ten minutes remain in the aggregate budget; no new step started")
    print("Starting:", " ".join(command), flush=True)
    process = subprocess.Popen(command, cwd=ROOT, start_new_session=True, env=env)

    def signal_step(sig: int) -> None:
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            pass

    def stop_step() -> None:
        signal_step(signal.SIGINT)
        try:
            process.wait(timeout=240)
        except subprocess.TimeoutExpired:
            signal_step(signal.SIGTERM)
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                signal_step(signal.SIGKILL)
                process.wait()

    last_status = time.monotonic()
    try:
        while process.poll() is None:
            remaining = deadline - time.monotonic()
            if disk_watchdog:
                reason = disk_watchdog_error(*disk_watchdog)
                if reason:
                    if watchdog_errors is not None:
                        watchdog_errors.append(reason)
                    print(f"Disk watchdog: {reason}; interrupting the active attempt", flush=True)
                    stop_step()
                    return 1
            if remaining <= CLEANUP_RESERVE_SECONDS:
                print("Aggregate watchdog: interrupting the active step for cleanup", flush=True)
                stop_step()
                return process.returncode or 130
            if time.monotonic() - last_status >= 60:
                print(f"Still running; aggregate budget remaining about {int(remaining)} seconds", flush=True)
                last_status = time.monotonic()
            time.sleep(2)
    except KeyboardInterrupt:
        print("Operator interrupt: cancelling the active process group for cleanup", flush=True)
        stop_step()
        raise RuntimeError("operator interrupted the qualification")
    return process.returncode or 0


def cleanup_attempt(qualification_id: str, data_dir: str | Path) -> list[str]:
    errors: list[str] = []
    try:
        container_ids = subprocess.run(
            ["docker", "ps", "-aq", "--filter", f"label=pg_trickle.qualification_id={qualification_id}"],
            cwd=ROOT, check=True, text=True, capture_output=True, timeout=20,
        ).stdout.split()
        if container_ids:
            removed = subprocess.run(
                ["docker", "rm", "-f", *container_ids],
                cwd=ROOT, text=True, capture_output=True, timeout=30,
            )
            if removed.returncode:
                errors.append(f"Docker cleanup failed: {removed.stdout or removed.stderr}")
    except (OSError, subprocess.SubprocessError) as exc:
        errors.append(f"Docker cleanup could not be verified: {exc}")

    data_path = Path(data_dir)
    owned_path = owned_host_data_path(data_path, qualification_id)
    if data_path.is_symlink():
        errors.append("host data directory became a symlink; left it untouched")
    elif owned_path is None:
        errors.append("host data directory failed the temp-path ownership check; left it untouched")
    elif owned_path.exists():
        try:
            removed = subprocess.run(["rm", "-rf", str(owned_path)], text=True, capture_output=True, timeout=240)
            if removed.returncode:
                errors.append(f"host data cleanup failed: {removed.stdout or removed.stderr}")
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"host data cleanup failed: {exc}")
    return errors


def owned_host_data_path(path: Path, qualification_id: str) -> Path | None:
    if path.is_symlink() or path.name != f"pgtrickle-ffavail-data-{qualification_id}":
        return None
    resolved = path.resolve()
    if resolved.parent != Path(tempfile.gettempdir()).resolve():
        return None
    return resolved


def save_ledger(record: dict[str, object]) -> None:
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    temporary = LEDGER.with_suffix(".tmp")
    temporary.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    temporary.replace(LEDGER)


def snapshot_coordinator(path: Path) -> str:
    source = Path(__file__).read_bytes()
    path.write_bytes(source)
    return hashlib.sha256(source).hexdigest()


def defer_unstarted(ledger: dict[str, object], reason: str) -> None:
    records = ledger.get("attempts")
    if not isinstance(records, list):
        records = []
        ledger["attempts"] = records
    recorded = {item.get("number") for item in records if isinstance(item, dict)}
    for number, (label, mode, strategy, seed) in enumerate(ATTEMPTS, 1):
        if number not in recorded:
            records.append({
                "number": number, "label": label, "mode": mode, "strategy": strategy,
                "seed": seed, "state": "DEFERRED", "outcome": "DEFERRED", "reason": reason,
            })


def comparison_signature(summary: dict[str, object], root: Path = ROOT) -> str | None:
    runs = summary.get("runs")
    if not isinstance(runs, list) or len(runs) != 1 or not isinstance(runs[0], dict):
        return None
    artifact = runs[0].get("artifact_path")
    if not isinstance(artifact, str):
        return None
    try:
        settings = json.loads((root / artifact / "pg-settings.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(settings, dict):
        return None
    settings.pop("pg_trickle.full_refresh_strategy", None)
    stable = {
        key: summary.get(key) for key in (
            "commit_sha", "source_diff_sha256", "runner_sha256", "image_id",
            "hardware_specs", "container_resource_limits", "qualification_profile",
        )
    }
    stable["pg_settings"] = settings
    return hashlib.sha256(json.dumps(stable, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def availability_summary(attempts: list[dict[str, object]]) -> dict[str, object]:
    availability: dict[str, object] = {}
    for strategy in ("locked", "shadow"):
        started = [item for item in attempts if item.get("strategy") == strategy and item.get("state") != "DEFERRED"]
        completed = sum(item.get("refresh_state") == "COMPLETED" for item in started)
        passed = sum(item.get("passed") is True for item in started)
        availability[strategy] = {
            "attempts": len(started), "completed": completed,
            "passed_correctness_and_cycles": passed,
            "completion_rate_pct": round(100 * completed / len(started), 2) if started else None,
            "pass_rate_pct": round(100 * passed / len(started), 2) if started else None,
            "outcomes_in_denominator": [item.get("outcome", "INCOMPLETE") for item in started],
        }
    return availability


def selected_attempts(single_insert_shadow: bool) -> tuple[tuple[str, str, str, int], ...]:
    return ATTEMPTS[:1] if single_insert_shadow else ATTEMPTS


def large_diff_profile_error(
    *,
    preflight_only: bool,
    single_insert_shadow: bool,
    image_was_explicit: bool,
    image: str,
    qualification_id: str | None,
    memory_override: bool,
) -> str | None:
    if memory_override:
        return "the large-diff profile cannot use the consumed memory-gate override"
    if not image_was_explicit or IMMUTABLE_IMAGE_ID_RE.fullmatch(image) is None:
        return "the large-diff profile requires an explicit immutable sha256 image ID"
    if not preflight_only and not single_insert_shadow:
        return "the large-diff profile is limited to --single-insert-shadow"
    if not preflight_only and not qualification_id:
        return "the large-diff profile requires a unique --qualification-id"
    return None


def assert_no_active_host_workloads() -> None:
    containers = subprocess.run(
        ["docker", "ps", "-q"], cwd=ROOT, text=True,
        capture_output=True, check=True, timeout=10,
    ).stdout.strip()
    postgres = subprocess.run(
        ["pgrep", "-x", "postgres"], cwd=ROOT, text=True,
        capture_output=True, check=False, timeout=10,
    )
    if containers or postgres.returncode == 0 and postgres.stdout.strip():
        raise RuntimeError("active Docker or host PostgreSQL workloads found immediately before the arm")


def qualification_summary(ledger: dict[str, object]) -> dict[str, object]:
    attempts = ledger.get("attempts")
    if not isinstance(attempts, list):
        attempts = []
    started = [item for item in attempts if isinstance(item, dict) and item.get("state") != "DEFERRED"]
    signatures = [item.get("comparison_signature") for item in started]
    comparable = bool(signatures) and all(isinstance(value, str) for value in signatures) and len(set(signatures)) == 1
    all_passed = len(started) == MAX_ATTEMPTS and all(item.get("passed") is True for item in started)
    return {
        "status": "SCALE_QUALIFIED" if all_passed and comparable else "INCOMPLETE",
        "attempts": attempts,
        "availability": availability_summary(attempts),
        "same_candidate_and_configuration": comparable,
        "all_four_arms_passed": all_passed,
        "aggregate_status": ledger.get("status"),
        "stop_reason": ledger.get("stop_reason"),
    }


def publish_summary(ledger: dict[str, object]) -> Path:
    results_dir = ROOT / "benchmarks/full-refresh-availability/results"
    results_dir.mkdir(parents=True, exist_ok=True)
    summary_path = results_dir / f"qualification-summary-1612-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S.%fZ}.json"
    summary = qualification_summary(ledger)
    summary["generated_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    summary["coordinator_sha256"] = ledger.get("coordinator_sha256")
    summary["coordinator_script"] = ledger.get("coordinator_script")
    ledger["qualification_summary_file"] = str(summary_path.relative_to(ROOT))
    summary["summary_file"] = ledger["qualification_summary_file"]
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    lines = [
        f"### Coordinated #1612 qualification sequence ({summary['generated_at']})",
        "",
        f"- Result: **{summary['status']}**; all four planned arms passed: `{summary['all_four_arms_passed']}`; matching candidate, image, hardware, and PostgreSQL configuration: `{summary['same_candidate_and_configuration']}`.",
        f"- Aggregate runner status: `{summary['aggregate_status']}`; stop reason: `{summary.get('stop_reason') or 'none'}`.",
        f"- Coordinator SHA256: `{summary['coordinator_sha256']}`; source: [`{summary['coordinator_script']}`](../{summary['coordinator_script']}).",
        f"- Machine-readable sequence record: [`{summary_path.relative_to(ROOT)}`](../{summary_path.relative_to(ROOT)}).",
        "- Availability counts include every launched attempt, including failures, aborts, and incomplete runs; deferred arms are listed separately and are not measured attempts.",
        "",
        "| Arm | State | Outcome | Refresh state | Passed gates | Raw summary |",
        "|---|---|---|---|---:|---|",
    ]
    attempts = summary.get("attempts", [])
    for item in attempts if isinstance(attempts, list) else []:
        if not isinstance(item, dict):
            continue
        raw_path = item.get("summary_file")
        if isinstance(raw_path, str):
            raw_link = f"[`summary.json`](../{raw_path})"
        elif isinstance(item.get("artifact_dir"), str):
            raw_link = f"[artifact directory](../{item['artifact_dir']})"
        else:
            raw_link = "n/a"
        lines.append(
            f"| {item.get('label')} | {item.get('state')} | {item.get('outcome')} | "
            f"{item.get('refresh_state') or 'n/a'} | {item.get('passed', False)} | {raw_link} |"
        )
    lines.extend(["", "Availability denominator by strategy:"])
    availability = summary.get("availability", {})
    if isinstance(availability, dict):
        for strategy in ("locked", "shadow"):
            values = availability.get(strategy, {})
            if isinstance(values, dict):
                lines.append(
                    f"- `{strategy}`: {values.get('attempts')} attempts, "
                    f"{values.get('completed')} completed, "
                    f"{values.get('passed_correctness_and_cycles')} passed; "
                    f"outcomes `{values.get('outcomes_in_denominator')}`."
                )
    lines.extend(["", "This coordinator record does not close #1612 or #1561 by itself.", ""])
    with PLAN.open("a", encoding="utf-8") as report:
        report.write("\n".join(lines))
    return summary_path


def self_check() -> None:
    with tempfile.TemporaryDirectory() as temporary:
        snapshot = Path(temporary) / "coordinator.py"
        digest = snapshot_coordinator(snapshot)
        assert snapshot.read_bytes() == Path(__file__).read_bytes()
        assert digest == hashlib.sha256(snapshot.read_bytes()).hexdigest()
    with tempfile.TemporaryDirectory() as temporary:
        monitor = Path(temporary) / "headroom-monitor.json"
        samples = Path(temporary) / "host-disk-samples.jsonl"
        lifecycle = Path(temporary) / "runner-state.json"
        monitor.write_text(json.dumps({"minimum_free_bytes": 100}), encoding="utf-8")
        sample = {"sampled_at": dt.datetime.now(dt.timezone.utc).isoformat(), "free_bytes": 100}
        samples.write_text(json.dumps(sample) + "\n", encoding="utf-8")
        assert disk_watchdog_error(monitor, samples) is None
        sample["free_bytes"] = 99
        samples.write_text(json.dumps(sample) + "\n", encoding="utf-8")
        assert "fell below" in (disk_watchdog_error(monitor, samples) or "")
        sample["sampled_at"] = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=30)).isoformat()
        sample["free_bytes"] = 100
        samples.write_text(json.dumps(sample) + "\n", encoding="utf-8")
        assert "stale" in (disk_watchdog_error(monitor, samples) or "")
        samples.unlink()
        compressed = samples.with_name(samples.name + ".gz")
        with gzip.open(compressed, "wt", encoding="utf-8") as target:
            target.write(json.dumps({"sampled_at": dt.datetime.now(dt.timezone.utc).isoformat(), "free_bytes": 100}) + "\n")
        assert disk_watchdog_error(monitor, samples) is None
        compressed.unlink()
        assert "no host free-space samples" in (disk_watchdog_error(monitor, samples) or "")
        lifecycle.write_text(json.dumps({"phase": "finalizing"}), encoding="utf-8")
        original_disk_usage = shutil.disk_usage
        try:
            shutil.disk_usage = lambda _: type("DiskUsage", (), {"free": 100})()
            assert disk_watchdog_error(monitor, samples, lifecycle, Path(temporary)) is None
            shutil.disk_usage = lambda _: type("DiskUsage", (), {"free": 99})()
            assert "during finalizing" in (disk_watchdog_error(monitor, samples, lifecycle, Path(temporary)) or "")
        finally:
            shutil.disk_usage = original_disk_usage
    assert attempt_outcome("FAIL", 1, False) == "FAIL"
    assert attempt_outcome("PASS", 1, False) == "INCOMPLETE"
    assert MAX_ATTEMPTS == 4 and AGGREGATE_SECONDS == 12 * 60 * 60
    assert [(mode, strategy, seed) for _, mode, strategy, seed in ATTEMPTS] == [
        ("insert", "shadow", 1561), ("mixed", "shadow", 1662),
        ("mixed", "locked", 1662), ("insert", "locked", 1561),
    ]
    assert selected_attempts(True) == ATTEMPTS[:1]
    assert selected_attempts(False) == ATTEMPTS
    deferred_ledger: dict[str, object] = {"attempts": []}
    defer_unstarted(deferred_ledger, "prior shadow arm failed")
    assert len(deferred_ledger["attempts"]) == 4
    assert all(item["outcome"] == "DEFERRED" for item in deferred_ledger["attempts"])
    owned_data = Path(tempfile.gettempdir()) / "pgtrickle-ffavail-data-1612-selfcheck"
    assert owned_host_data_path(owned_data, "1612-selfcheck") == owned_data.resolve()
    assert owned_host_data_path(owned_data, "different-attempt") is None
    assert owned_host_data_path(Path(tempfile.gettempdir()) / "unowned-data", "1612-selfcheck") is None
    failed_ledger: dict[str, object] = {
        "status": "STOPPED",
        "attempts": [{
            "strategy": "shadow", "state": "FINISHED", "outcome": "FAIL",
            "refresh_state": "FAILED", "passed": False, "comparison_signature": "same",
            "label": "insert shadow", "mode": "insert",
        }, *deferred_ledger["attempts"][1:]],
    }
    failed_summary = qualification_summary(failed_ledger)
    assert failed_summary["status"] == "INCOMPLETE"
    assert failed_summary["availability"]["shadow"]["attempts"] == 1
    assert failed_summary["availability"]["shadow"]["outcomes_in_denominator"] == ["FAIL"]
    assert sum(item["state"] == "DEFERRED" for item in failed_summary["attempts"]) == 3
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        settings = {
            "max_rounds": {"setting": "20", "source": "configuration file"},
            "pg_trickle.full_refresh_strategy": {"setting": "shadow_required", "source": "configuration file"},
        }
        stable = {
            "commit_sha": "commit", "source_diff_sha256": "source",
            "runner_sha256": "runner", "image_id": "image",
            "hardware_specs": {"cpus": 10}, "container_resource_limits": {"cpus": 10},
            "qualification_profile": {"max_catchup_rounds": 20},
        }
        signatures = []
        for strategy in ("shadow_required", "locked"):
            artifact = root / strategy
            artifact.mkdir()
            arm_settings = dict(settings)
            arm_settings["pg_trickle.full_refresh_strategy"] = {
                "setting": strategy, "source": "configuration file",
            }
            (artifact / "pg-settings.json").write_text(json.dumps(arm_settings), encoding="utf-8")
            signatures.append(comparison_signature({
                **stable, "runs": [{"artifact_path": str(artifact.relative_to(root))}],
            }, root))
        assert signatures[0] == signatures[1]
        changed = json.loads((root / "locked" / "pg-settings.json").read_text(encoding="utf-8"))
        changed["max_rounds"]["setting"] = "10"
        (root / "locked" / "pg-settings.json").write_text(json.dumps(changed), encoding="utf-8")
        assert comparison_signature({
            **stable, "runs": [{"artifact_path": "locked"}],
        }, root) != signatures[0]
    valid_summary = {
        "rows": 25_000_000, "silver_size_matches_11gb_within_15pct": True,
        "headroom_2_5x_sufficient_each_run": True, "evidence_complete": True,
        "postgres_startup_profile_verified": True,
        "initial_disk_reserve_bytes": EARLY_DISK_RESERVE_BYTES,
        "available_disk_bytes_before": 100_000_000_000,
        "headroom_2_5x_bytes": 30_000_000_000,
        "default_full_refresh_strategy": "locked",
        "qualification_profile": {
            "default_strategy": "locked", "max_concurrent_builds": 1,
            "max_catchup_rounds": 20,
            "max_no_progress_rounds": 3, "cutover_rows_threshold": 10_000,
            "cutover_lock_wait_ms": 25, "cutover_deadline_ms": 10_000,
            "max_build_duration_s": 7200, "max_pin_buffer_bytes": 17_179_869_184,
            "max_diff_rows": 5_000_000,
            "disk_headroom_factor": 2.5,
        },
        "container_resource_limits": {"cpus": 10, "memory_bytes": 8 * 1024**3},
        "runs": [{
            "mode": "insert", "strategy": "shadow", "rows": 25_000_000,
            "outcome": "PASS", "resource_evidence_complete": True,
            "requested_refresh_strategy": "shadow_required",
            "topology": {
                "source_a_rows": 23_000_000, "source_b_rows": 2_000_000,
                "silver_refresh_mode": "DIFFERENTIAL", "gold_consumers": 1,
            },
            "workload_config": {
                "cdc_trigger_mode": "statement", "source_writer_clients": 2,
                "source_writer_target_tps": 5.0, "other_writer_clients": 1,
                "other_writer_target_tps": 1.0, "silver_reader_clients": 4,
                "gold_reader_clients": 2, "batch_min_rows": 1000,
                "batch_max_rows": 1000, "host_disk_sampler_interval_seconds": 2,
            },
            "headroom": {"sufficient": True},
            "setup_headroom_preflight": {
                "available_bytes_before_setup": 90_000_000_000,
                "minimum_free_bytes": EARLY_DISK_RESERVE_BYTES,
                "sufficient": True, "samples_during_setup": 1,
            },
            "workload_coverage": {"passed": True}, "oracle_immediate": {"passed": True},
            "oracle_after_five_cycles": {"passed": True}, "differential_cycles": {"passed": True},
            "availability_acceptance": {"assessed": True, "passed": True},
            "catchup_telemetry": {
                "worker_configuration_verified": True,
                "pending_probe_telemetry_complete": True,
            },
        }],
    }
    valid_summary["runs"][0]["seed"] = 1561
    assert attempt_passed(valid_summary, "insert", "shadow", 1561)
    large_summary = json.loads(json.dumps(valid_summary))
    large_summary["qualification_profile"]["max_diff_rows"] = LARGE_DIFF_IMAGE_LIMIT
    large_summary["available_disk_bytes_before"] = 500_000_000_000
    large_summary["runs"][0]["setup_headroom_preflight"].update({
        "available_bytes_before_setup": LARGE_DIFF_MIN_INITIAL_FREE_BYTES,
        "minimum_free_bytes": LARGE_DIFF_MIN_INITIAL_FREE_BYTES,
    })
    assert attempt_passed(large_summary, "insert", "shadow", 1561, True)
    large_summary["available_disk_bytes_before"] -= 1
    assert not attempt_passed(large_summary, "insert", "shadow", 1561, True)
    large_summary["available_disk_bytes_before"] += 1
    assert not attempt_passed(large_summary, "insert", "shadow", 1561)
    image_id = "sha256:" + "a" * 64
    assert large_diff_profile_error(
        preflight_only=True, single_insert_shadow=False, image_was_explicit=True,
        image=image_id, qualification_id=None, memory_override=False,
    ) is None
    assert large_diff_profile_error(
        preflight_only=False, single_insert_shadow=True, image_was_explicit=True,
        image=image_id, qualification_id="attempt-a", memory_override=False,
    ) is None
    assert large_diff_profile_error(
        preflight_only=False, single_insert_shadow=False, image_was_explicit=True,
        image=image_id, qualification_id="attempt-a", memory_override=False,
    ) is not None
    assert large_diff_profile_error(
        preflight_only=False, single_insert_shadow=True, image_was_explicit=True,
        image="pg_trickle_e2e:latest", qualification_id="attempt-a", memory_override=False,
    ) is not None
    assert large_diff_profile_error(
        preflight_only=False, single_insert_shadow=True, image_was_explicit=True,
        image=image_id, qualification_id="attempt-a", memory_override=True,
    ) is not None
    valid_summary["runs"][0]["catchup_telemetry"].pop("pending_probe_telemetry_complete")
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["runs"][0]["catchup_telemetry"]["pending_probe_telemetry_complete"] = True
    valid_summary["runs"][0]["setup_headroom_preflight"]["samples_during_setup"] = 0
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["runs"][0]["setup_headroom_preflight"]["samples_during_setup"] = 1
    valid_summary["runs"][0]["setup_headroom_preflight"]["sufficient"] = False
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["runs"][0]["setup_headroom_preflight"]["sufficient"] = True
    valid_summary["initial_disk_reserve_bytes"] -= 1
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["initial_disk_reserve_bytes"] += 1
    valid_summary["evidence_complete"] = False
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["evidence_complete"] = True
    valid_summary["postgres_startup_profile_verified"] = False
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["postgres_startup_profile_verified"] = True
    valid_summary["silver_size_matches_11gb_within_15pct"] = False
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["silver_size_matches_11gb_within_15pct"] = True
    valid_summary["runs"][0]["headroom"]["sufficient"] = False
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["runs"][0]["headroom"]["sufficient"] = True
    valid_summary["runs"][0]["availability_acceptance"]["passed"] = False
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    valid_summary["runs"][0]["availability_acceptance"]["passed"] = True
    valid_summary["qualification_profile"]["max_concurrent_builds"] = 2
    assert not attempt_passed(valid_summary, "insert", "shadow", 1561)
    assert not attempt_passed(valid_summary, "mixed", "shadow", 1662)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--self-check", action="store_true", help="check coordinator disk and budget guards, then exit")
    modes.add_argument("--preflight-only", action="store_true", help="verify the empty-PostgreSQL profile without starting an arm")
    modes.add_argument(
        "--single-insert-shadow", action="store_true",
        help="run only insert-shadow and defer every other qualification arm",
    )
    parser.add_argument(
        "--large-diff-profile", action="store_true",
        help="explicitly opt into the bounded 25M signed-image profile for one insert-shadow arm",
    )
    parser.add_argument("--image", help="prebuilt PostgreSQL 18.7 candidate image")
    parser.add_argument("--qualification-id", help="unique ledger/artifact suffix for this separately authorized run")
    parser.add_argument(
        "--override-memory-gate-once", action="store_true",
        help="one-time memory-headroom override for the authorized single insert-shadow arm",
    )
    args = parser.parse_args()
    image_was_explicit = args.image is not None
    args.image = args.image or "pg_trickle_e2e:latest"
    if args.large_diff_profile:
        error = large_diff_profile_error(
            preflight_only=args.preflight_only,
            single_insert_shadow=args.single_insert_shadow,
            image_was_explicit=image_was_explicit,
            image=args.image,
            qualification_id=args.qualification_id,
            memory_override=args.override_memory_gate_once,
        )
        if error:
            parser.error(error)
    if args.self_check:
        self_check()
        print("coordinator self-check passed: disk watchdog, attempt order, and aggregate limits")
        return 0
    if args.preflight_only:
        if args.override_memory_gate_once:
            parser.error("--override-memory-gate-once is only for a full single-arm attempt")
        if args.qualification_id:
            parser.error("--qualification-id is only used for qualification attempts, not preflight-only checks")
        self_check()
        preflight = ["python3", str(RUNNER), "--preflight-only", "--image", args.image]
        if args.large_diff_profile:
            preflight.append("--large-diff-profile")
        return run_step(preflight, time.monotonic() + 30 * 60)
    if args.qualification_id and not re.fullmatch(r"[A-Za-z0-9_.-]+", args.qualification_id):
        parser.error("qualification-id may contain only letters, digits, dot, underscore, and hyphen")
    if args.override_memory_gate_once and not args.single_insert_shadow:
        parser.error("--override-memory-gate-once requires --single-insert-shadow")
    if args.override_memory_gate_once and not args.qualification_id:
        parser.error("--override-memory-gate-once requires a unique --qualification-id")
    if args.override_memory_gate_once and (not image_was_explicit or args.image == "pg_trickle_e2e:latest"):
        parser.error("the memory override requires an explicit unique prebuilt image; shared latest will not be rebuilt")
    global LEDGER
    if args.qualification_id:
        LEDGER = RESULTS / f"qualification-budget-1612-{args.qualification_id}.json"
    if LEDGER.exists():
        print(f"Qualification ledger already exists at {LEDGER}; inspect it before any separately authorized retry.", file=sys.stderr)
        return 1
    started = time.monotonic()
    deadline = started + AGGREGATE_SECONDS
    ledger: dict[str, object] = {
        "status": "ACTIVE", "attempts_started": 0, "attempts": [],
        "aggregate_budget_seconds": AGGREGATE_SECONDS,
        "scope": (
            "single insert-shadow arm" if args.single_insert_shadow
            else "four-arm qualification sequence"
        ),
        "started_at_epoch": time.time(),
        "qualification_id": (
            f"1612-{args.qualification_id}" if args.qualification_id
            else f"1612-{int(time.time())}-{os.getpid()}"
        ),
        "memory_gate_override_once": bool(args.override_memory_gate_once),
        "large_diff_profile_opted_in": bool(args.large_diff_profile),
    }
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    try:
        with LEDGER.open("x", encoding="utf-8") as ledger_file:
            json.dump(ledger, ledger_file, indent=2)
            ledger_file.write("\n")
    except FileExistsError:
        print(f"Qualification ledger already exists at {LEDGER}; inspect it before any separately authorized retry.", file=sys.stderr)
        return 1

    try:
        coordinator_script = ROOT / "benchmarks/full-refresh-availability/results" / (
            f"qualification-coordinator-{ledger['qualification_id']}.py"
        )
        ledger["coordinator_script"] = str(coordinator_script.relative_to(ROOT))
        ledger["coordinator_sha256"] = snapshot_coordinator(coordinator_script)
        save_ledger(ledger)
        self_check()
        try:
            existing = subprocess.run(
                ["docker", "ps", "-aq", "--filter", "name=^/ffavail-1561$"],
                cwd=ROOT, check=True, text=True, capture_output=True,
                timeout=max(1, deadline - time.monotonic() - CLEANUP_RESERVE_SECONDS),
            ).stdout.strip()
            active_jobs = subprocess.run(
                ["docker", "ps", "-q", "--filter", "label=pg_trickle.qualification_id"],
                cwd=ROOT, check=True, text=True, capture_output=True,
                timeout=max(1, deadline - time.monotonic() - CLEANUP_RESERVE_SECONDS),
            ).stdout.strip()
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError("Docker preflight exceeded the aggregate deadline") from exc
        if existing or active_jobs:
            raise RuntimeError("an ffavail container or labelled qualification job already exists; inspect it before starting")
        preflight_env = os.environ.copy()
        preflight_command = ["python3", str(RUNNER), "--preflight-only", "--image", args.image]
        if args.large_diff_profile:
            preflight_command.append("--large-diff-profile")
        preflight_report: Path | None = None
        if args.override_memory_gate_once or args.large_diff_profile:
            preflight_report = RESULTS / f"qualification-preflight-1612-{args.qualification_id}.json"
            if preflight_report.exists():
                raise RuntimeError(f"preflight evidence already exists: {preflight_report}")
            preflight_env["PGTRICKLE_FFAVAIL_PREFLIGHT_REPORT"] = str(preflight_report)
        if args.override_memory_gate_once:
            preflight_env[COORDINATOR_ID_ENV] = f"1612-{args.qualification_id}-attempt-1"
            preflight_env[MEMORY_OVERRIDE_ENV] = f"1612-{args.qualification_id}-attempt-1"
            preflight_command.extend([
                "--rows", "25000000", "--mode", "insert", "--strategy", "shadow",
                "--qualification-id", f"1612-{args.qualification_id}-attempt-1",
                "--override-memory-gate-once",
            ])
        for command in (["python3", str(RUNNER), "--self-check"],):
            code = run_step(command, deadline)
            if code:
                raise RuntimeError(f"preflight step failed ({code}): {' '.join(command)}")
        if not image_was_explicit:
            command = ["just", "build-e2e-image"]
            code = run_step(command, deadline)
            if code:
                raise RuntimeError(f"preflight step failed ({code}): {' '.join(command)}")
        code = run_step(preflight_command, deadline, env=preflight_env)
        if code:
            raise RuntimeError(f"preflight step failed ({code}): {' '.join(preflight_command)}")
        if preflight_report:
            preflight_result = json.loads(preflight_report.read_text(encoding="utf-8"))
            if args.large_diff_profile and (
                preflight_result.get("large_diff_profile_opted_in") is not True
                or preflight_result.get("qualification_profile", {}).get("max_diff_rows")
                != LARGE_DIFF_IMAGE_LIMIT
                or preflight_result.get("docker_available_resources", {}).get("memory_total_bytes", 0)
                < 10 * 1024**3
                or preflight_result.get("docker_available_resources", {}).get("memory_available_bytes_at_preflight", 0)
                <= 8 * 1024**3
                or preflight_result.get("disk_headroom", {}).get("available_bytes", 0)
                < LARGE_DIFF_MIN_INITIAL_FREE_BYTES
                or preflight_result.get("container_resource_limits") != {
                    "cpus": 10, "memory_bytes": 8 * 1024**3, "shared_memory_bytes": 2 * 1024**3,
                }
            ):
                raise RuntimeError("large-diff preflight evidence does not establish the required profile and resources")
            ledger["large_diff_preflight"] = preflight_result
            save_ledger(ledger)

        attempts = selected_attempts(args.single_insert_shadow)
        for attempt_number, (label, mode, strategy, seed) in enumerate(attempts, 1):
            artifact_suffix = (
                f"1612-{args.qualification_id}" if args.qualification_id else "1612"
            )
            artifact = RESULTS / f"{artifact_suffix}-attempt-{attempt_number}-{mode}-{strategy}"
            if artifact.exists():
                raise RuntimeError(f"attempt artifact already exists: {artifact}")
            qualification_id = f"{ledger['qualification_id']}-attempt-{attempt_number}"
            data_dir = Path(tempfile.gettempdir()) / f"pgtrickle-ffavail-data-{qualification_id}"
            if data_dir.exists():
                raise RuntimeError(f"host data directory already exists: {data_dir}")
            command = [
                "python3", str(RUNNER), "--image", args.image, "--rows", "25000000", "--mode", mode,
                "--strategy", strategy, "--seed", str(seed), "--batch-min", "1000",
                "--batch-max", "1000", "--build-timeout-seconds", "7200",
                "--artifact-dir", str(artifact), "--qualification-id", qualification_id,
                "--host-data-dir", str(data_dir),
            ]
            if args.large_diff_profile:
                command.append("--large-diff-profile")
            record: dict[str, object] = {
                "number": attempt_number, "label": label, "mode": mode,
                "strategy": strategy, "seed": seed, "state": "RUNNING",
                "artifact_dir": str(artifact.relative_to(ROOT)), "command": command,
                "qualification_id": qualification_id, "host_data_dir": str(data_dir),
                "started_at_epoch": time.time(),
                "memory_gate_override_once": bool(args.override_memory_gate_once),
            }
            ledger["attempts"].append(record)
            ledger["attempts_started"] = int(ledger["attempts_started"]) + 1
            ledger["active_arm"] = label
            save_ledger(ledger)
            case_dir = artifact / f"run-1-{mode}-{strategy}"
            attempt_env = os.environ.copy()
            attempt_env[COORDINATOR_ID_ENV] = qualification_id
            if args.override_memory_gate_once:
                attempt_env[MEMORY_OVERRIDE_ENV] = qualification_id
            watchdog_errors: list[str] = []
            if args.large_diff_profile:
                assert_no_active_host_workloads()
            code = run_step(
                command, deadline,
                disk_watchdog=(
                    case_dir / "headroom-monitor.json", case_dir / "host-disk-samples.jsonl",
                    case_dir / "runner-state.json", data_dir,
                ),
                watchdog_errors=watchdog_errors,
                env=attempt_env,
            )
            cleanup_errors = cleanup_attempt(qualification_id, data_dir)
            result: dict[str, object] | None = None
            try:
                candidate = json.loads((artifact / "summary.json").read_text(encoding="utf-8"))
                result = candidate if isinstance(candidate, dict) else None
                passed = result is not None and attempt_passed(
                    result, mode, strategy, seed, args.large_diff_profile
                ) and not cleanup_errors
            except (OSError, json.JSONDecodeError, TypeError):
                passed = False
            runs = result.get("runs") if result else None
            run_result = runs[0] if isinstance(runs, list) and runs and isinstance(runs[0], dict) else {}
            outcome = attempt_outcome(run_result.get("outcome", "INCOMPLETE"), code, passed)
            record.update({
                "state": "FINISHED", "outcome": outcome,
                "refresh_state": (run_result.get("refresh") or {}).get("state")
                    if isinstance(run_result.get("refresh"), dict) else None,
                "exit_code": code, "passed": bool(code == 0 and passed),
                "cleanup_errors": cleanup_errors,
                "watchdog_errors": watchdog_errors,
                "summary_file": str((artifact / "summary.json").relative_to(ROOT))
                    if result is not None else None,
                "comparison_signature": comparison_signature(result) if result is not None else None,
                "finished_at_epoch": time.time(),
            })
            save_ledger(ledger)
            if code or not passed:
                print(f"Stopped after {label}; no automatic retry or next arm will run.", file=sys.stderr)
                ledger["status"] = "STOPPED"
                ledger["stop_reason"] = f"{label} exited {code} or failed an acceptance gate"
                save_ledger(ledger)
                return 1

        if args.single_insert_shadow:
            ledger["status"] = "SINGLE_ARM_COMPLETED"
            ledger["stop_reason"] = "authorized insert-shadow arm completed; every other arm remains deferred"
            elapsed = int(time.monotonic() - started)
            print(
                f"Authorized single arm passed its gates; no subsequent arm was started; elapsed {elapsed}s.",
                flush=True,
            )
            return 0
        if qualification_summary(ledger)["status"] != "SCALE_QUALIFIED":
            ledger["status"] = "STOPPED"
            ledger["stop_reason"] = "a required arm failed or candidate/configuration evidence did not match"
            return 1
        print(f"All four qualification arms passed their gates with matching candidate and configuration; elapsed {int(time.monotonic() - started)}s.", flush=True)
        ledger["status"] = "COMPLETED"
        return 0
    except KeyboardInterrupt:
        print("Operator interrupt: stopped the qualification; inspect the active attempt and ledger before any retry.", file=sys.stderr)
        ledger["status"] = "STOPPED"
        ledger["stop_reason"] = "operator interrupted qualification"
        return 130
    except (AssertionError, OSError, RuntimeError, subprocess.CalledProcessError) as exc:
        print(f"Qualification stopped: {exc}", file=sys.stderr)
        ledger["status"] = "STOPPED"
        ledger["stop_reason"] = str(exc)
        return 1
    finally:
        records = ledger.get("attempts", [])
        if isinstance(records, list):
            for item in records:
                if isinstance(item, dict) and item.get("state") == "RUNNING":
                    cleanup_errors = cleanup_attempt(
                        str(item.get("qualification_id", "unknown")),
                        str(item.get("host_data_dir", "/invalid")),
                    )
                    artifact = item.get("artifact_dir")
                    candidate = None
                    if isinstance(artifact, str):
                        try:
                            loaded = json.loads((ROOT / artifact / "summary.json").read_text(encoding="utf-8"))
                            candidate = loaded if isinstance(loaded, dict) else None
                        except (OSError, json.JSONDecodeError):
                            pass
                    runs = candidate.get("runs") if candidate else None
                    run_result = runs[0] if isinstance(runs, list) and runs and isinstance(runs[0], dict) else {}
                    outcome = run_result.get("outcome", "INCOMPLETE")
                    item.update({
                        "state": "FINISHED" if candidate is not None else "INCOMPLETE",
                        "outcome": outcome,
                        "refresh_state": (run_result.get("refresh") or {}).get("state")
                            if isinstance(run_result.get("refresh"), dict) else None,
                        "passed": False,
                        "summary_file": str((ROOT / artifact / "summary.json").relative_to(ROOT))
                            if candidate is not None else None,
                        "comparison_signature": comparison_signature(candidate) if candidate else None,
                        "cleanup_errors": cleanup_errors,
                        "finished_at_epoch": time.time(),
                    })
        defer_unstarted(ledger, str(ledger.get("stop_reason", "sequence ended before this arm was started")))
        ledger["active_arm"] = None
        ledger["elapsed_seconds"] = round(time.monotonic() - started, 3)
        ledger["finished_at_epoch"] = time.time()
        publish_summary(ledger)
        save_ledger(ledger)


if __name__ == "__main__":
    raise SystemExit(main())
