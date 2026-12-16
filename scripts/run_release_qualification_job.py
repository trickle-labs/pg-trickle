#!/usr/bin/env python3
"""Execute one planned parallel release qualification job and record timing evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

if __package__:
    from .release_qualification_plan import build_plan
else:
    from release_qualification_plan import build_plan


ROOT = Path(__file__).resolve().parents[1]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_timing_record(path: Path, record: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    created = False
    try:
        with temporary.open("x", encoding="utf-8") as output:
            created = True
            output.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
        os.link(temporary, path)
    finally:
        if created:
            temporary.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qualification", type=Path, required=True)
    parser.add_argument("--lane", choices=("heavy", "regular", "field"), required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--candidate-commit", required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("qualification-logs"))
    args = parser.parse_args()

    try:
        output_dir = (ROOT / args.output_dir if not args.output_dir.is_absolute() else args.output_dir).resolve()
        if not output_dir.is_relative_to(ROOT):
            raise ValueError("qualification output directory must stay inside the repository workspace")
        contract = json.loads(args.qualification.read_text(encoding="utf-8"))
        plan = build_plan(contract)
        matches = [
            job for job in plan["jobs"] if job["lane"] == args.lane and job["id"] == args.job_id
        ]
        if len(matches) != 1:
            raise ValueError(
                f"expected exactly one planned job for lane={args.lane!r} id={args.job_id!r}, found {len(matches)}"
            )
        job = matches[0]
        artifact = args.artifact.resolve()
        artifact_digest = hashlib.sha256(artifact.read_bytes()).hexdigest()

        (output_dir / "logs").mkdir(parents=True, exist_ok=True)
        (output_dir / "results").mkdir(parents=True, exist_ok=True)
        (output_dir / "raw").mkdir(parents=True, exist_ok=True)
        (output_dir / "shards").mkdir(parents=True, exist_ok=True)
        (output_dir / "timings").mkdir(parents=True, exist_ok=True)
        timing_path = output_dir / "timings" / f"{args.lane}--{args.job_id}.json"
        if timing_path.exists() or timing_path.is_symlink():
            raise FileExistsError(f"qualification timing evidence already exists: {timing_path}")

        job_started_utc = utc_now()
        job_t0 = time.monotonic()
        unit_timings: list[dict[str, object]] = []
        failed = 0

        for unit in job["units"]:
            suite_id = str(unit["suite_id"])
            shard_id = unit["shard_id"]
            unit_started_utc = utc_now()
            unit_t0 = time.monotonic()
            if shard_id:
                log_path = output_dir / "shards" / suite_id / f"{shard_id}.log"
                result_path = output_dir / "shards" / suite_id / f"{shard_id}.json"
                banner = f"{suite_id} [shard={shard_id}]"
                command = [
                    sys.executable,
                    "scripts/run_release_suite.py",
                    "--qualification",
                    str(args.qualification),
                    "--suite",
                    suite_id,
                    "--shard-id",
                    str(shard_id),
                    "--artifact",
                    str(artifact),
                    "--candidate-commit",
                    args.candidate_commit,
                    "--log",
                    log_path.relative_to(ROOT).as_posix(),
                    "--result",
                    result_path.relative_to(ROOT).as_posix(),
                ]
            else:
                log_path = output_dir / "logs" / f"{suite_id}.log"
                result_path = output_dir / "results" / f"{suite_id}.json"
                banner = suite_id
                command = [
                    sys.executable,
                    "scripts/run_release_suite.py",
                    "--qualification",
                    str(args.qualification),
                    "--suite",
                    suite_id,
                    "--artifact",
                    str(artifact),
                    "--candidate-commit",
                    args.candidate_commit,
                    "--log",
                    log_path.relative_to(ROOT).as_posix(),
                    "--result",
                    result_path.relative_to(ROOT).as_posix(),
                ]
            print(f"=== Qualification suite: {banner} (started {unit_started_utc}) ===", flush=True)
            completed = subprocess.run(command, cwd=ROOT, check=False)
            duration_seconds = round(time.monotonic() - unit_t0, 3)
            unit_completed_utc = utc_now()
            status = "passed" if completed.returncode == 0 else "failed"
            print(
                f"=== Qualification suite: {banner} -> {status} in {duration_seconds:.1f}s "
                f"(completed {unit_completed_utc}) ===",
                flush=True,
            )
            if completed.returncode != 0:
                failed = 1
            unit_timings.append(
                {
                    "suite_id": suite_id,
                    "shard_id": shard_id,
                    "started_at_utc": unit_started_utc,
                    "completed_at_utc": unit_completed_utc,
                    "duration_seconds": duration_seconds,
                    "status": status,
                    "exit_code": completed.returncode,
                    "result_path": result_path.relative_to(ROOT).as_posix(),
                    "log_path": log_path.relative_to(ROOT).as_posix(),
                }
            )

        job_completed_utc = utc_now()
        job_duration = round(time.monotonic() - job_t0, 3)
        write_timing_record(
            timing_path,
            {
                "lane": args.lane,
                "job_id": args.job_id,
                "artifact_name": job["artifact_name"],
                "candidate_commit": args.candidate_commit,
                "artifact_digest": artifact_digest,
                "started_at_utc": job_started_utc,
                "completed_at_utc": job_completed_utc,
                "duration_seconds": job_duration,
                "status": "passed" if failed == 0 else "failed",
                "github_run_id": os.environ.get("GITHUB_RUN_ID"),
                "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
                "github_job": os.environ.get("GITHUB_JOB"),
                "runner_os": os.environ.get("RUNNER_OS", platform.system()),
                "runner_arch": os.environ.get("RUNNER_ARCH", platform.machine()),
                "units": unit_timings,
            },
        )
        return failed
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
