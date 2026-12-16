#!/usr/bin/env python3
"""Compare release Criterion microbenchmarks with the previous published tag."""

from __future__ import annotations

import argparse
import os
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PACKAGE_VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"]
QUALIFICATION = ROOT / f"tests/release/v{PACKAGE_VERSION}-qualification.json"
BASELINE_VERSION: str | None = None
BASELINE_TAG: str | None = None
ALLOWED_BENCHES = ("refresh_bench", "diff_operators")


def configure_release(version: str) -> None:
    """Select the explicit release contract, failing if it does not exist."""
    global QUALIFICATION, BASELINE_VERSION, BASELINE_TAG
    qualification = ROOT / f"tests/release/v{version}-qualification.json"
    source_versions = json.loads(qualification.read_text(encoding="utf-8"))["source_versions"]
    baseline_version = max(source_versions, key=lambda item: tuple(map(int, item.split("."))))
    QUALIFICATION = qualification
    BASELINE_VERSION = baseline_version
    BASELINE_TAG = f"v{baseline_version}"


def run(command: list[str], *, cwd: Path, env: dict[str, str] | None = None) -> None:
    print("$ " + " ".join(command), flush=True)
    subprocess.run(command, cwd=cwd, env=env, check=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shard-id", help="Optional execution shard identifier")
    parser.add_argument(
        "--bench",
        dest="benches",
        choices=ALLOWED_BENCHES,
        action="append",
        help="Run specific Criterion bench target(s) on this runner",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    arg_parser = build_parser()
    args = arg_parser.parse_args([] if argv is None else argv)
    selected_benches = list(args.benches or [])
    if len(selected_benches) != len(set(selected_benches)):
        arg_parser.error("duplicate --bench targets are not allowed")
    configure_release(PACKAGE_VERSION)
    measurement = Path(os.environ["PGS_RELEASE_MEASUREMENT_JSON"])
    raw_dir = measurement.parent / (f"criterion-raw-{args.shard_id}" if args.shard_id else "criterion-raw")
    baseline_snapshot = raw_dir / "baseline"
    target_criterion = ROOT / "target/criterion"
    # shortcut: abrupt termination leaves the lock; remove it only after confirming the runner stopped.
    lock_dir = target_criterion.parent / ".criterion-release.lock"
    lock_acquired = False
    preserve_lock = False
    env = os.environ.copy()
    env["BENCH_QUICK"] = "1"
    contract = json.loads(QUALIFICATION.read_text(encoding="utf-8"))
    criterion_budget = next(
        item for item in contract["performance_budgets"] if item["id"] == "criterion-regression"
    )
    # ponytail: 250 ns ignores code-layout jitter below 0.25 µs; lower with repeatable user-path evidence.

    try:
        lock_dir.parent.mkdir(parents=True, exist_ok=True)
        lock_dir.mkdir()
        lock_acquired = True
        if measurement.exists() or measurement.is_symlink():
            raise FileExistsError(f"measurement already exists: {measurement}")
        raw_dir.mkdir(parents=True, exist_ok=False)
        shutil.rmtree(target_criterion, ignore_errors=True)

        # Run the candidate before the baseline so both measurements see the
        # same fresh runner conditions.  Measuring the baseline first biases
        # tiny benchmarks toward a slower candidate after the runner warms up.
        candidate_snapshot = raw_dir / "candidate"
        try:
            run(
                [
                    "bash",
                    "scripts/run_benchmarks.sh",
                    *selected_benches,
                    "--",
                ],
                cwd=ROOT,
                env=env,
            )
        finally:
            interrupted = sys.exc_info()[1]
            if interrupted is not None and not isinstance(interrupted, Exception):
                preserve_lock = True
            if target_criterion.is_dir():
                shutil.copytree(target_criterion, candidate_snapshot, dirs_exist_ok=True)
        if not target_criterion.is_dir():
            raise RuntimeError("candidate Criterion run produced no raw estimates")

        with tempfile.TemporaryDirectory(prefix="pgtrickle-v01060-baseline-") as temp_name:
            worktree = Path(temp_name) / "baseline"
            run(["git", "worktree", "add", "--detach", str(worktree), BASELINE_TAG], cwd=ROOT)
            try:
                baseline_env = env.copy()
                baseline_env["BENCH_PROJECT_DIR"] = str(worktree)
                run(
                    [
                        "bash",
                        str(ROOT / "scripts/run_benchmarks.sh"),
                        *selected_benches,
                        "--",
                        "--save-baseline",
                        BASELINE_VERSION,
                    ],
                    cwd=worktree,
                    env=baseline_env,
                )
                source = worktree / "target/criterion"
                if not source.is_dir():
                    raise RuntimeError("baseline Criterion run produced no raw estimates")
                shutil.copytree(source, baseline_snapshot, dirs_exist_ok=True)
                for baseline in source.rglob(BASELINE_VERSION):
                    if baseline.is_dir():
                        destination = target_criterion / baseline.relative_to(source)
                        shutil.copytree(baseline, destination, dirs_exist_ok=True)
            finally:
                interrupted = sys.exc_info()[1]
                if interrupted is not None and not isinstance(interrupted, Exception):
                    preserve_lock = True
                source = worktree / "target/criterion"
                if source.is_dir():
                    shutil.copytree(source, baseline_snapshot, dirs_exist_ok=True)
                subprocess.run(["git", "worktree", "remove", "--force", str(worktree)], cwd=ROOT, check=False)

        try:
            run(
                [
                    sys.executable,
                    "scripts/criterion_regression_check.py",
                    "--threshold",
                    str(float(criterion_budget["threshold"]) / 100),
                    "--minimum-delta-ns",
                    str(criterion_budget["minimum_absolute_delta_ns"]),
                    "--baseline",
                    BASELINE_VERSION,
                    "--require-pairs",
                    "--dir",
                    str(target_criterion),
                    "--json-output",
                    str(measurement),
                ],
                cwd=ROOT,
            )
            comparison_failed = False
        except subprocess.CalledProcessError:
            comparison_failed = True

        archive_name = (
            f"criterion-estimates-{args.shard_id}.tar.gz"
            if args.shard_id
            else "criterion-estimates.tar.gz"
        )
        archive = raw_dir / archive_name
        with tarfile.open(archive, "w:gz") as evidence:
            evidence.add(baseline_snapshot, arcname="baseline")
            evidence.add(candidate_snapshot, arcname="candidate")
        print(f"Criterion raw evidence: {archive}", flush=True)
        shutil.rmtree(baseline_snapshot, ignore_errors=True)
        shutil.rmtree(candidate_snapshot, ignore_errors=True)

        attachments = [archive.relative_to(ROOT).as_posix()]
        if measurement.is_file():
            try:
                result = json.loads(measurement.read_text(encoding="utf-8"))
                if not isinstance(result, dict):
                    raise ValueError("measurement is not an object")
            except (UnicodeDecodeError, ValueError):
                invalid_result = raw_dir / "criterion-invalid-result.json"
                shutil.copyfile(measurement, invalid_result)
                attachments.append(invalid_result.relative_to(ROOT).as_posix())
                comparison_failed = True
                result = {"error": "Criterion comparison produced an invalid measurement"}
        else:
            comparison_failed = True
            result = {"error": "Criterion comparison produced no measurement"}
        result["raw_evidence_files"] = attachments
        if args.shard_id:
            result["shard_id"] = args.shard_id
            result["benches"] = selected_benches or list(ALLOWED_BENCHES)
        measurement.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        return int(comparison_failed)
    except (OSError, subprocess.CalledProcessError, RuntimeError) as error:
        print(f"release Criterion comparison failed: {error}", file=sys.stderr)
        return 1
    except BaseException:
        preserve_lock = True
        raise
    finally:
        if lock_acquired and not preserve_lock:
            lock_dir.rmdir()


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
