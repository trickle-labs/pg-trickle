#!/usr/bin/env python3
"""Run the complete paired exploratory subscription matrix on one runner.

This orchestrates the existing one-case subscription supplement CLI. It is
exploratory evidence, not release qualification, and stops at the first failed
attempt while retaining the planned matrix and all completed evidence.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import signal
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import build_exploratory_package as builder
import candidate_provenance
import run_subscription_supplement as supplement


ROOT = Path(__file__).resolve().parents[1]
SIDES = ("baseline", "candidate")
VERSIONS = supplement.release.SUPPORTED_PGVECTOR_VERSIONS
WARMUPS = 3
ROUNDS = 20
METRICS = ("refresh_ms", "commit_ms", "source_mutation_ms")
SHA = re.compile(r"[0-9a-f]{40}\Z")


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path: Path, value: dict) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("x", encoding="utf-8") as output:
        json.dump(value, output, indent=2, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)


def case_matrix() -> list[dict]:
    """Return 48 workload configurations for each supported pgvector version."""
    base: list[dict] = []

    def add(dimensions: int, rows: int, subscriptions: int, statistics: str,
            force_explicit: bool, mutation: str = "single_update", pivot_override=None) -> None:
        base.append({
            "dimensions": dimensions,
            "rows": rows,
            "subscriptions": subscriptions,
            "pivots": pivot_override if pivot_override is not None else max(1, min(subscriptions, 10, dimensions - 1)),
            "statistics": statistics,
            "force_explicit": force_explicit,
            "mutation": mutation,
        })

    for rows in (1_000, 10_000, 100_000):
        for statistics in ("unanalyzed", "analyzed"):
            for subscriptions in (0, 1, 10, 100, 1_000):
                add(384, rows, subscriptions, statistics, True)
    for dimensions in (384, 768):
        for subscriptions in (0, 1, 10, 100, 1_000):
            add(dimensions, 100_000, subscriptions, "analyzed", False)
            if dimensions == 384 and subscriptions == 10:
                add(384, 100_000, 10, "analyzed", False, pivot_override=1)
    for mutation in ("small_batch", "repeated_updates_delete"):
        add(384, 100_000, 10, "analyzed", False, mutation)
    for subscriptions in (0, 1, 10, 100, 1_000):
        add(1_536, 100_000, subscriptions, "analyzed", False)

    if len(base) != 48 or len({json.dumps(case, sort_keys=True) for case in base}) != 48:
        raise ValueError("internal subscription case matrix is incomplete or duplicated")
    return [{"pgvector": version, **case} for version in VERSIONS for case in base]


def case_id(case: dict) -> str:
    mode = "explicit" if case["force_explicit"] else "trigger-free"
    mutation = case["mutation"].replace("_", "-")
    return (f"d{case['dimensions']}-r{case['rows']}-s{case['subscriptions']}-"
            f"{case['statistics']}-{mode}-{mutation}-p{case['pivots']}")


def proves_batch(case: dict) -> bool:
    return min(case["subscriptions"], 2 * case["pivots"]) >= 2


def validate_argument_metadata(arguments: dict, *, case: dict, commit: str,
                               image: str, package: Path, output: Path) -> None:
    expected = {
        "commit": commit,
        "pgvector": case["pgvector"],
        "rows": case["rows"],
        "subscriptions": case["subscriptions"],
        "pivots": case["pivots"],
        "dimensions": case["dimensions"],
        "statistics": case["statistics"],
        "mutation": case["mutation"],
        "force_explicit": case["force_explicit"],
        "warmups": WARMUPS,
        "rounds": ROUNDS,
        "prove_batch": proves_batch(case),
        "image": image,
        "package": str(package.resolve()),
        "output": str(output.resolve()),
    }
    if not isinstance(arguments, dict):
        raise ValueError("one-case supplement omitted argument metadata")
    for key, expected_value in expected.items():
        actual = arguments.get(key)
        if type(actual) is not type(expected_value) or actual != expected_value:
            raise ValueError(f"one-case supplement argument {key} differs from its pair plan")


def pair_order(index: int) -> list[str]:
    return ["baseline", "candidate"] if index % 2 == 0 else ["candidate", "baseline"]


def make_manifest(*, harness: str, baseline: str, candidate: str,
                  run_id: str, run_attempt: str) -> dict:
    if not all(SHA.fullmatch(value) for value in (harness, baseline, candidate)):
        raise ValueError("harness, baseline and candidate must be full lowercase commit SHAs")
    if baseline == candidate:
        raise ValueError("baseline and candidate revisions must differ")
    if not all(re.fullmatch(r"[1-9][0-9]*", value) for value in (run_id, run_attempt)):
        raise ValueError("hosted run ID and attempt must be positive decimal values")
    cases = []
    for index, configuration in enumerate(case_matrix()):
        identifier = f"{configuration['pgvector']}-{case_id(configuration)}"
        cases.append({
            "case_id": identifier,
            "configuration": configuration,
            "order": pair_order(index),
            "executed_order": [],
            "status": "not_run",
            "sides": {
                side: {"status": "not_run", "batch_proof_expected": proves_batch(configuration)}
                for side in SIDES
            },
        })
    return {
        "schema_version": 1,
        "kind": "exploratory-subscription-supplement-pair",
        "release_qualification": False,
        "status": "planned",
        "harness_commit": harness,
        "baseline_commit": baseline,
        "candidate_commit": candidate,
        "github_run_id": run_id,
        "github_run_attempt": run_attempt,
        "warmups": WARMUPS,
        "measured_rounds": ROUNDS,
        "expected_pair_count": 96,
        "expected_timing_runs": 192,
        "expected_batch_diagnostics": 120,
        "expected_cli_invocations": 312,
        "started_at_utc": timestamp(),
        "packages": {side: {"status": "not_run"} for side in SIDES},
        "images": {
            f"{side}/{version}": {"status": "not_run"}
            for side in SIDES for version in VERSIONS
        },
        "cases": cases,
    }


def validate_manifest(manifest: dict, *, require_complete: bool) -> None:
    expected = case_matrix()
    cases = manifest.get("cases")
    if manifest.get("kind") != "exploratory-subscription-supplement-pair" or manifest.get("release_qualification") is not False:
        raise ValueError("manifest does not describe exploratory subscription evidence")
    if (manifest.get("expected_pair_count") != 96 or manifest.get("expected_timing_runs") != 192
        or manifest.get("expected_batch_diagnostics") != 120 or manifest.get("expected_cli_invocations") != 312
        or manifest.get("warmups") != WARMUPS or manifest.get("measured_rounds") != ROUNDS):
        raise ValueError("manifest has unexpected matrix or sample-count requirements")
    if not isinstance(cases, list) or len(cases) != len(expected):
        raise ValueError("manifest is missing one or more subscription pairs")
    seen = set()
    diagnostic_count = 0
    starts = {side: 0 for side in SIDES}
    for index, (entry, configuration) in enumerate(zip(cases, expected)):
        identifier = f"{configuration['pgvector']}-{case_id(configuration)}"
        if (entry.get("case_id") != identifier or entry.get("configuration") != configuration
            or entry.get("order") != pair_order(index) or identifier in seen):
            raise ValueError(f"subscription pair {index} is missing, duplicated or out of order")
        seen.add(identifier)
        order = entry["order"]
        starts[order[0]] += 1
        sides = entry.get("sides")
        if not isinstance(sides, dict) or set(sides) != set(SIDES):
            raise ValueError(f"subscription pair {identifier} does not record both sides")
        executed = entry.get("executed_order")
        if (not isinstance(executed, list) or len(executed) > 2
            or executed != order[:len(executed)] or len(set(executed)) != len(executed)):
            raise ValueError(f"subscription pair {identifier} has an invalid execution order")
        if require_complete and executed != order:
            raise ValueError(f"subscription pair {identifier} did not complete in its planned order")
        for side in SIDES:
            record = sides[side]
            expected_proof = proves_batch(configuration)
            if record.get("batch_proof_expected") is not expected_proof:
                raise ValueError(f"subscription pair {identifier} has incorrect batch-proof expectation")
            if expected_proof:
                diagnostic_count += 1
            if require_complete and record.get("status") != "complete":
                raise ValueError(f"subscription pair {identifier} has an incomplete {side} measurement")
        if require_complete and entry.get("status") != "complete":
            raise ValueError(f"subscription pair {identifier} is incomplete")
    if starts != {"baseline": 48, "candidate": 48}:
        raise ValueError("paired measurement order is not balanced")
    if diagnostic_count != 120:
        raise ValueError(f"expected 120 batch diagnostic companions, found {diagnostic_count}")
    if require_complete:
        if manifest.get("status") != "complete":
            raise ValueError("subscription matrix manifest is not complete")
        for side in SIDES:
            package = manifest.get("packages", {}).get(side, {})
            expected_commit = manifest[f"{side}_commit"]
            digest = package.get("payload_digest")
            if (package.get("status") != "complete" or package.get("commit") != expected_commit
                or not re.fullmatch(r"[0-9a-f]{64}", str(digest or ""))):
                raise ValueError(f"{side} package provenance is incomplete")
            for version in VERSIONS:
                image = manifest.get("images", {}).get(f"{side}/{version}", {})
                if (image.get("status") != "verified" or image.get("package_payload_digest") != digest
                    or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(image.get("image_id", "")))):
                    raise ValueError(f"{side}/{version} image provenance is incomplete")
        for entry in cases:
            version = entry["configuration"]["pgvector"]
            for side in SIDES:
                record = entry["sides"][side]
                package = manifest["packages"][side]
                image = manifest["images"][f"{side}/{version}"]
                if (record.get("commit") != package["commit"]
                    or record.get("package_payload_digest") != package["payload_digest"]
                    or record.get("image_id") != image["image_id"]
                    or record.get("diagnostic_batch_proven") is not record["batch_proof_expected"]):
                    raise ValueError(f"{side} measurement provenance differs from its prepared package or image")


def run_cases(manifest: dict, output: Path,
              invoke: Callable[[dict, str, dict], dict]) -> dict:
    """Run each pair in its recorded order and persist every state transition."""
    status_path = output / "status.json"
    for entry in manifest["cases"]:
        entry["status"] = "running"
        entry["started_at_utc"] = timestamp()
        atomic_json(status_path, manifest)
        for side in entry["order"]:
            record = entry["sides"][side]
            entry["executed_order"].append(side)
            record["status"] = "running"
            record["started_at_utc"] = timestamp()
            atomic_json(status_path, manifest)
            try:
                observed = invoke(entry, side, record)
                if not isinstance(observed, dict):
                    raise ValueError("subscription runner returned no measurement metadata")
                record.update(observed, status="complete", completed_at_utc=timestamp())
            except BaseException as error:
                interrupted = isinstance(error, (KeyboardInterrupt, InterruptedError))
                record.update(status="interrupted" if interrupted else "failed",
                              error=f"{type(error).__name__}: {error}", completed_at_utc=timestamp())
                entry.update(status="interrupted" if interrupted else "failed", error=record["error"])
                manifest.update(status="interrupted" if interrupted else "failed",
                                stopped_at_utc=timestamp(), stopped_case=entry["case_id"], stopped_side=side)
                atomic_json(status_path, manifest)
                raise
            atomic_json(status_path, manifest)
        entry.update(status="complete", completed_at_utc=timestamp())
        try:
            entry["comparison"] = comparison(entry["sides"])
        except BaseException as error:
            entry.update(status="failed", error=f"{type(error).__name__}: {error}")
            manifest.update(status="failed", stopped_at_utc=timestamp(), stopped_case=entry["case_id"])
            atomic_json(status_path, manifest)
            raise
        atomic_json(status_path, manifest)
    manifest.update(status="complete", completed_at_utc=timestamp())
    validate_manifest(manifest, require_complete=True)
    atomic_json(status_path, manifest)
    return manifest


def comparison(sides: dict) -> dict:
    summaries = {side: sides[side].get("summary_ms") for side in SIDES}
    result = {}
    for metric in METRICS:
        baseline = summaries["baseline"].get(metric) if isinstance(summaries["baseline"], dict) else None
        candidate = summaries["candidate"].get(metric) if isinstance(summaries["candidate"], dict) else None
        if not isinstance(baseline, dict) or not isinstance(candidate, dict):
            raise ValueError(f"paired measurements are missing {metric} summaries")
        if baseline.get("n") != ROUNDS or candidate.get("n") != ROUNDS:
            raise ValueError(f"paired measurements have an unexpected {metric} sample count")
        metric_result = {"n": ROUNDS}
        for percentile in ("p50", "p95", "p99"):
            before, after = baseline.get(percentile), candidate.get(percentile)
            if not isinstance(before, (int, float)) or not isinstance(after, (int, float)):
                raise ValueError(f"paired measurements are missing {metric} {percentile}")
            metric_result[percentile] = {
                "baseline_ms": before,
                "candidate_ms": after,
                "delta_ms": after - before,
                "ratio": after / before if before else None,
            }
        result[metric] = metric_result
    return result


def validate_host(harness: str) -> None:
    git = lambda *args: subprocess.run(["git", *args], cwd=ROOT, check=True, text=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
    if (os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
        or platform.system() != "Linux" or platform.machine() not in ("x86_64", "amd64")):
        raise ValueError("paired measurements require a native hosted Linux x86-64 runner")
    if git("rev-parse", "HEAD") != harness or git("status", "--porcelain", "--untracked-files=all"):
        raise ValueError("harness checkout must match its pinned clean commit")
    if subprocess.run(["docker", "ps", "-q"], check=True, text=True,
                      stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip():
        raise ValueError("runner has active containers before the paired matrix")


def build_package(source: Path, commit: str, pg_config: Path, output: Path,
                  harness: str, run_id: str, run_attempt: str) -> Path:
    package = builder.build(source, commit, pg_config, output, harness)
    candidate_provenance.verify_provenance(
        package_dir=package, expected_commit=commit, expected_run_id=run_id,
        expected_run_attempt=run_attempt, expected_platform="linux/amd64",
        expected_pg_major=18, expected_profile="release", expected_instrumentation="none",
        required_features=["pg18"], forbidden_features=["pg_test", "e2e-unsafe-test-hooks"],
    )
    return package


def image_tag(side: str, version: str) -> str:
    safe_version = version.replace(".", "-")
    return f"pgt-explore-subscription-{side}-{safe_version}-vector:local"


def provision_image(package: Path, commit: str, version: str, directory: Path, label: str) -> str:
    import run_exploratory_rag_pair as image_builder

    return image_builder.provision(package, commit, version, directory, label)


def inspect_image_id(tag: str) -> str:
    import run_exploratory_rag_pair as image_builder

    identity, _ = image_builder.inspect_image(tag)
    return identity


def run_logged(command: list[str], log_path: Path) -> None:
    import run_exploratory_rag_pair as image_builder

    image_builder.logged(command, log_path, cwd=ROOT)


def require_idle_docker() -> None:
    active = subprocess.run(["docker", "ps", "-q"], check=True, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
    if active:
        raise ValueError("runner has active containers before or after a subscription case")


def invoke_supplement(entry: dict, side: str, record: dict, *, output: Path,
                      packages: dict[str, Path], commits: dict[str, str],
                      images: dict[tuple[str, str], str],
                      image_ids: dict[tuple[str, str], str]) -> dict:
    case = entry["configuration"]
    version = case["pgvector"]
    case_dir = output / "measurements" / version / entry["case_id"]
    case_dir.mkdir(parents=True, exist_ok=True)
    measurement_dir = case_dir / side
    log_path = case_dir / f"{side}-driver.log"
    command = [
        sys.executable, str(ROOT / "scripts/run_subscription_supplement.py"),
        "--output", str(measurement_dir), "--image", images[(side, version)],
        "--package", str(packages[side]), "--commit", commits[side],
        "--pgvector", version, "--rows", str(case["rows"]),
        "--subscriptions", str(case["subscriptions"]), "--pivots", str(case["pivots"]),
        "--dimensions", str(case["dimensions"]), "--statistics", case["statistics"],
        "--mutation", case["mutation"], "--warmups", str(WARMUPS), "--rounds", str(ROUNDS),
    ]
    if case["force_explicit"]:
        command.append("--force-explicit")
    if record["batch_proof_expected"]:
        command.append("--prove-batch")
    require_idle_docker()
    image_id = inspect_image_id(images[(side, version)])
    if image_id != image_ids[(side, version)]:
        raise ValueError(f"{side}/{version} image tag changed before its measurement")
    record.update(output=str(measurement_dir.relative_to(ROOT)), runner_log=str(log_path.relative_to(ROOT)),
                  commit=commits[side], image=images[(side, version)], image_id=image_id,
                  package_payload_digest=json.loads((packages[side] / "candidate-provenance.json").read_text())[
                      "payload_digest"], command=command)
    run_logged(command, log_path)
    require_idle_docker()
    metadata = json.loads((measurement_dir / "metadata.json").read_text(encoding="utf-8"))
    validate_argument_metadata(
        metadata.get("arguments"), case=case, commit=commits[side],
        image=images[(side, version)], package=packages[side], output=measurement_dir,
    )
    if (metadata.get("status") != "complete" or metadata.get("diagnostic_batch_proven") is not record["batch_proof_expected"]
        or metadata.get("image_id") != image_id or metadata.get("package_payload_digest") != record["package_payload_digest"]
        or metadata.get("arguments", {}).get("commit") != commits[side]
        or metadata.get("arguments", {}).get("pgvector") != version
        or metadata.get("summary_ms", {}).get("refresh_ms", {}).get("n") != ROUNDS):
        raise ValueError("one-case supplement evidence does not match its pair plan")
    return {
        "summary_ms": metadata["summary_ms"],
        "metadata": str((measurement_dir / "metadata.json").relative_to(ROOT)),
        "diagnostic_batch_proven": metadata["diagnostic_batch_proven"],
    }


def run_pair(args: argparse.Namespace) -> int:
    if args.output.is_symlink():
        raise ValueError("pair output cannot be a symlink")
    output = args.output.resolve()
    if not output.is_relative_to(ROOT / "target") or output == ROOT / "target":
        raise ValueError("pair output must be a new directory under harness target")
    if output.exists():
        raise FileExistsError(f"pair attempt already exists: {output}")
    run_id, run_attempt = os.environ.get("GITHUB_RUN_ID", ""), os.environ.get("GITHUB_RUN_ATTEMPT", "")
    manifest = make_manifest(harness=args.harness_commit, baseline=args.baseline_commit,
                             candidate=args.candidate_commit, run_id=run_id, run_attempt=run_attempt)
    output.mkdir(parents=True, exist_ok=False)
    manifest["output"] = str(output.relative_to(ROOT))
    atomic_json(output / "status.json", manifest)
    previous_term = signal.getsignal(signal.SIGTERM)

    def interrupted(_signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise InterruptedError("received SIGTERM")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        validate_host(args.harness_commit)
        if args.baseline_commit == args.candidate_commit:
            raise ValueError("baseline and candidate commits must differ")
        if args.baseline_source.resolve() == args.candidate_source.resolve():
            raise ValueError("baseline and candidate require distinct source checkouts")

        commits = {"baseline": args.baseline_commit, "candidate": args.candidate_commit}
        sources = {"baseline": args.baseline_source.resolve(), "candidate": args.candidate_source.resolve()}
        packages: dict[str, Path] = {}
        for side in SIDES:
            record = manifest["packages"][side]
            record.update(status="running", commit=commits[side], started_at_utc=timestamp())
            atomic_json(output / "status.json", manifest)
            try:
                package = build_package(sources[side], commits[side], args.pg_config,
                                        output / f"{side}-build", args.harness_commit, run_id, run_attempt)
                packages[side] = package.resolve()
                provenance = json.loads((package / "candidate-provenance.json").read_text(encoding="utf-8"))
                record.update(status="complete", package=str(package), payload_digest=provenance["payload_digest"],
                              completed_at_utc=timestamp())
            except BaseException as error:
                record.update(status="interrupted" if isinstance(error, (KeyboardInterrupt, InterruptedError)) else "failed",
                              error=f"{type(error).__name__}: {error}", completed_at_utc=timestamp())
                manifest.update(status=record["status"], stopped_at_utc=timestamp(), stopped_package=side)
                atomic_json(output / "status.json", manifest)
                raise
            atomic_json(output / "status.json", manifest)

        images: dict[tuple[str, str], str] = {}
        image_ids: dict[tuple[str, str], str] = {}
        for side in SIDES:
            for version in VERSIONS:
                label = f"subscription-{side}-{version.replace('.', '-')}"
                image_dir = output / "images" / f"{side}-{version}"
                image_dir.mkdir(parents=True, exist_ok=False)
                image_record = manifest["images"][f"{side}/{version}"]
                image_record.update(status="running", directory=str(image_dir.relative_to(ROOT)))
                atomic_json(output / "status.json", manifest)
                try:
                    image_id = provision_image(packages[side], commits[side], version, image_dir, label)
                    tag = image_tag(side, version)
                    observed_id = inspect_image_id(tag)
                    if observed_id != image_id:
                        raise ValueError(f"{side}/{version} image tag changed during provisioning")
                    images[(side, version)] = tag
                    image_ids[(side, version)] = image_id
                    image_record.update(status="verified", tag=tag, image_id=image_id,
                                        package_payload_digest=manifest["packages"][side]["payload_digest"],
                                        completed_at_utc=timestamp())
                except BaseException as error:
                    image_record.update(status="interrupted" if isinstance(error, (KeyboardInterrupt, InterruptedError)) else "failed",
                                        error=f"{type(error).__name__}: {error}", completed_at_utc=timestamp())
                    raise
                atomic_json(output / "status.json", manifest)

        manifest.update(status="measuring", packages_ready_at_utc=timestamp())
        atomic_json(output / "status.json", manifest)
        run_cases(manifest, output, lambda entry, side, record: invoke_supplement(
            entry, side, record, output=output, packages=packages, commits=commits,
            images=images, image_ids=image_ids))
        return 0
    except BaseException as error:
        if manifest.get("status") not in ("failed", "interrupted"):
            manifest.update(status="interrupted" if isinstance(error, (KeyboardInterrupt, InterruptedError)) else "failed",
                            error=f"{type(error).__name__}: {error}", stopped_at_utc=timestamp())
        try:
            atomic_json(output / "status.json", manifest)
        except OSError:
            pass
        raise
    finally:
        signal.signal(signal.SIGTERM, previous_term)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-source", required=True, type=Path)
    parser.add_argument("--baseline-commit", required=True)
    parser.add_argument("--candidate-source", required=True, type=Path)
    parser.add_argument("--candidate-commit", required=True)
    parser.add_argument("--harness-commit", required=True)
    parser.add_argument("--pg-config", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        return run_pair(args)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"ERROR: {type(error).__name__}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
