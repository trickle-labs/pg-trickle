#!/usr/bin/env python3
"""Run one repeatable, candidate-bound supplemental subscription case.

Run this same harness against each package, sequentially; this does not replace
the release matrix or establish comparison ordering by itself.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path

import run_release_subscription_scale as release
from run_release_centroid_cost import DockerStatsSampler


ROOT = Path(__file__).resolve().parents[1]
MARKER = release.REPORT_MARKER


def validate_batch_log(log: str, report: dict) -> None:
    """Require one backend-scoped successful batch between each pair of markers."""
    case = report["measurements"][0]
    rows, count, analyzed = case["initial_rows"], case["subscriptions"], case["analyzed"]
    predicates, pivots = case["actual_predicates"], case["actual_pivots"]
    if predicates < 2:
        raise ValueError("single-predicate controls do not execute the batch path")
    lines = log.splitlines()
    for sample in case["samples"]:
        pid, round_number = sample["backend_pid"], sample["round"]
        if type(pid) is not int or pid <= 0:
            raise ValueError("missing refresh backend PID")
        identity = f"rows={rows} subscriptions={count} analyzed={str(analyzed).lower()} round={round_number}"
        prefix = rf"\[{pid}\].*?"
        start = re.compile(prefix + rf"\bLOG:\s+PGVECTOR_SUB_START {re.escape(identity)}\s*$")
        end = re.compile(prefix + rf"\bLOG:\s+PGVECTOR_SUB_END {re.escape(identity)}\s*$")
        batch = re.compile(prefix + rf"\bDEBUG:\s+pg_trickle: distance batch evaluated {predicates} predicates using {pivots} pivots\s*$")
        starts = [i for i, line in enumerate(lines) if start.search(line)]
        ends = [i for i, line in enumerate(lines) if end.search(line)]
        if len(starts) != 1 or len(ends) != 1 or starts[0] >= ends[0]:
            raise ValueError(f"missing or ambiguous batch markers for round {round_number}")
        if sum(bool(batch.search(line)) for line in lines[starts[0] + 1 : ends[0]]) != 1:
            raise ValueError(f"batch execution not proven for round {round_number}")


def percentile(values: list[float], fraction: float) -> float:
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def validate_resource_samples(path: Path, observations: list[dict]) -> None:
    if any(not isinstance(entry.get("server"), dict) for entry in observations):
        raise ValueError("installation attestation is missing server metadata")
    containers = [entry["server"].get("container_id", "") for entry in observations]
    if any(not isinstance(container, str) or not container for container in containers):
        raise ValueError("installation attestation is missing a container identity")
    sampled = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        entry = json.loads(line)
        if not isinstance(entry, dict):
            raise ValueError("resource sample is not an object")
        if entry.get("stats"):
            container = entry.get("container_id")
            if not isinstance(container, str) or not re.fullmatch(r"[0-9a-f]{12,64}", container):
                raise ValueError("resource sample has an invalid container identity")
            sampled.add(container)
    if not sampled or any(not any(container.startswith(short) for container in containers) for short in sampled):
        raise ValueError("resource samples are missing or include another labeled container")


def parse_report(output: str, args: argparse.Namespace, diagnostic: bool) -> dict:
    release.validate_case_execution(output)
    reports = [line.removeprefix(MARKER) for line in output.splitlines() if line.startswith(MARKER)]
    if len(reports) != 1:
        raise ValueError("expected one subscription benchmark report")
    report = json.loads(reports[0])
    if not isinstance(report, dict):
        raise ValueError("subscription benchmark report is not an object")
    expected_pivots = min(args.subscriptions, args.pivots)
    expected_predicates = min(args.subscriptions, 2 * args.pivots)
    if (report.get("pgvector") != args.pgvector or report.get("pg_trickle") != args.extension_version
            or report.get("runtime_image_id") != args.image_id
            or not report.get("postgres", "").startswith("PostgreSQL 18.")
            or report.get("dimensions") != args.dimensions or report.get("pivot_layout") != "spread"
            or report.get("batch_proof") is not diagnostic
            or report.get("nested_plan_capture") is not diagnostic
            or report.get("force_explicit_with_noop_trigger") is not args.force_explicit):
        raise ValueError("unexpected database, image, workload, or instrumentation settings")
    cases = report.get("measurements")
    if not isinstance(cases, list) or len(cases) != 1:
        raise ValueError("expected one isolated workload case")
    case = cases[0]
    if (not isinstance(case, dict) or case.get("initial_rows") != args.rows or case.get("subscriptions") != args.subscriptions
            or case.get("analyzed") is not (args.statistics == "analyzed")
            or case.get("mutation_shape") != args.mutation
            or case.get("actual_pivots") != expected_pivots
            or case.get("actual_predicates") != expected_predicates):
        raise ValueError("reported workload differs from requested case")
    rounds = 1 if diagnostic else args.warmups + args.rounds
    samples = case.get("samples")
    if (not isinstance(samples, list) or len(samples) != rounds
            or not all(isinstance(s, dict) for s in samples)
            or not all(type(s.get("round")) is int for s in samples)
            or [s.get("round") for s in samples] != list(range(rounds))):
        raise ValueError("incomplete or reordered samples")
    for sample in samples:
        expected_changed = 10 if args.mutation == "small_batch" else (2 if args.mutation == "repeated_updates_delete" else 1)
        if sample.get("mutation_shape") != args.mutation or sample.get("changed_rows") != expected_changed:
            raise ValueError("sample mutation does not match the requested workload")
        expected_snapshot = "none" if args.subscriptions == 0 else ("full" if args.force_explicit else "bounded")
        if sample.get("snapshot_kind") != expected_snapshot:
            raise ValueError("sample used an unexpected distance snapshot")
        snapshot_rows, identities = sample.get("snapshot_rows"), sample.get("affected_identities")
        if expected_snapshot == "none":
            if snapshot_rows is not None or identities is not None:
                raise ValueError("zero-subscription control reported a snapshot")
        elif type(snapshot_rows) is not int or snapshot_rows <= 0:
            raise ValueError("subscription snapshot was not observed")
        elif expected_snapshot == "bounded" and (type(identities) is not int or identities < expected_changed):
            raise ValueError("bounded snapshot omitted affected identities")
        elif expected_snapshot == "full" and (identities is not None or snapshot_rows > args.rows):
            raise ValueError("full snapshot has invalid evidence")
        for key in ("source_mutation_ms", "refresh_ms", "commit_ms", "source_wal_bytes", "refresh_wal_bytes",
                    "stream_sequential_tuples_returned", "stream_index_tuples_fetched", "source_sequential_tuples_returned",
                    "source_index_tuples_fetched", "stream_heap_blks_read", "stream_heap_blks_hit", "stream_idx_blks_read",
                    "stream_idx_blks_hit", "source_heap_blks_read", "source_heap_blks_hit", "source_idx_blks_read", "source_idx_blks_hit"):
            value = sample.get(key)
            if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value) or value < 0:
                raise ValueError(f"invalid {key}")
        if args.force_explicit and sample.get("merge_strategy") != "explicit_dml":
            raise ValueError("forced-explicit control used a different merge strategy")
    return report


def invoke(args: argparse.Namespace, out: Path, diagnostic: bool) -> dict:
    kind = "diagnostic" if diagnostic else "latency"
    log_path, stats_path = out / f"{kind}.log", out / f"{kind}-docker-stats.jsonl"
    plan_path = out / "diagnostic-postgres.log"
    env = os.environ.copy()
    env.update({
        "PGS_E2E_IMAGE": args.image,
        "PGS_E2E_PLATFORM": args.platform,
        "PGT_EXTENSION_DIR": str(args.package),
        "PGT_RELEASE_CANDIDATE_COMMIT": args.commit,
        "PGT_RELEASE_ATTESTATION_PATH": str(out / f"{kind}-installed.json"),
        "PGT_RELEASE_MACHINE_FORMAT": "1",
        "PGT_RELEASE_NEXTEST_RETRIES": "0",
        "PGVECTOR_EXPECTED_VERSION": args.pgvector,
        "PGVECTOR_SUB_ROWS": str(args.rows),
        "PGVECTOR_SUB_COUNTS": str(args.subscriptions),
        "PGVECTOR_SUB_DIM": str(args.dimensions),
        "PGVECTOR_SUB_ROUNDS": str(1 if diagnostic else args.warmups + args.rounds),
        "PGVECTOR_SUB_STATISTICS": args.statistics,
        "PGVECTOR_SUB_FORCE_EXPLICIT": "1" if args.force_explicit else "0",
        "PGVECTOR_SUB_PIVOTS": str(args.pivots),
        "PGVECTOR_SUB_PIVOT_LAYOUT": "spread",
        "PGVECTOR_SUB_MUTATION_SHAPE": args.mutation,
        "PGVECTOR_SUB_BATCH_ROWS": "10",
        "PGVECTOR_SUB_BATCH_PROOF": "1" if diagnostic else "0",
    })
    for name in ("PGT_FULL_E2E_PORT", "PGT_LIGHT_E2E_PORT", "PGT_E2E_MUTATION_PACKAGE_DIR", "PGT_E2E_RUN_ID"):
        env.pop(name, None)
    env.pop("PGVECTOR_SUB_PLAN_LOG", None)
    if diagnostic:
        env["PGVECTOR_SUB_PLAN_LOG"] = str(plan_path)
    sampler = DockerStatsSampler(stats_path)
    sampler.start()
    try:
        with log_path.open("x", encoding="utf-8") as log:
            completed = subprocess.run(release.TEST_COMMAND, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, check=False)
    finally:
        sampler.stop()
    output = log_path.read_text(encoding="utf-8", errors="replace")
    if completed.returncode != 0:
        raise RuntimeError(f"{kind} run failed with exit {completed.returncode}; retained {log_path}")
    if not sampler.samples:
        raise RuntimeError(f"{kind} run produced no Docker resource samples")
    observations = json.loads((out / f"{kind}-installed.json").read_text(encoding="utf-8"))
    provenance = json.loads((args.package / "candidate-provenance.json").read_text(encoding="utf-8"))
    if not isinstance(observations, list) or not observations or any(
        not isinstance(entry, dict) or entry.get("candidate_commit") != args.commit
        or entry.get("payload_digest") != provenance.get("payload_digest")
        or entry.get("installed_payload_digest") != provenance.get("payload_digest")
        for entry in observations
    ):
        raise ValueError(f"{kind} installation was not bound to the candidate package")
    validate_resource_samples(stats_path, observations)
    report = parse_report(output, args, diagnostic)
    if diagnostic:
        validate_batch_log(plan_path.read_text(encoding="utf-8", errors="replace"), report)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory; existing paths are rejected")
    parser.add_argument("--image", required=True)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--pgvector", choices=release.SUPPORTED_PGVECTOR_VERSIONS, required=True)
    parser.add_argument("--rows", type=int, choices=(1000, 10000, 100000), required=True)
    parser.add_argument("--subscriptions", type=int, choices=(0, 1, 10, 100, 1000), required=True)
    parser.add_argument("--pivots", type=int, required=True)
    parser.add_argument("--dimensions", type=int, choices=(384, 768, 1536), required=True)
    parser.add_argument("--statistics", choices=("analyzed", "unanalyzed"), required=True)
    parser.add_argument("--force-explicit", action="store_true")
    parser.add_argument("--mutation", choices=("single_update", *release.EXTRA_MUTATION_SHAPES), default="single_update")
    parser.add_argument("--warmups", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--prove-batch", action="store_true")
    args = parser.parse_args()
    if not (1 <= args.pivots <= 1000 and args.warmups >= 3 and args.rounds >= 20 and args.warmups + args.rounds <= 100):
        parser.error("require 1–1000 pivots, at least 3 warmups and 20 rounds, and at most 100 total")
    if args.prove_batch and min(args.subscriptions, 2 * args.pivots) < 2:
        parser.error("batch proof requires at least two distinct predicates")
    if not re.fullmatch(r"[^:]+:[^:]+", args.image):
        parser.error("image must be a local name:tag without a registry port")
    out = args.output.resolve()
    args.package = args.package.resolve()
    try:
        if not out.is_relative_to(ROOT):
            raise ValueError("evidence directory must be inside the repository")
        out.mkdir(parents=True, exist_ok=False)
        metadata = {"arguments": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}, "status": "running"}
        (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        image = subprocess.check_output(["docker", "image", "inspect", args.image, "--format", "{{.Id}} {{.Os}}/{{.Architecture}}"], text=True).strip()
        image_id, platform = image.split()
        args.platform = platform
        args.image_id = image_id
        verify = [sys.executable, str(ROOT / "scripts/candidate_provenance.py"), "verify-pgvector-image", "--image", args.image, "--package-dir", str(args.package), "--expected-commit", args.commit, "--expected-platform", platform, "--expected-pgvector-version", args.pgvector, "--expected-pg-major", "18", "--expected-profile", "release", "--expected-instrumentation", "none", "--require-feature", "pg18", "--forbid-feature", "e2e-unsafe-test-hooks"]
        with (out / "provenance.log").open("x", encoding="utf-8") as log:
            subprocess.run(verify, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
        provenance = json.loads((args.package / "candidate-provenance.json").read_text(encoding="utf-8"))
        args.extension_version = provenance["extension_version"]
        vector_hash = subprocess.check_output(["docker", "run", "--rm", "--entrypoint", "sha256sum", args.image, "/usr/lib/postgresql/18/lib/vector.so"], text=True).strip()
        if not re.fullmatch(r"[0-9a-f]{64}\s+/usr/lib/postgresql/18/lib/vector\.so", vector_hash):
            raise ValueError("could not determine pgvector library hash")
        harness = {path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest() for path in ("tests/e2e/pgvector_bench_workload.rs", "tests/e2e/mod.rs", "tests/e2e_bench_tests.rs", "scripts/run_subscription_supplement.py", "scripts/run_release_subscription_scale.py", "scripts/run_e2e_tests.sh", "scripts/release_install_attestation.py", "scripts/candidate_provenance.py", "Cargo.lock")}
        metadata.update(arguments={k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}, image_id=image_id, platform=platform, host=release.host_info(), package_payload_digest=provenance.get("payload_digest"), pgvector_library_sha256=vector_hash.split()[0], harness_sha256=harness)
        (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        report = invoke(args, out, diagnostic=False)
        if args.prove_batch:
            invoke(args, out, diagnostic=True)
        after = subprocess.check_output(["docker", "image", "inspect", args.image, "--format", "{{.Id}}"], text=True).strip()
        if after != image_id:
            raise ValueError("image tag changed during measurement")
        samples = report["measurements"][0]["samples"][args.warmups :]
        summary = {key: {"n": len(samples), **{name: percentile([float(s[key]) for s in samples], p) for name, p in (("p50", .50), ("p95", .95), ("p99", .99))}} for key in ("refresh_ms", "commit_ms", "source_mutation_ms")}
        metadata.update(status="complete", summary_ms=summary, diagnostic_batch_proven=args.prove_batch)
        (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        return 0
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
        if "metadata" in locals():
            metadata.update(status="failed", error=f"{type(error).__name__}: {error}")
            (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        print(f"ERROR: {type(error).__name__}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
