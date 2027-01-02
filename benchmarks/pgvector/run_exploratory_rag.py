#!/usr/bin/env python3
"""Run one exploratory RAG case against an already running attested container."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import exploratory_attestation
import fake_embedding_worker as worker
import run_live_rag_batches as batches

ROOT = Path(__file__).resolve().parents[2]


def write_once(path: Path, data: dict) -> None:
    with path.open("x", encoding="utf-8") as output:
        json.dump(data, output, sort_keys=True, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())


def observe(path: Path, config: dict) -> dict:
    try:
        identity = batches.json_result(worker.psql(exploratory_attestation.IDENTITY_SQL))
        result = exploratory_attestation.attest(**config, database_identity=identity)
    except BaseException as error:
        write_once(path, {"status": "failed", "error": f"{type(error).__name__}: {error}"})
        raise
    write_once(path, {"status": "verified", "observation": result})
    return result


def run_case(args: argparse.Namespace, config: dict, output: Path) -> dict:
    """Measure once; retain attestations even when measurement or recheck fails."""
    if output.is_symlink():
        raise FileExistsError(f"evidence directory already exists: {output}")
    output = output.resolve()
    if not output.is_relative_to(ROOT):
        raise ValueError("evidence directory must stay inside the harness checkout")
    output.mkdir(parents=True, exist_ok=False)
    checkpoint = batches.CheckpointWriter(output / "checkpoint.json")
    before_path, after_path = output / "attestation-before.json", output / "attestation-after.json"
    try:
        before = observe(before_path, config)
        try:
            report = batches._run(args, checkpoint, exploratory_observation=before)
        except BaseException:
            try:
                observe(after_path, config)
            except BaseException:
                pass
            raise
        after = observe(after_path, config)
        if before != after:
            raise ValueError("exploratory package, image or database identity changed during measurement")
        report["final_attestation"] = after
        checkpoint.complete(report)
        return report
    except BaseException as error:
        if not after_path.exists():
            write_once(after_path, {"status": "not-run", "reason": "initial attestation failed"})
        try:
            checkpoint.fail(error)
        except OSError:
            pass
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--container", required=True)
    parser.add_argument("--image-id", required=True)
    parser.add_argument("--pgvector", choices=("0.8.7", "1.0.0"), required=True)
    parser.add_argument("--build-run-id", required=True)
    parser.add_argument("--build-run-attempt", required=True)
    parser.add_argument("--rows", type=int, choices=(10_000, 100_000), required=True)
    parser.add_argument("--dimensions", type=int, choices=(384, 768, 1536), required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    config = dict(package_dir=args.package, commit=args.commit, container=args.container,
                  image_id=args.image_id, pgvector_version=args.pgvector,
                  build_run_id=args.build_run_id, build_run_attempt=args.build_run_attempt)
    workload = argparse.Namespace(rows=args.rows, dimensions=args.dimensions, batch=1000, cycles=3,
        delay_seconds=0.02, delay_profile="uniform", delay_seed=1396, tenant=2, workload="mixed",
        concurrent_readers=1, candidate_commit=args.commit, package_sha256=None,
        candidate_archive=None, attest_container=None, checkpoint=None)
    run_case(workload, config, args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
