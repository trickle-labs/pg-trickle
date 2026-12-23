#!/usr/bin/env python3
"""Measure a deliberate Criterion slowdown through the release comparator."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from . import run_release_criterion as criterion
except ImportError:
    import run_release_criterion as criterion


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    contracts = list((criterion.ROOT / "tests/release").glob("v*-qualification.json"))
    if not contracts:
        raise FileNotFoundError("no published release contract is available for the Criterion control policy")
    policy_contract = max(
        contracts,
        key=lambda path: tuple(
            map(int, path.name.removeprefix("v").removesuffix("-qualification.json").split("."))
        ),
    )
    policy = criterion._policy(json.loads(policy_contract.read_text(encoding="utf-8")))
    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=False)
    runs_dir = output_dir / "runs"
    runs_dir.mkdir()
    execution_dir = output_dir / "execution"
    target_criterion = execution_dir / "target/criterion"
    order_seed = criterion.paired_order_seed(
        os.environ.get("GITHUB_RUN_ID"),
        f"regression-control:{os.environ.get('PGT_RUNNER_CLASS', 'local')}",
    )
    order = criterion.paired_order_for_seed(order_seed)
    result = {
        "kind": "criterion-measured-regression-control",
        "schema_version": 1,
        "status": "invalid_measurement",
        "control_status": "failed",
        "source_commit": criterion.git_commit(criterion.ROOT),
        "execution_order_strategy": criterion.PAIRED_ORDER_STRATEGY,
        "execution_order_seed": order_seed,
        "execution_order": list(order),
        "criterion_settings": {
            "sample_size": 20,
            "measurement_time_seconds": 2,
            "warm_up_seconds": 1,
            "execution_context": "shared-per-shard-binary-working-directory-and-preload-path",
        },
        "threshold_fraction": policy["threshold_fraction"],
        "minimum_absolute_delta_ns": policy["minimum_absolute_delta_ns"],
        "workload": {
            "operation": "wrapping multiply-add CPU loop",
            "baseline_iterations": 20_000,
            "candidate_iterations": 40_000,
        },
        "samples": [],
        "errors": [],
    }

    try:
        result["environment"] = criterion.collect_environment()
        measurement_cpu_id = result["environment"].get("host", {}).get("topology", {}).get("measurement_cpu_id")
        if sys.platform.startswith("linux") and (type(measurement_cpu_id) is not int or measurement_cpu_id < 0):
            raise ValueError("could not select an available Linux CPU for paired Criterion measurements")
        manifests = {}
        for sample_order, side in enumerate(order, start=1):
            run_dir = runs_dir / f"{sample_order:02d}-{side}"
            run_dir.mkdir()
            manifest_path = run_dir / "build.json"
            log_path = run_dir / "runner.log"
            shutil.rmtree(target_criterion, ignore_errors=True)
            env = os.environ.copy()
            env.update(
                {
                    "BENCH_PROJECT_DIR": str(criterion.ROOT),
                    "BENCH_EXEC_DIR": str(execution_dir),
                    "BENCH_FEATURES": "pg18",
                    "BENCH_BINARY_MANIFEST": str(manifest_path),
                    "PGT_CRITERION_CONTROL_REGRESSION": "1" if side == "candidate" else "0",
                }
            )
            if measurement_cpu_id is not None:
                env["BENCH_CPU_AFFINITY"] = str(measurement_cpu_id)
            command = [
                "bash",
                str(criterion.ROOT / "scripts/run_benchmarks.sh"),
                "criterion_control",
                "--",
                "--sample-size",
                "20",
                "--measurement-time",
                "2",
                "--warm-up-time",
                "1",
            ]
            started_at = datetime.now(timezone.utc).isoformat()
            started = time.monotonic()
            with log_path.open("wb") as log:
                subprocess.run(command, cwd=criterion.ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
            criterion_dir = target_criterion
            if not criterion_dir.is_dir() or not manifest_path.is_file():
                raise ValueError(f"measurement {order} did not produce Criterion output and a build identity")
            estimate = criterion.read_run_estimates(criterion_dir)
            shutil.copytree(criterion_dir, run_dir / "criterion")
            shutil.rmtree(criterion_dir)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if manifest.get("criterion_version") != result["environment"]["toolchain"].get("criterion_version"):
                raise ValueError("measured control Criterion version does not match the environment record")
            manifests[side] = manifest
            result["samples"].append(
                {
                    "order": sample_order,
                    "side": side,
                    "started_at_utc": started_at,
                    "duration_seconds": round(time.monotonic() - started, 3),
                    "command": command,
                    "measurement_cpu_id": measurement_cpu_id,
                    "estimates": estimate,
                }
            )

        if any(manifest != manifests["baseline"] for manifest in manifests.values()):
            raise ValueError("the negative control changed the benchmark binary between measurements")
        result["build"] = manifests["baseline"]
        result["provenance"] = {
            "schema_version": 1,
            "baseline": {"commit": result["source_commit"], "builds": manifests["baseline"]},
            "candidate": {"commit": result["source_commit"], "builds": manifests["candidate"]},
            "environment": result["environment"],
        }
        comparison = criterion.compare_paired_estimates(
            result["samples"],
            threshold=policy["threshold_fraction"],
            minimum_delta_ns=policy["minimum_absolute_delta_ns"],
            execution_order=order,
        )
        result.update(comparison)
        result["kind"] = "criterion-measured-regression-control"
        result["control_status"] = (
            "passed"
            if result["status"] == "regression"
            and result["compared_benchmarks"] == 1
            and result["benchmarks"][0]["material_regression_pairs"] == 3
            else "failed"
        )
    except Exception as error:
        result["errors"].append(str(error))
    finally:
        active_run_dir = locals().get("run_dir")
        if target_criterion.is_dir() and isinstance(active_run_dir, Path) and active_run_dir.is_dir():
            partial_criterion = active_run_dir / "criterion"
            if not partial_criterion.exists():
                shutil.copytree(target_criterion, partial_criterion)
            shutil.rmtree(target_criterion, ignore_errors=True)
        shutil.rmtree(execution_dir, ignore_errors=True)
        result["raw_evidence"] = [
            {
                "path": path.relative_to(output_dir).as_posix(),
                "size_bytes": path.stat().st_size,
                "sha256": digest(path),
            }
            for path in sorted(runs_dir.rglob("*"))
            if path.is_file()
        ]
        report_path = output_dir / "report.json"
        report_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(f"Criterion measured regression control: {result['control_status']} ({result['status']})")
        if result["errors"]:
            print("\n".join(result["errors"]), file=sys.stderr)
    return 0 if result["control_status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
