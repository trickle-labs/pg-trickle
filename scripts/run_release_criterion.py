#!/usr/bin/env python3
"""Run bounded, interleaved Criterion comparisons against the prior release."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
from datetime import datetime, timezone
from pathlib import Path

try:
    from .criterion_regression_check import (
        PAIRED_ORDER_STRATEGY,
        compare_paired_estimates,
        load_estimate,
        paired_order_for_seed,
        paired_order_seed,
    )
except ImportError:
    from criterion_regression_check import (
        PAIRED_ORDER_STRATEGY,
        compare_paired_estimates,
        load_estimate,
        paired_order_for_seed,
        paired_order_seed,
    )


ROOT = Path(__file__).resolve().parents[1]
PACKAGE_VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"]
QUALIFICATION = ROOT / f"tests/release/v{PACKAGE_VERSION}-qualification.json"
BASELINE_VERSION: str | None = None
BASELINE_TAG: str | None = None
ALLOWED_BENCHES = ("refresh_bench", "diff_operators")
POLICY = {"threshold_fraction": 0.10, "minimum_absolute_delta_ns": 250.0}


def configure_release(version: str) -> None:
    """Select the explicit release contract and its published source baseline."""
    global QUALIFICATION, BASELINE_VERSION, BASELINE_TAG
    qualification = ROOT / f"tests/release/v{version}-qualification.json"
    source_versions = json.loads(qualification.read_text(encoding="utf-8"))["source_versions"]
    baseline_version = max(source_versions, key=lambda item: tuple(map(int, item.split("."))))
    QUALIFICATION = qualification
    BASELINE_VERSION = baseline_version
    BASELINE_TAG = f"v{baseline_version}"


def run(
    command: list[str], *, cwd: Path, env: dict[str, str] | None = None, log_path: Path | None = None
) -> None:
    print("$ " + " ".join(command), flush=True)
    if log_path is None:
        subprocess.run(command, cwd=cwd, env=env, check=True)
        return
    with log_path.open("wb") as log:
        try:
            subprocess.run(command, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
        except subprocess.CalledProcessError:
            log.flush()
            tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-80:]
            print("\n".join(tail), file=sys.stderr)
            raise


def git_commit(project: Path, ref: str = "HEAD") -> str:
    return subprocess.run(
        ["git", "rev-parse", "--verify", f"{ref}^{{commit}}"],
        cwd=project,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _read_first(paths: tuple[Path, ...]) -> str | None:
    for path in paths:
        try:
            value = path.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if value:
            return value
    return None


def _run_text(command: list[str]) -> str | None:
    try:
        result = subprocess.run(command, cwd=ROOT, check=True, capture_output=True, text=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    return result.stdout.strip()


def collect_environment() -> dict:
    cpu_model = _read_first(
        (
            Path("/sys/devices/virtual/dmi/id/product_name"),
            Path("/sys/devices/virtual/dmi/id/board_name"),
        )
    )
    cpu_vendor = _read_first((Path("/sys/devices/virtual/dmi/id/sys_vendor"),))
    if platform.system() == "Linux":
        cpu_model = _read_first((Path("/proc/cpuinfo"),)) or cpu_model
        if cpu_model and "\n" in cpu_model:
            cpu_model = next(
                (line.split(":", 1)[1].strip() for line in cpu_model.splitlines() if line.lower().startswith("model name")),
                cpu_model[:160],
            )
        online = _read_first((Path("/sys/devices/system/cpu/online"),))
        affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
        cores = set()
        for cpu in affinity or range(os.cpu_count() or 1):
            cpu_dir = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
            package = _read_first((cpu_dir / "physical_package_id",))
            core = _read_first((cpu_dir / "core_id",))
            if package is not None and core is not None:
                cores.add((package, core))
        topology = {
            "logical_cpu_count": os.cpu_count(),
            "available_cpu_count": len(affinity) if affinity is not None else os.cpu_count(),
            "available_cpu_ids": affinity,
            "measurement_cpu_id": affinity[0] if affinity else None,
            "online_cpu_range": online,
            "available_physical_core_count": len(cores) or None,
        }
    else:
        cpu_model = (
            _run_text(["sysctl", "-n", "machdep.cpu.brand_string"])
            or _run_text(["sysctl", "-n", "hw.model"])
            or platform.processor()
            or cpu_model
        )
        topology = {
            "logical_cpu_count": _run_text(["sysctl", "-n", "hw.logicalcpu"]),
            "available_cpu_count": _run_text(["sysctl", "-n", "hw.ncpu"]),
            "physical_core_count": _run_text(["sysctl", "-n", "hw.physicalcpu"]),
        }

    lock = tomllib.loads((ROOT / "Cargo.lock").read_text(encoding="utf-8"))
    criterion_version = next(
        (package["version"] for package in lock["package"] if package["name"] == "criterion"), None
    )
    rustc = _run_text(["rustc", "-Vv"])
    rustc_host = next(
        (line.partition(":")[2].strip() for line in (rustc or "").splitlines() if line.startswith("host:")),
        None,
    )
    cargo_manifest = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    cargo_profiles = cargo_manifest.get("profile", {})
    target = os.environ.get("CARGO_BUILD_TARGET") or rustc_host
    cfg = _run_text(["rustc", "--print", "cfg", *( ["--target", target] if target else [])]) or ""
    target_features = sorted(
        line.partition("=")[2].strip('"')
        for line in cfg.splitlines()
        if line.startswith('target_feature="')
    )
    project_cargo_config = ROOT / ".cargo/config.toml"
    profile_env = {
        key: value
        for key, value in os.environ.items()
        if key.startswith(("CARGO_PROFILE_BENCH_", "CARGO_PROFILE_RELEASE_"))
    }
    dmi = {
        name: _read_first((Path("/sys/devices/virtual/dmi/id") / filename,))
        for name, filename in (
            ("system_vendor", "sys_vendor"),
            ("product_name", "product_name"),
            ("product_version", "product_version"),
            ("board_name", "board_name"),
        )
    }
    dmi = {key: value for key, value in dmi.items() if value}
    return {
        "schema_version": 1,
        "runner": {
            "provider": cpu_vendor or os.environ.get("RUNNER_ENVIRONMENT") or "unreported",
            "class": os.environ.get("PGT_RUNNER_CLASS") or os.environ.get("RUNNER_NAME") or os.environ.get("ImageOS") or "unreported",
            "environment": os.environ.get("RUNNER_ENVIRONMENT"),
            "os": os.environ.get("RUNNER_OS") or platform.system(),
            "architecture": os.environ.get("RUNNER_ARCH") or platform.machine(),
            "image_os": os.environ.get("ImageOS"),
            "image_version": os.environ.get("ImageVersion"),
            "observable_machine": dmi,
        },
        "host": {
            "cpu_model": cpu_model,
            "architecture": platform.machine(),
            "topology": topology,
            "os": platform.platform(),
            "kernel": platform.release(),
        },
        "toolchain": {
            "python_version": platform.python_version(),
            "rustc_verbose": rustc,
            "cargo": _run_text(["cargo", "-V"]),
            "criterion_version": criterion_version,
            "rustc_target": rustc_host,
        },
        "build": {
            "profile": "bench",
            "target": target,
            "rustflags": os.environ.get("RUSTFLAGS", ""),
            "cargo_encoded_rustflags": os.environ.get("CARGO_ENCODED_RUSTFLAGS", ""),
            "profile_configuration": {
                "bench": cargo_profiles.get("bench", {}),
                "release_inherited_by_bench": cargo_profiles.get("release", {}),
                "environment_overrides": profile_env,
            },
            "target_features": {
                "rustc_default_cfg": target_features,
                "explicit_flags": [
                    flag
                    for flag in (
                        os.environ.get("RUSTFLAGS", "")
                        + " "
                        + os.environ.get("CARGO_ENCODED_RUSTFLAGS", "").replace("\x1f", " ")
                    ).split()
                    if "target-cpu" in flag or "target-feature" in flag
                ],
            },
            "project_cargo_config_sha256": _sha256(project_cargo_config) if project_cargo_config.is_file() else None,
            "cargo_lock_sha256": hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest(),
        },
        "workflow": {
            "run_id": os.environ.get("GITHUB_RUN_ID"),
            "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
            "job": os.environ.get("GITHUB_JOB"),
            "event": os.environ.get("GITHUB_EVENT_NAME"),
        },
    }


def read_run_estimates(criterion_dir: Path) -> dict[str, float]:
    estimates = {}
    for path in sorted(criterion_dir.rglob("new/estimates.json")):
        label = "/".join(path.relative_to(criterion_dir).parts[:-2])
        estimate = load_estimate(path)
        if estimate is None:
            raise ValueError(f"missing, malformed, non-positive, or non-finite estimate: {path}")
        estimates[label] = estimate
    return estimates


def _policy(contract: dict) -> dict[str, float]:
    budget = next(item for item in contract["performance_budgets"] if item["id"] == "criterion-regression")
    return {
        "threshold_fraction": float(budget["threshold"]) / 100,
        "minimum_absolute_delta_ns": float(budget["minimum_absolute_delta_ns"]),
    }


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
    baseline = parser.add_mutually_exclusive_group()
    baseline.add_argument("--same-source", action="store_true", help="Run the A/A hosted methodology control")
    baseline.add_argument("--baseline-ref", help="Compare against this exact Git ref using the release policy")
    return parser


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def report_summary(result: dict) -> None:
    print(
        f"Criterion paired comparison: {result['status']} "
        f"({result.get('compared_benchmarks', 0)} benchmark(s), "
        f"threshold {result['threshold_fraction'] * 100:.0f}%, "
        f"absolute floor {result['minimum_absolute_delta_ns']:.0f} ns)",
        flush=True,
    )
    details = [item for item in result.get("benchmarks", []) if item.get("status") != "pass"]
    for item in details:
        print(
            f"{item['status']}: {item['label']} median delta={item['delta_ns']:.1f} ns "
            f"({item['regression_pct']:+.2f}%), material pairs={item['material_regression_pairs']}/3",
            flush=True,
        )
    warnings = result.get("diagnostic_warnings", [])
    for warning in warnings:
        print(
            f"warning: {warning['benchmark']} has material pair(s) below the median gate: "
            f"{warning['pairs']}",
            flush=True,
        )
    for error in result.get("errors", []):
        print(f"invalid: {error}", flush=True)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with Path(summary_path).open("a", encoding="utf-8") as summary:
            summary.write("## Criterion paired comparison\n\n")
            summary.write(
                f"Status: **{result['status']}** &nbsp;|&nbsp; "
                f"Compared: **{result.get('compared_benchmarks', 0)}** &nbsp;|&nbsp; "
                f"Policy: **{result['threshold_fraction'] * 100:.0f}% and "
                f"{result['minimum_absolute_delta_ns']:.0f} ns** &nbsp;|&nbsp; Repetitions: **3 fixed pairs**\n\n"
            )
            summary.write(
                f"Baseline: `{result.get('baseline_version')}` / `{result.get('provenance', {}).get('baseline', {}).get('commit', 'unknown')}`  \n"
                f"Candidate: `{result.get('candidate_commit', 'unknown')}`\n\n"
            )
            if details:
                summary.write("| Result | Benchmark | Median delta | Median change | Material pairs |\n")
                summary.write("|---|---|---:|---:|---:|\n")
                for item in details:
                    summary.write(
                        f"| {item['status']} | `{item['label']}` | {item['delta_ns']:.1f} ns | "
                        f"{item['regression_pct']:+.2f}% | {item['material_regression_pairs']}/3 |\n"
                    )
                summary.write("\n")
            if warnings:
                summary.write("### Diagnostic warnings\n\n")
                for warning in warnings:
                    summary.write(
                        f"- `{warning['benchmark']}`: material pair(s) {warning['pairs']} "
                        "did not cross the median gate.\n"
                    )
                summary.write("\n")
            for error in result.get("errors", []):
                summary.write(f"- Invalid evidence: {error}\n")


def main(argv: list[str] | None = None) -> int:
    arg_parser = build_parser()
    args = arg_parser.parse_args([] if argv is None else argv)
    selected_benches = list(args.benches or [])
    if len(selected_benches) != len(set(selected_benches)):
        arg_parser.error("duplicate --bench targets are not allowed")

    if args.same_source or args.baseline_ref:
        contracts = list((ROOT / "tests/release").glob("v*-qualification.json"))
        if not contracts:
            raise FileNotFoundError("no release contract is available for the Criterion comparison policy")
        latest_contract = max(
            contracts,
            key=lambda path: tuple(map(int, path.name.removeprefix("v").removesuffix("-qualification.json").split("."))),
        )
        contract = json.loads(latest_contract.read_text(encoding="utf-8"))
        baseline_version = "same-source" if args.same_source else "explicit-ref"
        baseline_ref = "HEAD" if args.same_source else args.baseline_ref
    else:
        configure_release(PACKAGE_VERSION)
        contract = json.loads(QUALIFICATION.read_text(encoding="utf-8"))
        baseline_version = BASELINE_VERSION
        baseline_ref = BASELINE_TAG
    policy = _policy(contract)

    measurement = Path(os.environ["PGS_RELEASE_MEASUREMENT_JSON"]).resolve()
    suffix = f"-{args.shard_id}" if args.shard_id else ""
    raw_dir = measurement.parent / f"criterion-raw{suffix}"
    execution_dir = raw_dir / "execution"
    target_criterion = execution_dir / "target/criterion"
    lock_dir = ROOT / "target/.criterion-release.lock"
    order_seed = paired_order_seed(
        os.environ.get("GITHUB_RUN_ID"),
        args.shard_id or "+".join(selected_benches) or "all",
    )
    execution_order = paired_order_for_seed(order_seed)
    lock_acquired = False
    preserve_lock = False
    baseline_worktree: Path | None = None
    result = {
        "kind": "criterion",
        "schema_version": 2,
        "baseline_version": baseline_version,
        "status": "invalid_measurement",
        "minimum_absolute_delta_ns": policy["minimum_absolute_delta_ns"],
        "threshold_fraction": policy["threshold_fraction"],
        "paired_repetitions": 3,
        "execution_order_strategy": PAIRED_ORDER_STRATEGY,
        "execution_order_seed": order_seed,
        "execution_order": list(execution_order),
        "criterion_settings": {
            "sample_size": 100,
            "measurement_time_seconds": 5,
            "warm_up_seconds": 1,
            "execution_context": "shared-per-shard-binary-working-directory-and-preload-path",
        },
        "benches": selected_benches or list(ALLOWED_BENCHES),
        "shard_id": args.shard_id,
        "raw_evidence_files": [],
        "benchmarks": [],
        "errors": [],
    }

    try:
        lock_dir.parent.mkdir(parents=True, exist_ok=True)
        lock_dir.mkdir()
        lock_acquired = True
        if measurement.exists() or measurement.is_symlink():
            raise FileExistsError(f"measurement already exists: {measurement}")
        raw_dir.mkdir(parents=True, exist_ok=False)
        runs_dir = raw_dir / "runs"
        runs_dir.mkdir()
        shutil.rmtree(target_criterion, ignore_errors=True)

        candidate_commit = git_commit(ROOT)
        baseline_commit = git_commit(ROOT, baseline_ref)
        if args.same_source and candidate_commit != baseline_commit:
            raise ValueError("A/A control candidate and baseline commits do not match")
        if not args.same_source and not args.baseline_ref and BASELINE_TAG != f"v{baseline_version}":
            raise ValueError("selected baseline ref and release version disagree")
        result["candidate_commit"] = candidate_commit
        result["provenance"] = {
            "schema_version": 1,
            "baseline": {"release_version": baseline_version, "ref": baseline_ref, "commit": baseline_commit},
            "candidate": {"commit": candidate_commit},
        }
        environment = collect_environment()
        (raw_dir / "environment.json").write_text(json.dumps(environment, indent=2) + "\n", encoding="utf-8")
        result["provenance"]["environment"] = environment
        measurement_cpu_id = environment.get("host", {}).get("topology", {}).get("measurement_cpu_id")
        if platform.system() == "Linux" and (type(measurement_cpu_id) is not int or measurement_cpu_id < 0):
            raise ValueError("could not select an available Linux CPU for paired Criterion measurements")

        baseline_worktree = Path(tempfile.mkdtemp(prefix="pgtrickle-criterion-baseline-")) / "baseline"
        run(["git", "worktree", "add", "--detach", str(baseline_worktree), baseline_ref], cwd=ROOT)
        if git_commit(baseline_worktree) != baseline_commit:
            raise ValueError("baseline worktree commit did not match the requested baseline")

        samples = []
        build_manifests: dict[str, dict] = {}
        for order, side in enumerate(execution_order, start=1):
            project = ROOT if side == "candidate" else baseline_worktree
            sample_dir = runs_dir / f"{order:02d}-{side}"
            sample_dir.mkdir()
            shutil.rmtree(target_criterion, ignore_errors=True)
            env = os.environ.copy()
            env["BENCH_QUICK"] = "1"
            env["BENCH_PROJECT_DIR"] = str(project)
            env.pop("CARGO_TARGET_DIR", None)
            env["BENCH_EXEC_DIR"] = str(execution_dir)
            if measurement_cpu_id is not None:
                env["BENCH_CPU_AFFINITY"] = str(measurement_cpu_id)
            manifest_path = sample_dir / "build.json"
            env["BENCH_BINARY_MANIFEST"] = str(manifest_path)
            command = ["bash", str(ROOT / "scripts/run_benchmarks.sh"), *selected_benches, "--"]
            started_at = datetime.now(timezone.utc).isoformat()
            started = time.monotonic()
            log_path = sample_dir / "runner.log"
            run(command, cwd=project, env=env, log_path=log_path)
            criterion_source = target_criterion
            if not criterion_source.is_dir():
                raise ValueError(f"{side} measurement {order} produced no Criterion output")
            criterion_snapshot = sample_dir / "criterion"
            shutil.copytree(criterion_source, criterion_snapshot)
            shutil.rmtree(criterion_source)
            estimates = read_run_estimates(criterion_snapshot)
            if not manifest_path.is_file():
                raise ValueError(f"{side} measurement {order} produced no benchmark build manifest")
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if not isinstance(manifest.get("binaries"), dict) or not manifest["binaries"]:
                raise ValueError(f"{side} measurement {order} has an empty binary manifest")
            preload = manifest.get("preload_library")
            if (
                not isinstance(preload, dict)
                or not isinstance(preload.get("path"), str)
                or not preload["path"]
                or isinstance(preload.get("size_bytes"), bool)
                or not isinstance(preload.get("size_bytes"), int)
                or preload["size_bytes"] <= 0
                or not isinstance(preload.get("sha256"), str)
                or len(preload["sha256"]) != 64
                or any(char not in "0123456789abcdef" for char in preload["sha256"])
            ):
                raise ValueError(f"{side} measurement {order} has a missing or malformed preload library identity")
            if side in build_manifests and build_manifests[side] != manifest:
                raise ValueError(f"{side} benchmark binary identity changed between repetitions")
            build_manifests[side] = manifest
            sample = {
                "order": order,
                "side": side,
                "source_commit": candidate_commit if side == "candidate" else baseline_commit,
                "started_at_utc": started_at,
                "duration_seconds": round(time.monotonic() - started, 3),
                "command": command,
                "measurement_cpu_id": measurement_cpu_id,
                "estimates": estimates,
            }
            samples.append(sample)
            (sample_dir / "run.json").write_text(
                json.dumps({key: value for key, value in sample.items() if key != "estimates"}, indent=2) + "\n",
                encoding="utf-8",
            )

        (raw_dir / "builds.json").write_text(json.dumps(build_manifests, indent=2) + "\n", encoding="utf-8")
        result["provenance"]["baseline"]["builds"] = build_manifests["baseline"]
        result["provenance"]["candidate"]["builds"] = build_manifests["candidate"]
        baseline_criterion = build_manifests["baseline"].get("criterion_version")
        candidate_criterion = build_manifests["candidate"].get("criterion_version")
        if not isinstance(baseline_criterion, str) or baseline_criterion != candidate_criterion:
            raise ValueError(
                "baseline and candidate benchmark builds must use the same Criterion version "
                f"(baseline={baseline_criterion!r}, candidate={candidate_criterion!r})"
            )
        baseline_preload = build_manifests["baseline"]["preload_library"]
        candidate_preload = build_manifests["candidate"]["preload_library"]
        if any(
            baseline_preload[field] != candidate_preload[field]
            for field in ("size_bytes", "sha256")
        ):
            raise ValueError("baseline and candidate preload library contents do not match")
        if args.same_source and build_manifests["baseline"] != build_manifests["candidate"]:
            raise ValueError("A/A control baseline and candidate benchmark build manifests do not match")
        result["samples"] = samples
        comparison = compare_paired_estimates(
            samples,
            threshold=policy["threshold_fraction"],
            minimum_delta_ns=policy["minimum_absolute_delta_ns"],
            execution_order=execution_order,
        )
        result.update(comparison)
        result["kind"] = "criterion"
        result["schema_version"] = 2
        result["baseline_version"] = baseline_version
        result["minimum_absolute_delta_ns"] = policy["minimum_absolute_delta_ns"]
        result["threshold_fraction"] = policy["threshold_fraction"]
        result["candidate_commit"] = candidate_commit
        material = [item["regression_pct"] for item in result["benchmarks"] if item["delta_ns"] >= policy["minimum_absolute_delta_ns"]]
        result["maximum_mean_regression_pct"] = max([0.0, *material])
        result["maximum_raw_mean_regression_pct"] = max(
            [0.0, *(pair["regression_pct"] for item in result["benchmarks"] for pair in item["pairs"])]
        )
        result["subfloor_regressions"] = [
            item for item in result["benchmarks"]
            if item["regression_pct"] > policy["threshold_fraction"] * 100
            and item["delta_ns"] < policy["minimum_absolute_delta_ns"]
        ]
        result["provenance"] = {
            "schema_version": 1,
            "baseline": {"release_version": baseline_version, "ref": baseline_ref, "commit": baseline_commit, "builds": build_manifests["baseline"]},
            "candidate": {"commit": candidate_commit, "builds": build_manifests["candidate"]},
            "environment": environment,
        }

        archive_name = f"criterion-estimates{suffix}.tar.gz"
        archive = raw_dir / archive_name
        with tarfile.open(archive, "w:gz") as evidence:
            evidence.add(raw_dir / "runs", arcname="runs")
            evidence.add(raw_dir / "environment.json", arcname="environment.json")
            evidence.add(raw_dir / "builds.json", arcname="builds.json")
        rel = archive.relative_to(ROOT).as_posix()
        result["raw_evidence_files"] = [rel]
        result["raw_evidence"] = [{"path": rel, "size_bytes": archive.stat().st_size, "sha256": _sha256(archive)}]
        shutil.rmtree(runs_dir)
    except Exception as error:
        result["status"] = "invalid_measurement"
        result.setdefault("errors", []).append(str(error))
        print(f"release Criterion comparison invalid: {error}", file=sys.stderr)
    except BaseException:
        preserve_lock = True
        raise
    finally:
        if baseline_worktree is not None:
            subprocess.run(["git", "worktree", "remove", "--force", str(baseline_worktree)], cwd=ROOT, check=False)
            shutil.rmtree(baseline_worktree.parent, ignore_errors=True)
        active_sample_dir = locals().get("sample_dir")
        if target_criterion.is_dir() and isinstance(active_sample_dir, Path) and active_sample_dir.is_dir():
            partial_criterion = active_sample_dir / "criterion"
            if not partial_criterion.exists():
                shutil.copytree(target_criterion, partial_criterion)
            shutil.rmtree(target_criterion, ignore_errors=True)
        if lock_acquired and raw_dir.exists() and not result["raw_evidence_files"]:
            runs_dir = raw_dir / "runs"
            if runs_dir.is_dir():
                try:
                    archive = raw_dir / f"criterion-estimates{suffix}.tar.gz"
                    with tarfile.open(archive, "w:gz") as evidence:
                        evidence.add(runs_dir, arcname="runs")
                        for name in ("environment.json", "builds.json"):
                            path = raw_dir / name
                            if path.is_file():
                                evidence.add(path, arcname=name)
                    rel = archive.relative_to(ROOT).as_posix()
                    result["raw_evidence_files"] = [rel]
                    result["raw_evidence"] = [{"path": rel, "size_bytes": archive.stat().st_size, "sha256": _sha256(archive)}]
                    shutil.rmtree(runs_dir)
                except (OSError, tarfile.TarError):
                    pass
        shutil.rmtree(execution_dir, ignore_errors=True)
        if not measurement.exists() and lock_acquired:
            measurement.parent.mkdir(parents=True, exist_ok=True)
            measurement.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        if lock_acquired and not preserve_lock:
            lock_dir.rmdir()

    report_summary(result)
    return 0 if result["status"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
