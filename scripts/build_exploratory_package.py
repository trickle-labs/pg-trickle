#!/usr/bin/env python3
"""Build one exploratory package from an isolated clean checkout, retaining evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import candidate_provenance

ROOT = Path(__file__).resolve().parents[1]


def check_source(source: Path, commit: str, *, after_build: bool = False) -> dict[str, str] | None:
    def git(*args: str) -> str:
        return subprocess.run(["git", *args], cwd=source, check=True, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
    def check_index_flags() -> None:
        flagged = [item[2:] for item in git("ls-files", "-v", "-z").split("\0")
                   if item and (len(item) < 3 or item[0] != "H" or item[1] != " ")]
        if flagged:
            raise ValueError(f"source index has unsupported flags: {flagged[:10]!r}")
    if git("rev-parse", "HEAD") != commit:
        raise ValueError("source HEAD does not match requested commit")
    check_index_flags()
    status = git("status", "--porcelain", "--untracked-files=all")
    if status:
        raise ValueError(f"source checkout is not fresh and clean; status={status!r}")
    generated = source / "tests/generated/schema.rs"
    generated_evidence = None
    if after_build:
        for path in (source / "tests", source / "tests/generated", generated):
            if path.is_symlink():
                raise ValueError(f"generated schema path is a symlink: {path.relative_to(source)}")
        if generated.exists():
            if not generated.is_file():
                raise ValueError("generated schema is not a regular file")
            ignored = git("clean", "-nffdx", "-e", "/tests/generated/schema.rs")
            if ignored:
                raise ValueError(f"source checkout is not fresh and clean; clean={ignored!r}")
            generator = source / "scripts/gen_test_schema.py"
            if (source / "scripts").is_symlink() or generator.is_symlink() or not generator.is_file():
                raise ValueError("generated schema verifier is not a regular source file")
            entry = git("ls-files", "--stage", "--", "scripts/gen_test_schema.py")
            if not re.fullmatch(r"100(?:644|755) [0-9a-f]{40,64} 0\tscripts/gen_test_schema\.py", entry):
                raise ValueError("generated schema verifier is not a regular tracked file")
            actual = generated.read_bytes()
            expected = subprocess.run([sys.executable, "scripts/gen_test_schema.py"], cwd=source,
                                      check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout
            if (any(path.is_symlink() for path in (source / "tests", source / "tests/generated", generated))
                or not generated.is_file() or generated.read_bytes() != actual):
                raise ValueError("generated schema changed during verification")
            if actual != expected:
                raise ValueError("generated schema does not match the pinned source generator")
            generated_evidence = {"path": "tests/generated/schema.rs", "sha256": hashlib.sha256(actual).hexdigest()}
    if git("rev-parse", "HEAD") != commit:
        raise ValueError("source HEAD changed during verification")
    check_index_flags()
    status = git("status", "--porcelain", "--untracked-files=all")
    if status:
        raise ValueError(f"source checkout is not fresh and clean; status={status!r}")
    clean_args = ("clean", "-nffdx", "-e", "/tests/generated/schema.rs") if generated_evidence else ("clean", "-nffdx")
    ignored = git(*clean_args)
    if ignored:
        raise ValueError(f"source checkout is not fresh and clean; clean={ignored!r}")
    return generated_evidence


def check_harness(commit: str, output: Path) -> None:
    excluded_output = f":(exclude){output.relative_to(ROOT).as_posix()}/**"
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, check=True, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=all", "--", ".", excluded_output],
                           cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE).stdout.strip()
    if head != commit or dirty:
        raise ValueError("harness checkout does not match a clean pinned commit")


def cargo_config_hashes(source: Path) -> dict[str, str]:
    names = ("config", "config.toml")
    for ancestor in source.parents:
        for name in names:
            if (ancestor / ".cargo" / name).exists():
                raise ValueError("ancestor Cargo config is not permitted for exploratory builds")
    result = {}
    for name in names:
        path = source / ".cargo" / name
        if path.is_symlink():
            raise ValueError("source Cargo config cannot be a symlink")
        if path.is_file():
            result[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def clean_build_environment(output: Path) -> dict[str, str]:
    removed = {"CC", "CXX", "AR", "RANLIB", "CFLAGS", "CXXFLAGS", "CPPFLAGS", "LDFLAGS",
               "LIBRARY_PATH", "LD_PRELOAD", "LD_LIBRARY_PATH"}
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("CARGO_", "RUST", "PKG_CONFIG")) and key not in removed}
    cargo_home = output / "cargo-home"
    cargo_home.mkdir()
    env["CARGO_HOME"] = str(cargo_home)
    env["CARGO_TARGET_DIR"] = str(output / "target")
    return env


def build(source: Path, commit: str, pg_config: Path, output: Path, harness_commit: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("source commit must be a full lowercase SHA")
    if not re.fullmatch(r"[0-9a-f]{40}", harness_commit):
        raise ValueError("harness commit must be a full lowercase SHA")
    run_id, run_attempt = os.environ.get("GITHUB_RUN_ID", ""), os.environ.get("GITHUB_RUN_ATTEMPT", "")
    if os.environ.get("GITHUB_ACTIONS") != "true" or any(
        not re.fullmatch(r"[1-9][0-9]*", value) for value in (run_id, run_attempt)
    ):
        raise ValueError("a hosted run ID and attempt are required")
    if output.is_symlink():
        raise FileExistsError("build attempt already exists")
    source, output, pg_config = source.resolve(), output.resolve(), pg_config.resolve()
    if not output.is_relative_to(ROOT / "target") or output == ROOT / "target" or output.is_relative_to(source) or source.is_relative_to(output):
        raise ValueError("build evidence must be under the harness target directory, separate from source")
    output.mkdir(parents=True, exist_ok=False)
    result = {"status": "running", "kind": "exploratory-source-build", "release_qualification": False,
              "source_commit": commit, "run_id": run_id, "run_attempt": run_attempt}

    def save() -> None:
        temporary = output / ".status.tmp"
        with temporary.open("w", encoding="utf-8") as target:
            json.dump(result, target, indent=2, sort_keys=True)
            target.write("\n")
            target.flush()
            os.fsync(target.fileno())
        os.replace(temporary, output / "status.json")

    save()
    try:
        check_harness(harness_commit, output)
        result["harness_commit"] = harness_commit
        check_source(source, commit)
        result["source_cargo_config"] = cargo_config_hashes(source)
        env = clean_build_environment(output)
        version = subprocess.run([str(pg_config), "--version"], check=True, text=True,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
        tools = {}
        for tool, command in (("rustc", ["rustc", "-vV"]), ("cargo", ["cargo", "--version"]),
                              ("cargo-pgrx", ["cargo", "pgrx", "--version"])):
            tools[tool] = subprocess.run(command, cwd=source, check=True, text=True, env=env,
                                         stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()
        if not version or not all(tools.values()):
            raise ValueError("builder tool identity is incomplete")
        target_dir = output / "target"
        command = ["cargo", "pgrx", "package", "--features", "pg18", "--pg-config", str(pg_config)]
        result.update(command=command, pg_config=str(pg_config), pg_config_version=version,
                      pg_config_sha256=hashlib.sha256(pg_config.read_bytes()).hexdigest(), tool_versions=tools)
        save()
        with (output / "build.log").open("x", encoding="utf-8") as log:
            subprocess.run(command, cwd=source, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
        result["generated_schema"] = check_source(source, commit, after_build=True)
        if cargo_config_hashes(source) != result["source_cargo_config"]:
            raise ValueError("source Cargo config changed during the build")
        check_harness(harness_commit, output)
        package = target_dir / "release/pg_trickle-pg18"
        candidate_provenance.emit_provenance(
            package_dir=package, candidate_commit=commit, features=["pg18"], cargo_profile="release",
            pg_version_text=version, build_host="github-actions-linux", instrumentation="none",
            run_id=run_id, run_attempt=run_attempt, require_clean_repo=source,
        )
        provenance = candidate_provenance.verify_provenance(
            package_dir=package, expected_commit=commit, expected_run_id=run_id,
            expected_run_attempt=run_attempt, expected_platform="linux/amd64", expected_pg_major=18,
            expected_profile="release", expected_instrumentation="none", required_features=["pg18"],
            forbidden_features=["e2e-unsafe-test-hooks", "pg_test"],
        )
        result.update(status="built", package=str(package), payload_digest=provenance["payload_digest"])
        save()
        return package
    except BaseException as error:
        result.update(status="failed", error=f"{type(error).__name__}: {error}")
        try:
            save()
        except OSError:
            pass
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--pg-config", type=Path, required=True)
    parser.add_argument("--harness-commit", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    build(args.source, args.commit, args.pg_config, args.output, args.harness_commit)
    return 0


if __name__ == "__main__":
    sys.exit(main())
