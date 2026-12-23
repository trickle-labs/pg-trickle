#!/usr/bin/env python3
"""Run the declared TimescaleDB safety cases against the selected candidate image."""

import json
import os
import subprocess
import sys
from pathlib import Path

from run_release_pgvector_suite import verify_ci_invocation


def main() -> int:
    if len(sys.argv) < 2:
        raise ValueError("usage: run_release_timescaledb_suite.py <timescaledb-version>")
    version = sys.argv[1]
    if version != "2.32.3":
        raise ValueError(f"unsupported timescaledb version: {version}")
    qualification_path = Path(
        os.environ.get("PGT_QUALIFICATION_PATH", "tests/release/v0.109.0-qualification.json")
    )
    contract = json.loads(qualification_path.read_text(encoding="utf-8"))
    suite = next(
        item for item in contract["required_suites"] if item["id"] == f"timescaledb-{version}"
    )
    cases = [case.split("::", 1) for case in suite["required_cases"]]
    binaries = sorted({binary for binary, _ in cases})
    expression = " | ".join(
        f"(binary(={binary}) & test(={name}))" for binary, name in cases
    )
    command = ["bash", "scripts/run_e2e_tests.sh", "--run-ignored", "all", "--no-tests", "fail"]
    ci_report = (
        os.environ.get("PGT_TEST_REPORT_DIR")
        if os.environ.get("PGT_RELEASE_MACHINE_FORMAT") != "1"
        else None
    )
    report_dir = Path(ci_report) if ci_report else None
    before = set((report_dir / "invocations").glob("*.meta.json")) if report_dir else set()
    if report_dir:
        command.extend(["--profile", "ci", "--retries", "0", "--test-threads", "2"])
    else:
        command.append("--no-capture")
    for binary in binaries:
        command.extend(["--test", binary])
    command.extend(["-E", expression])
    env = os.environ.copy()
    env["TIMESCALEDB_EXPECTED_VERSION"] = version
    if env.get("PGS_E2E_IMAGE", suite["e2e_image"]) != suite["e2e_image"]:
        raise ValueError("selected timescaledb image does not match the declared suite")
    env["PGS_E2E_IMAGE"] = suite["e2e_image"]
    result = subprocess.run(command, env=env, check=False).returncode
    if result == 0 and report_dir:
        verify_ci_invocation(
            report_dir,
            before,
            suite["required_cases"],
            env.get("PGT_TEST_REPORT_LABEL", "e2e-full"),
            suite_name="timescaledb",
        )
    return result


if __name__ == "__main__":
    raise SystemExit(main())
