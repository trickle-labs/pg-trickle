#!/usr/bin/env python3
"""Run the declared pgvector cases against the selected candidate image."""

import json
import os
import subprocess
import sys
from pathlib import Path


def verify_ci_invocation(
    report_dir: Path,
    before: set[Path],
    expected: list[str],
    label: str,
    suite_name: str = "pgvector",
) -> None:
    """Require every declared case to pass exactly once in this invocation."""
    reports = set((report_dir / "invocations").glob("*.meta.json")) - before
    if len(reports) != 1:
        raise ValueError(f"expected one new immutable report, found {len(reports)}")
    report = json.loads(reports.pop().read_text(encoding="utf-8"))
    if report.get("label") != label or report.get("status") != "ok" or report.get("exit_code") != 0:
        raise ValueError(f"functional {suite_name} invocation did not produce a successful report")
    observed = report.get("observed_cases", [])
    by_id = {}
    for case in observed:
        by_id.setdefault(case["id"], []).append(case)
    bad = [
        identity for identity in expected
        if len(by_id.get(identity, [])) != 1
        or by_id[identity][0].get("status") != "passed"
        or by_id[identity][0].get("attempts") != ["passed"]
    ]
    if bad:
        raise ValueError(f"required {suite_name} cases missing, skipped, failed or retried: {bad}")


def main() -> int:
    version = sys.argv[1]
    if version not in {"0.8.7", "1.0.0"}:
        raise ValueError(f"unsupported pgvector version: {version}")
    qualification_path = Path(
        os.environ.get("PGT_QUALIFICATION_PATH", "tests/release/v0.109.0-qualification.json")
    )
    contract = json.loads(qualification_path.read_text(encoding="utf-8"))
    suite = next(item for item in contract["required_suites"] if item["id"] == f"pgvector-{version}")
    cases = [case.split("::", 1) for case in suite["required_cases"]]
    binaries = sorted({binary for binary, _ in cases})
    expression = " | ".join(f"(binary(={binary}) & test(={name}))" for binary, name in cases)
    command = ["bash", "scripts/run_e2e_tests.sh", "--run-ignored", "all", "--no-tests", "fail"]
    ci_report = os.environ.get("PGT_TEST_REPORT_DIR") if os.environ.get("PGT_RELEASE_MACHINE_FORMAT") != "1" else None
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
    env["PGVECTOR_EXPECTED_VERSION"] = version
    if env.get("PGS_E2E_IMAGE", suite["e2e_image"]) != suite["e2e_image"]:
        raise ValueError("selected pgvector image does not match the declared suite")
    env["PGS_E2E_IMAGE"] = suite["e2e_image"]
    if env.get("PGT_RELEASE_CANDIDATE_COMMIT"):
        operator_root = Path(env["PGT_EXTENSION_DIR"])
        for name in ("ann_maintenance_supervisor.py", "ann_maintenance_worker.sql"):
            if not (operator_root / "scripts" / name).is_file():
                raise ValueError(f"candidate package is missing scripts/{name}")
        env["PGT_ANN_OPERATOR_ROOT"] = str(operator_root)
    result = subprocess.run(command, env=env, check=False).returncode
    if result == 0 and report_dir:
        verify_ci_invocation(
            report_dir, before, suite["required_cases"],
            env.get("PGT_TEST_REPORT_LABEL", "e2e-full"),
        )
    return result


if __name__ == "__main__":
    raise SystemExit(main())
