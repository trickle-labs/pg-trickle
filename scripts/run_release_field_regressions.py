#!/usr/bin/env python3
"""Run the field-regression suite against the exact release-candidate image."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "tests/repro/field-regressions/run_all.sh"


def main() -> int:
    image = os.environ.get("PGS_E2E_IMAGE", "pg_trickle_release_candidate:local")
    measurement_env = os.environ.get("PGS_RELEASE_MEASUREMENT_JSON")
    if measurement_env:
        measurement_path = Path(measurement_env).resolve()
    else:
        measurement_path = (ROOT / "qualification-logs/raw/field-regressions.json").resolve()
    measurement_path.parent.mkdir(parents=True, exist_ok=True)

    artifacts_dir = measurement_path.parent / "field-regressions"
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["IMAGE"] = image
    env["FIELD_ARTIFACTS_DIR"] = str(artifacts_dir)
    env["FIELD_VARIANTS"] = "all"

    completed = subprocess.run(
        ["bash", str(RUNNER), "--variants", "all"],
        cwd=ROOT,
        env=env,
        check=False,
    )

    summary_path = artifacts_dir / "summary.json"
    summary: dict[str, object] = {}
    if summary_path.is_file():
        summary = json.loads(summary_path.read_text(encoding="utf-8"))

    cases = summary.get("cases", [])
    if not isinstance(cases, list):
        cases = []

    pg_versions = {
        case.get("meta", {}).get("postgresql_version")
        for case in cases
        if isinstance(case, dict)
        and isinstance(case.get("meta"), dict)
        and isinstance(case["meta"].get("postgresql_version"), str)
        and case["meta"].get("postgresql_version") not in {"", "?"}
    }
    postgresql_version = sorted(pg_versions)[0] if len(pg_versions) == 1 else None
    if postgresql_version:
        print(f"PGT_ACTUAL_POSTGRESQL_VERSION={postgresql_version}", flush=True)

    raw_files: list[str] = []
    if summary_path.is_file() and summary_path.is_relative_to(ROOT):
        raw_files.append(summary_path.relative_to(ROOT).as_posix())
    for case in cases:
        if not isinstance(case, dict):
            continue
        cid = case.get("case_id")
        if not isinstance(cid, str):
            continue
        for fname in ("meta.json", "correctness.txt"):
            candidate = artifacts_dir / cid / fname
            if candidate.is_file() and candidate.is_relative_to(ROOT):
                raw_files.append(candidate.relative_to(ROOT).as_posix())

    overall_status = summary.get("overall_status", "ERROR")
    overall_exit = summary.get("overall_exit_code", completed.returncode)
    all_passed = (
        completed.returncode == 0
        and overall_status == "PASS"
        and overall_exit == 0
        and bool(cases)
        and all(isinstance(c, dict) and c.get("status") == "PASS" for c in cases)
    )

    measurement = {
        "kind": "field-regressions",
        "status": "complete" if all_passed else "failed",
        "postgresql_version": postgresql_version,
        "image": image,
        "overall_status": overall_status,
        "overall_exit_code": overall_exit,
        "counts": summary.get("counts", {}),
        "cases": [
            {
                "case_id": case.get("case_id"),
                "status": case.get("status"),
                "exit_code": case.get("exit_code"),
                "duration_seconds": case.get("duration_seconds"),
                "result_line": case.get("result_line"),
                "pg_trickle_version": (case.get("meta") or {}).get("pg_trickle_version"),
                "postgresql_version": (case.get("meta") or {}).get("postgresql_version"),
                "metrics": (case.get("meta") or {}).get("metrics", {}),
            }
            for case in cases
            if isinstance(case, dict)
        ],
        "raw_evidence_files": sorted(set(raw_files)),
    }
    measurement_path.write_text(json.dumps(measurement, indent=2) + "\n", encoding="utf-8")

    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
