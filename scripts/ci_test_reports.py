#!/usr/bin/env python3
"""Immutable per-invocation test report capture and fail-closed JUnit aggregation."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent.parent
MANIFEST_SCHEMA = "pg-trickle-test-report-manifest-v1"
INVOCATION_SCHEMA = "pg-trickle-test-invocation-v1"
ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")
RUNNING_RE = re.compile(r"^\s*Running\s+(?:unittests\s+)?([^\s(]+)")
TEST_LINE_RE = re.compile(
    r"^test\s+([A-Za-z0-9_:<>./-]+)(?:\s+-\s+should\s+panic)?\s+\.\.\.\s+(ok|FAILED|ignored)(?:\s*(?:,|\()\s*(.*))?$"
)
TEST_START_RE = re.compile(
    r"^test\s+([A-Za-z0-9_:<>./-]+)(?:\s+-\s+should\s+panic)?\s+\.\.\.\s*(.*)$"
)
TEST_RESULT_RE = re.compile(
    r"^test result:\s+(ok|FAILED)\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored;\s+(\d+)\s+measured;\s+(\d+)\s+filtered out;\s+finished in\s+([0-9.]+)s"
)
RERUN_TAGS = {"flakyFailure", "flakyError", "rerunFailure", "rerunError"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _slugify(label: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", label).strip("-")
    return slug or "invocation"


def _strip_ansi(text: str) -> str:
    return ANSI_ESCAPE.sub("", text)


def _normalize_case_id(classname: str, name: str) -> str:
    binary = classname.split("::", 1)[-1] if "::" in classname else classname
    if not binary:
        return name
    return f"{binary}::{name}"


def _binary_from_running_path(path_text: str) -> str:
    if path_text == "src/lib.rs":
        return "pg_trickle::lib"
    stem = Path(path_text).stem
    return f"pg_trickle::{stem}"


def init_report_dir(
    report_dir: Path,
    *,
    commit_sha: str,
    run_id: str,
    run_attempt: str = "1",
    job_name: str = "local",
    nextest_junit: Path | None = None,
    clean: bool = False,
) -> Path:
    if clean and report_dir.exists():
        shutil.rmtree(report_dir)
    if nextest_junit is not None:
        nextest_junit.unlink(missing_ok=True)
    invocations_dir = report_dir / "invocations"
    invocations_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = report_dir / "manifest.json"
    if manifest_path.exists():
        existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        if (
            existing.get("commit_sha") != commit_sha
            or existing.get("run_id") != run_id
            or existing.get("run_attempt") != run_attempt
        ):
            raise ValueError(
                f"stale report directory {report_dir}: manifest belongs to "
                f"run={existing.get('run_id')}#{existing.get('run_attempt')} sha={existing.get('commit_sha')}"
            )
        return manifest_path
    manifest = {
        "schema": MANIFEST_SCHEMA,
        "commit_sha": commit_sha,
        "run_id": run_id,
        "run_attempt": run_attempt,
        "job_name": job_name,
        "created_at": _now_iso(),
    }
    with manifest_path.open("xb") as handle:
        handle.write((json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
    return manifest_path


def _load_manifest(report_dir: Path) -> dict[str, Any]:
    manifest_path = report_dir / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError(f"missing test report manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schema") != MANIFEST_SCHEMA:
        raise ValueError(f"invalid manifest schema in {manifest_path}: {manifest.get('schema')!r}")
    return manifest


def _allocate_immutable_paths(
    report_dir: Path, label: str, *, invocation_id: str | None = None
) -> tuple[int, str, Path, Path]:
    invocations_dir = report_dir / "invocations"
    invocations_dir.mkdir(parents=True, exist_ok=True)
    slug = _slugify(label)
    existing_seqs = [
        int(m.group(1))
        for p in invocations_dir.iterdir()
        if (m := re.match(r"^(\d+)-", p.name))
    ]
    seq = max(existing_seqs, default=0) + 1
    if invocation_id is not None:
        stem = _slugify(invocation_id)
        meta_path = invocations_dir / f"{stem}.meta.json"
        junit_path = invocations_dir / f"{stem}.junit.xml"
        if meta_path.exists() or junit_path.exists():
            raise FileExistsError(f"immutable destination already exists for invocation {invocation_id!r}")
        return seq, invocation_id, meta_path, junit_path

    uid = uuid.uuid4().hex[:8]
    inv_id = f"{seq:04d}-{slug}-{uid}"
    meta_path = invocations_dir / f"{inv_id}.meta.json"
    junit_path = invocations_dir / f"{inv_id}.junit.xml"
    return seq, inv_id, meta_path, junit_path


def parse_junit_bytes(xml_bytes: bytes) -> dict[str, Any]:
    """Parse JUnit XML and extract suites, case outcomes, and retry/rerun attempts."""
    if not xml_bytes.strip():
        raise ValueError("JUnit XML is empty")
    root = ET.fromstring(xml_bytes)
    if root.tag == "testsuite":
        suites = [root]
    elif root.tag == "testsuites":
        suites = list(root.findall("testsuite"))
    else:
        raise ValueError(f"unexpected JUnit root tag: {root.tag!r}")

    cases: list[dict[str, Any]] = []
    suite_summaries: list[dict[str, Any]] = []
    passed = 0
    failed = 0
    errors = 0
    skipped = 0
    flaky_reruns = 0

    for suite in suites:
        suite_name = suite.attrib.get("name", "unknown")
        suite_cases = list(suite.findall("testcase"))
        suite_summaries.append(
            {
                "name": suite_name,
                "tests": int(suite.attrib.get("tests", len(suite_cases))),
                "failures": int(suite.attrib.get("failures", 0)),
                "errors": int(suite.attrib.get("errors", 0)),
                "skipped": int(suite.attrib.get("skipped", 0)),
                "time": float(suite.attrib.get("time", 0.0)),
            }
        )
        for tc in suite_cases:
            classname = tc.attrib.get("classname", suite_name)
            name = tc.attrib.get("name", "")
            case_id = _normalize_case_id(classname, name)
            duration = float(tc.attrib.get("time", 0.0))
            attempts: list[str] = []
            for child in tc:
                if child.tag in RERUN_TAGS:
                    attempts.append("failed" if "Failure" in child.tag else "error")
                    flaky_reruns += 1
            if tc.find("failure") is not None:
                status = "failed"
                failed += 1
                attempts.append("failed")
            elif tc.find("error") is not None:
                status = "error"
                errors += 1
                attempts.append("error")
            elif tc.find("skipped") is not None:
                status = "skipped"
                skipped += 1
                attempts.append("skipped")
            else:
                status = "passed"
                passed += 1
                attempts.append("passed")
            cases.append(
                {
                    "id": case_id,
                    "classname": classname,
                    "name": name,
                    "status": status,
                    "time": duration,
                    "attempts": attempts,
                }
            )

    return {
        "suites": suite_summaries,
        "cases": cases,
        "counts": {
            "tests": len(cases),
            "passed": passed,
            "failed": failed,
            "errors": errors,
            "skipped": skipped,
            "flaky_reruns": flaky_reruns,
        },
    }


def parse_cargo_test_output(
    raw_output: str, *, default_binary: str = "pg_trickle::cargo_test"
) -> dict[str, Any]:
    """Parse `cargo test` output into structured suites/cases and verify summary totals."""
    text = _strip_ansi(raw_output)
    current_binary = default_binary
    pending_test: str | None = None
    cases: list[dict[str, Any]] = []
    summaries: list[tuple[str, int, int, int, float]] = []

    for raw_line in text.splitlines():
        line = raw_line.rstrip("\r")
        if match := RUNNING_RE.match(line):
            current_binary = _binary_from_running_path(match.group(1))
            pending_test = None
            continue
        if match := TEST_LINE_RE.match(line):
            name, outcome, _ = match.groups()
            status = {"ok": "passed", "FAILED": "failed", "ignored": "skipped"}[outcome]
            cases.append(
                {
                    "id": _normalize_case_id(current_binary, name),
                    "classname": current_binary,
                    "name": name,
                    "status": status,
                    "time": 0.0,
                    "attempts": [status],
                }
            )
            pending_test = None
            continue
        if pending_test is not None and line.strip() in {"ok", "FAILED", "ignored"}:
            outcome = line.strip()
            status = {"ok": "passed", "FAILED": "failed", "ignored": "skipped"}[outcome]
            cases.append(
                {
                    "id": _normalize_case_id(current_binary, pending_test),
                    "classname": current_binary,
                    "name": pending_test,
                    "status": status,
                    "time": 0.0,
                    "attempts": [status],
                }
            )
            pending_test = None
            continue
        if match := TEST_START_RE.match(line):
            # In `--nocapture` mode, `test foo ... ` can wrap onto a later `ok`/`FAILED`.
            pending_test = match.group(1)
            continue
        if match := TEST_RESULT_RE.match(line):
            verdict, p_cnt, f_cnt, i_cnt, _, _, secs = match.groups()
            summaries.append((verdict, int(p_cnt), int(f_cnt), int(i_cnt), float(secs)))
            pending_test = None

    passed = sum(1 for c in cases if c["status"] == "passed")
    failed = sum(1 for c in cases if c["status"] == "failed")
    skipped = sum(1 for c in cases if c["status"] == "skipped")
    if summaries:
        sum_passed = sum(row[1] for row in summaries)
        sum_failed = sum(row[2] for row in summaries)
        sum_ignored = sum(row[3] for row in summaries)
        if (passed, failed, skipped) != (sum_passed, sum_failed, sum_ignored):
            raise ValueError(
                f"cargo-test adapter parsed ({passed}, {failed}, {skipped}) "
                f"!= summary ({sum_passed}, {sum_failed}, {sum_ignored})"
            )
        total_time = round(sum(row[4] for row in summaries), 6)
    else:
        if cases:
            raise ValueError("cargo-test adapter found test lines without a `test result:` summary")
        total_time = 0.0

    return {
        "cases": cases,
        "total_time": total_time,
        "counts": {
            "tests": len(cases),
            "passed": passed,
            "failed": failed,
            "errors": 0,
            "skipped": skipped,
            "flaky_reruns": 0,
        },
    }


def cargo_test_to_junit_xml(
    parsed: dict[str, Any], *, suite_label: str = "cargo-test"
) -> bytes:
    cases = parsed["cases"]
    counts = parsed["counts"]
    root = ET.Element(
        "testsuites",
        {
            "name": suite_label,
            "tests": str(counts["tests"]),
            "failures": str(counts["failed"]),
            "errors": "0",
            "skipped": str(counts["skipped"]),
            "time": f"{parsed['total_time']:.3f}",
        },
    )
    by_class: dict[str, list[dict[str, Any]]] = {}
    for case in cases:
        by_class.setdefault(case["classname"], []).append(case)
    for classname, group in by_class.items():
        suite_el = ET.SubElement(
            root,
            "testsuite",
            {
                "name": classname,
                "tests": str(len(group)),
                "failures": str(sum(1 for c in group if c["status"] == "failed")),
                "errors": "0",
                "skipped": str(sum(1 for c in group if c["status"] == "skipped")),
                "time": f"{parsed['total_time'] if len(by_class) == 1 else 0.0:.3f}",
            },
        )
        for case in group:
            tc_el = ET.SubElement(
                suite_el,
                "testcase",
                {
                    "name": case["name"],
                    "classname": case["classname"],
                    "time": f"{case['time']:.3f}",
                },
            )
            if case["status"] == "failed":
                ET.SubElement(tc_el, "failure", {"message": "cargo test reported FAILED"})
            elif case["status"] == "skipped":
                ET.SubElement(tc_el, "skipped")
    ET.indent(root, space="    ")
    return b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="utf-8") + b"\n"


def _write_immutable_invocation(
    *,
    report_dir: Path,
    manifest: dict[str, Any],
    label: str,
    runner: str,
    command: list[str],
    exit_code: int,
    junit_bytes: bytes | None,
    parsed: dict[str, Any] | None,
    status: str,
    expected_targets: list[str],
    expected_cases: list[str],
    allow_zero_tests: bool,
    attempt: int,
    started_at: str,
    completed_at: str,
    error_message: str | None = None,
    invocation_id: str | None = None,
) -> Path:
    seq, inv_id, meta_path, junit_path = _allocate_immutable_paths(
        report_dir, label, invocation_id=invocation_id
    )
    junit_sha256: str | None = None
    junit_rel: str | None = None
    if junit_bytes is not None:
        with junit_path.open("xb") as handle:
            handle.write(junit_bytes)
        junit_sha256 = _sha256_bytes(junit_bytes)
        junit_rel = junit_path.name

    counts = (
        parsed["counts"]
        if parsed is not None
        else {"tests": 0, "passed": 0, "failed": 0, "errors": 0, "skipped": 0, "flaky_reruns": 0}
    )
    observed_cases = parsed["cases"] if parsed is not None else []
    observed_ids = {case["id"] for case in observed_cases}
    missing_cases = [case for case in expected_cases if case not in observed_ids]
    if missing_cases and status == "ok":
        status = "missing_expected_cases"
        error_message = f"missing expected cases: {missing_cases}"

    record = {
        "schema": INVOCATION_SCHEMA,
        "invocation_id": inv_id,
        "seq": seq,
        "label": label,
        "runner": runner,
        "run_id": manifest["run_id"],
        "run_attempt": manifest["run_attempt"],
        "commit_sha": manifest["commit_sha"],
        "job_name": manifest["job_name"],
        "command": command,
        "exit_code": exit_code,
        "status": status,
        "error": error_message,
        "expected_targets": expected_targets,
        "expected_cases": expected_cases,
        "missing_expected_cases": missing_cases,
        "allow_zero_tests": allow_zero_tests,
        "attempt": attempt,
        "junit_file": junit_rel,
        "junit_sha256": junit_sha256,
        "counts": counts,
        "observed_cases": observed_cases,
        "started_at": started_at,
        "completed_at": completed_at,
    }
    with meta_path.open("xb") as handle:
        handle.write((json.dumps(record, indent=2) + "\n").encode("utf-8"))
    return status


def run_nextest_invocation(
    *,
    report_dir: Path,
    label: str,
    command: list[str],
    nextest_junit: Path,
    expected_targets: list[str] | None = None,
    expected_cases: list[str] | None = None,
    allow_zero_tests: bool = False,
    attempt: int = 1,
    invocation_id: str | None = None,
) -> int:
    manifest = _load_manifest(report_dir)
    # Remove any prior or cached JUnit file before execution so stale results
    # cannot survive if the nextest run aborts before writing a report.
    nextest_junit.unlink(missing_ok=True)
    started_at = _now_iso()
    proc = subprocess.run(command, check=False)
    completed_at = _now_iso()

    junit_bytes: bytes | None = None
    parsed: dict[str, Any] | None = None
    status = "ok"
    error_message: str | None = None
    if not nextest_junit.is_file():
        status = "missing_report"
        error_message = f"nextest did not produce {nextest_junit}"
    else:
        try:
            junit_bytes = nextest_junit.read_bytes()
            parsed = parse_junit_bytes(junit_bytes)
        except (OSError, ValueError, ET.ParseError) as exc:
            status = "invalid_report"
            error_message = str(exc)
        finally:
            nextest_junit.unlink(missing_ok=True)

    status = _write_immutable_invocation(
        report_dir=report_dir,
        manifest=manifest,
        label=label,
        runner="nextest",
        command=command,
        exit_code=proc.returncode,
        junit_bytes=junit_bytes,
        parsed=parsed,
        status=status,
        expected_targets=expected_targets or [],
        expected_cases=expected_cases or [],
        allow_zero_tests=allow_zero_tests,
        attempt=attempt,
        started_at=started_at,
        completed_at=completed_at,
        error_message=error_message,
        invocation_id=invocation_id,
    )
    if proc.returncode != 0:
        return proc.returncode
    return 1 if status != "ok" else 0


def run_cargo_test_invocation(
    *,
    report_dir: Path,
    label: str,
    command: list[str],
    default_binary: str = "pg_trickle::lib",
    expected_targets: list[str] | None = None,
    expected_cases: list[str] | None = None,
    allow_zero_tests: bool = False,
    attempt: int = 1,
    invocation_id: str | None = None,
) -> int:
    manifest = _load_manifest(report_dir)
    started_at = _now_iso()
    output_chunks: list[str] = []
    with subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
    ) as proc:
        assert proc.stdout is not None
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            output_chunks.append(line)
        returncode = proc.wait()
    completed_at = _now_iso()

    raw_output = "".join(output_chunks)
    junit_bytes: bytes | None = None
    parsed: dict[str, Any] | None = None
    status = "ok"
    error_message: str | None = None
    try:
        parsed = parse_cargo_test_output(raw_output, default_binary=default_binary)
        junit_bytes = cargo_test_to_junit_xml(parsed, suite_label=label)
    except ValueError as exc:
        status = "invalid_report"
        error_message = str(exc)

    status = _write_immutable_invocation(
        report_dir=report_dir,
        manifest=manifest,
        label=label,
        runner="cargo-test",
        command=command,
        exit_code=returncode,
        junit_bytes=junit_bytes,
        parsed=parsed,
        status=status,
        expected_targets=expected_targets or [],
        expected_cases=expected_cases or [],
        allow_zero_tests=allow_zero_tests,
        attempt=attempt,
        started_at=started_at,
        completed_at=completed_at,
        error_message=error_message,
        invocation_id=invocation_id,
    )
    if returncode != 0:
        return returncode
    return 1 if status != "ok" else 0


def aggregate_reports(
    report_dir: Path,
    *,
    output_junit: Path,
    summary_json: Path | None = None,
    expected_commit: str | None = None,
    expected_run_id: str | None = None,
    expected_run_attempt: str | None = None,
    require_labels: list[str] | None = None,
    require_targets: list[str] | None = None,
    require_cases: list[str] | None = None,
    require_passed_cases: list[str] | None = None,
    expected_invocations: int | None = None,
    expected_tests: int | None = None,
) -> dict[str, Any]:
    """Validate all immutable invocation reports and emit a single aggregated JUnit + JSON summary."""
    errors: list[str] = []
    manifest = _load_manifest(report_dir)
    if expected_commit and manifest.get("commit_sha") != expected_commit:
        errors.append(
            f"stale manifest commit {manifest.get('commit_sha')!r} != expected {expected_commit!r}"
        )
    if expected_run_id and manifest.get("run_id") != expected_run_id:
        errors.append(
            f"stale manifest run_id {manifest.get('run_id')!r} != expected {expected_run_id!r}"
        )
    if expected_run_attempt and manifest.get("run_attempt") != expected_run_attempt:
        errors.append(
            f"stale manifest run_attempt {manifest.get('run_attempt')!r} != expected {expected_run_attempt!r}"
        )

    invocations_dir = report_dir / "invocations"
    if not invocations_dir.is_dir():
        raise ValueError(f"missing invocations directory: {invocations_dir}")

    meta_paths = sorted(invocations_dir.glob("*.meta.json"))
    xml_files = {p.name for p in invocations_dir.glob("*.junit.xml")}
    if expected_invocations is not None and len(meta_paths) != expected_invocations:
        errors.append(
            f"invocation count {len(meta_paths)} != expected {expected_invocations}"
        )
    if not meta_paths:
        errors.append("no test invocation reports recorded")

    seen_ids: set[str] = set()
    seen_seqs: set[int] = set()
    referenced_xmls: set[str] = set()
    seen_labels: set[str] = set()
    observed_targets: set[str] = set()
    observed_cases: set[str] = set()
    passed_cases: set[str] = set()
    total_tests = 0
    total_passed = 0
    total_failed = 0
    total_errors = 0
    total_skipped = 0
    total_reruns = 0
    total_time = 0.0
    failed_cases: list[dict[str, Any]] = []
    retried_cases: list[dict[str, Any]] = []
    invocation_summaries: list[dict[str, Any]] = []

    aggregated_root = ET.Element("testsuites", {"name": "ci-aggregated"})

    for meta_path in meta_paths:
        record = json.loads(meta_path.read_text(encoding="utf-8"))
        if record.get("schema") != INVOCATION_SCHEMA:
            errors.append(f"{meta_path.name}: invalid invocation schema {record.get('schema')!r}")
            continue
        inv_id = str(record.get("invocation_id", ""))
        seq = record.get("seq")
        if inv_id in seen_ids:
            errors.append(f"duplicate invocation_id {inv_id!r}")
            continue
        seen_ids.add(inv_id)
        if seq in seen_seqs:
            errors.append(f"duplicate invocation sequence {seq!r}")
            continue
        seen_seqs.add(seq)

        for field, expected in (
            ("commit_sha", manifest["commit_sha"]),
            ("run_id", manifest["run_id"]),
            ("run_attempt", manifest["run_attempt"]),
        ):
            if record.get(field) != expected:
                errors.append(
                    f"{inv_id}: stale/mismatched {field}={record.get(field)!r} (manifest={expected!r})"
                )

        label = str(record.get("label", ""))
        seen_labels.add(label)
        status = record.get("status")
        exit_code = record.get("exit_code")
        junit_file = record.get("junit_file")
        if status != "ok":
            errors.append(f"{inv_id}: invocation report status={status!r} ({record.get('error')})")
        if not junit_file:
            errors.append(f"{inv_id}: missing JUnit report file")
            continue
        if junit_file in referenced_xmls:
            errors.append(f"duplicate JUnit reference {junit_file!r}")
            continue
        referenced_xmls.add(junit_file)

        xml_path = invocations_dir / junit_file
        if not xml_path.is_file():
            errors.append(f"{inv_id}: referenced JUnit file missing: {junit_file}")
            continue
        xml_bytes = xml_path.read_bytes()
        actual_sha = _sha256_bytes(xml_bytes)
        if actual_sha != record.get("junit_sha256"):
            errors.append(f"{inv_id}: JUnit SHA-256 mismatch (file tampered or overwritten)")
            continue

        parsed = parse_junit_bytes(xml_bytes)
        counts = parsed["counts"]
        if counts != record.get("counts"):
            errors.append(f"{inv_id}: JUnit counts {counts} differ from metadata {record.get('counts')}")
        if counts["tests"] == 0 and not record.get("allow_zero_tests"):
            errors.append(f"{inv_id}: zero tests executed")
        if exit_code == 0 and (counts["failed"] > 0 or counts["errors"] > 0):
            errors.append(f"{inv_id}: exit_code=0 despite {counts['failed']} failures / {counts['errors']} errors")
        if exit_code != 0 and counts["failed"] == 0 and counts["errors"] == 0:
            errors.append(f"{inv_id}: nonzero exit_code={exit_code} with zero JUnit failures")

        intra_seen: set[str] = set()
        for case in parsed["cases"]:
            if case["id"] in intra_seen:
                errors.append(f"{inv_id}: duplicate test case {case['id']!r} inside one invocation")
            intra_seen.add(case["id"])
            observed_cases.add(case["id"])
            if case["status"] == "passed":
                passed_cases.add(case["id"])
            if "::" in case["id"]:
                observed_targets.add(case["id"].split("::", 1)[0])
            if case["status"] in {"failed", "error"}:
                failed_cases.append({"invocation_id": inv_id, "label": label, **case})
            if len(case["attempts"]) > 1:
                retried_cases.append({"invocation_id": inv_id, "label": label, **case})

        for exp_case in record.get("expected_cases", []):
            if exp_case not in intra_seen:
                errors.append(f"{inv_id}: missing expected case {exp_case!r}")

        total_tests += counts["tests"]
        total_passed += counts["passed"]
        total_failed += counts["failed"]
        total_errors += counts["errors"]
        total_skipped += counts["skipped"]
        total_reruns += counts["flaky_reruns"]

        xml_root = ET.fromstring(xml_bytes)
        suites = [xml_root] if xml_root.tag == "testsuite" else list(xml_root.findall("testsuite"))
        for suite in suites:
            suite_time = float(suite.attrib.get("time", 0.0))
            total_time += suite_time
            orig_name = suite.attrib.get("name", "suite")
            suite.attrib["name"] = f"[{seq:04d}:{label}] {orig_name}"
            aggregated_root.append(suite)

        invocation_summaries.append(
            {
                "invocation_id": inv_id,
                "seq": seq,
                "label": label,
                "runner": record.get("runner"),
                "attempt": record.get("attempt"),
                "exit_code": exit_code,
                **counts,
            }
        )

    orphan_xmls = sorted(xml_files - referenced_xmls)
    if orphan_xmls:
        errors.append(f"unaccounted orphan JUnit files: {orphan_xmls}")

    for label in require_labels or []:
        if label not in seen_labels:
            errors.append(f"missing required invocation label: {label!r}")
    for target in require_targets or []:
        if target not in observed_targets:
            errors.append(f"missing required test target: {target!r}")
    for case_id in require_cases or []:
        if case_id not in observed_cases:
            errors.append(f"missing required test case: {case_id!r}")
    for case_id in require_passed_cases or []:
        if case_id not in passed_cases:
            errors.append(f"required test case did not pass: {case_id!r}")
    if expected_tests is not None and total_tests != expected_tests:
        errors.append(f"test count {total_tests} != expected {expected_tests}")

    aggregated_root.attrib.update(
        {
            "tests": str(total_tests),
            "failures": str(total_failed),
            "errors": str(total_errors),
            "skipped": str(total_skipped),
            "time": f"{total_time:.3f}",
        }
    )
    output_junit.parent.mkdir(parents=True, exist_ok=True)
    ET.indent(aggregated_root, space="    ")
    xml_out = b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(aggregated_root, encoding="utf-8") + b"\n"
    output_junit.write_bytes(xml_out)

    tests_ok = (total_failed == 0 and total_errors == 0 and all(inv["exit_code"] == 0 for inv in invocation_summaries))
    verdict = "passed" if (not errors and tests_ok) else "failed"
    summary = {
        "schema": "pg-trickle-aggregated-test-summary-v1",
        "verdict": verdict,
        "commit_sha": manifest["commit_sha"],
        "run_id": manifest["run_id"],
        "run_attempt": manifest["run_attempt"],
        "job_name": manifest["job_name"],
        "invocations": len(invocation_summaries),
        "counts": {
            "tests": total_tests,
            "passed": total_passed,
            "failed": total_failed,
            "errors": total_errors,
            "skipped": total_skipped,
            "flaky_reruns": total_reruns,
        },
        "errors": errors,
        "failed_cases": failed_cases,
        "retried_cases": retried_cases,
        "per_invocation": invocation_summaries,
        "output_junit": str(output_junit),
    }
    if summary_json is not None:
        summary_json.parent.mkdir(parents=True, exist_ok=True)
        summary_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_init = sub.add_parser("init")
    p_init.add_argument("--dir", type=Path, required=True)
    p_init.add_argument("--commit", default=os.environ.get("GITHUB_SHA", "local"))
    p_init.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID", "local"))
    p_init.add_argument("--run-attempt", default=os.environ.get("GITHUB_RUN_ATTEMPT", "1"))
    p_init.add_argument("--job", default=os.environ.get("GITHUB_JOB", "local"))
    p_init.add_argument("--nextest-junit", type=Path)
    p_init.add_argument("--clean", action="store_true")

    for name in ("exec-nextest", "exec-cargo-test"):
        p_exec = sub.add_parser(name)
        p_exec.add_argument("--dir", type=Path, required=True)
        p_exec.add_argument("--label", required=True)
        p_exec.add_argument("--target", action="append", default=[])
        p_exec.add_argument("--expected-case", action="append", default=[])
        p_exec.add_argument("--allow-zero-tests", action="store_true")
        p_exec.add_argument("--attempt", type=int, default=1)
        p_exec.add_argument("--invocation-id")
        if name == "exec-nextest":
            p_exec.add_argument(
                "--nextest-junit",
                type=Path,
                default=ROOT / f"target/nextest/{os.environ.get('NEXTEST_PROFILE', 'ci')}/junit.xml",
            )
        else:
            p_exec.add_argument("--default-binary", default="pg_trickle::lib")
        p_exec.add_argument("command", nargs=argparse.REMAINDER)

    p_agg = sub.add_parser("aggregate")
    p_agg.add_argument("--dir", type=Path, required=True)
    p_agg.add_argument("--output", type=Path, required=True)
    p_agg.add_argument("--summary-json", type=Path)
    p_agg.add_argument("--expected-commit")
    p_agg.add_argument("--expected-run-id")
    p_agg.add_argument("--expected-run-attempt")
    p_agg.add_argument("--require-label", action="append", default=[])
    p_agg.add_argument("--require-target", action="append", default=[])
    p_agg.add_argument("--require-case", action="append", default=[])
    p_agg.add_argument("--require-passed-case", action="append", default=[])
    p_agg.add_argument("--expected-invocations", type=int)
    p_agg.add_argument("--expected-tests", type=int)

    args = parser.parse_args()
    if args.subcommand == "init":
        path = init_report_dir(
            args.dir,
            commit_sha=args.commit,
            run_id=args.run_id,
            run_attempt=args.run_attempt,
            job_name=args.job,
            nextest_junit=args.nextest_junit,
            clean=args.clean,
        )
        print(f"Initialized immutable test report directory: {path}")
        return 0

    if args.subcommand in ("exec-nextest", "exec-cargo-test"):
        cmd = list(args.command)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if not cmd:
            parser.error("missing command after `--`")
        if args.subcommand == "exec-nextest":
            return run_nextest_invocation(
                report_dir=args.dir,
                label=args.label,
                command=cmd,
                nextest_junit=args.nextest_junit,
                expected_targets=args.target,
                expected_cases=args.expected_case,
                allow_zero_tests=args.allow_zero_tests,
                attempt=args.attempt,
                invocation_id=args.invocation_id,
            )
        return run_cargo_test_invocation(
            report_dir=args.dir,
            label=args.label,
            command=cmd,
            default_binary=args.default_binary,
            expected_targets=args.target,
            expected_cases=args.expected_case,
            allow_zero_tests=args.allow_zero_tests,
            attempt=args.attempt,
            invocation_id=args.invocation_id,
        )

    summary = aggregate_reports(
        args.dir,
        output_junit=args.output,
        summary_json=args.summary_json,
        expected_commit=args.expected_commit,
        expected_run_id=args.expected_run_id,
        expected_run_attempt=args.expected_run_attempt,
        require_labels=args.require_label,
        require_targets=args.require_target,
        require_cases=args.require_case,
        require_passed_cases=args.require_passed_case,
        expected_invocations=args.expected_invocations,
        expected_tests=args.expected_tests,
    )
    print(json.dumps(summary, indent=2))
    if summary["errors"]:
        return 2
    return 0 if summary["verdict"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
