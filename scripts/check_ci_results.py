#!/usr/bin/env python3
"""Reject failed/cancelled jobs and skipped checks selected for this PR."""

from __future__ import annotations

import argparse
import json
import os


def _validate_bool_output(outputs: dict, job: str, name: str, errors: list[str]) -> bool:
    value = outputs.get(name)
    if value not in {"true", "false"}:
        errors.append(f"{job}: missing/invalid {name}")
        return False
    return value == "true"


def check(needs: dict, *, draft: bool) -> list[str]:
    outputs = needs.get("release-qualification-contract", {}).get("outputs", {})
    errors: list[str] = []
    if outputs.get("runtime") not in {"true", "false"}:
        errors.append("release-qualification-contract: missing/invalid runtime selection")
    runtime = outputs.get("runtime") == "true"
    ready = runtime and not draft
    required = {"release-qualification-contract"}
    if runtime:
        required.update({"unit-tests", "integration-tests"})
    if ready:
        required.update({
            "light-e2e-package",
            "light-e2e-tests",
            "release-evidence-runtime",
            "lsn-candidate-runtime",
            "e2e-sensitive-gate",
            "phase0-sensitive-qualification",
        })
        for name in (
            "unsafe_boundary_changed",
            "failure_recovery_changed",
            "production_recovery_changed",
            "intersect_mutants",
            "published_upgrade",
            "windows_compile",
        ):
            _validate_bool_output(outputs, "release-qualification-contract", name, errors)
        if outputs.get("windows_compile") == "true":
            required.add("windows-compile-gate")
        if outputs.get("unsafe_boundary_changed") == "true":
            required.add("unsafe-boundary-asan")
        if outputs.get("production_recovery_changed") == "true":
            required.add("production-recovery-qualification")
        if outputs.get("intersect_mutants") == "true":
            required.add("intersect-semantic-mutants")
    if not draft:
        shipping_upgrade = _validate_bool_output(
            outputs, "release-qualification-contract", "shipping_upgrade", errors
        )
        if outputs.get("shipping") == "true" or shipping_upgrade:
            required.add("shipping-image-upgrade")
    for name in sorted(required | needs.keys()):
        result = needs.get(name, {}).get("result", "missing")
        if result in {"failure", "cancelled"} or (name in required and result != "success"):
            errors.append(f"{name}: {result}")
    return errors


def check_pgvector(needs: dict, *, draft: bool, event_name: str = "pull_request") -> list[str]:
    outputs = needs.get("select", {}).get("outputs", {})
    errors: list[str] = []
    shared = _validate_bool_output(outputs, "select", "pgvector_shared", errors)
    direct = _validate_bool_output(outputs, "select", "pgvector_direct", errors)
    required = {"select"}
    if event_name in {"schedule", "workflow_dispatch"} or (not draft and (shared or direct)):
        required.update({"package-extension", "installed-extension"})
    for name in sorted(required | needs.keys()):
        result = needs.get(name, {}).get("result", "missing")
        if result in {"failure", "cancelled"} or (name in required and result != "success"):
            errors.append(f"{name}: {result}")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workflow", choices=("ci", "pgvector"), default="ci")
    args = parser.parse_args()
    needs = json.loads(os.environ["CI_NEEDS"])
    draft = os.environ.get("CI_DRAFT", "false") == "true"
    if args.workflow == "pgvector":
        event_name = os.environ.get("CI_EVENT_NAME", "pull_request")
        errors = check_pgvector(needs, draft=draft, event_name=event_name)
    else:
        errors = check(needs, draft=draft)
    for error in errors:
        print(error)
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
