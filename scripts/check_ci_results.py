#!/usr/bin/env python3
"""Reject failed/cancelled jobs, skipped checks, and stale head/base evidence."""

from __future__ import annotations

import argparse
import json
import os
import re

_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def _validate_bool_output(outputs: dict, job: str, name: str, errors: list[str]) -> bool:
    value = outputs.get(name)
    if value not in {"true", "false"}:
        errors.append(f"{job}: missing/invalid {name}")
        return False
    return value == "true"


def _is_valid_sha(value: object) -> bool:
    return isinstance(value, str) and bool(_SHA_RE.fullmatch(value))


def _validate_candidate_freshness(
    outputs: dict,
    job: str,
    errors: list[str],
    *,
    draft: bool,
    event_name: str,
    expected_head_sha: str | None = None,
    expected_base_sha: str | None = None,
    current_base_sha: str | None = None,
    base_compare_status: str | None = None,
    require_freshness: bool = False,
) -> None:
    if (
        not require_freshness
        and expected_head_sha is None
        and expected_base_sha is None
        and current_base_sha is None
        and base_compare_status is None
    ):
        return

    candidate_commit = outputs.get("candidate_commit")
    if not _is_valid_sha(candidate_commit):
        errors.append(f"{job}: missing/invalid candidate_commit")
    elif expected_head_sha is not None:
        if not _is_valid_sha(expected_head_sha):
            errors.append(f"{job}: missing/invalid expected head SHA")
        elif candidate_commit != expected_head_sha:
            errors.append(
                f"{job}: stale candidate_commit ({candidate_commit} != {expected_head_sha})"
            )
    elif require_freshness:
        errors.append(f"{job}: missing expected head SHA")

    if event_name != "pull_request":
        return

    pr_draft = outputs.get("pr_draft")
    if pr_draft not in {"true", "false"}:
        errors.append(f"{job}: missing/invalid pr_draft")
    elif not draft and pr_draft == "true":
        errors.append(f"{job}: draft-only qualification cannot satisfy ready/merge verdict")
    elif draft and pr_draft != "true":
        errors.append(f"{job}: pr_draft ({pr_draft}) mismatches draft verdict context")

    base_commit = outputs.get("base_commit")
    if not _is_valid_sha(base_commit):
        errors.append(f"{job}: missing/invalid base_commit")
    elif expected_base_sha is not None:
        if not _is_valid_sha(expected_base_sha):
            errors.append(f"{job}: missing/invalid expected base SHA")
        elif base_commit != expected_base_sha:
            errors.append(
                f"{job}: stale base_commit ({base_commit} != {expected_base_sha})"
            )
    elif require_freshness:
        errors.append(f"{job}: missing expected base SHA")

    if not draft:
        if current_base_sha is not None:
            if not _is_valid_sha(current_base_sha):
                errors.append(f"{job}: missing/invalid current target base SHA")
            elif _is_valid_sha(base_commit) and base_commit != current_base_sha:
                errors.append(
                    f"{job}: stale base_commit ({base_commit} != current base {current_base_sha})"
                )
        elif require_freshness:
            errors.append(f"{job}: missing current target base SHA")

        if base_compare_status is not None:
            if base_compare_status not in {"ahead", "identical"}:
                errors.append(
                    f"{job}: candidate head is behind/diverged from current base (status={base_compare_status!r})"
                )
        elif require_freshness:
            errors.append(f"{job}: missing base-vs-head comparison status")


def check(
    needs: dict,
    *,
    draft: bool,
    event_name: str = "pull_request",
    expected_head_sha: str | None = None,
    expected_base_sha: str | None = None,
    current_base_sha: str | None = None,
    base_compare_status: str | None = None,
    require_freshness: bool = False,
) -> list[str]:
    outputs = needs.get("release-qualification-contract", {}).get("outputs", {})
    errors: list[str] = []
    _validate_candidate_freshness(
        outputs,
        "release-qualification-contract",
        errors,
        draft=draft,
        event_name=event_name,
        expected_head_sha=expected_head_sha,
        expected_base_sha=expected_base_sha,
        current_base_sha=current_base_sha,
        base_compare_status=base_compare_status,
        require_freshness=require_freshness,
    )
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


def check_pgvector(
    needs: dict,
    *,
    draft: bool,
    event_name: str = "pull_request",
    expected_head_sha: str | None = None,
    expected_base_sha: str | None = None,
    current_base_sha: str | None = None,
    base_compare_status: str | None = None,
    require_freshness: bool = False,
) -> list[str]:
    outputs = needs.get("select", {}).get("outputs", {})
    errors: list[str] = []
    _validate_candidate_freshness(
        outputs,
        "select",
        errors,
        draft=draft,
        event_name=event_name,
        expected_head_sha=expected_head_sha,
        expected_base_sha=expected_base_sha,
        current_base_sha=current_base_sha,
        base_compare_status=base_compare_status,
        require_freshness=require_freshness,
    )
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
    event_name = os.environ.get("CI_EVENT_NAME", "pull_request")
    expected_head_sha = (
        os.environ.get("CI_HEAD_SHA")
        if event_name == "pull_request"
        else os.environ.get("GITHUB_SHA")
    )
    expected_base_sha = os.environ.get("CI_BASE_SHA") if event_name == "pull_request" else None
    current_base_sha = (
        os.environ.get("CI_CURRENT_BASE_SHA")
        if event_name == "pull_request" and not draft
        else None
    )
    base_compare_status = (
        os.environ.get("CI_BASE_COMPARE_STATUS")
        if event_name == "pull_request" and not draft
        else None
    )
    require_freshness = event_name == "pull_request"
    if args.workflow == "pgvector":
        errors = check_pgvector(
            needs,
            draft=draft,
            event_name=event_name,
            expected_head_sha=expected_head_sha,
            expected_base_sha=expected_base_sha,
            current_base_sha=current_base_sha,
            base_compare_status=base_compare_status,
            require_freshness=require_freshness,
        )
    else:
        errors = check(
            needs,
            draft=draft,
            event_name=event_name,
            expected_head_sha=expected_head_sha,
            expected_base_sha=expected_base_sha,
            current_base_sha=current_base_sha,
            base_compare_status=base_compare_status,
            require_freshness=require_freshness,
        )
    for error in errors:
        print(error)
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
