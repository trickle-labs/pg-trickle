#!/usr/bin/env python3
"""Reject incomplete qualification and mismatched immutable event provenance."""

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


def _defer_to_queue(outputs: dict, job: str, event_name: str, errors: list[str]) -> bool:
    deferred = _validate_bool_output(outputs, job, "defer_to_queue", errors)
    if deferred and event_name != "pull_request":
        errors.append(f"{job}: only pull_request may defer qualification to merge queue")
        return False
    return deferred


def _routine_merge(outputs: dict, job: str, event_name: str, errors: list[str]) -> bool:
    routine = _validate_bool_output(outputs, job, "routine_merge", errors)
    if routine and event_name != "merge_group":
        errors.append(f"{job}: only merge_group may use routine qualification")
        return False
    return routine


def validate_plan(outputs: dict, event: str, vector: bool) -> list[str]:
    plan = outputs.get("merge_plan")
    if plan == "full":
        return []
    if not isinstance(plan, str) or event != "merge_group":
        return ["missing or invalid merge_plan for event"]
    if vector:
        return [] if plan == "bounded" else ["invalid pgvector merge_plan"]
    from ci_merge_plan import EXTRA
    groups = plan.split(",")
    if (groups != sorted(set(groups)) or not set(groups) <= EXTRA.keys()
            or ("cycle" in groups and len(groups) > 1)
            or outputs.get("runtime") != "true" or outputs.get("routine_merge") != "false"):
        return ["invalid sensitive merge_plan"]
    return []


def _is_valid_sha(value: object) -> bool:
    return isinstance(value, str) and bool(_SHA_RE.fullmatch(value))


def _validate_candidate_provenance(
    outputs: dict,
    job: str,
    errors: list[str],
    *,
    draft: bool,
    event_name: str,
    expected_head_sha: str | None = None,
    expected_base_sha: str | None = None,
    expected_workflow_sha: str | None = None,
    require_provenance: bool = False,
) -> None:
    if (
        not require_provenance
        and expected_head_sha is None
        and expected_base_sha is None
        and expected_workflow_sha is None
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
    elif require_provenance:
        errors.append(f"{job}: missing expected head SHA")

    if require_provenance or expected_workflow_sha is not None:
        if outputs.get("qualification_event") != event_name:
            errors.append(f"{job}: mismatched qualification_event")
        workflow_commit = outputs.get("workflow_commit")
        if not _is_valid_sha(expected_workflow_sha):
            errors.append(f"{job}: missing/invalid expected workflow SHA")
        elif workflow_commit != expected_workflow_sha:
            errors.append(f"{job}: mismatched workflow_commit")
        if event_name == "merge_group" and expected_head_sha != expected_workflow_sha:
            errors.append(f"{job}: merge-group head differs from workflow SHA")

    if event_name not in {"pull_request", "merge_group"}:
        return
    if event_name == "merge_group" and draft:
        errors.append(f"{job}: merge-group qualification cannot be draft")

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
    elif require_provenance:
        errors.append(f"{job}: missing expected base SHA")

    # A PR result describes its event snapshot. GitHub's strict required
    # checks (fallback) or merge queue (integration) enforce merge freshness.
    # A later branch-tip lookup cannot prove what was actually tested.


def check(
    needs: dict,
    *,
    draft: bool,
    event_name: str = "pull_request",
    expected_head_sha: str | None = None,
    expected_base_sha: str | None = None,
    expected_workflow_sha: str | None = None,
    require_provenance: bool = False,
) -> list[str]:
    outputs = needs.get("release-qualification-contract", {}).get("outputs", {})
    errors: list[str] = []
    _validate_candidate_provenance(
        outputs,
        "release-qualification-contract",
        errors,
        draft=draft,
        event_name=event_name,
        expected_head_sha=expected_head_sha,
        expected_base_sha=expected_base_sha,
        expected_workflow_sha=expected_workflow_sha,
        require_provenance=require_provenance,
    )
    if event_name == "merge_group" and outputs.get("runtime") == "false":
        for name in ("shipping", "published_upgrade", "windows_compile",
                     "unsafe_boundary_changed", "failure_recovery_changed",
                     "production_recovery_changed", "intersect_mutants"):
            _validate_bool_output(outputs, "release-qualification-contract", name, errors)
    if outputs.get("runtime") not in {"true", "false"}:
        errors.append("release-qualification-contract: missing/invalid runtime selection")
    runtime = outputs.get("runtime") == "true"
    deferred = _defer_to_queue(outputs, "release-qualification-contract", event_name, errors)
    routine = _routine_merge(outputs, "release-qualification-contract", event_name, errors)
    ready = runtime and not draft and not deferred
    required = {"release-qualification-contract"}
    if runtime:
        required.add("unit-tests")
        if not deferred:
            required.add("integration-tests")
    if runtime and not draft:
        for name in (
            "unsafe_boundary_changed",
            "failure_recovery_changed",
            "production_recovery_changed",
            "intersect_mutants",
            "published_upgrade",
            "windows_compile",
        ):
            _validate_bool_output(outputs, "release-qualification-contract", name, errors)
    if routine and any(outputs.get(flag) == "true" for flag in (
        "unsafe_boundary_changed", "failure_recovery_changed",
        "production_recovery_changed", "intersect_mutants",
    )):
        errors.append("release-qualification-contract: routine group selected sensitive runtime paths")
        routine = False
    if ready:
        required.update({
            "light-e2e-package",
            "light-e2e-tests",
            "lsn-candidate-runtime",
        })
        if not routine:
            required.update({
                "release-evidence-runtime",
                "e2e-sensitive-gate",
                "phase0-sensitive-qualification",
            })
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
        if not deferred and (outputs.get("shipping") == "true" or shipping_upgrade):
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
    expected_workflow_sha: str | None = None,
    require_provenance: bool = False,
) -> list[str]:
    outputs = needs.get("select", {}).get("outputs", {})
    errors: list[str] = []
    _validate_candidate_provenance(
        outputs,
        "select",
        errors,
        draft=draft,
        event_name=event_name,
        expected_head_sha=expected_head_sha,
        expected_base_sha=expected_base_sha,
        expected_workflow_sha=expected_workflow_sha,
        require_provenance=require_provenance,
    )
    shared = _validate_bool_output(outputs, "select", "pgvector_shared", errors)
    direct = _validate_bool_output(outputs, "select", "pgvector_direct", errors)
    deferred = _defer_to_queue(outputs, "select", event_name, errors)
    routine = _routine_merge(outputs, "select", event_name, errors)
    expected_matrix = ["1.0.0"] if routine and not direct else ["0.8.7", "1.0.0"]
    try:
        selected_matrix = json.loads(outputs.get("pgvector_matrix", ""))
    except (ValueError, TypeError):
        selected_matrix = None
    if selected_matrix != expected_matrix:
        errors.append("select: missing/invalid pgvector_matrix for qualification tier")
    required = {"select"}
    if event_name in {"schedule", "workflow_dispatch"} or (not draft and not deferred and (shared or direct)):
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
    event_name = os.environ.get("CI_EVENT_NAME", "")
    if event_name not in {"pull_request", "merge_group", "push", "schedule", "workflow_dispatch"}:
        parser.error(f"unsupported qualification event: {event_name}")
    if os.environ.get("CI_DRAFT") not in {"true", "false"}:
        parser.error("missing/invalid CI_DRAFT")
    expected_workflow_sha = os.environ.get("GITHUB_SHA")
    expected_head_sha = (
        os.environ.get("CI_HEAD_SHA")
        if event_name in {"pull_request", "merge_group"}
        else expected_workflow_sha
    )
    expected_base_sha = (
        os.environ.get("CI_BASE_SHA")
        if event_name in {"pull_request", "merge_group"}
        else None
    )
    verdict = check_pgvector if args.workflow == "pgvector" else check
    errors = verdict(
        needs,
        draft=draft,
        event_name=event_name,
        expected_head_sha=expected_head_sha,
        expected_base_sha=expected_base_sha,
        expected_workflow_sha=expected_workflow_sha,
        require_provenance=True,
    )
    selector = "select" if args.workflow == "pgvector" else "release-qualification-contract"
    outputs = needs.get(selector, {}).get("outputs", {})
    errors.extend(validate_plan(outputs, event_name, args.workflow == "pgvector"))
    for error in errors:
        print(error)
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
