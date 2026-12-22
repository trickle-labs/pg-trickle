#!/usr/bin/env python3
"""Select cheap PR validation only while the server enforces queue qualification."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

REPOSITORY = "trickle-labs/pg-trickle"
RULESET_ID = 13289237
REQUIRED_CHECKS = {"PR correctness", "pgvector compatibility verdict"}
ACTIONS_APP_ID = 15368


def can_defer(ruleset: object) -> bool:
    """Only the known active default-branch ruleset can authorize deferral."""
    if not isinstance(ruleset, dict):
        return False
    if (
        ruleset.get("id") != RULESET_ID
        or ruleset.get("source") != REPOSITORY
        or ruleset.get("target") != "branch"
        or ruleset.get("source_type") != "Repository"
        or ruleset.get("enforcement") != "active"
        or ruleset.get("conditions") != {"ref_name": {"include": ["~DEFAULT_BRANCH"], "exclude": []}}
        # GitHub omits bypass_actors for callers without write access. The
        # operator must maintain the no-bypass invariant; reject visible bypasses.
        or ruleset.get("bypass_actors", []) != []
    ):
        return False
    rules = ruleset.get("rules")
    if not isinstance(rules, list) or any(not isinstance(rule, dict) for rule in rules):
        return False
    by_type = {rule.get("type"): rule for rule in rules if isinstance(rule.get("type"), str)}
    queue = by_type.get("merge_queue", {}).get("parameters")
    status = by_type.get("required_status_checks", {}).get("parameters")
    if not isinstance(queue, dict) or not isinstance(status, dict):
        return False
    if queue.get("merge_method") != "SQUASH" or queue.get("grouping_strategy") != "ALLGREEN":
        return False
    checks = status.get("required_status_checks")
    if not isinstance(checks, list) or any(not isinstance(check, dict) for check in checks):
        return False
    return (
        REQUIRED_CHECKS <= {check.get("context") for check in checks
                            if check.get("integration_id") == ACTIONS_APP_ID
                            and isinstance(check.get("context"), str)}
        and {"pull_request", "required_linear_history", "non_fast_forward", "deletion"} <= by_type.keys()
    )


def should_defer(env: dict[str, str]) -> bool:
    # Policy-changing PRs, incomplete diffs, other branches and all group,
    # scheduled/manual and push events retain the existing full selection.
    if (
        env.get("GITHUB_EVENT_NAME") != "pull_request"
        or env.get("GITHUB_REPOSITORY") != REPOSITORY
        or env.get("GITHUB_BASE_REF") != "main"
        or env.get("QUEUE_POLICY_CHANGED") != "false"
    ):
        return False
    try:
        if not 1 <= int(env.get("PR_CHANGED_FILES", "")) <= 2500:
            return False
        request = urllib.request.Request(
            f"https://api.github.com/repos/{REPOSITORY}/rulesets/{RULESET_ID}",
            headers={"Accept": "application/vnd.github+json", "User-Agent": "pg-trickle-ci",
                     "X-GitHub-Api-Version": "2022-11-28"},
        )
        # The workflow token is read-only; use it to avoid unauthenticated
        # public API rate limits. Never use a privileged PAT.
        if env.get("GH_TOKEN"):
            request.add_header("Authorization", f"Bearer {env['GH_TOKEN']}")
        with urllib.request.urlopen(request, timeout=10) as response:
            return can_defer(json.load(response))
    except (OSError, ValueError, TypeError, urllib.error.URLError):
        # Governance API outage must not fail an otherwise valid PR or skip tests.
        return False


def main() -> None:
    defer = should_defer(dict(os.environ))
    value = str(defer).lower()
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        output.write(f"defer={value}\n")
    print(f"Defer expensive PR jobs to mandatory merge queue: {value}")


if __name__ == "__main__":
    main()
