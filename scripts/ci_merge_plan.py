"""Classify the exact queue diff. Default to observation and the existing gates."""

from __future__ import annotations

import json
import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# Existing full-suite binaries only. Keep both serial shards, atomicity,
# stream-owner RLS, durability and permanent regressions in every reduced plan.
CORE = """
correctness_gate fuse refresh_atomicity failure_recovery lsn_contract safety
v0878_security v08710_security v08711_snapshot_security v08712_publication_security
rls_wal wal_receipt_recovery v043 ownership snapshot_consistency
dvm_corpus dvm_negative_control dvm_semantic_mutant sensitivity_baseline
keyless_duplicate window_state_recovery stmt_cdc dag_operations dag_concurrent
monitoring dvm_failpoint shadow_primitives unsafe_boundary
"""
EXTRA = {
    "cycle": "upgrade pg_dump preflight v104_conformance v108_conformance",
    "scheduler": """scheduler tier_scheduler mixed_scheduling bgworker bootstrap_gating
        polling_baseline watermark_gating wake drain_mode dag_autorefresh mixed_mode_dag
        multi_cycle_dag predictive_cost quota concurrent long_txn_visibility""",
    "cdc": """cdc wal_cdc shared_buffer cleanup_chaos publication_crash_recovery
        v107_wal_transition long_txn_visibility concurrent replica_guard
        user_trigger outbox scheduler bgworker polling_baseline""",
    "dvm": """dvm_metamorphic dvm_strategy dvm_shrink differential_bound ivm ivm_enr
        property_zset property_snapshot property_dag property_circular set_operation
        full_join_aggregate sum_case_differential v107_operator_route keyless
        cascade_regression ec01_property circular multi_cycle graph_keyless_snapshot
        row_id_v2 partition columnar_tracking output_delta_qualification_disabled""",
    "shadow": """shadow_full shadow_lifecycle long_txn_visibility repair
        publication_crash_recovery concurrent scheduler""",
    "security": """v1150_maintain_grantee_refresh pgvector_hybrid pgvector_revision
        publication_crash_recovery replica_guard user_trigger quota""",
    "vector": "pgvector pgvector_hybrid pgvector_revision full_join_aggregate",
}
# Anchor all source patterns. New files, renames and unreviewed modules fall back.
MODULES = {
    "scheduler": r"(scheduler/(controller|cost|dispatch|mod|scheduler_loop|tenancy|tier|watermark)|config/scheduler)",
    "cdc": r"(cdc/(buffer|compact|mod|polling|rebuild|triggers|window)|wal_decoder)",
    "dvm": r"dvm/operators/(anti_join|distinct|except|filter|full_join|intersect|join|join_common|outer_join|project|semi_join|union_all|window)",
    "shadow": r"refresh/shadow_(build|catchup|cutover|eligibility|lifecycle)",
    "security": r"api/security_context",
    "vector": r"(api/(ann_maintenance|centroid_stage)|dvm/centroid_numerics|refresh/centroid_cost)",
}


def selected_targets(full, plan):
    if plan == "full":
        return full
    groups = plan.split(",")
    if groups != sorted(set(groups)) or not set(groups) <= EXTRA.keys():
        raise ValueError("invalid merge plan")
    names = CORE + " " + " ".join(EXTRA[key] for key in groups)
    required = {"e2e_" + name + "_tests" for name in names.split()}
    if not required <= set(full):
        raise ValueError(f"missing merge targets: {sorted(required - set(full))}")
    return [name for name in full if name in required]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, timeout=40)


def version_cycle(paths, read):
    """Recognize a new empty migration, identical catalog and mechanical edits."""
    def version(side):
        data = read(side, "Cargo.toml")
        return re.search(r'^version = "(\d+\.\d+\.\d+)"$', data, re.M)[1]

    old, new = version("base"), version("head")
    if tuple(map(int, new.split("."))) <= tuple(map(int, old.split("."))):
        return False
    archive = f"sql/archive/pg_trickle--{new}.sql"
    migration = f"sql/pg_trickle--{old}--{new}.sql"
    if not {archive, migration, "Cargo.toml", "Cargo.lock"} <= paths:
        return False
    if read("base", f"sql/archive/pg_trickle--{old}.sql") != read("head", archive):
        return False
    if any(line.strip() and not line.lstrip().startswith("--")
           for line in read("head", migration).split("\n")):
        return False
    for path in paths - {archive, migration}:
        if path in {"docs/capability-manifest.json", "docs/upgrade-support-manifest.json",
                    "META.json", f"tests/release/v{new.rsplit('.', 1)[0]}-admission-examples.json"}:
            continue
        if path not in {"Cargo.toml", "Cargo.lock", "fuzz/Cargo.lock", "Dockerfile.ghcr",
                        "benchmarks/s1/Dockerfile", "tests/Dockerfile.e2e-upgrade", "justfile",
                        "scripts/sql_api_policy.json", "tests/build_e2e_upgrade_image.sh",
                        "tests/e2e_create_or_replace_tests.rs", "tests/e2e_upgrade_tests.rs",
                        "scripts/qualify_live_package_upgrade.sh"}:
            return False
        before, after = read("base", path), read("head", path)
        if path in {"Cargo.lock", "fuzz/Cargo.lock", "Cargo.toml"}:
            anchor = 'name = "pg_trickle"\nversion = '
            if before.replace(anchor + f'"{old}"', anchor + f'"{new}"', 1) != after:
                return False
        elif path == "scripts/sql_api_policy.json":
            if before.replace(f'pg_trickle--{old}.sql"', f'pg_trickle--{new}.sql"', 1) != after:
                return False
        elif path == "scripts/qualify_live_package_upgrade.sh":
            # Permit only extending existing TO_VERSION predicates and adding
            # an existence check for this exact migration. No command edits.
            test = f'"$TO_VERSION" == "{new}"'
            block = (f'    if [[ {test} ]]; then\n'
                     f'        test -f "$UPGRADE_DIR/{migration[4:]}"\n    fi\n')
            after = after.replace(block, "", 1)
            after = after.replace(f'( "$TO_VERSION" == "{old}" || {test} ) ]]; then',
                                  f'"$TO_VERSION" == "{old}" ]]; then')
            after = after.replace(f" || {test}", "")
            if clean_comments(before, "#") != clean_comments(after, "#"):
                return False
        elif path.endswith(".rs"):
            if clean_comments(before, "//") != clean_comments(after.replace(f' | "{new}"', ""), "//"):
                return False
        elif path == "tests/build_e2e_upgrade_image.sh":
            if clean_comments(before, "#") != clean_comments(after, "#"):
                return False
        elif after.replace(new, old) != before:
            return False
    return True


def clean_comments(data, marker):
    return [line for line in data.splitlines() if not line.lstrip().startswith(marker)]


def classify(changes, read):
    # Preserve the original routine classification independently of this plan.
    paths = {p for p in changes if not re.fullmatch(
        r"((CHANGELOG|INSTALL|README|ROADMAP)|(?:docs|plans|dbt-pgtrickle)/[\w./-]+)\.md", p)}
    if not paths or len(changes) > 2500 or any(status not in {"M", "A"} for status in changes.values()):
        return "full"
    if "Cargo.toml" in paths:
        if not version_cycle(paths, read):
            return "full"
        if any(changes[p] != ("A" if p.startswith(("sql/", "tests/release/")) else "M")
               for p in paths):
            return "full"
        return "cycle"
    groups = set()
    for path in paths:
        if changes[path] != "M":
            return "full"
        group = next((key for key, pattern in MODULES.items()
                      if re.fullmatch("src/" + pattern + r"\.rs", path)), None)
        if group is None:
            return "full"
        groups.add(group)
    return ",".join(sorted(groups))


def diff_plan(base, head):
    if not all(re.fullmatch("[0-9a-f]{40}", value) for value in (base, head)):
        raise ValueError("invalid event SHAs")
    if git("rev-parse", "HEAD").decode().strip() != head:
        raise ValueError("checkout differs from event")
    if subprocess.run(["git", "cat-file", "-e", base + "^{commit}"], cwd=ROOT).returncode:
        git("fetch", "--no-tags", "--depth=1", "origin", base)
    raw = git("diff", "--raw", "-z", "--no-renames", base, head, "--").decode().split("\0")
    changes = {}
    for meta, path in zip(raw[:-1:2], raw[1::2], strict=True):
        old, new, _, _, status = meta.split()
        if new not in {"100644", "100755"} or (old != ":000000" and old != ":" + new):
            return "full"
        changes[path] = status

    def read(side, path):
        return git("show", (base if side == "base" else head) + ":" + path).decode()

    return classify(changes, read)


def recent_green(workflow, now):
    """A failed or stale nightly restores broad coverage independently per workflow."""
    endpoint = f"repos/{{owner}}/{{repo}}/actions/workflows/{workflow}/runs"
    result = subprocess.check_output(
        ["gh", "api", endpoint + "?event=schedule&branch=main&status=completed&per_page=3"],
        timeout=12,
    )
    runs = json.loads(result)["workflow_runs"]
    if len(runs) != 3:
        return False
    for index, run in enumerate(runs):
        age = now - datetime.fromisoformat(run["created_at"].replace("Z", "+00:00"))
        if (run["conclusion"] != "success" or run["run_attempt"] != 1
                or not timedelta() <= age <= timedelta(hours=48 + 24 * index)):
            return False
    return True


def main():
    env = os.environ
    vector = env["PLAN_WORKFLOW"] == "pgvector-conformance.yml"
    proposed = active = "full"
    reason = "observation only"
    try:
        if env["GITHUB_EVENT_NAME"] != "merge_group" or env["QUEUE_HEAD"] != env["GITHUB_SHA"]:
            raise ValueError("unexpected event")
        proposed = diff_plan(env["QUEUE_BASE"], env["QUEUE_HEAD"])
        if vector:
            # A cycle can touch the SQL API pointer. That exact edit is checked above.
            bounded = proposed == "cycle" or (
                env["VECTOR_DIRECT"] == "false"
                and (env["ROUTINE"] == "true" or proposed in {"scheduler", "shadow"})
            )
            proposed = "bounded" if bounded else "full"
        if proposed != "full" and env.get("QUEUE_MODE") == "targeted":
            if recent_green(env["PLAN_WORKFLOW"], datetime.now(timezone.utc)):
                active, reason = proposed, "nightly health verified"
            else:
                reason = "nightly health fallback"
    except (OSError, ValueError, TypeError, KeyError, IndexError, subprocess.SubprocessError) as exc:
        reason = "full fallback: " + type(exc).__name__
    summary = f"Queue selection proposed **{proposed}**, running **{active}** ({reason})."
    if not vector and proposed != "full":
        full = json.loads((ROOT / ".github/ci-suites.json").read_text())["pr_full"]
        targets = selected_targets(full, proposed)
        summary += f" Proposed {len(targets)} of {len(full)} sensitive binaries."
    print(summary)
    with open(env["GITHUB_STEP_SUMMARY"], "a") as out:
        print(summary, file=out)
    with open(env["GITHUB_OUTPUT"], "a") as out:
        print(f"plan={active}", file=out)
        print(f"proposed={proposed}", file=out)


if __name__ == "__main__":
    main()
