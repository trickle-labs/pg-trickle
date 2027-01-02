#!/usr/bin/env python3
"""Select the bounded installed-extension PR suite; fail on unmapped targets."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

VALID_ALLOCATIONS = frozenset({
    "pure",
    "dvm_component",
    "integration",
    "light_only",
    "full_only",
    "dual",
    "scheduled_only",
    "asan_only",
    "phase0_only",
})

# Keep scheduler-heavy and concurrency-sensitive binaries isolated in their own
# process-local container.
SCHEDULER_ISOLATED = {
    "e2e_dag_autorefresh_tests",
    "e2e_mixed_mode_dag_tests",
    "e2e_bgworker_tests",
    "e2e_mixed_scheduling_tests",
    "e2e_ownership_tests",
    "e2e_scheduler_tests",
    "e2e_shadow_primitives_tests",
    "e2e_v078_tests",
    "e2e_dvm_strategy_tests",
    "e2e_v107_wal_transition_tests",
    "e2e_rls_wal_tests",
    "e2e_watermark_gating_tests",
    "e2e_bootstrap_gating_tests",
    "e2e_polling_baseline_tests",
    "e2e_drain_mode_tests",
    "e2e_long_txn_visibility_tests",
    "e2e_shadow_full_tests",
    "e2e_shadow_lifecycle_tests",
    "e2e_dvm_failpoint_tests",
}

# Run contention-, timeout-, or fallback-sensitive tests serially after the parallel phase.
SERIAL_CASES = [
    ("e2e_rls_wal_tests", "test_rls_bypassrls_owner_differential_wal_matches_query"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_recovery_before_receipt_commit_preserves_committed_changes"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_recovery_after_receipt_commit_before_ack_converges_once"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_recovery_after_apply_before_ack_does_not_reapply"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_recovery_after_slot_advance_finishes_acknowledgement"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_receipt_commit_order_preserves_late_old_lsn_transaction"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_trigger_fallback_received_receipt_requires_rebaseline"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_trigger_fallback_undecoded_commit_requires_rebaseline"),
    ("e2e_wal_receipt_recovery_tests", "test_wal_recovery_semantic_controls_are_detected"),
    ("e2e_v043_tests", "test_t_a44_10_insert_correctness"),
    ("e2e_v107_wal_transition_tests", "test_v107_auto_wal_transition_captures_changes"),
    # Keep this aggregate history out of the broad concurrent E2E sweep.
    ("e2e_v078_tests", "test_dvm1_case_in_list_append_only_differential"),
    ("e2e_lsn_contract_tests", "test_lsn_manual_refresh_own_writes_visible_in_caller_transaction"),
    ("e2e_lsn_contract_tests", "test_lsn_manual_refresh_fixed_snapshots_preserve_frontier"),
    ("e2e_lsn_contract_tests", "test_lsn_scheduler_cdc_holdback_recovers_after_long_writer"),
    ("e2e_property_circular_tests", "test_prop_monotone_cycle_small_graph_converges"),
    ("e2e_dag_autorefresh_tests", "test_autorefresh_no_spurious_3_layer"),
    ("e2e_v0878_security_tests", "test_v0878_revoked_source_preserves_state_and_stages"),
]


def discover_test_cases(path: Path) -> list[dict[str, object]]:
    """Parse test functions and cfg/ignore attributes from a single Rust integration file."""
    lines = path.read_text().splitlines()
    cases: list[dict[str, object]] = []
    mod_stack: list[tuple[str, int]] = []
    brace_depth = 0
    in_block_comment = False
    attrs: list[str] = []
    cur_attr: list[str] = []
    bracket_bal = 0

    for idx, line in enumerate(lines, 1):
        s = line.strip()
        if in_block_comment:
            if "*/" in s:
                in_block_comment = False
            continue
        if s.startswith("/*"):
            if "*/" not in s[2:]:
                in_block_comment = True
            continue
        if not s or s.startswith("//"):
            continue
        stripped_code = re.sub(r'"(?:\\.|[^"\\])*"', '""', re.sub(r"//.*", "", s))

        if bracket_bal == 0:
            if s.startswith("#["):
                cur_attr.append(s)
                bracket_bal = stripped_code.count("[") - stripped_code.count("]")
                if bracket_bal <= 0:
                    attrs.append(" ".join(cur_attr))
                    cur_attr = []
                    bracket_bal = 0
            else:
                m_fn = re.match(r"^(?:pub\s+)?(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(", s)
                if m_fn:
                    attrs_text = "\n".join(attrs)
                    if re.search(r"#\[(?:[a-z_]+::)*test\b", attrs_text):
                        mod_prefix = "::".join(name for name, _ in mod_stack)
                        full_name = f"{mod_prefix}::{m_fn.group(1)}" if mod_prefix else m_fn.group(1)
                        cases.append({
                            "name": full_name,
                            "line": idx,
                            "has_cfg_not_light": bool(
                                re.search(r'not\s*\(\s*feature\s*=\s*"light-e2e"\s*\)', attrs_text)
                            ),
                            "has_cfg_unsafe": bool(
                                re.search(r'feature\s*=\s*"e2e-unsafe-test-hooks"', attrs_text)
                            ),
                            "has_cfg_phase0": bool(
                                re.search(r'feature\s*=\s*"phase0-test-hooks"', attrs_text)
                            ),
                            "has_ignore": bool(re.search(r"#\[ignore(?:\s*=|\s*\])", attrs_text)),
                        })
                    attrs = []
                elif re.match(r"^(?:pub\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{", s):
                    m_mod = re.match(r"^(?:pub\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{", s)
                    mod_stack.append((m_mod.group(1), brace_depth))
                    attrs = []
                else:
                    attrs = []
        else:
            cur_attr.append(s)
            bracket_bal += stripped_code.count("[") - stripped_code.count("]")
            if bracket_bal <= 0:
                attrs.append(" ".join(cur_attr))
                cur_attr = []
                bracket_bal = 0

        brace_depth += stripped_code.count("{") - stripped_code.count("}")
        while mod_stack and brace_depth <= mod_stack[-1][1]:
            mod_stack.pop()

    for c in cases:
        body_lines = []
        depth = 0
        seen_open = False
        for ln in lines[int(c["line"]) - 1 :]:
            body_lines.append(ln)
            cleaned = re.sub(r'"(?:\\.|[^"\\])*"', '""', re.sub(r"//.*", "", ln))
            opens = cleaned.count("{")
            closes = cleaned.count("}")
            if opens:
                seen_open = True
            depth += opens - closes
            if seen_open and depth <= 0:
                break
        body = "\n".join(body_lines)
        non_pause = False
        for m_nl in re.finditer(
            r'#\[cfg\([^\]]*not\s*\(\s*feature\s*=\s*"light-e2e"\s*\)[^\]]*\)\]', body
        ):
            snippet = body[m_nl.start() : m_nl.start() + 300]
            if "pause_scheduler" not in snippet:
                non_pause = True
                break
        c["has_inline_non_pause_not_light"] = non_pause
    return cases


def _load_policy(root: Path) -> dict[str, object]:
    return json.loads((root / ".github/ci-suites.json").read_text())


def _parse_dvm_runner_targets(root: Path) -> set[str]:
    dvm_runner_path = root / "scripts/run_dvm_integration_tests.sh"
    if not dvm_runner_path.exists():
        return set()
    dvm_runner = dvm_runner_path.read_text()
    m = re.search(r"DVM_TESTS=\((.*?)\)", dvm_runner, re.S)
    if not m:
        raise ValueError("missing DVM_TESTS definition in scripts/run_dvm_integration_tests.sh")
    lines = [line.split("#", 1)[0].strip() for line in m.group(1).splitlines()]
    return {tok for line in lines for tok in line.split() if tok}


def targets(root: Path = ROOT) -> list[str]:
    policy = _load_policy(root)
    runner = (root / "scripts/run_light_e2e_tests.sh").read_text()
    light = set(re.findall(r"^    (e2e_\w+)$", runner, re.MULTILINE))
    all_rs = {path.stem: path for path in (root / "tests").glob("*.rs")}
    inventory = {stem for stem in all_rs if stem.startswith("e2e_")}
    non_e2e_inventory = set(all_rs) - inventory

    full: list[str] = policy["pr_full"]  # type: ignore[assignment]
    pure: list[str] = policy["pr_pure"]  # type: ignore[assignment]
    shard_2: list[str] = policy["pr_full_shard_2"]  # type: ignore[assignment]
    allowlist: dict[str, list[str]] = policy.get("pr_full_case_allowlist", {})  # type: ignore[assignment]
    dvm_components: list[str] = policy.get("dvm_components", [])  # type: ignore[assignment]
    integration_targets: list[str] = policy.get("integration_targets", [])  # type: ignore[assignment]
    case_allocations: dict[str, dict[str, object]] = policy.get("case_allocations", {})  # type: ignore[assignment]
    shared_pure_submodules: list[str] = policy.get("shared_pure_submodules", [])  # type: ignore[assignment]

    if not isinstance(case_allocations, dict) or not case_allocations:
        raise ValueError("missing fail-closed case_allocations map in .github/ci-suites.json")
    if not isinstance(shared_pure_submodules, list):
        raise ValueError("invalid shared_pure_submodules in .github/ci-suites.json")

    if (
        len(shard_2) != len(set(shard_2))
        or not set(shard_2) <= set(full)
        or (full and (not shard_2 or set(shard_2) == set(full)))
        or "e2e_refresh_atomicity_tests" in shard_2
    ):
        raise ValueError("invalid full-suite shard allocation")
    deferred = set(policy["scheduled_only"])  # type: ignore[arg-type]
    if (
        len(full) != len(set(full))
        or len(pure) != len(set(pure))
        or set(pure) & (set(full) | light | deferred)
        or deferred & (set(full) | light)
    ):
        raise ValueError("duplicate or conflicting CI suite allocation")

    if len(dvm_components) != len(set(dvm_components)) or len(integration_targets) != len(set(integration_targets)):
        raise ValueError("duplicate dvm_components or integration_targets entry")
    if set(dvm_components) & set(integration_targets):
        raise ValueError("overlapping dvm_components and integration_targets")
    if (set(dvm_components) | set(integration_targets)) != non_e2e_inventory:
        raise ValueError(
            f"unmapped non-e2e test files: {sorted(non_e2e_inventory - (set(dvm_components) | set(integration_targets)))}; "
            f"missing files: {sorted((set(dvm_components) | set(integration_targets)) - non_e2e_inventory)}"
        )
    dvm_runner_targets = _parse_dvm_runner_targets(root)
    if dvm_runner_targets and dvm_runner_targets != set(dvm_components):
        raise ValueError(
            f"DVM_TESTS drift: missing={sorted(set(dvm_components) - dvm_runner_targets)}, "
            f"extra={sorted(dvm_runner_targets - set(dvm_components))}"
        )

    allocated = light | set(full) | set(pure) | deferred
    if allocated != inventory:
        raise ValueError(
            f"unmapped targets: {sorted(inventory - allocated)}; "
            f"missing targets: {sorted(allocated - inventory)}"
        )
    for name in pure:
        source = (root / "tests" / f"{name}.rs").read_text()
        if "#[tokio::test]" in source or "E2eDb::" in source:
            raise ValueError(f"database test allocated to pure tier: {name}")

    discovered_cases: dict[str, dict[str, object]] = {}
    for stem, path in sorted(all_rs.items()):
        for case in discover_test_cases(path):
            discovered_cases[f"{stem}::{case['name']}"] = case

    if set(discovered_cases) != set(case_allocations):
        missing = sorted(set(discovered_cases) - set(case_allocations))
        stale = sorted(set(case_allocations) - set(discovered_cases))
        raise ValueError(f"unmapped test cases: {missing}; stale case allocations: {stale}")

    scheduled_cases_set = set(policy["scheduled_cases"])  # type: ignore[arg-type]
    expected_light_bins: set[str] = set()
    allowlist_expected: dict[str, set[str]] = {b: set() for b in allowlist}

    for key, meta in case_allocations.items():
        binary, test_name = key.split("::", 1)
        info = discovered_cases[key]
        alloc = meta.get("allocation")
        if alloc not in VALID_ALLOCATIONS:
            raise ValueError(f"invalid allocation {alloc!r} for {key}")
        if alloc == "dual" and not str(meta.get("dual_reason") or "").strip():
            raise ValueError(f"dual allocation missing dual_reason: {key}")

        # Fail closed on feature cfg gates and #[ignore].
        if info["has_cfg_unsafe"]:
            if alloc != "asan_only":
                raise ValueError(f"e2e-unsafe-test-hooks case must be asan_only: {key}")
        elif alloc == "asan_only":
            raise ValueError(f"asan_only allocation missing e2e-unsafe-test-hooks cfg: {key}")
        elif info["has_cfg_phase0"]:
            if alloc != "phase0_only":
                raise ValueError(f"phase0-test-hooks case must be phase0_only: {key}")
        elif alloc == "phase0_only":
            raise ValueError(f"phase0_only allocation missing phase0-test-hooks cfg: {key}")
        elif info["has_ignore"]:
            if alloc != "scheduled_only":
                raise ValueError(f"#[ignore] case must be scheduled_only: {key}")
        elif info["has_cfg_not_light"]:
            if alloc not in ("full_only", "scheduled_only"):
                raise ValueError(f"full-harness cases omitted from PR: {key}")
        elif info["has_inline_non_pause_not_light"]:
            if alloc not in ("full_only", "dual", "scheduled_only"):
                raise ValueError(f"inline non-pause not(light-e2e) block cannot be light_only: {key}")

        # Validate target & selector alignment.
        if alloc == "pure":
            if binary not in pure:
                raise ValueError(f"pure case {key} missing from pr_pure")
        elif alloc == "dvm_component":
            if binary not in dvm_components:
                raise ValueError(f"dvm_component case {key} missing from dvm_components")
        elif alloc == "integration":
            if binary not in integration_targets:
                raise ValueError(f"integration case {key} missing from integration_targets")
        elif alloc == "light_only":
            if binary not in light:
                raise ValueError(f"light_only case {key} missing from LIGHT_E2E_TESTS")
            expected_light_bins.add(binary)
            if binary in full and binary not in allowlist:
                raise ValueError(
                    f"light_only case {key} inside pr_full binary without pr_full_case_allowlist"
                )
        elif alloc == "full_only":
            if binary not in full:
                raise ValueError(f"full-harness cases omitted from PR: {key}")
            if binary in allowlist:
                allowlist_expected[binary].add(test_name)
        elif alloc == "dual":
            if binary not in light or binary not in full:
                raise ValueError(f"dual case {key} must belong to both LIGHT_E2E_TESTS and pr_full")
            expected_light_bins.add(binary)
            if binary in allowlist:
                allowlist_expected[binary].add(test_name)
        elif alloc == "scheduled_only":
            if binary not in deferred and key not in scheduled_cases_set and not info["has_ignore"]:
                raise ValueError(f"scheduled_only case {key} missing scheduled destination")
        elif alloc == "phase0_only":
            if binary not in full:
                raise ValueError(f"phase0 case {key} missing from pr_full")

    # Every binary in LIGHT_E2E_TESTS must actually run at least one light/dual case.
    if expected_light_bins != light:
        raise ValueError(
            f"LIGHT_E2E_TESTS drift: missing={sorted(expected_light_bins - light)}, "
            f"extra={sorted(light - expected_light_bins)}"
        )

    # Allowlisted binaries must be in both pr_full and light, non-empty, and match case_allocations.
    for binary, expected_names in allowlist_expected.items():
        if binary not in full or binary not in light:
            raise ValueError(f"pr_full_case_allowlist binary must be in both pr_full and light: {binary}")
        actual_names = allowlist[binary]
        if not actual_names or len(actual_names) != len(set(actual_names)):
            raise ValueError(f"invalid or empty pr_full_case_allowlist for {binary}")
        if set(actual_names) != expected_names:
            raise ValueError(
                f"pr_full_case_allowlist drift for {binary}: "
                f"missing={sorted(expected_names - set(actual_names))}, "
                f"extra={sorted(set(actual_names) - expected_names)}"
            )

    for case in policy["scheduled_cases"]:  # type: ignore[attr-defined]
        binary, _test = case.split("::", 1)
        if binary not in full or case not in discovered_cases:
            raise ValueError(f"missing scheduled combination: {case}")
        if case_allocations[case]["allocation"] != "scheduled_only":
            raise ValueError(f"scheduled_cases entry must be scheduled_only: {case}")
    for case in policy.get("isolated_cases", {}):  # type: ignore[union-attr]
        binary, _test = case.split("::", 1)
        if binary not in full or case not in discovered_cases:
            raise ValueError(f"missing isolated combination: {case}")
    for binary, test in SERIAL_CASES:
        key = f"{binary}::{test}"
        if binary not in full or key not in discovered_cases:
            raise ValueError(f"missing serial correctness case: {key}")
        if case_allocations[key]["allocation"] not in ("full_only", "dual"):
            raise ValueError(f"serial case must stay in full allocation: {key}")
        if binary in allowlist and test not in allowlist[binary]:
            raise ValueError(f"serial case filtered out by pr_full_case_allowlist: {key}")
    return full


def _set_report_label(label: str) -> None:
    if os.environ.get("PGT_TEST_REPORT_DIR"):
        os.environ["PGT_TEST_REPORT_LABEL"] = label


def _submodule_exclusion_clauses(submodules: list[str]) -> list[str]:
    return [f"not test(/^{re.escape(prefix)}/)" for prefix in submodules]


def build_parallel_filter(
    parallel_targets: list[str],
    scheduled_cases: list[str],
    serial_cases: list[tuple[str, str]],
    allowlist: dict[str, list[str]],
    shared_pure_submodules: list[str],
) -> str:
    clauses: list[str] = []
    for case in scheduled_cases:
        binary, test = case.split("::", 1)
        clauses.append(f"not (binary(={binary}) & test(={test}))")
    for binary, test in serial_cases:
        clauses.append(f"not (binary(={binary}) & test(={test}))")
    parallel_set = set(parallel_targets)
    for binary in sorted(allowlist):
        if binary in parallel_set:
            kept = " | ".join(f"test(={test})" for test in allowlist[binary])
            clauses.append(f"(not binary(={binary}) | {kept})")
    clauses.extend(_submodule_exclusion_clauses(shared_pure_submodules))
    return " & ".join(clauses)


def build_isolated_filter(
    binary: str,
    allowlist: dict[str, list[str]],
    shared_pure_submodules: list[str],
) -> str | None:
    clauses: list[str] = []
    if binary in allowlist:
        kept = " | ".join(f"test(={test})" for test in allowlist[binary])
        clauses.append(f"({kept})")
    clauses.extend(_submodule_exclusion_clauses(shared_pure_submodules))
    return " & ".join(clauses) if clauses else None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="validate and list targets without Docker")
    parser.add_argument("--no-fail-fast", action="store_true", help="retain all selected failure evidence")
    parser.add_argument("--pure", action="store_true", help="run database-free harness contracts")
    parser.add_argument("--shard", type=int, choices=(1, 2), help="run one duration-balanced full shard")
    parser.add_argument("--plan", default=os.environ.get("PGT_MERGE_PLAN", "full"))
    args = parser.parse_args()
    selected = targets()
    if args.plan != "full":
        from ci_merge_plan import selected_targets
        if os.environ.get("GITHUB_EVENT_NAME") != "merge_group" or not args.shard or args.pure:
            parser.error("targeted suites require an integrated merge-group shard")
        selected = selected_targets(selected, args.plan)
    policy = _load_policy(ROOT)
    if args.shard:
        shard_2 = policy["pr_full_shard_2"]
        selected = [name for name in selected if (name in shard_2) == (args.shard == 2)]
    if args.list:
        print("\n".join(selected))
        return 0
    if args.pure:
        command = ["cargo", "test", "--features", "pg18"]
        for name in policy["pr_pure"]:  # type: ignore[attr-defined]
            command.extend(["--test", name])
        report_dir = os.environ.get("PGT_TEST_REPORT_DIR")
        if report_dir and os.environ.get("PGT_TEST_REPORT_EXCLUDE") != "1":
            command = [
                sys.executable, "scripts/ci_test_reports.py", "exec-cargo-test",
                "--dir", report_dir, "--label", "pr-pure",
                "--default-binary", "pg_trickle::e2e_dvm_fuzz_tests",
                "--", *command,
            ]
        return subprocess.run(command + ["--", "--test-threads=1"], cwd=ROOT).returncode

    # These scheduler-sensitive binaries use process-local shared containers.
    # Run them without parallel E2E contention so scheduler convergence
    # failures reflect behavior rather than runner resource pressure.
    shard_tag = f"shard-{args.shard}" if args.shard else "full"
    isolated = [name for name in selected if name in SCHEDULER_ISOLATED]
    parallel_targets = [
        name for name in selected
        if name != "e2e_refresh_atomicity_tests" and name not in SCHEDULER_ISOLATED
    ]
    allowlist: dict[str, list[str]] = policy.get("pr_full_case_allowlist", {})  # type: ignore[assignment]
    submodules: list[str] = policy.get("shared_pure_submodules", [])  # type: ignore[assignment]
    scheduled_cases: list[str] = policy["scheduled_cases"]  # type: ignore[assignment]

    command = ["./scripts/run_e2e_tests.sh", "--shared-container", "--profile", "ci", "--retries", "0"]
    if args.no_fail_fast:
        command.append("--no-fail-fast")
    for name in parallel_targets:
        command.extend(["--test", name])
    parallel_filter = build_parallel_filter(
        parallel_targets, scheduled_cases, SERIAL_CASES, allowlist, submodules
    )
    if parallel_filter:
        command.extend(["-E", parallel_filter])
    _set_report_label(f"{shard_tag}-parallel")
    status = subprocess.run(command, cwd=ROOT).returncode
    if status:
        return status

    for name in isolated:
        _set_report_label(f"{shard_tag}-isolated-{name}")
        iso_cmd = [
            "./scripts/run_e2e_tests.sh", "--profile", "ci",
            "--test", name, "--test-threads", "1", "--retries", "0",
        ]
        iso_filter = build_isolated_filter(name, allowlist, submodules)
        if iso_filter:
            iso_cmd.extend(["-E", iso_filter])
        status = subprocess.run(iso_cmd, cwd=ROOT).returncode
        if status:
            return status

    if "e2e_refresh_atomicity_tests" in selected:
        # Keep witnessed barriers isolated from parallel E2E container load.
        _set_report_label(f"{shard_tag}-atomicity")
        atom_cmd = [
            "./scripts/run_e2e_tests.sh", "--profile", "ci",
            "--test", "e2e_refresh_atomicity_tests", "--test-threads", "1", "--retries", "0",
        ]
        atom_filter = build_isolated_filter("e2e_refresh_atomicity_tests", allowlist, submodules)
        if atom_filter:
            atom_cmd.extend(["-E", atom_filter])
        status = subprocess.run(atom_cmd, cwd=ROOT).returncode
        if status:
            return status

    serial_cases = [
        (binary, test) for binary, test in SERIAL_CASES
        if binary in selected and binary not in SCHEDULER_ISOLATED
    ]
    if not serial_cases:
        return 0
    _set_report_label(f"{shard_tag}-serial")
    serial = ["./scripts/run_e2e_tests.sh", "--profile", "ci", "--retries", "0",
              "--no-fail-fast", "--test-threads", "1"]
    for binary in dict.fromkeys(binary for binary, _ in serial_cases):
        serial.extend(["--test", binary])
    serial.extend(["-E", " | ".join(f"test(={test})" for _, test in serial_cases)])
    return subprocess.run(serial, cwd=ROOT).returncode


if __name__ == "__main__":
    raise SystemExit(main())
