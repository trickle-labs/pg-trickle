#!/usr/bin/env python3
"""Check the production CDC image policy with the pinned LSN proof runner."""

import argparse
import json
import subprocess
import sys

import check_lsn_verification as runner

SOURCE = runner.ROOT / "verification/cdc_elision.rs"
CHECKER = runner.ROOT / "scripts/check_cdc_elision_verification.py"
EVIDENCE = runner.ROOT / ".p2p/work/issue-1221-cdc-observations/evidence"
EXECUTABLE_OBLIGATIONS = [
    "admitted_image_type",
    "keep_change",
    "image_event_weight",
    "image_action",
    "image_action_priority",
    "can_compact_history",
    "compact_event_pruned",
    "scan_initial_row_present",
    "scan_final_row_present",
    "scan_delete_candidate",
    "scan_insert_candidate",
]
OBLIGATIONS = EXECUTABLE_OBLIGATIONS + [
    "separate_consumer_cuts_retain_opposing_images",
    "captured_image_bucket_delta_splits_at_consumer_cut",
    "transaction_window_membership_is_atomic",
    "payload_replacement_preserves_complete_image_delta",
    "append_captured_image_bucket_delta",
    "transient_same_image_cancels_within_incarnation",
    "source_incarnation_prevents_cross_epoch_cancellation",
    "valid_single_identity_history_preserves_image_delta",
    "valid_history_has_unique_signed_image_endpoints",
    "compact_event_pruned_matches_endpoint_ranks",
    "compaction_prune_preserves_complete_image_delta",
    "valid_history_endpoint_states",
    "valid_history_compaction_preserves_image_delta",
    "different_identity_has_zero_image_weight",
    "identity_projection_preserves_image_bucket_delta",
    "identity_window_projection_contains_only_selected_events",
    "identity_window_projection_len_at_most_count",
    "appended_suffix_preserves_history_prefix_validity",
    "identity_window_projection_preserves_valid_history",
    "projected_history_compaction_preserves_image_bucket_delta",
    "multi_identity_projected_compaction_preserves_bag_delta",
    "interleaved_row_identity_histories_preserve_endpoints",
    "multi_identity_compaction_preserves_bag_delta",
    "multi_identity_history_preserves_bag_delta",
]
PRODUCTION_INPUTS = [
    "src/lib.rs", "src/cdc/triggers.rs", "src/cdc/mod.rs", "src/cdc/rebuild.rs",
    "src/api/refresh_ops.rs", "src/scheduler/watermark.rs",
    "src/dvm/mod.rs", "src/dvm/diff.rs", "src/dvm/operators/scan.rs", "src/dvm/operators/project.rs",
    "src/refresh/codegen.rs", "tests/e2e_shared_buffer_tests.rs", "tests/e2e_cdc_tests.rs",
    "tests/e2e_lsn_contract_tests.rs", "tests/e2e_long_txn_visibility_tests.rs",
    "tests/e2e_schema_evolution_tests.rs", "tests/dvm_aggregate_execution_tests.rs",
    "tests/e2e_keyless_tests.rs",
    "Cargo.toml", "Cargo.lock",
]
MUTATIONS = {
    "lost-image-change": ("    !admitted || !image_equal\n", "    false\n"),
    "unknown-type-elision": ("    !admitted || !image_equal\n", "    admitted && !image_equal\n"),
    "lost-positive-image": ("if weight > 0 { ImageAction::Insert }", "if weight > 0 { ImageAction::Skip }"),
    "reversed-negative-image": ("else if weight < 0 { ImageAction::Delete }", "else if weight < 0 { ImageAction::Insert }"),
    "wrong-insert-event-weight": ("ImageEvent::Insert => 1,", "ImageEvent::Insert => 2,"),
    "wrong-delete-event-weight": ("ImageEvent::Delete => -1,", "ImageEvent::Delete => 1,"),
    "prefer-deleted-image": (
        "ImageAction::Insert => 0,\n        ImageAction::Delete => 1,",
        "ImageAction::Insert => 1,\n        ImageAction::Delete => 0,",
    ),
    "cross-truncate-barrier": (
        "    has_immediate_unique_identity && has_single_consumer && !has_truncate_barrier\n",
        "    has_immediate_unique_identity && has_single_consumer\n",
    ),
    "cross-shared-consumer": (
        "    has_immediate_unique_identity && has_single_consumer && !has_truncate_barrier\n",
        "    has_immediate_unique_identity && !has_truncate_barrier\n",
    ),
    "lost-intermediate-compaction": (
        "(ImageEvent::Delete, ImageEvent::Insert) => interior,",
        "(ImageEvent::Delete, ImageEvent::Insert) => false,",
    ),
    "keep-extra-first-insert": (
        "(ImageEvent::Insert, ImageEvent::Insert) => interior || (rn_asc == 1 && rn_desc > 1),",
        "(ImageEvent::Insert, ImageEvent::Insert) => interior,",
    ),
    "extra-initial-insert-spec": (
        "(ImageEvent::Insert, ImageEvent::Insert) => {\n            (rn_asc > 1 && rn_desc > 1) || (rn_asc == 1 && rn_desc > 1)\n        },",
        "(ImageEvent::Insert, ImageEvent::Insert) => {\n            rn_asc > 1 && rn_desc > 1\n        },",
    ),
    "key-only-image-bucket": (
        ") && event.row_image == row_image",
        ") && true",
    ),
    "cross-row-identity-bucket": (
        "    event.row_identity == row_identity\n        && captured_event_in_window(",
        "    true\n        && captured_event_in_window(",
    ),
    "include-outside-window-in-identity-projection": (
        "if identity_event_in_window(\n            history[count - 1], row_identity, source_incarnation,\n            previous_cut, new_cut,\n        ) {\n            prefix.push(history[count - 1])\n        } else {\n            prefix\n        }",
        "if true {\n            prefix.push(history[count - 1])\n        } else {\n            prefix\n        }",
    ),
    "drop-selected-event-from-identity-projection": (
        "if identity_event_in_window(\n            history[count - 1], row_identity, source_incarnation,\n            previous_cut, new_cut,\n        ) {\n            prefix.push(history[count - 1])\n        } else {\n            prefix\n        }",
        "if false {\n            prefix.push(history[count - 1])\n        } else {\n            prefix\n        }",
    ),
    "compact-global-history-before-projection": (
        "ensures\n        compacted_image_bucket_delta(\n            identity_window_projection(\n                history, count, row_identity, source_incarnation,\n                previous_cut, new_cut,\n            ),",
        "ensures\n        compacted_image_bucket_delta(\n            history,",
    ),
    "compact-global-history-for-each-identity": (
        "        compacted_image_bucket_delta(\n            projected, projected.len() as int, projected.len() as int, row_image,\n        ) + projected_multi_identity_compacted_bucket_delta(",
        "        compacted_image_bucket_delta(\n            history, event_count, event_count, row_image,\n        ) + projected_multi_identity_compacted_bucket_delta(",
    ),
    "lost-identity-compaction-delta": (
        "        compacted_image_bucket_delta(\n            histories[index], histories[index].len() as int,\n            histories[index].len() as int, row_image,\n        ) + multi_identity_compacted_bucket_delta(",
        "        multi_identity_compacted_bucket_delta(",
    ),
    "lost-identity-bag-delta": (
        "        captured_image_bucket_delta(\n            history, event_count, identities[identity_count - 1], row_image,\n            source_incarnation, previous_cut, new_cut,\n        ) + multi_identity_bucket_delta(",
        "        multi_identity_bucket_delta(",
    ),
    "cross-incarnation-bucket": (
        "event.source_incarnation == source_incarnation\n        && image_event_in_window_spec",
        "true\n        && image_event_in_window_spec",
    ),
    "split-transaction-cut": (
        "first.visibility_lsn == second.visibility_lsn,",
        "first.visibility_lsn <= second.visibility_lsn,",
    ),
    "reverse-history-weight": ("prefix + event_weight", "prefix - event_weight"),
    "overlapping-consumer-boundary": (
        "event_lsn > previous_cut && event_lsn <= new_cut",
        "event_lsn >= previous_cut && event_lsn <= new_cut",
    ),
    "lost-scan-delete-initial-state": (
        "scan_initial_row_present(first_action) && scan_initial_row_present(action)",
        "true && scan_initial_row_present(action)",
    ),
    "lost-scan-insert-final-state": (
        "scan_final_row_present(last_action) && scan_final_row_present(action)",
        "true && scan_final_row_present(action)",
    ),
}
MUTATION_FAILURE_MARKERS = {
    "lost-identity-bag-delta": "assertion failed",
    "include-outside-window-in-identity-projection": "assertion failed",
    "drop-selected-event-from-identity-projection": "assertion failed",
}


def mutate(source: str, name: str) -> str:
    before, after = MUTATIONS[name]
    if source.count(before) != 1:
        raise ValueError(f"expected exactly one executable site for {name}")
    return source.replace(before, after, 1)


def check_contract() -> None:
    source = SOURCE.read_text(encoding="utf-8")
    for name in MUTATIONS:
        mutate(source, name)
    for obligation in OBLIGATIONS[len(EXECUTABLE_OBLIGATIONS):]:
        if f"pub proof fn {obligation}(" not in source:
            raise ValueError(f"CDC history proof obligation is missing: {obligation}")
    if '#[path = "../verification/cdc_elision.rs"]' not in (runner.ROOT / "src/lib.rs").read_text():
        raise ValueError("production does not import the checked CDC policy")
    for path in ["src/cdc/triggers.rs", "src/cdc/mod.rs"]:
        if "crate::cdc_elision::changed_column_sql_for_type(" not in (runner.ROOT / path).read_text():
            raise ValueError(f"{path} bypasses the type-aware CDC comparison adapter")
    adapter = source.split("pub fn changed_column_sql_for_type", 1)[1].split("/// Group by", 1)[0]
    if "keep_change(true, true)" not in adapter or "keep_change(true, false)" not in adapter:
        raise ValueError("the scalar comparison adapter bypasses the checked change decision")
    if "return changed_column_sql(old, new);" not in adapter:
        raise ValueError("the scalar comparison adapter must retain the conservative unknown-type path")
    if "crate::cdc_elision::keyed_weight_sql(" not in (runner.ROOT / "src/refresh/codegen.rs").read_text():
        raise ValueError("keyed MERGE does not execute the checked image action adapter")
    if 'image_event_weight_sql("__pgt_action")' not in source:
        raise ValueError("keyed image weights bypass the checked signed event coefficients")
    if "image_action_priority(ImageAction::Insert)" not in source or "image_action_priority(ImageAction::Delete)" not in source:
        raise ValueError("keyed image preference bypasses the checked action-priority decision")
    if "THEN {insert_priority} ELSE {delete_priority} END" not in source:
        raise ValueError("keyed endpoint SQL does not use the checked insert-before-delete priority")
    if "SUM({event_weight})" not in source or "PARTITION BY __pgt_row_id,{image_column}" not in source:
        raise ValueError("keyed image weights must sum within complete row-image buckets")
    if "crate::cdc_elision::can_compact_history(" not in (runner.ROOT / "src/cdc/mod.rs").read_text():
        raise ValueError("base-buffer compaction bypasses the checked barrier decision")
    cdc = (runner.ROOT / "src/cdc/mod.rs").read_text()
    if cdc.count("crate::cdc_elision::can_compact_history(") != 2:
        raise ValueError("base and stream-table compaction must use the checked barrier decision")
    compact = cdc.split("fn build_compact_sql(", 1)[1].split("// Compaction uses", 1)[0]
    for base in ("true", "false"):
        if f"build_compact_sql(&table,prev_lsn,new_lsn,&compact_payload(&table)?,{base})" not in "".join(cdc.split()):
            raise ValueError("both compactors must use the shared image certificate")
    for clause in (
        "crate::cdc_elision::compaction_prune_sql(",
        "ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id)",
        "ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id DESC)",
        "ROW({payload}) USING OPERATOR(pg_catalog.*<)",
        'crate::cdc_elision::image_event_weight_sql("action")',
        "SUM({weight}) OVER (PARTITION BY __pgt_row_id,image_rank)",
        "FROM ranked WHERE {prune}", "WHERE balance=0",
        "DELETE FROM {table} WHERE change_id IN (SELECT change_id FROM removable)",
    ):
        if clause not in compact:
            raise ValueError(f"missing signed compaction obligation: {clause}")
    if "COMPACTION_PRUNE_PREDICATE" in cdc:
        raise ValueError("compaction SQL must not bypass the checked prune adapter")
    scheduler_watermark = (runner.ROOT / "src/scheduler/watermark.rs").read_text()
    manual_refresh = (runner.ROOT / "src/api/refresh_ops.rs").read_text()
    if "pg_current_wal_insert_lsn()" not in cdc or "transition_writer_fences" not in cdc:
        raise ValueError("CDC event LSNs are not bound to the production writer-fence path")
    if "cdc::compute_safe_upper_bound(" not in scheduler_watermark:
        raise ValueError("scheduler frontiers bypass the checked safe CDC upper bound")
    if "refresh::current_safe_bound()" not in manual_refresh:
        raise ValueError("manual refresh does not use its selected CDC writer-safe bound")
    lsn_tests = (runner.ROOT / "tests/e2e_lsn_contract_tests.rs").read_text()
    for evidence in [
        "test_lsn_manual_refresh_late_commit_preserves_exact_results",
        "count(DISTINCT source_xid::text)::bigint",
        "completed_past_writer",
    ]:
        if evidence not in lsn_tests:
            raise ValueError(f"transaction-window runtime evidence is missing: {evidence}")
    scan = (runner.ROOT / "src/dvm/operators/scan.rs").read_text()
    for adapter in [
        "scan_initial_row_present_sql(", "scan_final_row_present_sql(",
        "scan_delete_candidate_sql(", "scan_insert_candidate_sql(",
    ]:
        if f"crate::cdc_elision::{adapter}" not in scan:
            raise ValueError(f"scan endpoint SQL bypasses checked CDC policy: {adapter}")


def run_checks() -> None:
    check_contract()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    temporary = runner.ROOT / ".p2p/tmp/cdc-elision-mutant.rs"
    temporary.parent.mkdir(parents=True, exist_ok=True)
    source = SOURCE.read_text(encoding="utf-8")
    try:
        compiler = runner.run_tool_identity("verus", ["--version"], EVIDENCE / "cdc-verus-version.log")
        solver = runner.run_tool_identity("z3", ["--version"], EVIDENCE / "cdc-z3-version.log")
        baseline = runner.run_verus("verification/cdc_elision.rs", EVIDENCE / "cdc-verification-baseline.log")
        summary = runner.VERIFICATION_SUMMARY.search(baseline.stdout)
        if baseline.returncode or summary is None or int(summary[1]) < len(OBLIGATIONS) or int(summary[2]) != 0:
            raise RuntimeError("CDC policy baseline failed or omitted required obligations")
        controls = {}
        for name in MUTATIONS:
            mutant = mutate(source, name)
            temporary.write_text(mutant, encoding="utf-8")
            result = runner.run_verus(".p2p/tmp/cdc-elision-mutant.rs", EVIDENCE / f"cdc-mutant-{name}.log")
            rejected = runner.VERIFICATION_SUMMARY.search(result.stdout)
            failure_marker = MUTATION_FAILURE_MARKERS.get(name, "postcondition not satisfied")
            if result.returncode == 0 or rejected is None or int(rejected[2]) == 0 or failure_marker not in result.stdout:
                raise RuntimeError(f"{name}: semantic mutant was not rejected for the intended reason")
            failure_kind = "assertion" if name in MUTATION_FAILURE_MARKERS else "postcondition"
            controls[name] = {"returncode": result.returncode, "summary": rejected[0], "failure_kind": failure_kind,
                              "source_sha256": runner.sha256(mutant.encode()), "output_sha256": runner.sha256(result.stdout.encode())}
        record = {
            "schema": "pg-trickle-cdc-elision-verification-v1", "source": "verification/cdc_elision.rs",
            "source_sha256": runner.sha256(source.encode()), "checker_sha256": runner.sha256(CHECKER.read_bytes()),
            "verus_image": runner.IMAGE,
            "compiler_identity": compiler, "solver_identity": solver, "obligations": OBLIGATIONS,
            "production_inputs": {path: runner.sha256((runner.ROOT / path).read_bytes()) for path in PRODUCTION_INPUTS},
            "baseline": {"returncode": baseline.returncode, "summary": summary[0], "output_sha256": runner.sha256(baseline.stdout.encode())},
            "semantic_mutation": controls["lost-image-change"], "semantic_mutations": controls,
        }
        (EVIDENCE / "cdc-elision-verification.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        print(f"CDC policy verified; all {len(MUTATIONS)} executable mutants rejected.")
    finally:
        temporary.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract-only", action="store_true")
    args = parser.parse_args()
    try:
        check_contract() if args.contract_only else run_checks()
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        print(f"CDC verification failed closed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
