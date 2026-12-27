//! Full outer join differentiation.
//!
//! FULL OUTER JOIN = INNER JOIN + left anti-join + right anti-join.
//!
//! For each side, partition rows by whether the other side matches before
//! and after the refresh. When neither endpoint matches, emit the signed
//! changes with NULL padding. On a first match, retract every old padded
//! row. On a last match, emit every current padded row. A join key can have
//! many siblings, so a change to one sibling cannot exclude all the others.
//! Matched pairs use the ordinary inner join delta.

use crate::dvm::diff::{DiffContext, DiffResult, quote_ident};
use crate::dvm::operators::join::mark_leaf_delta_ctes_not_materialized;
use crate::dvm::operators::join_common::{
    build_leaf_snapshot_sql, build_snapshot_sql, rewrite_join_condition, snapshot_join_column_name,
};
use crate::dvm::parser::OpTree;
use crate::dvm::snapshot::SnapshotPlan;
use crate::error::PgTrickleError;

/// Differentiate a FullJoin node.
pub fn diff_full_join(ctx: &mut DiffContext, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
    let OpTree::FullJoin {
        condition,
        left,
        right,
    } = op
    else {
        return Err(PgTrickleError::InternalError(
            "diff_full_join called on non-FullJoin node".into(),
        ));
    };

    // Differentiate both children
    let left_result = ctx.diff_node(left)?;
    let right_result = ctx.diff_node(right)?;

    // Rewrite join conditions for each part
    let join_cond_part1 = rewrite_join_condition(condition, left, "dl", right, "r");
    let join_cond_part2 = rewrite_join_condition(condition, left, "l", right, "dr");
    let join_cond_antijoin_l = rewrite_join_condition(condition, left, "dl", right, "r");
    let join_cond_antijoin_r = rewrite_join_condition(condition, left, "l", right, "dr");
    let not_exists_cond_lr = rewrite_join_condition(condition, left, "l", right, "r");

    let left_cols = &left_result.columns;
    let right_cols = &right_result.columns;

    let left_prefix = left.alias();
    let right_prefix = right.alias();

    let mut output_cols = Vec::new();
    for c in left_cols {
        output_cols.push(snapshot_join_column_name(left_prefix, c));
    }
    for c in right_cols {
        output_cols.push(snapshot_join_column_name(right_prefix, c));
    }

    let right_table = build_snapshot_sql(right);
    let left_table = build_snapshot_sql(left);

    // Column references for each part
    let dl_cols: Vec<String> = left_cols
        .iter()
        .map(|c| {
            format!(
                "dl.{} AS {}",
                quote_ident(c),
                quote_ident(&snapshot_join_column_name(left_prefix, c))
            )
        })
        .collect();
    let r_cols: Vec<String> = right_cols
        .iter()
        .map(|c| {
            format!(
                "r.{} AS {}",
                quote_ident(c),
                quote_ident(&snapshot_join_column_name(right_prefix, c))
            )
        })
        .collect();
    let l_cols: Vec<String> = left_cols
        .iter()
        .map(|c| {
            format!(
                "l.{} AS {}",
                quote_ident(c),
                quote_ident(&snapshot_join_column_name(left_prefix, c))
            )
        })
        .collect();
    let dr_cols: Vec<String> = right_cols
        .iter()
        .map(|c| {
            format!(
                "dr.{} AS {}",
                quote_ident(c),
                quote_ident(&snapshot_join_column_name(right_prefix, c))
            )
        })
        .collect();
    let null_right_cols: Vec<String> = right_cols
        .iter()
        .map(|c| {
            format!(
                "NULL AS {}",
                quote_ident(&snapshot_join_column_name(right_prefix, c))
            )
        })
        .collect();
    let null_left_cols: Vec<String> = left_cols
        .iter()
        .map(|c| {
            format!(
                "NULL AS {}",
                quote_ident(&snapshot_join_column_name(left_prefix, c))
            )
        })
        .collect();

    let part1_cols = [dl_cols.as_slice(), r_cols.as_slice()].concat().join(", ");
    let part2_cols = [l_cols.as_slice(), dr_cols.as_slice()].concat().join(", ");
    let antijoin_left_cols = [dl_cols.as_slice(), null_right_cols.as_slice()]
        .concat()
        .join(", ");
    let antijoin_right_cols = [null_left_cols.as_slice(), dr_cols.as_slice()]
        .concat()
        .join(", ");

    // Null-padded columns for left-side transitions (Parts 4 & 5)
    let l_null_right_padded = [l_cols.as_slice(), null_right_cols.as_slice()]
        .concat()
        .join(", ");

    // Null-padded columns for right-side transitions (Part 7)
    let null_left_r_padded = [null_left_cols.as_slice(), r_cols.as_slice()]
        .concat()
        .join(", ");

    // ── L₀ fix: Pre-change left snapshot for Part 2 ────────────────
    //
    // Standard DBSP: Δ(L ⋈ R) inner part = (ΔL ⋈ R₁) + (L₀ ⋈ ΔR).
    // When both sides change simultaneously (e.g. L UPDATE + R DELETE for
    // the same key), using L₁ in Part 2 generates spurious deletes for
    // rows that never existed in J₀. Using L₀ avoids this.
    //
    // L₀ and EC-01 R₀ are mutually exclusive: when L₀ is available,
    // Part 1 is unsplit (no EC-01), and the standard formula is exact.
    let left_plan = SnapshotPlan::for_tree_in_context(left, ctx.inside_semijoin);
    let right_plan = SnapshotPlan::for_tree_in_context(right, ctx.inside_semijoin);
    let use_per_leaf_l0 = left_plan.uses_per_leaf();
    let use_l0 = left_plan.uses_pre_change();
    debug_assert_eq!(use_per_leaf_l0, left_plan.uses_per_leaf());
    debug_assert_eq!(use_l0, left_plan.uses_pre_change());

    // ── EC-01: Pre-change right snapshot for Part 1b ─────────
    //
    // Only used when L₀ is NOT available (complex left children).
    // DI-11: Use same threshold as inner join for deep R₀ reconstruction.
    let use_r0 = if use_l0 {
        false
    } else {
        right_plan.uses_pre_change()
    };

    let r0_snapshot = if use_r0 {
        if right_plan.uses_per_leaf() {
            // DI-1: Named CTE snapshot for right pre-change state.
            let pre_change = ctx.get_or_register_snapshot_cte(right);
            mark_leaf_delta_ctes_not_materialized(right, ctx);
            Some(pre_change)
        } else {
            // DI-2: NOT EXISTS for Scan, EXCEPT ALL fallback for others
            let r0 = build_leaf_snapshot_sql(
                right,
                &right_result.cte_name,
                right_cols,
                ctx.leaf_policy(),
                ctx.st_source_pgt_ids(),
            );
            Some(r0)
        }
    } else {
        None
    };

    if use_r0 {
        ctx.mark_cte_not_materialized(&right_result.cte_name);
    }

    // ── L₀ snapshot for Part 2 (when use_l0=true) ──────────────────
    let left_part2_source = if use_l0 {
        if use_per_leaf_l0 {
            let pre_change = ctx.get_or_register_snapshot_cte(left);
            mark_leaf_delta_ctes_not_materialized(left, ctx);
            pre_change
        } else {
            build_leaf_snapshot_sql(
                left,
                &left_result.cte_name,
                left_cols,
                ctx.leaf_policy(),
                ctx.st_source_pgt_ids(),
            )
        }
    } else {
        left_table.clone()
    };

    if use_l0 {
        ctx.mark_cte_not_materialized(&left_result.cte_name);
    }

    // ── R_old snapshot: pre-change right for Parts 3/4/5 guards ───
    //
    // Always computed (unlike r0_snapshot which is only for EC-01).
    // Used in Part 3 anti-join, Part 4 NOT EXISTS guard, and Part 5
    // AND EXISTS guard to check whether left rows were previously matched.
    let right_user_cols: Vec<String> = right_cols
        .iter()
        .filter(|c| *c != "__pgt_count")
        .cloned()
        .collect();
    let r_old_snapshot = if right_plan.uses_per_leaf() {
        ctx.get_or_register_snapshot_cte(right)
    } else {
        build_leaf_snapshot_sql(
            right,
            &right_result.cte_name,
            &right_user_cols,
            ctx.leaf_policy(),
            ctx.st_source_pgt_ids(),
        )
    };

    // ── L_old snapshot: pre-change left for Parts 6/7a/7b guards ──
    //
    // Symmetric to r_old_snapshot for the right anti-join side.
    let left_user_cols: Vec<String> = left_cols
        .iter()
        .filter(|c| *c != "__pgt_count")
        .cloned()
        .collect();
    let l_old_snapshot = if left_plan.uses_per_leaf() {
        ctx.get_or_register_snapshot_cte(left)
    } else {
        build_leaf_snapshot_sql(
            left,
            &left_result.cte_name,
            &left_user_cols,
            ctx.leaf_policy(),
            ctx.st_source_pgt_ids(),
        )
    };

    // ── Join conditions for R_old / L_old guards ────────────────────
    //
    // r_old_cond: `l.k = __pgt_r_old.k` — for Parts 4/5 NOT EXISTS/EXISTS.
    // l_old_cond: `__pgt_l_old.k = r.k` — for Parts 7a/7b NOT EXISTS/EXISTS.
    let r_old_cond = rewrite_join_condition(condition, left, "l", right, "__pgt_r_old");
    let l_old_cond = rewrite_join_condition(condition, left, "__pgt_l_old", right, "r");

    // ── Pre-compute delta action flags for both sides ──────────────
    let left_flags_cte = ctx.next_cte_name("fj_left_flags");
    ctx.add_cte(
        left_flags_cte.clone(),
        format!(
            "SELECT bool_or(__pgt_action = 'I') AS has_ins,\
                    bool_or(__pgt_action = 'D') AS has_del \
             FROM {delta_left}",
            delta_left = left_result.cte_name,
        ),
    );

    let right_flags_cte = ctx.next_cte_name("fj_right_flags");
    ctx.add_cte(
        right_flags_cte.clone(),
        format!(
            "SELECT bool_or(__pgt_action = 'I') AS has_ins,\
                    bool_or(__pgt_action = 'D') AS has_del \
             FROM {delta_right}",
            delta_right = right_result.cte_name,
        ),
    );

    let cte_name = ctx.next_cte_name("full_join");
    let hash_dl_r = crate::hash::build_row_identity_expr(
        "JOIN_KEY",
        &[
            "dl.__pgt_row_id".to_string(),
            "row_to_json(r)::text".to_string(),
        ],
    );
    let hash_l_dr = crate::hash::build_row_identity_expr(
        "JOIN_KEY",
        &[
            "row_to_json(l)::text".to_string(),
            "dr.__pgt_row_id".to_string(),
        ],
    );

    let delta_left = &left_result.cte_name;
    let delta_right = &right_result.cte_name;
    let matched = if use_l0 {
        format!(
            "\
-- Part 1: delta_left JOIN current_right R₁ (unsplit — standard DBSP L₀ formula)
SELECT {hash_dl_r} AS __pgt_row_id,
       dl.__pgt_action,
       {part1_cols}
FROM {delta_left} dl
JOIN {right_table} r ON {join_cond_part1}

UNION ALL

-- Part 2: L₀ (pre-change left) JOIN delta_right
-- Uses pre-change left state to avoid double-counting when L is updated
-- and R is changed simultaneously for the same join key.
SELECT {hash_l_dr} AS __pgt_row_id,
       dr.__pgt_action,
       {part2_cols}
FROM {left_part2_source} l
JOIN {delta_right} dr ON {join_cond_part2}"
        )
    } else if let Some(r0) = r0_snapshot {
        format!(
            "\
-- Part 1a: delta_left INSERTS JOIN current_right R₁ (matching insert rows)
SELECT {hash_dl_r} AS __pgt_row_id,
       dl.__pgt_action,
       {part1_cols}
FROM {delta_left} dl
JOIN {right_table} r ON {join_cond_part1}
WHERE dl.__pgt_action = 'I'

UNION ALL

-- Part 1b: delta_left DELETES JOIN pre-change_right R₀ (EC-01 fix)
SELECT {hash_dl_r} AS __pgt_row_id,
       dl.__pgt_action,
       {part1_cols}
FROM {delta_left} dl
JOIN {r0} r ON {join_cond_part1}
WHERE dl.__pgt_action = 'D'

UNION ALL

-- Part 2: current_left JOIN delta_right
SELECT {hash_l_dr} AS __pgt_row_id,
       dr.__pgt_action,
       {part2_cols}
FROM {left_table} l
JOIN {delta_right} dr ON {join_cond_part2}"
        )
    } else {
        format!(
            "\
-- Part 1: delta_left JOIN current_right (matching rows)
SELECT {hash_dl_r} AS __pgt_row_id,
       dl.__pgt_action,
       {part1_cols}
FROM {delta_left} dl
JOIN {right_table} r ON {join_cond_part1}

UNION ALL

-- Part 2: current_left JOIN delta_right
SELECT {hash_l_dr} AS __pgt_row_id,
       dr.__pgt_action,
       {part2_cols}
FROM {left_table} l
JOIN {delta_right} dr ON {join_cond_part2}"
        )
    };

    let sql = format!(
        "{matched}

UNION ALL

-- Part 3: left changes unmatched at both endpoints.
SELECT dl.__pgt_row_id,
       dl.__pgt_action,
       {antijoin_left_cols}
FROM {delta_left} dl
WHERE NOT EXISTS (
    SELECT 1 FROM {right_table} r WHERE {join_cond_antijoin_l}
  )
  AND NOT EXISTS (
    SELECT 1 FROM {r_old_snapshot} r WHERE {join_cond_antijoin_l}
  )

UNION ALL

-- Part 4: Delete every old NULL-padded left row that gains a match.
SELECT pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)) AS __pgt_row_id,
       'D'::TEXT AS __pgt_action,
       {l_null_right_padded}
FROM {l_old_snapshot} l
WHERE (SELECT has_ins FROM {right_flags_cte})
  AND EXISTS (
    SELECT 1 FROM {delta_right} dr
    WHERE dr.__pgt_action = 'I' AND {join_cond_part2}
  )
  AND EXISTS (
    SELECT 1 FROM {right_table} r WHERE {not_exists_cond_lr}
  )
  AND NOT EXISTS (
    SELECT 1 FROM {r_old_snapshot} __pgt_r_old WHERE {r_old_cond}
  )

UNION ALL

-- Part 5: Insert NULL-padded left rows when a left row loses ALL right matches.
SELECT pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)) AS __pgt_row_id,
       'I'::TEXT AS __pgt_action,
       {l_null_right_padded}
FROM {left_table} l
WHERE (SELECT has_del FROM {right_flags_cte})
  AND EXISTS (
    SELECT 1 FROM {delta_right} dr
    WHERE dr.__pgt_action = 'D' AND {join_cond_part2}
  )
  AND NOT EXISTS (
    SELECT 1 FROM {right_table} r WHERE {not_exists_cond_lr}
  )
  AND EXISTS (
    SELECT 1 FROM {r_old_snapshot} __pgt_r_old WHERE {r_old_cond}
  )

UNION ALL

-- Part 6: right changes unmatched at both endpoints.
SELECT dr.__pgt_row_id,
       dr.__pgt_action,
       {antijoin_right_cols}
FROM {delta_right} dr
WHERE NOT EXISTS (
    SELECT 1 FROM {left_table} l WHERE {join_cond_antijoin_r}
  )
  AND NOT EXISTS (
    SELECT 1 FROM {l_old_snapshot} l WHERE {join_cond_antijoin_r}
  )

UNION ALL

-- Part 7a: Delete stale NULL-padded right rows when a right row gains its FIRST left match.
-- Uses R_old (pre-change right) to find right rows that existed before the left INSERT.
-- Guard NOT EXISTS L_old: fires only when right was previously unmatched (null-padded).
SELECT pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)) AS __pgt_row_id,
       'D'::TEXT AS __pgt_action,
       {null_left_r_padded}
FROM {r_old_snapshot} r
WHERE (SELECT has_ins FROM {left_flags_cte})
  AND EXISTS (
    SELECT 1 FROM {delta_left} dl
    WHERE dl.__pgt_action = 'I' AND {join_cond_antijoin_l}
  )
  AND EXISTS (
    SELECT 1 FROM {left_table} l WHERE {not_exists_cond_lr}
  )
  AND NOT EXISTS (
    SELECT 1 FROM {l_old_snapshot} __pgt_l_old WHERE {l_old_cond}
  )

UNION ALL

-- Part 7b: Insert NULL-padded right rows when a right row loses ALL left matches.
-- Guard AND EXISTS L_old: fires only when right row previously had a left match.
SELECT pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)) AS __pgt_row_id,
       'I'::TEXT AS __pgt_action,
       {null_left_r_padded}
FROM {right_table} r
WHERE (SELECT has_del FROM {left_flags_cte})
  AND EXISTS (
    SELECT 1 FROM {delta_left} dl
    WHERE dl.__pgt_action = 'D' AND {join_cond_antijoin_l}
  )
  AND NOT EXISTS (
    SELECT 1 FROM {left_table} l WHERE {not_exists_cond_lr}
  )
  AND EXISTS (
    SELECT 1 FROM {l_old_snapshot} __pgt_l_old WHERE {l_old_cond}
  )"
    );

    ctx.add_cte(cte_name.clone(), sql);

    let left_output_cols: Vec<String> = left_cols
        .iter()
        .map(|column| snapshot_join_column_name(left_prefix, column))
        .collect();
    let right_output_cols: Vec<String> = right_cols
        .iter()
        .map(|column| snapshot_join_column_name(right_prefix, column))
        .collect();
    let schema = left_result
        .schema
        .renamed(&left_output_cols)
        .nullable()
        .concat(&right_result.schema.renamed(&right_output_cols).nullable());

    Ok(DiffResult {
        cte_name,
        columns: output_cols.clone(),
        schema,
        is_deduplicated: false,
        has_key_changed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;

    #[test]
    fn test_diff_full_join_basic() {
        let mut ctx = test_ctx();
        let left = scan(1, "orders", "public", "o", &["id", "cust_id", "amount"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = OpTree::FullJoin {
            condition: cond,
            left: Box::new(left),
            right: Box::new(right),
        };
        let result = diff_full_join(&mut ctx, &tree).unwrap();

        // Output columns should be disambiguated
        assert!(result.columns.contains(&"o__id".to_string()));
        assert!(result.columns.contains(&"o__cust_id".to_string()));
        assert!(result.columns.contains(&"c__id".to_string()));
        assert!(result.columns.contains(&"c__name".to_string()));
    }

    #[test]
    fn test_diff_full_join_has_all_parts() {
        let mut ctx = test_ctx();
        let left = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = OpTree::FullJoin {
            condition: cond,
            left: Box::new(left),
            right: Box::new(right),
        };
        let result = diff_full_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // L₀ path: Parts 1 and 2 are standard DBSP (unsplit), each anti-join uses both endpoints.
        // When both left and right are Scan children, use_l0=true → no EC-01 split.
        assert_sql_contains(&sql, "Part 1");
        assert_sql_not_contains(&sql, "Part 1a");
        assert_sql_not_contains(&sql, "Part 1b");
        assert_sql_contains(&sql, "Part 2");
        assert_sql_contains(&sql, "Part 3:");
        assert_sql_contains(&sql, "Part 4");
        assert_sql_contains(&sql, "Part 5");
        assert_sql_contains(&sql, "Part 6:");
        assert_sql_contains(&sql, "Part 7a");
        assert_sql_contains(&sql, "Part 7b");
        // R_old and L_old guards present
        assert_sql_contains(&sql, "__pgt_r_old");
        assert_sql_contains(&sql, "__pgt_l_old");
        for (part, next) in [("Part 3:", "Part 4:"), ("Part 6:", "Part 7a:")] {
            let anti = sql.split_once(part).unwrap().1.split_once(next).unwrap().0;
            assert!(anti.matches("NOT EXISTS").count() >= 2, "{anti}");
        }
        assert_sql_not_contains(&sql, "dl2");
        assert_sql_not_contains(&sql, "dr2");
    }

    #[test]
    fn test_l0_full_join_uses_pre_change_left_for_part2() {
        // For Scan children (use_l0=true), Part 2 should use L₀ (pre-change left).
        // This prevents spurious DELETEs when both L is updated and R is changed
        // for the same join key in the same cycle.
        let mut ctx = test_ctx();
        let left = scan(1, "a", "public", "a", &["id"]);
        let right = scan(2, "b", "public", "b", &["id", "name"]);
        let cond = eq_cond("a", "id", "b", "id");
        let tree = OpTree::FullJoin {
            condition: cond,
            left: Box::new(left),
            right: Box::new(right),
        };
        let result = diff_full_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // L₀ uses NOT EXISTS anti-join (DI-2) — EXCEPT ALL pattern
        assert_sql_contains(&sql, "NOT EXISTS");
        // Part 1 is NOT split (no EC-01 for Scan children with L₀)
        assert_sql_not_contains(&sql, "Part 1a");
        assert_sql_not_contains(&sql, "Part 1b");
        assert_sql_contains(&sql, "Part 3:");
        // R_old and L_old guards for Parts 4/5 and 7a/7b
        assert_sql_contains(&sql, "__pgt_r_old");
        assert_sql_contains(&sql, "__pgt_l_old");
    }

    #[test]
    fn test_diff_full_join_null_padding_both_sides() {
        let mut ctx = test_ctx();
        let left = scan(1, "a", "public", "a", &["id", "val"]);
        let right = scan(2, "b", "public", "b", &["id", "name"]);
        let cond = eq_cond("a", "id", "b", "id");
        let tree = OpTree::FullJoin {
            condition: cond,
            left: Box::new(left),
            right: Box::new(right),
        };
        let result = diff_full_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Should have NULL padding for both sides
        assert_sql_contains(&sql, "NULL AS");
    }

    #[test]
    fn test_diff_full_join_delta_flags() {
        let mut ctx = test_ctx();
        let left = scan(1, "a", "public", "a", &["id"]);
        let right = scan(2, "b", "public", "b", &["id"]);
        let cond = eq_cond("a", "id", "b", "id");
        let tree = OpTree::FullJoin {
            condition: cond,
            left: Box::new(left),
            right: Box::new(right),
        };
        let result = diff_full_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Should have pre-computed delta flags for both sides
        assert_sql_contains(&sql, "has_ins");
        assert_sql_contains(&sql, "has_del");
    }

    #[test]
    fn test_diff_full_join_not_deduplicated() {
        let mut ctx = test_ctx();
        let left = scan(1, "a", "public", "a", &["id"]);
        let right = scan(2, "b", "public", "b", &["id"]);
        let cond = eq_cond("a", "id", "b", "id");
        let tree = OpTree::FullJoin {
            condition: cond,
            left: Box::new(left),
            right: Box::new(right),
        };
        let result = diff_full_join(&mut ctx, &tree).unwrap();
        assert!(!result.is_deduplicated);
    }

    #[test]
    fn test_diff_full_join_error_on_non_full_join_node() {
        let mut ctx = test_ctx();
        let tree = scan(1, "t", "public", "t", &["id"]);
        let result = diff_full_join(&mut ctx, &tree);
        assert!(result.is_err());
    }

    // ── Nested join tests ───────────────────────────────────────────

    #[test]
    fn test_diff_full_join_nested_left_child() {
        // (a ⋈ b) FULL JOIN c — left child is a nested inner join
        let a = scan(1, "a", "public", "a", &["id", "bid"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let inner = inner_join(eq_cond("a", "bid", "b", "id"), a, b);
        let c = scan(3, "c", "public", "c", &["id"]);
        let tree = OpTree::FullJoin {
            condition: eq_cond("a", "id", "c", "id"),
            left: Box::new(inner),
            right: Box::new(c),
        };

        let mut ctx = test_ctx();
        let result = diff_full_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "full join with nested left child should diff: {result:?}"
        );
        let dr = result.unwrap();
        let sql = ctx.build_with_query(&dr.cte_name);
        assert_sql_contains(&sql, "UNION ALL");
    }

    #[test]
    fn test_diff_full_join_nested_both_children() {
        // (a ⋈ b) FULL JOIN (c ⋈ d) — both children are nested joins
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let left = inner_join(eq_cond("a", "id", "b", "id"), a, b);

        let c = scan(3, "c", "public", "c", &["id"]);
        let d = scan(4, "d", "public", "d", &["id"]);
        let right = inner_join(eq_cond("c", "id", "d", "id"), c, d);

        let tree = OpTree::FullJoin {
            condition: eq_cond("a", "id", "c", "id"),
            left: Box::new(left),
            right: Box::new(right),
        };

        let mut ctx = test_ctx();
        let result = diff_full_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "full join with nested children on both sides should diff: {result:?}"
        );
    }

    // ── Multi-table cross-type join chain tests ─────────────────────

    /// `A FULL JOIN (B SEMI JOIN C)` — right child is a semi-join.
    ///
    /// A full outer join where the right sub-tree filters rows via a semi-join.
    /// Verifies that the full-join differentiator handles a non-standard right
    /// child that emits only left-side columns.
    #[test]
    fn test_diff_full_join_with_semi_join_right_child() {
        // B SEMI JOIN C: orders EXISTS IN customers
        let b = scan(2, "orders", "public", "o", &["id", "cust_id"]);
        let c = scan(3, "customers", "public", "c", &["id"]);
        let right = OpTree::SemiJoin {
            condition: eq_cond("o", "cust_id", "c", "id"),
            left: Box::new(b),
            right: Box::new(c),
        };

        // A FULL JOIN (B SEMI JOIN C): regions FULL JOIN above
        let a = scan(1, "regions", "public", "r", &["id", "name"]);
        let tree = OpTree::FullJoin {
            condition: eq_cond("r", "id", "o", "id"),
            left: Box::new(a),
            right: Box::new(right),
        };

        let mut ctx = test_ctx();
        let result = diff_full_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "A FULL JOIN (B SEMI JOIN C) should succeed: {result:?}"
        );

        let dr = result.unwrap();
        let sql = ctx.build_with_query(&dr.cte_name);
        // Full join always emits UNION ALL across many parts
        assert_sql_contains(&sql, "UNION ALL");
        // SQL must reference the semi-join EXISTS check
        assert!(
            sql.contains("EXISTS"),
            "right sub-tree (semi-join) must appear via EXISTS"
        );
    }

    /// `(A FULL JOIN B) INNER JOIN C` — multi-type chain: outer then inner.
    ///
    /// A full join feeding into an inner join. The inner join's left child
    /// produces nullable columns from the full join; the inner join must
    /// not strip the nullable flag.
    #[test]
    fn test_diff_full_join_as_left_child_of_inner_join() {
        use crate::dvm::operators::join::diff_inner_join;

        // A FULL JOIN B
        let a = scan(1, "a", "public", "a", &["id", "val"]);
        let b = scan(2, "b", "public", "b", &["id", "score"]);
        let full = OpTree::FullJoin {
            condition: eq_cond("a", "id", "b", "id"),
            left: Box::new(a),
            right: Box::new(b),
        };

        // (A FULL JOIN B) INNER JOIN C
        let c = scan(3, "c", "public", "c", &["id", "flag"]);
        let tree = inner_join(eq_cond("a", "id", "c", "id"), full, c);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "(A FULL JOIN B) INNER JOIN C should succeed: {result:?}"
        );

        let dr = result.unwrap();
        let sql = ctx.build_with_query(&dr.cte_name);
        assert_sql_contains(&sql, "UNION ALL");
    }
}
