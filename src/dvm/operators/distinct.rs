//! DISTINCT differentiation.
//!
//! Modeled as GROUP BY ALL with COUNT(*). Rows appear/disappear
//! when their multiplicity count crosses the 0 boundary.
//!
//! A positive new count inserts or updates the stored multiplicity. The
//! last deletion removes the row. A zero net change needs no storage read.

use crate::dvm::diff::{DiffContext, DiffResult, positional_projection_list};
use crate::dvm::operators::scan::build_hash_expr_for_domain;
use crate::dvm::parser::OpTree;
use crate::error::PgTrickleError;

/// Differentiate a Distinct node.
///
/// Group signed changes before probing the previous multiplicity.
pub fn diff_distinct(ctx: &mut DiffContext, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
    let OpTree::Distinct { child } = op else {
        return Err(PgTrickleError::InternalError(
            "diff_distinct called on non-Distinct node".into(),
        ));
    };

    let child_result = ctx.diff_node(child)?;

    let cols = &child_result.columns;
    let has_dups = crate::dvm::diff::has_duplicate_column_names(cols);
    let (child_from, col_refs_owned, col_list, final_col_list, d_cols) = if has_dups {
        let child_input =
            ctx.positional_cte_input(&child_result.cte_name, cols, "__pgt_dist_input");
        let col_list = child_input.col_refs.join(", ");
        let final_col_list =
            positional_projection_list(&child_input.column_names, &child_input.col_refs, cols);
        let d_cols = child_input
            .col_refs
            .iter()
            .map(|c| format!("d.{c}"))
            .collect::<Vec<_>>()
            .join(", ");
        (
            child_input.from_sql,
            child_input.col_refs,
            col_list,
            final_col_list,
            d_cols,
        )
    } else {
        let col_refs: Vec<String> = cols
            .iter()
            .map(|c| crate::dvm::diff::quote_ident(c))
            .collect();
        let col_list = col_refs.join(", ");
        let mut d_cols = String::with_capacity(col_list.len() + cols.len() * 2);
        for (idx, c) in col_refs.iter().enumerate() {
            if idx > 0 {
                d_cols.push_str(", ");
            }
            d_cols.push_str("d.");
            d_cols.push_str(c);
        }
        (
            child_result.cte_name.clone(),
            col_refs,
            col_list.clone(),
            col_list,
            d_cols,
        )
    };

    // Hash all columns for the row_id
    let row_id_expr = build_hash_expr_for_domain("SET_KEY", &col_refs_owned);

    // CTE 1: Compute per-row net change (insert_count - delete_count)
    let delta_cte = ctx.next_cte_name("dist_delta");
    let net_count = "SUM(CASE WHEN __pgt_action = 'I' THEN 1 ELSE -1 END)";
    let delta_sql = format!(
        "SELECT {row_id_expr} AS __pgt_row_id,\n\
         {col_list},\n\
         {net_count} AS __net_count\n\
         FROM {child_from}\n\
         GROUP BY {col_list}\n\
         HAVING {net_count} <> 0",
    );
    ctx.add_cte(delta_cte.clone(), delta_sql);

    // Keep the correlated point lookup for sparse deltas (P2-3). Materialize
    // its result once so inlining cannot duplicate the scalar subplan across
    // the action, count and visibility expressions below.
    let merge_cte = ctx.next_cte_name("dist_merge");
    let st_table = ctx.st_qualified_name.as_deref().unwrap_or("/* st_table */");

    let merge_sql = format!(
        "SELECT d.__pgt_row_id,\n\
         {d_cols},\n\
         d.__net_count,\n\
         COALESCE((SELECT st.__pgt_count FROM {st_table} st \
         WHERE pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id)\
           AND st.__pgt_row_id = d.__pgt_row_id), 0) AS __pgt_old_count\n\
         FROM {delta_cte} d",
    );
    ctx.add_materialized_cte(merge_cte.clone(), merge_sql);

    // Net changes are nonzero. A positive new count must be written even
    // when the row stays present. Only a previously present row can vanish.
    let final_cte = ctx.next_cte_name("dist_final");
    let final_sql = format!(
        "\
SELECT __pgt_row_id,
       CASE WHEN __pgt_new_count > 0 THEN 'I' ELSE 'D' END AS __pgt_action,
       {final_col_list}, GREATEST(__pgt_new_count, 0) AS __pgt_count
FROM (
    SELECT m.*, m.__pgt_old_count + m.__net_count AS __pgt_new_count
    FROM {merge_cte} m
) counted
WHERE __pgt_new_count > 0 OR __pgt_old_count > 0",
    );
    ctx.add_cte(final_cte.clone(), final_sql);

    let mut output_cols = cols.clone();
    output_cols.push("__pgt_count".to_string());

    Ok(DiffResult {
        cte_name: final_cte,
        columns: output_cols.clone(),
        schema: child_result.schema.with_internal("__pgt_count", 20),
        is_deduplicated: false,
        has_key_changed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;

    #[test]
    fn test_diff_distinct_basic() {
        let mut ctx = test_ctx_with_st("public", "my_st");
        let child = scan(1, "t", "public", "t", &["id", "name"]);
        let tree = distinct(child);
        let result = diff_distinct(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Output columns should include user cols + __pgt_count
        assert!(result.columns.contains(&"id".to_string()));
        assert!(result.columns.contains(&"name".to_string()));
        assert!(result.columns.contains(&"__pgt_count".to_string()));

        // Should contain the 3-CTE pattern: delta, merge, final
        assert_sql_contains(&sql, "__net_count");
        assert_sql_contains(&sql, "old_count");
        assert_sql_contains(&sql, "new_count");

        assert_sql_contains(
            &sql,
            "HAVING SUM(CASE WHEN __pgt_action = 'I' THEN 1 ELSE -1 END) <> 0",
        );
        assert_sql_contains(&sql, "AS MATERIALIZED");
        assert_eq!(sql.matches("SELECT st.__pgt_count FROM").count(), 1);
        assert_sql_contains(&sql, "st.__pgt_row_id = d.__pgt_row_id");
        assert!(!sql.contains("LEFT JOIN"));
    }

    #[test]
    fn test_diff_distinct_hash_row_id() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "t", "public", "t", &["a", "b"]);
        let tree = distinct(child);
        let result = diff_distinct(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Row ID is hash of all columns
        assert_sql_contains(&sql, "pgtrickle.encode_row_id_v3('SET_KEY'");
    }

    #[test]
    fn test_diff_distinct_boundary_crossings() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "t", "public", "t", &["val"]);
        let tree = distinct(child);
        let result = diff_distinct(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(&sql, "CASE WHEN __pgt_new_count > 0 THEN 'I' ELSE 'D' END");
        assert_sql_contains(&sql, "GREATEST(__pgt_new_count, 0) AS __pgt_count");
        assert_sql_contains(&sql, "WHERE __pgt_new_count > 0 OR __pgt_old_count > 0");
    }

    #[test]
    fn test_diff_distinct_not_deduplicated() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "t", "public", "t", &["x"]);
        let tree = distinct(child);
        let result = diff_distinct(&mut ctx, &tree).unwrap();
        assert!(!result.is_deduplicated);
    }

    #[test]
    fn test_diff_distinct_error_on_non_distinct_node() {
        let mut ctx = test_ctx_with_st("public", "st");
        let tree = scan(1, "t", "public", "t", &["id"]);
        let result = diff_distinct(&mut ctx, &tree);
        assert!(result.is_err());
    }

    #[test]
    fn test_diff_distinct_reads_duplicate_child_columns_by_position() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = project(
            vec![colref("a"), colref("b"), colref("b")],
            vec!["a", "b", "b"],
            scan(1, "t", "public", "t", &["a", "b"]),
        );
        let tree = distinct(child);
        let result = diff_distinct(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(
            &sql,
            "AS __pgt_dist_input(\"__pgt_row_id\", \"__pgt_action\", \"a\", \"__pgt_pos_1\", \"__pgt_pos_2\")",
        );
        assert_sql_contains(&sql, "GROUP BY \"a\", \"__pgt_pos_1\", \"__pgt_pos_2\"");
        assert_sql_contains(
            &sql,
            "\"a\", \"__pgt_pos_1\" AS \"b\", \"__pgt_pos_2\" AS \"b\"",
        );
    }
}
