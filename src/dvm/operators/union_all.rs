//! UNION ALL differentiation.
//!
//! ΔI(Q₁ ∪ Q₂) = ΔI(Q₁) ∪ ΔI(Q₂)
//!
//! Straightforward — just UNION ALL the deltas of each child.
//! Row IDs are prefixed with a child index to prevent collisions.

use crate::dvm::diff::{DiffContext, DiffResult, positional_projection_list};
use crate::dvm::parser::OpTree;
use crate::dvm::schema::validate_set_operation;
use crate::error::PgTrickleError;

/// Differentiate a UnionAll node.
pub fn diff_union_all(ctx: &mut DiffContext, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
    let OpTree::UnionAll { children } = op else {
        return Err(PgTrickleError::InternalError(
            "diff_union_all called on non-UnionAll node".into(),
        ));
    };

    if children.is_empty() {
        return Err(PgTrickleError::QueryParseError(
            "UNION ALL with no children".into(),
        ));
    }

    // Differentiate each child
    let mut child_results = Vec::new();
    for child in children {
        child_results.push(ctx.diff_node(child)?);
    }

    // Use the first child's columns as the output schema
    let output_cols = child_results[0].columns.clone();
    for child in child_results.iter().skip(1) {
        validate_set_operation("UNION ALL", &child_results[0].schema, &child.schema)?;
    }
    let cte_name = ctx.next_cte_name("union");
    let mut default_col_list = String::with_capacity(output_cols.iter().map(|c| c.len() + 4).sum());
    for (idx, col) in output_cols.iter().enumerate() {
        if idx > 0 {
            default_col_list.push_str(", ");
        }
        crate::dvm::diff::push_quoted_ident(&mut default_col_list, col);
    }

    // Build UNION ALL of all child deltas with prefixed row IDs
    let parts: Vec<String> = child_results
        .iter()
        .enumerate()
        .map(|(i, result)| {
            let row_id_expr = crate::hash::build_row_identity_expr(
                "SET_KEY",
                &[format!("{}::int4", i + 1), "__pgt_row_id".to_string()],
            );
            if !crate::dvm::diff::has_duplicate_column_names(&result.columns)
                && result.columns == output_cols
            {
                format!(
                    "SELECT {row_id_expr} \
                     AS __pgt_row_id,\n\
                     __pgt_action, {default_col_list}\n\
                     FROM {cte}",
                    row_id_expr = row_id_expr,
                    cte = result.cte_name,
                )
            } else {
                let branch_alias = format!("__pgt_union_branch_{i}");
                let input =
                    ctx.positional_cte_input(&result.cte_name, &result.columns, &branch_alias);
                let col_list =
                    positional_projection_list(&input.column_names, &input.col_refs, &output_cols);
                format!(
                    "SELECT {row_id_expr} \
                     AS __pgt_row_id,\n\
                     __pgt_action, {col_list}\n\
                     FROM {from_sql}",
                    row_id_expr = row_id_expr,
                    from_sql = input.from_sql,
                )
            }
        })
        .collect();

    let sql = parts.join("\n\nUNION ALL\n\n");
    ctx.add_cte(cte_name.clone(), sql);

    Ok(DiffResult {
        cte_name,
        columns: output_cols,
        schema: child_results[0].schema.clone(),
        is_deduplicated: false,
        has_key_changed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;

    #[test]
    fn test_diff_union_all_two_children() {
        let mut ctx = test_ctx();
        let left = scan(1, "t1", "public", "t1", &["id", "val"]);
        let right = scan(2, "t2", "public", "t2", &["id", "val"]);
        let tree = union_all(vec![left, right]);
        let result = diff_union_all(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_eq!(result.columns, vec!["id", "val"]);
        assert_sql_contains(&sql, "UNION ALL");
        // Each child gets a prefixed row_id
        assert_sql_contains(&sql, "pgtrickle.encode_row_id_v3('SET_KEY'");
    }

    #[test]
    fn test_diff_union_all_three_children() {
        let mut ctx = test_ctx();
        let c1 = scan(1, "a", "public", "a", &["x"]);
        let c2 = scan(2, "b", "public", "b", &["x"]);
        let c3 = scan(3, "c", "public", "c", &["x"]);
        let tree = union_all(vec![c1, c2, c3]);
        let result = diff_union_all(&mut ctx, &tree).unwrap();

        // Should produce 3 UNION ALL branches (2 "UNION ALL" separators)
        let sql = ctx.build_with_query(&result.cte_name);
        let count = sql.matches("UNION ALL").count();
        // Each of 3 scan nodes has UNION ALL internally + the final union
        assert!(count >= 2, "expected at least 2 UNION ALL, got {count}");
    }

    #[test]
    fn test_diff_union_all_empty_children_error() {
        let mut ctx = test_ctx();
        let tree = OpTree::UnionAll { children: vec![] };
        let result = diff_union_all(&mut ctx, &tree);
        assert!(result.is_err());
    }

    #[test]
    fn test_diff_union_all_not_deduplicated() {
        let mut ctx = test_ctx();
        let c1 = scan(1, "a", "public", "a", &["x"]);
        let c2 = scan(2, "b", "public", "b", &["x"]);
        let tree = union_all(vec![c1, c2]);
        let result = diff_union_all(&mut ctx, &tree).unwrap();
        assert!(!result.is_deduplicated);
    }

    #[test]
    fn test_diff_union_all_error_on_non_union_node() {
        let mut ctx = test_ctx();
        let tree = scan(1, "t", "public", "t", &["id"]);
        let result = diff_union_all(&mut ctx, &tree);
        assert!(result.is_err());
    }

    #[test]
    fn test_diff_union_all_maps_different_aliases_by_position() {
        let mut ctx = test_ctx();
        let tree = union_all(vec![
            project(
                vec![colref("id")],
                vec!["id"],
                scan(1, "left_t", "public", "l", &["id"]),
            ),
            project(
                vec![colref("id")],
                vec!["other_id"],
                scan(2, "right_t", "public", "r", &["id"]),
            ),
        ]);
        let result = diff_union_all(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_eq!(result.columns, vec!["id"]);
        assert!(sql.contains("\"other_id\" AS \"id\""), "{sql}");
    }

    #[test]
    fn test_nested_aggregate_project_does_not_leak_count_into_union_schema() {
        let names = [
            "left_source_record_id",
            "right_source_record_id",
            "left_sort_key",
            "right_sort_key",
        ];
        let expressions = || names.iter().map(|name| colref(name)).collect::<Vec<_>>();
        let aliases = || names.to_vec();
        let branch = |oid, table: &str| {
            project(
                expressions(),
                aliases(),
                scan(oid, table, "public", table, &names),
            )
        };
        let token_scan = scan(4, "token_pairs", "public", "token", &names);
        let token_branch = project(
            expressions(),
            aliases(),
            aggregate(expressions(), vec![], token_scan),
        );
        let candidates = union_all(vec![
            branch(1, "composite_pairs"),
            branch(2, "email_pairs"),
            branch(3, "prefix_pairs"),
            token_branch,
        ]);
        let deduped = aggregate(
            expressions(),
            vec![],
            subquery("candidate_pairs", vec![], candidates),
        );
        let tree = project(expressions(), aliases(), deduped);
        let mut ctx = test_ctx_with_st("public", "pairs");
        ctx.st_user_columns = Some(names.iter().map(|name| (*name).to_string()).collect());
        ctx.st_has_pgt_count = true;

        let result = ctx
            .diff_node(&tree)
            .expect("the nested token aggregate must match the other UNION branches");

        assert_eq!(
            result.columns,
            vec![
                "left_source_record_id",
                "right_source_record_id",
                "left_sort_key",
                "right_sort_key",
                "__pgt_count",
            ]
        );
    }

    #[test]
    fn test_diff_union_all_reads_later_branch_duplicate_columns_by_position() {
        let mut ctx = test_ctx();
        let tree = union_all(vec![
            project(
                vec![colref("a"), colref("b"), colref("b")],
                vec!["a", "b", "c"],
                scan(1, "t1", "public", "t1", &["a", "b"]),
            ),
            project(
                vec![colref("a"), colref("b"), colref("b")],
                vec!["a", "b", "b"],
                scan(2, "t2", "public", "t2", &["a", "b"]),
            ),
        ]);
        let result = diff_union_all(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_eq!(result.columns, vec!["a", "b", "c"]);
        assert_sql_contains(
            &sql,
            "AS __pgt_union_branch_1(\"__pgt_row_id\", \"__pgt_action\", \"a\", \"__pgt_pos_1\", \"__pgt_pos_2\")",
        );
        assert_sql_contains(
            &sql,
            "\"a\", \"__pgt_pos_1\" AS \"b\", \"__pgt_pos_2\" AS \"c\"",
        );
    }

    #[test]
    fn test_diff_union_all_reads_identical_explicit_aliases_by_position() {
        let mut ctx = test_ctx();
        let tree = union_all(vec![
            project(
                vec![colref("a"), colref("b"), colref("c")],
                vec!["a", "b", "c"],
                scan(1, "t1", "public", "t1", &["a", "b", "c"]),
            ),
            project(
                vec![colref("a"), colref("b"), colref("c")],
                vec!["a", "x", "x"],
                scan(2, "t2", "public", "t2", &["a", "b", "c"]),
            ),
        ]);
        let result = diff_union_all(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_eq!(result.columns, vec!["a", "b", "c"]);
        assert_sql_contains(
            &sql,
            "AS __pgt_union_branch_1(\"__pgt_row_id\", \"__pgt_action\", \"a\", \"__pgt_pos_1\", \"__pgt_pos_2\")",
        );
        assert_sql_contains(
            &sql,
            "\"a\", \"__pgt_pos_1\" AS \"b\", \"__pgt_pos_2\" AS \"c\"",
        );
    }
}
