//! Window function differentiation via partition-based recomputation.
//!
//! Strategy: For each partition that has *any* changed rows (inserts,
//! updates, or deletes in the child delta), recompute the window
//! function for the entire partition. This avoids tracking complex
//! window state incrementally.
//!
//! CTE chain:
//! 1. Child delta (from recursive diff_node)
//! 2. Changed partition keys (DISTINCT partition_by cols from delta)
//! 3. Old ST rows for changed partitions
//! 4. Reconstruct current input for changed partitions from ST + delta
//! 5. Recompute window functions on current input
//! 6. With an exact child identity, emit only inserted, deleted, or changed rows;
//!    otherwise replace every affected partition.

use crate::dvm::diff::{DiffContext, DiffResult, col_list, prefixed_col_list, quote_ident};
use crate::dvm::parser::{Expr, OpTree, WindowExpr};
use crate::dvm::schema::RelationSchema;
use crate::error::PgTrickleError;

fn hash_safe_type(type_oid: u32) -> bool {
    matches!(type_oid, 16 | 20 | 21 | 23 | 26 | 700 | 701 | 1700 | 2950)
}

fn simple_source_column_type_oid(
    node: &OpTree,
    name: &str,
    table_alias: Option<&str>,
) -> Option<u32> {
    match node {
        OpTree::Scan { alias, columns, .. }
            if table_alias.is_none_or(|table_alias| table_alias == alias) =>
        {
            columns
                .iter()
                .find(|column| column.name == name)
                .map(|column| column.type_oid)
        }
        OpTree::Filter { child, .. } | OpTree::Subquery { child, .. } => {
            simple_source_column_type_oid(child, name, table_alias)
        }
        _ => None,
    }
}

fn inferred_output_type_oid(child: &OpTree, output_name: &str) -> Option<u32> {
    let OpTree::Aggregate {
        group_by, child, ..
    } = child
    else {
        return None;
    };
    let Expr::ColumnRef {
        table_alias,
        column_name,
    } = group_by
        .iter()
        .find(|expr| expr.output_name() == output_name)?
    else {
        return None;
    };
    simple_source_column_type_oid(child, column_name, table_alias.as_deref())
}

fn hash_safe_columns(schema: &RelationSchema, child: &OpTree, columns: &[String]) -> bool {
    // shortcut: prefilter known non-collatable built-ins only; verify hash/equality consistency before adding types.
    !columns.is_empty()
        && columns.iter().all(|name| {
            let type_oid = schema
                .0
                .iter()
                .find(|column| column.name == *name)
                .map(|column| column.type_oid)
                .filter(|type_oid| *type_oid != 0)
                .or_else(|| inferred_output_type_oid(child, name));
            type_oid.is_some_and(hash_safe_type)
        })
}

fn key_match_condition(left: &str, right: &str, columns: &[String], hash_safe: bool) -> String {
    let mut exact = String::with_capacity(
        columns
            .iter()
            .map(|column| left.len() + right.len() + column.len() * 2 + 33)
            .sum(),
    );
    let row_capacity = |alias: &str| {
        columns
            .iter()
            .map(|column| alias.len() + column.len() + 3)
            .sum::<usize>()
            + columns.len().saturating_sub(1) * 2
    };
    let mut left_row = hash_safe.then(|| String::with_capacity(row_capacity(left)));
    let mut right_row = hash_safe.then(|| String::with_capacity(row_capacity(right)));
    for (index, column) in columns.iter().enumerate() {
        if index > 0 {
            exact.push_str(" AND ");
            if let (Some(left_row), Some(right_row)) = (&mut left_row, &mut right_row) {
                left_row.push_str(", ");
                right_row.push_str(", ");
            }
        }
        let quoted = quote_ident(column);
        exact.push_str(left);
        exact.push('.');
        exact.push_str(&quoted);
        exact.push_str(" IS NOT DISTINCT FROM ");
        exact.push_str(right);
        exact.push('.');
        exact.push_str(&quoted);
        if let (Some(left_row), Some(right_row)) = (&mut left_row, &mut right_row) {
            left_row.push_str(left);
            left_row.push('.');
            left_row.push_str(&quoted);
            right_row.push_str(right);
            right_row.push('.');
            right_row.push_str(&quoted);
        }
    }
    match (left_row, right_row) {
        (Some(left_row), Some(right_row)) => {
            let mut condition =
                String::with_capacity(left_row.len() + right_row.len() + exact.len() + 86);
            condition.push_str("pg_catalog.hash_record_extended(ROW(");
            condition.push_str(&left_row);
            condition.push_str("), 0::bigint) = pg_catalog.hash_record_extended(ROW(");
            condition.push_str(&right_row);
            condition.push_str("), 0::bigint) AND ");
            condition.push_str(&exact);
            condition
        }
        _ => exact,
    }
}

fn group_alias<'a>(
    aliases: &std::collections::HashMap<Expr, &'a str>,
    expr: &Expr,
) -> Option<&'a str> {
    if aliases.is_empty() {
        return None;
    }
    aliases
        .get(expr)
        .or_else(|| aliases.get(&expr.strip_qualifier()))
        .copied()
}

/// Resolve grouped inputs before descending into scalar functions and arithmetic.
fn window_input_sql(
    expr: &Expr,
    group_aliases: &std::collections::HashMap<Expr, &str>,
    relation: Option<&str>,
) -> String {
    let column = |name: &str| match relation {
        Some(rel) => format!("{rel}.{}", quote_ident(name)),
        None => quote_ident(name),
    };
    let input = |e| window_input_sql(e, group_aliases, relation);
    if let Some(alias) = group_alias(group_aliases, expr) {
        return column(alias);
    }
    match expr {
        Expr::ColumnRef { column_name, .. } => column(column_name),
        Expr::BinaryOp { op, left, right } => format!("({} {op} {})", input(left), input(right)),
        Expr::FuncCall { func_name, args } => {
            format!(
                "{func_name}({})",
                args.iter().map(input).collect::<Vec<_>>().join(", ")
            )
        }
        _ => expr.to_sql(),
    }
}

fn render_window_sql(w: &WindowExpr, resolve: impl Fn(&Expr) -> String + Copy) -> String {
    let args_sql = if w.args.is_empty() {
        String::new()
    } else {
        w.args.iter().map(resolve).collect::<Vec<_>>().join(", ")
    };

    let mut over_parts = Vec::new();
    if !w.partition_by.is_empty() {
        let pb = w
            .partition_by
            .iter()
            .map(resolve)
            .collect::<Vec<_>>()
            .join(", ");
        over_parts.push(format!("PARTITION BY {pb}"));
    }
    if !w.order_by.is_empty() {
        let ob = w
            .order_by
            .iter()
            .map(|s| {
                let resolved = resolve(&s.expr);
                let dir = if s.ascending { "ASC" } else { "DESC" };
                let nulls = if s.ascending {
                    if s.nulls_first { " NULLS FIRST" } else { "" }
                } else if s.nulls_first {
                    ""
                } else {
                    " NULLS LAST"
                };
                format!("{resolved} {dir}{nulls}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        over_parts.push(format!("ORDER BY {ob}"));
    }
    if let Some(ref frame) = w.frame_clause {
        over_parts.push(frame.clone());
    }

    let over_clause = over_parts.join(" ");
    format!("{}({args_sql}) OVER ({over_clause})", w.func_name)
}

/// Differentiate a Window node.
pub fn diff_window(ctx: &mut DiffContext, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
    let OpTree::Window {
        window_exprs,
        partition_by,
        pass_through,
        child,
    } = op
    else {
        return Err(PgTrickleError::InternalError(
            "diff_window called on non-Window node".into(),
        ));
    };

    // Even when names overlap, a renamed key can refer to a different stored
    // group. Compute that aggregate independently before applying SELECT aliases.
    let aggregate = match child.as_ref() {
        OpTree::Filter { child, .. } | OpTree::Subquery { child, .. } => child.as_ref(),
        node => node,
    };
    let mut group_aliases = std::collections::HashMap::new();
    let aggregates = if let OpTree::Aggregate { aggregates, .. } = aggregate {
        for (expr, alias) in pass_through {
            // Bind sum(a.v) and sum(b.v) independently. Keep unqualified
            // spelling as a fallback for queries that mix the two forms.
            group_aliases.insert(expr.clone(), alias.as_str());
            group_aliases
                .entry(expr.strip_qualifier())
                .or_insert(alias.as_str());
        }
        aggregates.as_slice()
    } else {
        &[]
    };
    let aggregated = |alias: &str| aggregates.iter().any(|agg| agg.alias == alias);
    let project_groups = matches!(child.as_ref(), OpTree::Aggregate { .. })
        && pass_through
            .iter()
            .any(|(expr, alias)| !aggregated(alias) && expr.output_name() != *alias);
    let mut child_result = if project_groups {
        ctx.diff_node_in_intermediate(child)?
    } else {
        ctx.diff_node(child)?
    };
    if project_groups {
        // Walk the SELECT list, since one key can have several output names.
        let projected = pass_through
            .iter()
            .map(|(expr, alias)| {
                let output = quote_ident(alias);
                let name = expr.output_name();
                if aggregated(alias) {
                    output
                } else if child_result.columns.contains(&name) {
                    format!("{} AS {output}", quote_ident(&name))
                } else {
                    let input = window_input_sql(expr, &Default::default(), None);
                    format!("{input} AS {output}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let cte = ctx.next_cte_name("win_project");
        ctx.add_cte(
            cte.clone(),
            format!(
                "SELECT __pgt_row_id, __pgt_action, {projected} FROM {}",
                child_result.cte_name
            ),
        );
        child_result.cte_name = cte;
    }

    let st_table = ctx
        .st_qualified_name
        .clone()
        .unwrap_or_else(|| "/* st_table */".to_string());

    // Column lists
    let pt_aliases: Vec<String> = pass_through.iter().map(|(_, a)| a.clone()).collect();
    let wf_aliases: Vec<String> = window_exprs.iter().map(|w| w.alias.clone()).collect();

    // Detect auxiliary columns from the child result (e.g., __pgt_count
    // from an Aggregate child) that need to be passed through the window
    // diff so the MERGE can update them in the storage table.
    // Only include internal __pgt_* columns, not regular child columns.
    let aux_cols: Vec<String> = child_result
        .columns
        .iter()
        .filter(|c| c.starts_with("__pgt_") && !pt_aliases.contains(c) && !wf_aliases.contains(c))
        .cloned()
        .collect();

    let mut all_output_cols = pt_aliases.clone();
    all_output_cols.extend(wf_aliases.iter().cloned());
    all_output_cols.extend(aux_cols.iter().cloned());

    // `row_id_key_columns` is strict for Window nodes: it returns a key only
    // when the child has a proved identity projected exactly once.
    let stable_identity = op.row_id_key_columns();
    let state_backed = stable_identity.is_some() && ctx.window_state_row_relation.is_some();
    let old_relation = ctx
        .window_state_row_relation
        .clone()
        .unwrap_or_else(|| st_table.clone());

    // Determine which output columns actually exist in the ST storage
    // table. When a Window is wrapped by an outer Project that strips
    // some columns (e.g., DISTINCT ON rewrite strips __pgt_rn), the
    // window function aliases won't exist in the ST. We must use NULL
    // for those columns when reading old ST rows.
    let st_stored_cols: Option<Vec<String>> = ctx.st_user_columns.clone();

    let resolve = |expr: &Expr, rel: Option<&str>| window_input_sql(expr, &group_aliases, rel);
    let computed_partition = partition_by
        .iter()
        .any(|e| !matches!(e, Expr::ColumnRef { .. }));
    let partition_cols: Vec<String> = partition_by
        .iter()
        .map(|e| group_alias(&group_aliases, e).map_or_else(|| e.output_name(), str::to_owned))
        .collect();

    // ── CTE 1: Find changed partition keys ─────────────────────────────
    let changed_parts_cte = ctx.next_cte_name("win_parts");
    if partition_cols.is_empty() {
        // Un-partitioned: any change means recompute everything.
        // Emit a single dummy row to trigger recomputation.
        let parts_sql = format!(
            "SELECT 1 AS __pgt_dummy\nFROM {child} LIMIT 1",
            child = child_result.cte_name,
        );
        ctx.add_cte(changed_parts_cte.clone(), parts_sql);
    } else {
        let distinct_cols = if computed_partition {
            partition_by
                .iter()
                .enumerate()
                .map(|(index, expr)| format!("{} AS __pgt_part_{index}", resolve(expr, None)))
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            col_list(&partition_cols)
        };
        let parts_sql = format!(
            "SELECT DISTINCT {distinct_cols}\nFROM {child}",
            child = child_result.cte_name,
        );
        ctx.add_cte(changed_parts_cte.clone(), parts_sql);
    }

    // ── join condition: st partition cols = cp partition cols ───────────
    // The child's type information is keyed by the original names.
    let hash_safe =
        |cols: &[String]| !project_groups && hash_safe_columns(&child_result.schema, child, cols);
    let partition_match = |rel: &str| {
        if partition_cols.is_empty() {
            return "TRUE".to_string();
        }
        if computed_partition {
            return partition_by
                .iter()
                .enumerate()
                .map(|(index, expr)| {
                    format!(
                        "{} IS NOT DISTINCT FROM cp.__pgt_part_{index}",
                        resolve(expr, Some(rel))
                    )
                })
                .collect::<Vec<_>>()
                .join(" AND ");
        }
        key_match_condition(rel, "cp", &partition_cols, hash_safe(&partition_cols))
    };
    let partition_join_st_cp = partition_match("st");

    // ── CTE 2: Old ST rows for changed partitions (DELETE actions) ─────
    let old_rows_cte = ctx.next_cte_name("win_old");
    // Only SELECT columns from the ST that actually exist there. For
    // window aliases stripped by an outer Project (e.g., __pgt_rn from
    // DISTINCT ON rewrite), emit a typed NULL instead of st."col" to
    // avoid both "column does not exist" errors and UNION ALL type
    // mismatches (untyped NULL defaults to text, but window functions
    // return bigint / numeric / double precision).
    let wf_return_types: std::collections::HashMap<String, &str> = window_exprs
        .iter()
        .map(|w| {
            let ret_type = match w.func_name.to_lowercase().as_str() {
                "row_number" | "rank" | "dense_rank" | "ntile" | "count" => "bigint",
                "percent_rank" | "cume_dist" => "double precision",
                _ => "bigint", // safe default for most window functions
            };
            (w.alias.clone(), ret_type)
        })
        .collect();
    let all_cols_st = all_output_cols
        .iter()
        .map(|c| {
            // Auxiliary columns from the child diff (e.g. __pgt_count from
            // an Aggregate) always exist in the ST storage table (they are
            // added during CREATE/ALTER). Read them directly instead of
            // checking st_stored_cols, which only reflects user-visible
            // output_columns() and omits internal __pgt_* columns.
            if aux_cols.contains(c) {
                return format!("st.{}", quote_ident(c));
            }
            let col_exists_in_st = st_stored_cols
                .as_ref()
                .map(|cols| cols.contains(c))
                .unwrap_or(true);
            if col_exists_in_st {
                format!("st.{}", quote_ident(c))
            } else {
                let cast_type = wf_return_types.get(c).copied().unwrap_or("bigint");
                format!("NULL::{cast_type} AS {}", quote_ident(c))
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let old_rows_sql = format!(
        "SELECT st.\"__pgt_row_id\", {all_cols_st}\n\
         FROM {old_relation} st\n\
         WHERE EXISTS (\n\
         SELECT 1 FROM {changed_parts_cte} cp WHERE {partition_join_st_cp}\n\
         )",
    );
    ctx.add_cte(old_rows_cte.clone(), old_rows_sql);

    // ── CTE 3: Reconstruct current input for changed partitions ────────
    // Current input = (old ST rows NOT deleted by delta) UNION ALL (delta inserts)
    let current_input_cte = ctx.next_cte_name("win_input");

    let pt_cols_old = prefixed_col_list("o", &pt_aliases);
    let pt_cols_delta = prefixed_col_list("d", &pt_aliases);

    // For the surviving rows, we need partition cols from the old rows too
    let partition_join_delta_cp = partition_match("d");

    let current_input_sql = {
        // Build aux column selections for surviving old rows and delta inserts
        let aux_old = if aux_cols.is_empty() {
            String::new()
        } else {
            let parts: Vec<String> = aux_cols
                .iter()
                .map(|c| format!(", o.{}", quote_ident(c)))
                .collect();
            parts.join("")
        };
        let aux_delta = if aux_cols.is_empty() {
            String::new()
        } else {
            let parts: Vec<String> = aux_cols
                .iter()
                .map(|c| format!(", d.{}", quote_ident(c)))
                .collect();
            parts.join("")
        };

        // Match surviving old rows against child delta rows using the most
        // stable child key we can recover. This is critical for Window over
        // Aggregate: aggregate updates arrive as replacement rows keyed by the
        // GROUP BY columns, not necessarily as full-row DELETE+INSERT pairs.
        // When key columns are available, ANY child delta row for the same key
        // should replace the previous input row.
        let child_key_cols = stable_identity
            .clone()
            .filter(|keys| !keys.is_empty() && keys.iter().all(|key| pt_aliases.contains(key)));
        let pass_through_hash_safe = hash_safe(&pt_aliases);
        let key_match_cond = child_key_cols.as_ref().map(|keys| {
            key_match_condition("d2", "o", keys, pass_through_hash_safe || hash_safe(keys))
        });

        // Fallback: match surviving old rows against explicit child DELETEs
        // using full pass-through columns, not __pgt_row_id. The ST stores row
        // IDs based on row_to_json+row_number from initial population, while
        // many child operators use different row-id formulas.
        let delete_match_cond = if pt_aliases.is_empty() {
            "TRUE".to_string()
        } else {
            key_match_condition("d2", "o", &pt_aliases, pass_through_hash_safe)
        };

        if let Some(key_cond) = key_match_cond {
            // Key-based matching: keys are unique, simple NOT EXISTS is safe.
            format!(
                "-- Surviving old rows (key-matched exclusion)\n\
                 SELECT {pt_cols_old}{aux_old}\n\
                 FROM {old_rows_cte} o\n\
                 WHERE NOT EXISTS (\n\
                     SELECT 1 FROM {child_delta} d2\n\
                     WHERE {key_cond}\n\
                 )\n\
                 UNION ALL\n\
                 -- Newly inserted rows\n\
                 SELECT {pt_cols_delta}{aux_delta}\n\
                 FROM {child_delta} d\n\
                 WHERE d.\"__pgt_action\" = 'I'\n\
                 AND EXISTS (\n\
                     SELECT 1 FROM {changed_parts_cte} cp WHERE {partition_join_delta_cp}\n\
                 )",
                child_delta = child_result.cte_name,
            )
        } else {
            // Content-based matching with counted exclusion.
            // When multiple old rows share the same pass-through values
            // (e.g., tied salaries in a DENSE_RANK window), a naive NOT EXISTS
            // would remove ALL matching rows instead of just the deleted ones.
            // ROW_NUMBER pairing ensures exactly one old row is excluded per
            // delta DELETE with the same content.
            let rn_partition_old = if pt_aliases.is_empty() {
                String::new()
            } else {
                format!(
                    "PARTITION BY {} ",
                    pt_aliases
                        .iter()
                        .map(|c| format!("o.{}", quote_ident(c)))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let rn_partition_d2 = if pt_aliases.is_empty() {
                String::new()
            } else {
                format!(
                    "PARTITION BY {} ",
                    pt_aliases
                        .iter()
                        .map(|c| format!("_xd.{}", quote_ident(c)))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let pt_cols_xd = prefixed_col_list("_xd", &pt_aliases);
            let aux_xd = if aux_cols.is_empty() {
                String::new()
            } else {
                aux_cols
                    .iter()
                    .map(|c| format!(", _xd.{}", quote_ident(c)))
                    .collect::<Vec<String>>()
                    .join("")
            };
            format!(
                "-- Surviving old rows (counted exclusion for duplicate content)\n\
                 SELECT {pt_cols_old}{aux_old}\n\
                 FROM (\n\
                     SELECT {pt_cols_old}{aux_old},\n\
                            ROW_NUMBER() OVER ({rn_partition_old}ORDER BY o.\"__pgt_row_id\") AS __pgt_xrn\n\
                     FROM {old_rows_cte} o\n\
                 ) o\n\
                 WHERE NOT EXISTS (\n\
                     SELECT 1 FROM (\n\
                         SELECT {pt_cols_xd}{aux_xd},\n\
                                ROW_NUMBER() OVER ({rn_partition_d2}ORDER BY _xd.\"__pgt_row_id\") AS __pgt_xrn\n\
                         FROM {child_delta} _xd\n\
                         WHERE _xd.\"__pgt_action\" = 'D'\n\
                     ) d2\n\
                     WHERE {delete_match_cond} AND d2.__pgt_xrn = o.__pgt_xrn\n\
                 )\n\
                 UNION ALL\n\
                 -- Newly inserted rows\n\
                 SELECT {pt_cols_delta}{aux_delta}\n\
                 FROM {child_delta} d\n\
                 WHERE d.\"__pgt_action\" = 'I'\n\
                 AND EXISTS (\n\
                     SELECT 1 FROM {changed_parts_cte} cp WHERE {partition_join_delta_cp}\n\
                 )",
                child_delta = child_result.cte_name,
            )
        }
    };
    ctx.add_cte(current_input_cte.clone(), current_input_sql);

    // ── CTE 4: Recompute window functions on current input ─────────────
    let recomputed_cte = ctx.next_cte_name("win_recomp");

    let window_func_selects: Vec<String> = window_exprs
        .iter()
        .map(|w| {
            format!(
                "{} AS {}",
                render_window_sql(w, |expr| resolve(expr, None)),
                quote_ident(&w.alias)
            )
        })
        .collect();

    let pt_cols_ci = prefixed_col_list("ci", &pt_aliases);

    // Include aux columns in recomputed output
    let aux_ci = if aux_cols.is_empty() {
        String::new()
    } else {
        let parts: Vec<String> = aux_cols
            .iter()
            .map(|c| format!(",\n               ci.{}", quote_ident(c)))
            .collect();
        parts.join("")
    };

    let recomputed_row_id = stable_identity.as_ref().map_or_else(
        || {
            "pgtrickle.encode_row_id_v3('WINDOW_KEY', \
             ROW(row_to_json(w)::text, row_number() OVER ()))"
                .to_string()
        },
        |keys| crate::dvm::window_row_identity_expr("w", keys),
    );
    let recomputed_sql = format!(
        "SELECT {recomputed_row_id} AS \"__pgt_row_id\",\n\
               {all_cols_w}{aux_w}\n\
         FROM (\n\
               SELECT {pt_cols_ci},\n\
                      {wf_selects}{aux_ci}\n\
               FROM {current_input_cte} ci\n\
         ) w",
        all_cols_w = all_output_cols
            .iter()
            .filter(|c| !aux_cols.contains(c))
            .map(|c| format!("w.{}", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(", "),
        aux_w = if aux_cols.is_empty() {
            String::new()
        } else {
            aux_cols
                .iter()
                .map(|c| format!(", w.{}", quote_ident(c)))
                .collect::<Vec<String>>()
                .join("")
        },
        wf_selects = window_func_selects.join(",\n       "),
    );
    ctx.add_cte(recomputed_cte.clone(), recomputed_sql);

    // ── CTE 5: Final delta ──────────────────────────────────────────────
    let final_cte = ctx.next_cte_name("win_final");

    let all_cols_name = col_list(&all_output_cols);

    let final_sql = if state_backed {
        let changed_columns = all_output_cols
            .iter()
            .map(|column| {
                let quoted = quote_ident(column);
                format!("r.{quoted} IS DISTINCT FROM o.{quoted}")
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        format!(
            "-- Insert new rows and update rows whose window output changed\n\
             SELECT r.\"__pgt_row_id\", 'I' AS \"__pgt_action\", {}\n\
             FROM {recomputed_cte} r\n\
             LEFT JOIN {old_rows_cte} o\n\
               ON o.\"__pgt_row_id\" = r.\"__pgt_row_id\"\n\
             WHERE o.\"__pgt_row_id\" IS NULL OR {changed_columns}\n\
             UNION ALL\n\
             -- Delete identities no longer present in the recomputed partition\n\
             SELECT o.\"__pgt_row_id\", 'D' AS \"__pgt_action\", {}\n\
             FROM {old_rows_cte} o\n\
             WHERE NOT EXISTS (\n\
                 SELECT 1 FROM {recomputed_cte} r\n\
                 WHERE r.\"__pgt_row_id\" = o.\"__pgt_row_id\"\n\
             )",
            prefixed_col_list("r", &all_output_cols),
            prefixed_col_list("o", &all_output_cols),
        )
    } else {
        format!(
            "-- Insert recomputed window results (listed first so that\n\
             -- PostgreSQL infers correct column types for the UNION ALL;\n\
             -- old_rows may contain NULL placeholders for window columns\n\
             -- stripped by an outer Project, which default to type text)\n\
             SELECT \"__pgt_row_id\", 'I' AS \"__pgt_action\", {all_cols_name}\n\
             FROM {recomputed_cte}\n\
             UNION ALL\n\
             -- Delete old window results for changed partitions\n\
             SELECT \"__pgt_row_id\", 'D' AS \"__pgt_action\", {all_cols_name}\n\
             FROM {old_rows_cte}",
        )
    };
    ctx.add_cte(final_cte.clone(), final_sql);

    Ok(DiffResult {
        cte_name: final_cte,
        columns: all_output_cols.clone(),
        schema: crate::dvm::schema::RelationSchema::from_names(&all_output_cols).mark_internal(),
        is_deduplicated: false,
        has_key_changed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;

    #[test]
    fn test_diff_window_orders_by_the_requested_join_aggregate() {
        let sum = |source| Expr::FuncCall {
            func_name: "sum".into(),
            args: vec![qcolref(source, "v")],
        };
        let mut x = sum_col("v", "x");
        x.argument = Some(qcolref("a", "v"));
        let mut y = sum_col("v", "y");
        y.argument = Some(qcolref("b", "v"));
        let joined = inner_join(
            eq_cond("a", "id", "b", "id"),
            scan(1, "facts", "public", "a", &["id", "v"]),
            scan(2, "amounts", "public", "b", &["id", "v"]),
        );
        let tree = window(
            vec![window_expr(
                "rank",
                vec![],
                vec![],
                vec![sort_asc(sum("a")), sort_asc(sum("b"))],
                "r",
            )],
            vec![],
            vec![
                (qcolref("a", "id"), "id".into()),
                (sum("a"), "x".into()),
                (sum("b"), "y".into()),
            ],
            aggregate(vec![qcolref("a", "id")], vec![x, y], joined),
        );
        let mut ctx = test_ctx_with_st("public", "ranked");
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(&sql, r#"ORDER BY "x" ASC, "y" ASC"#);
    }

    #[test]
    fn test_diff_window_basic() {
        let mut ctx = test_ctx_with_st("public", "my_st");
        let child = scan(1, "orders", "public", "o", &["id", "region", "amount"]);
        let wf = window_expr(
            "ROW_NUMBER",
            vec![],
            vec![colref("region")],
            vec![sort_asc(colref("amount"))],
            "rn",
        );
        let tree = window(
            vec![wf],
            vec![colref("region")],
            vec![
                (colref("id"), "id".to_string()),
                (colref("region"), "region".to_string()),
                (colref("amount"), "amount".to_string()),
            ],
            child,
        );
        assert_eq!(tree.row_id_key_columns(), None);
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Output should include pass-through + window alias
        assert!(result.columns.contains(&"id".to_string()));
        assert!(result.columns.contains(&"region".to_string()));
        assert!(result.columns.contains(&"amount".to_string()));
        assert!(result.columns.contains(&"rn".to_string()));

        // Should have the CTE chain: changed parts, old rows, input, recompute, final
        assert_sql_contains(&sql, "'D' AS \"__pgt_action\"");
        assert_sql_contains(&sql, "'I' AS \"__pgt_action\"");
        assert_sql_contains(&sql, "row_to_json(w)::text, row_number() OVER ()");
    }

    #[test]
    fn test_diff_window_ready_state_emits_only_real_changes() {
        let mut ctx = test_ctx_with_st("public", "my_st");
        ctx.window_state_row_relation = Some("pgtrickle.__pgt_window_1_0_0_rows".to_string());
        let child = scan_with_pk(
            1,
            "orders",
            "public",
            "o",
            &["id", "region", "amount"],
            &["id"],
        );
        let tree = window(
            vec![window_expr(
                "ROW_NUMBER",
                vec![],
                vec![colref("region")],
                vec![sort_asc(colref("amount")), sort_asc(colref("id"))],
                "rn",
            )],
            vec![colref("region")],
            vec![
                (colref("id"), "id".to_string()),
                (colref("region"), "region".to_string()),
                (colref("amount"), "amount".to_string()),
            ],
            child,
        );

        assert_eq!(tree.row_id_key_columns(), Some(vec!["id".to_string()]));
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(
            &sql,
            "pgtrickle.encode_row_id_v3('WINDOW_KEY', ROW(w.\"id\"))",
        );
        assert_sql_contains(&sql, "FROM pgtrickle.__pgt_window_1_0_0_rows st");
        assert_sql_contains(&sql, "ON o.\"__pgt_row_id\" = r.\"__pgt_row_id\"");
        assert_sql_contains(&sql, "r.\"rn\" IS DISTINCT FROM o.\"rn\"");
        assert_sql_contains(&sql, "WHERE NOT EXISTS");
        assert!(!sql.contains("row_to_json(w)"), "stable path SQL: {sql}");
    }

    #[test]
    fn test_diff_window_exact_identity_without_ready_state_recomputes_partition() {
        let mut ctx = test_ctx_with_st("public", "my_st");
        let child = scan_with_pk(1, "orders", "public", "o", &["id", "amount"], &["id"]);
        let tree = window(
            vec![window_expr(
                "ROW_NUMBER",
                vec![],
                vec![],
                vec![sort_asc(colref("amount")), sort_asc(colref("id"))],
                "rn",
            )],
            vec![],
            vec![
                (colref("id"), "id".to_string()),
                (colref("amount"), "amount".to_string()),
            ],
            child,
        );

        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(&sql, "FROM \"public\".\"my_st\" st");
        assert_sql_contains(&sql, "Delete old window results for changed partitions");
        assert!(!sql.contains(" IS DISTINCT FROM o."), "fallback SQL: {sql}");
    }

    #[test]
    fn test_diff_window_ambiguous_identity_keeps_partition_replacement() {
        let mut ctx = test_ctx_with_st("public", "my_st");
        let child = scan_with_pk(1, "orders", "public", "o", &["id", "amount"], &["id"]);
        let tree = window(
            vec![window_expr(
                "ROW_NUMBER",
                vec![],
                vec![],
                vec![sort_asc(colref("amount"))],
                "rn",
            )],
            vec![],
            vec![
                (colref("id"), "id".to_string()),
                (colref("id"), "id_copy".to_string()),
                (colref("amount"), "amount".to_string()),
            ],
            child,
        );

        assert_eq!(tree.row_id_key_columns(), None);
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(&sql, "row_to_json(w)::text, row_number() OVER ()");
        assert_sql_contains(&sql, "Delete old window results for changed partitions");
        assert!(!sql.contains(" IS DISTINCT FROM o."), "fallback SQL: {sql}");
    }

    #[test]
    fn test_diff_window_non_rank_family_keeps_partition_replacement() {
        let mut ctx = test_ctx_with_st("public", "my_st");
        let child = scan_with_pk(
            1,
            "orders",
            "public",
            "o",
            &["id", "region", "amount"],
            &["id"],
        );
        let tree = window(
            vec![window_expr(
                "SUM",
                vec![colref("amount")],
                vec![colref("region")],
                vec![],
                "running_sum",
            )],
            vec![colref("region")],
            vec![
                (colref("id"), "id".to_string()),
                (colref("region"), "region".to_string()),
                (colref("amount"), "amount".to_string()),
            ],
            child,
        );

        assert_eq!(tree.row_id_key_columns(), None);
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(&sql, "row_to_json(w)::text, row_number() OVER ()");
        assert!(!sql.contains(" IS DISTINCT FROM o."), "fallback SQL: {sql}");
    }

    #[test]
    fn test_diff_window_changed_partition_detection() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "t", "public", "t", &["id", "grp", "val"]);
        let wf = window_expr(
            "SUM",
            vec![colref("val")],
            vec![colref("grp")],
            vec![],
            "running_sum",
        );
        let tree = window(
            vec![wf],
            vec![colref("grp")],
            vec![
                (colref("id"), "id".to_string()),
                (colref("grp"), "grp".to_string()),
                (colref("val"), "val".to_string()),
            ],
            child,
        );
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Should detect changed partitions via DISTINCT partition keys
        assert_sql_contains(&sql, "DISTINCT");
    }

    #[test]
    fn test_diff_window_unpartitioned() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "t", "public", "t", &["id", "val"]);
        let wf = window_expr(
            "ROW_NUMBER",
            vec![],
            vec![],
            vec![sort_asc(colref("val"))],
            "rn",
        );
        let tree = window(
            vec![wf],
            vec![], // no partition_by
            vec![
                (colref("id"), "id".to_string()),
                (colref("val"), "val".to_string()),
            ],
            child,
        );
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Un-partitioned: any change → recompute all
        assert_sql_contains(&sql, "LIMIT 1");
    }

    #[test]
    fn test_diff_window_not_deduplicated() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "t", "public", "t", &["id", "val"]);
        let wf = window_expr(
            "ROW_NUMBER",
            vec![],
            vec![],
            vec![sort_asc(colref("val"))],
            "rn",
        );
        let tree = window(
            vec![wf],
            vec![],
            vec![
                (colref("id"), "id".to_string()),
                (colref("val"), "val".to_string()),
            ],
            child,
        );
        let result = diff_window(&mut ctx, &tree).unwrap();
        assert!(!result.is_deduplicated);
    }

    #[test]
    fn test_diff_window_error_on_non_window_node() {
        let mut ctx = test_ctx_with_st("public", "st");
        let tree = scan(1, "t", "public", "t", &["id"]);
        let result = diff_window(&mut ctx, &tree);
        assert!(result.is_err());
    }

    /// Regression test: table-qualified column refs in PARTITION BY (e.g.
    /// `PARTITION BY p.category`) must NOT produce double-quoted identifiers
    /// like `""p"."category""` in the generated SQL.  The column should be
    /// referenced by its bare output name (`"category"`) throughout all CTEs.
    #[test]
    fn test_diff_window_qualified_partition_columns() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan(1, "products", "public", "p", &["name", "category", "price"]);
        let wf = window_expr(
            "RANK",
            vec![],
            // Partition by a table-qualified column ref: p.category
            vec![qcolref("p", "category")],
            vec![sort_asc(qcolref("p", "price"))],
            "category_rank",
        );
        let tree = window(
            vec![wf],
            // Shared partition_by also uses the qualified form
            vec![qcolref("p", "category")],
            vec![
                (qcolref("p", "name"), "name".to_string()),
                (qcolref("p", "category"), "category".to_string()),
                (qcolref("p", "price"), "price".to_string()),
            ],
            child,
        );
        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // The generated SQL must NOT contain double-quoted identifiers of
        // the form `""p"."category""` — that is the symptom of the bug.
        assert!(
            !sql.contains(r#"""p"."category"""#),
            "SQL contains double-quoted qualified ref (bug regression): {sql}"
        );

        // The column should appear as the bare identifier "category"
        assert!(
            sql.contains("\"category\"") || sql.contains("category"),
            "Expected bare 'category' column reference in SQL: {sql}"
        );

        // Standard shape checks
        assert!(result.columns.contains(&"category_rank".to_string()));
        assert_sql_contains(&sql, "DISTINCT");
        assert_sql_contains(&sql, "'D' AS \"__pgt_action\"");
        assert_sql_contains(&sql, "'I' AS \"__pgt_action\"");
    }

    #[test]
    fn test_diff_window_hash_prefilters_exact_partition_and_survivor_keys() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = scan_with_pk(
            1,
            "orders",
            "public",
            "o",
            &["id", "grp", "segment", "val"],
            &["id"],
        );
        let tree = window(
            vec![window_expr(
                "ROW_NUMBER",
                vec![],
                vec![colref("grp"), colref("segment")],
                vec![sort_asc(colref("val"))],
                "rn",
            )],
            vec![colref("grp"), colref("segment")],
            ["id", "grp", "segment", "val"]
                .iter()
                .map(|column| (colref(column), (*column).to_string()))
                .collect(),
            child,
        );

        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(
            &sql,
            "pg_catalog.hash_record_extended(ROW(st.\"grp\", st.\"segment\"), 0::bigint) = \
             pg_catalog.hash_record_extended(ROW(cp.\"grp\", cp.\"segment\"), 0::bigint)",
        );
        assert_sql_contains(&sql, "st.\"grp\" IS NOT DISTINCT FROM cp.\"grp\"");
        assert_sql_contains(&sql, "st.\"segment\" IS NOT DISTINCT FROM cp.\"segment\"");
        assert_sql_contains(
            &sql,
            "pg_catalog.hash_record_extended(ROW(d2.\"id\"), 0::bigint) = \
             pg_catalog.hash_record_extended(ROW(o.\"id\"), 0::bigint)",
        );
        assert_sql_contains(&sql, "d2.\"id\" IS NOT DISTINCT FROM o.\"id\"");
    }

    #[test]
    fn test_diff_window_infers_hash_safe_aggregate_group_key() {
        let mut ctx = test_ctx_with_st("public", "st");
        let child = aggregate(
            vec![colref("grp")],
            vec![count_star("n")],
            scan_with_pk(1, "orders", "public", "o", &["id", "grp"], &["id"]),
        );
        let tree = window(
            vec![window_expr(
                "ROW_NUMBER",
                vec![],
                vec![colref("grp")],
                vec![sort_asc(colref("n"))],
                "rn",
            )],
            vec![colref("grp")],
            vec![
                (colref("grp"), "grp".to_string()),
                (colref("n"), "n".to_string()),
            ],
            child,
        );

        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(
            &sql,
            "pg_catalog.hash_record_extended(ROW(st.\"grp\"), 0::bigint) = \
             pg_catalog.hash_record_extended(ROW(cp.\"grp\"), 0::bigint)",
        );
        assert_sql_contains(&sql, "st.\"grp\" IS NOT DISTINCT FROM cp.\"grp\"");
    }

    #[test]
    fn test_diff_window_collatable_partition_uses_exact_matching_only() {
        let mut ctx = test_ctx_with_st("public", "st");
        let mut child = scan_with_pk(
            1,
            "orders",
            "public",
            "o",
            &["id", "region", "val"],
            &["id"],
        );
        if let OpTree::Scan { columns, .. } = &mut child {
            columns
                .iter_mut()
                .find(|column| column.name == "region")
                .expect("region column")
                .type_oid = 25;
        }
        let tree = window(
            vec![window_expr(
                "ROW_NUMBER",
                vec![],
                vec![colref("region")],
                vec![sort_asc(colref("val"))],
                "rn",
            )],
            vec![colref("region")],
            vec![
                (colref("id"), "id".to_string()),
                (colref("region"), "region".to_string()),
                (colref("val"), "val".to_string()),
            ],
            child,
        );

        let result = diff_window(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(&sql, "st.\"region\" IS NOT DISTINCT FROM cp.\"region\"");
        assert!(!sql.contains("hash_record_extended(ROW(st.\"region\")"));
        assert_sql_contains(&sql, "pg_catalog.hash_record_extended(ROW(d2.\"id\")");
    }
}
