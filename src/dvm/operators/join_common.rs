//! Shared helpers for join differentiation operators.
//!
//! Provides snapshot SQL generation and condition rewriting that handle
//! both simple (Scan) and nested (join-of-join) children correctly.
//!
//! ## Nested join handling
//!
//! When a join child is itself a join (e.g., `(A ⋈ B) ⋈ C`), two things
//! differ from the simple binary case:
//!
//! 1. **Snapshot**: The "current state" of the left/right child is not
//!    a plain table reference but a subquery: `(SELECT a."id" AS "a__id",
//!    ... FROM a JOIN b ON ...)`.
//!
//! 2. **Condition rewriting**: The join condition references original
//!    table aliases (e.g., `o.prod_id = p.id`). For nested children,
//!    these aliases are *inside* the snapshot subquery and must be
//!    translated to disambiguated column names (e.g., `l."o__prod_id"`).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use crate::dvm::diff::quote_ident;
use crate::dvm::operators::aggregate::agg_to_rescan_sql;
use crate::dvm::parser::{
    AggExpr, AggFunc, Column, Expr, OpTree, SortExpr, WindowExpr, lateral_function_output_columns,
};

const MAX_POSTGRES_IDENTIFIER_BYTES: usize = 63;
const SNAPSHOT_COLUMN_HASH_SEED: u64 = 0x7067_745f_736e_6170;

pub(crate) fn snapshot_join_column_name(source_alias: &str, column_name: &str) -> String {
    let name = format!("{source_alias}__{column_name}");
    if name.len() <= MAX_POSTGRES_IDENTIFIER_BYTES {
        return name;
    }

    let hash = xxhash_rust::xxh64::xxh64(name.as_bytes(), SNAPSHOT_COLUMN_HASH_SEED);
    let suffix = format!("__{hash:016x}");
    let prefix_bytes = MAX_POSTGRES_IDENTIFIER_BYTES - suffix.len();
    let mut end = prefix_bytes.min(name.len());
    while end > 0 && !name.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{suffix}", &name[..end])
}

// ── Snapshot SQL generation ─────────────────────────────────────────────

fn format_subquery_snapshot_with_aliases(
    inner: &str,
    child_alias: &str,
    child_cols: &[String],
    selects: &[String],
) -> String {
    if crate::dvm::diff::has_duplicate_column_names(child_cols) {
        let ordinal_cols = (1..=child_cols.len())
            .map(|i| format!("col{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        return format!(
            "(SELECT {} FROM {} AS __sub({ordinal_cols}))",
            selects.join(", "),
            inner,
        );
    }

    let inner_selects: Vec<String> = child_cols
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} AS col{}", quote_ident(c), i + 1))
        .collect();
    format!(
        "(SELECT {} FROM (SELECT {} FROM {} {}) __sub)",
        selects.join(", "),
        inner_selects.join(", "),
        inner,
        quote_ident(child_alias),
    )
}

/// Build a SQL expression for the current snapshot of an operator subtree.
///
/// For `Scan` nodes, returns the quoted `"schema"."table"` reference.
/// For join nodes, returns a parenthesized subquery with disambiguated
/// column names matching the diff engine's output format.
///
/// Used in join delta formulas where one side of the join must reference
/// the current full state of the other side.
pub fn build_snapshot_sql(op: &OpTree) -> String {
    match op {
        OpTree::Scan {
            schema, table_name, ..
        } => {
            format!(
                "\"{}\".\"{}\"",
                schema.replace('"', "\"\""),
                table_name.replace('"', "\"\""),
            )
        }
        OpTree::CteScan { alias, body, .. } => {
            // Delegate to the body's snapshot when available (always in
            // production; `None` only in unit-test stubs that never call
            // this function).  This prevents the old bug where the CTE alias
            // (e.g. "p") was emitted as a bare relation name, causing
            // "relation 'p' does not exist" errors at refresh time.
            let Some(body) = body else {
                // Unit-test fallback — alias is not a real relation but we
                // cannot do better without a body.
                return quote_ident(alias);
            };

            let body_snap = build_snapshot_sql(body);
            let body_cols = body.output_columns();

            // Determine the CTE's effective output column names.
            let effective_cols = op.output_columns();

            // When body columns differ from effective CTE columns (due to
            // CTE-level column aliases), wrap in a renaming SELECT.
            if body_cols
                .iter()
                .zip(effective_cols.iter())
                .any(|(b, e)| b.as_str() != *e)
                || body_cols.len() != effective_cols.len()
            {
                let selects: Vec<String> = body_cols
                    .iter()
                    .zip(effective_cols.iter())
                    .map(|(src, dst)| {
                        if src.as_str() == *dst {
                            quote_ident(src)
                        } else {
                            format!("{} AS {}", quote_ident(src), quote_ident(dst))
                        }
                    })
                    .collect();
                format!(
                    "(SELECT {} FROM {} {})",
                    selects.join(", "),
                    body_snap,
                    quote_ident(body.alias()),
                )
            } else {
                body_snap
            }
        }
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => build_join_snapshot("JOIN", condition, left, right),
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => build_join_snapshot("LEFT JOIN", condition, left, right),
        OpTree::FullJoin {
            condition,
            left,
            right,
        } => build_join_snapshot("FULL JOIN", condition, left, right),
        OpTree::LateralFunction {
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            with_ordinality,
            is_left_join,
            join_condition,
            child,
        } => {
            let child_snap = build_snapshot_sql(child);
            build_lateral_function_snapshot(
                func_sql,
                alias,
                column_aliases,
                declared_columns,
                *with_ordinality,
                *is_left_join,
                join_condition.as_ref(),
                child,
                &child_snap,
            )
        }
        OpTree::Filter { predicate, child } => {
            build_filter_snapshot_sql(predicate, child, &build_snapshot_sql)
        }
        OpTree::Project {
            expressions,
            aliases,
            child,
        } => build_project_snapshot_sql(
            expressions,
            aliases,
            child,
            &build_snapshot_sql,
            &build_snapshot_inline_from,
        ),
        OpTree::Subquery {
            column_aliases,
            child,
            ..
        } => {
            if column_aliases.is_empty() {
                build_snapshot_sql(child)
            } else {
                // Subquery with column aliases (e.g., `(...) AS v("c1", "c2")`).
                // Wrap the child snapshot in a SELECT that renames columns
                // positionally to match the aliases.
                let inner = build_snapshot_sql(child);
                let child_alias = child.alias();
                // Use positional references (ordinal) to rename
                let output_columns = op.output_columns();
                let selects: Vec<String> = output_columns
                    .iter()
                    .enumerate()
                    .map(|(i, alias)| format!("__sub.col{} AS {}", i + 1, quote_ident(alias)))
                    .collect();
                // Wrap inner snapshot with ordinal column names
                let child_cols = child.output_columns();
                format_subquery_snapshot_with_aliases(&inner, child_alias, &child_cols, &selects)
            }
        }
        OpTree::Aggregate {
            group_by,
            aggregates,
            child,
        } => build_aggregate_snapshot_sql(
            group_by,
            aggregates,
            child,
            &build_snapshot_sql,
            &build_snapshot_inline_from,
        ),
        OpTree::UnionAll { children } => {
            let branches = children
                .iter()
                .enumerate()
                .map(|(index, child)| {
                    format!(
                        "SELECT * FROM {} {}",
                        build_snapshot_sql(child),
                        quote_ident(&format!("__pgt_union_{index}")),
                    )
                })
                .collect::<Vec<_>>();
            format!("({})", branches.join(" UNION ALL "))
        }
        OpTree::SemiJoin {
            condition,
            left,
            right,
        } => {
            let left_snap = build_snapshot_sql(left);
            let right_snap = build_snapshot_sql(right);
            // Use safe non-reserved aliases to avoid Expr::to_sql() emitting
            // unquoted reserved words like "join" (from InnerJoin.alias()).
            let left_alias = "__pgt_sl";
            let right_alias = "__pgt_sr";
            let cond = rewrite_join_condition(condition, left, left_alias, right, right_alias);
            format!(
                "(SELECT {la}.* FROM {left_snap} {la} WHERE EXISTS \
                 (SELECT 1 FROM {right_snap} {ra} WHERE {cond}))",
                la = quote_ident(left_alias),
                ra = quote_ident(right_alias),
            )
        }
        OpTree::AntiJoin {
            condition,
            null_aware_keys,
            left,
            right,
        } => {
            let left_snap = build_snapshot_sql(left);
            let right_snap = build_snapshot_sql(right);
            let left_alias = "__pgt_al";
            let right_alias = "__pgt_ar";
            let condition = null_aware_keys
                .as_ref()
                .map(|(lk, rk)| make_null_aware_condition(condition, lk, rk))
                .unwrap_or_else(|| condition.clone());
            let cond = rewrite_join_condition(&condition, left, left_alias, right, right_alias);
            format!(
                "(SELECT {la}.* FROM {left_snap} {la} WHERE NOT EXISTS \
                 (SELECT 1 FROM {right_snap} {ra} WHERE {cond}))",
                la = quote_ident(left_alias),
                ra = quote_ident(right_alias),
            )
        }
        OpTree::Window {
            window_exprs,
            pass_through,
            child,
            ..
        } => build_window_snapshot_sql(
            window_exprs,
            pass_through,
            child,
            &build_snapshot_sql,
            &build_snapshot_inline_from,
        ),
        _ => {
            // This node type cannot appear as a direct join child in a snapshot.
            // Raise a PostgreSQL-level error so the user gets a clear message
            // instead of a SQL syntax error from an injected comment.
            pgrx::error!(
                "pg_trickle: operator '{}' is not supported as a direct join source \
                 in DIFFERENTIAL/IMMEDIATE mode; rewrite the defining query to \
                 place this subquery in a named CTE or derived table.",
                op.node_kind()
            );
        }
    }
}

/// Add the NULL cases required by single-column SQL `NOT IN` to its equality.
pub(crate) fn make_null_aware_condition(
    condition: &Expr,
    left_key: &Expr,
    right_key: &Expr,
) -> Expr {
    match condition {
        Expr::BinaryOp { op, left, right } if op == "=" => {
            let same_order =
                left.to_sql() == left_key.to_sql() && right.to_sql() == right_key.to_sql();
            let reverse_order =
                left.to_sql() == right_key.to_sql() && right.to_sql() == left_key.to_sql();
            if same_order || reverse_order {
                let equality = condition.clone();
                let left_null = Expr::BinaryOp {
                    op: "IS".into(),
                    left: Box::new(left_key.clone()),
                    right: Box::new(Expr::Literal("NULL".into())),
                };
                let right_null = Expr::BinaryOp {
                    op: "IS".into(),
                    left: Box::new(right_key.clone()),
                    right: Box::new(Expr::Literal("NULL".into())),
                };
                Expr::BinaryOp {
                    op: "OR".into(),
                    left: Box::new(Expr::BinaryOp {
                        op: "OR".into(),
                        left: Box::new(equality),
                        right: Box::new(left_null),
                    }),
                    right: Box::new(right_null),
                }
            } else {
                condition.clone()
            }
        }
        Expr::BinaryOp { op, left, right } if op.eq_ignore_ascii_case("AND") => Expr::BinaryOp {
            op: op.clone(),
            left: Box::new(make_null_aware_condition(left, left_key, right_key)),
            right: Box::new(make_null_aware_condition(right, left_key, right_key)),
        },
        _ => condition.clone(),
    }
}

fn lateral_snapshot_columns(
    func_sql: &str,
    alias: &str,
    column_aliases: &[String],
    declared_columns: &[Column],
    with_ordinality: bool,
) -> Vec<String> {
    lateral_function_output_columns(
        func_sql,
        alias,
        column_aliases,
        declared_columns,
        with_ordinality,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_lateral_function_from_clause(
    func_sql: &str,
    alias: &str,
    column_aliases: &[String],
    declared_columns: &[Column],
    with_ordinality: bool,
    is_left_join: bool,
    join_condition: Option<&Expr>,
    child: &OpTree,
    child_snapshot: &str,
) -> String {
    let columns = lateral_snapshot_columns(
        func_sql,
        alias,
        column_aliases,
        declared_columns,
        with_ordinality,
    );
    let ordinality = if with_ordinality {
        " WITH ORDINALITY"
    } else {
        ""
    };
    let column_list = columns
        .iter()
        .map(|column| quote_ident(column))
        .collect::<Vec<_>>()
        .join(", ");
    let join_type = if is_left_join {
        "LEFT JOIN"
    } else if join_condition.is_some() {
        "JOIN"
    } else {
        "CROSS JOIN"
    };
    let join_clause = format!(
        "{child_snapshot} AS {child_alias} {join_type} LATERAL {func_sql}{ordinality} AS {alias_q} ({column_list})",
        child_alias = quote_ident(child.alias()),
        alias_q = quote_ident(alias),
    );
    match (is_left_join, join_condition) {
        (false, None) => join_clause,
        (_, condition) => format!(
            "{join_clause} ON {condition}",
            condition = condition.map(Expr::to_sql).unwrap_or_else(|| "true".into()),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_lateral_function_snapshot(
    func_sql: &str,
    alias: &str,
    column_aliases: &[String],
    declared_columns: &[Column],
    with_ordinality: bool,
    is_left_join: bool,
    join_condition: Option<&Expr>,
    child: &OpTree,
    child_snapshot: &str,
) -> String {
    let child_alias = child.alias();
    let mut selects = snapshot_output_columns(child)
        .iter()
        .map(|column| {
            format!(
                "{}.{} AS {}",
                quote_ident(child_alias),
                quote_ident(column),
                quote_ident(column),
            )
        })
        .collect::<Vec<_>>();
    selects.extend(
        lateral_snapshot_columns(
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            with_ordinality,
        )
        .iter()
        .map(|column| {
            format!(
                "{}.{} AS {}",
                quote_ident(alias),
                quote_ident(column),
                quote_ident(column),
            )
        }),
    );
    let from_clause = build_lateral_function_from_clause(
        func_sql,
        alias,
        column_aliases,
        declared_columns,
        with_ordinality,
        is_left_join,
        join_condition,
        child,
        child_snapshot,
    );
    format!("(SELECT {} FROM {from_clause})", selects.join(", "))
}

/// Return distinct FROM aliases for the left and right children of a join.
///
/// When both sides share the same default operator alias (e.g., two `InnerJoin`
/// subtrees both named `"join"` in a bushy join), suffix them with `_l` / `_r`
/// so PostgreSQL never rejects duplicate table aliases in the same `FROM`.
fn join_snapshot_aliases<'a>(left: &'a OpTree, right: &'a OpTree) -> (Cow<'a, str>, Cow<'a, str>) {
    let left_alias = left.alias();
    let right_alias = right.alias();
    if left_alias == right_alias {
        (
            Cow::Owned(format!("{left_alias}_l")),
            Cow::Owned(format!("{right_alias}_r")),
        )
    } else {
        (Cow::Borrowed(left_alias), Cow::Borrowed(right_alias))
    }
}

/// Build an inline FROM clause that keeps direct child aliases visible.
///
/// Returns the raw FROM clause string (e.g., `<left_snap> "a" FULL JOIN <right_snap> "b" ON ...`)
/// *without* a wrapping `(SELECT ... FROM ...)`. This preserves the original table aliases (`a`, `b`)
/// so that `Project` and `Aggregate` expressions can reference them directly.
fn build_inline_join_from_with(
    join_type: &str,
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
    snap_fn: &dyn Fn(&OpTree) -> String,
) -> String {
    let (left_alias, right_alias) = join_snapshot_aliases(left, right);
    let left_snap = snap_fn(left);
    let right_snap = snap_fn(right);
    let cond_sql = rewrite_join_condition(condition, left, &left_alias, right, &right_alias);
    format!(
        "{} {} {} {} {} ON {}",
        left_snap,
        quote_ident(&left_alias),
        join_type,
        right_snap,
        quote_ident(&right_alias),
        cond_sql,
    )
}

fn build_snapshot_inline_join_from(
    join_type: &str,
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
) -> String {
    build_inline_join_from_with(join_type, condition, left, right, &build_snapshot_sql)
}

/// When a `Project` or `Aggregate` node sits directly over a join, return an inline FROM clause
/// that keeps the original join table aliases accessible.
///
/// This prevents the "missing FROM-clause entry for table 'a'" error that arises when
/// wrapping a join snapshot subquery (aliased as `"join"` / `"full_join"` etc.) — inside
/// that subquery the original aliases `a`, `b` are no longer visible.
///
/// Returns `Some(from_clause)` for direct join or LATERAL-function children.
pub(crate) fn build_snapshot_inline_from(op: &OpTree) -> Option<String> {
    match op {
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => Some(build_snapshot_inline_join_from(
            "JOIN", condition, left, right,
        )),
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => Some(build_snapshot_inline_join_from(
            "LEFT JOIN",
            condition,
            left,
            right,
        )),
        OpTree::FullJoin {
            condition,
            left,
            right,
        } => Some(build_snapshot_inline_join_from(
            "FULL JOIN",
            condition,
            left,
            right,
        )),
        OpTree::LateralFunction {
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            with_ordinality,
            is_left_join,
            join_condition,
            child,
        } => Some(build_lateral_function_from_clause(
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            *with_ordinality,
            *is_left_join,
            join_condition.as_ref(),
            child,
            &build_snapshot_sql(child),
        )),
        // No recursion through Filter here (use prepare_snapshot_source to preserve predicates).
        _ => None,
    }
}

/// Build a snapshot subquery for a join node, optionally applying a `WHERE` predicate.
///
/// Produces a parenthesized SELECT with disambiguated column names:
/// ```sql
/// (SELECT l."id" AS "l__id", ..., r."id" AS "r__id", ...
///  FROM left_snap l JOIN right_snap r ON condition [WHERE pred])
/// ```
fn build_join_snapshot_with_filter(
    join_type: &str,
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
    where_predicate: Option<&Expr>,
    snap_fn: &dyn Fn(&OpTree) -> String,
) -> String {
    let left_snap = snap_fn(left);
    let right_snap = snap_fn(right);
    let left_prefix = left.alias();
    let right_prefix = right.alias();
    let (left_from_alias, right_from_alias) = join_snapshot_aliases(left, right);

    // Use snapshot_output_columns instead of output_columns to get the
    // correct disambiguated names that nested join snapshots produce.
    // For Scan children, these are the same as output_columns().
    // For join children, output_columns() returns raw names (c_custkey)
    // but the snapshot subquery aliases them as customer__c_custkey.
    let left_cols = snapshot_output_columns(left);
    let right_cols = snapshot_output_columns(right);

    let mut select_parts = Vec::new();
    for c in &left_cols {
        select_parts.push(format!(
            "{}.{} AS {}",
            quote_ident(&left_from_alias),
            quote_ident(c),
            quote_ident(&snapshot_join_column_name(left_prefix, c))
        ));
    }
    for c in &right_cols {
        select_parts.push(format!(
            "{}.{} AS {}",
            quote_ident(&right_from_alias),
            quote_ident(c),
            quote_ident(&snapshot_join_column_name(right_prefix, c))
        ));
    }

    // Rewrite condition (and optional WHERE predicate) for snapshot: use child FROM aliases.
    let cond_sql =
        rewrite_join_condition(condition, left, &left_from_alias, right, &right_from_alias);
    let where_sql = where_predicate
        .map(|pred| {
            format!(
                " WHERE {}",
                rewrite_join_condition(pred, left, &left_from_alias, right, &right_from_alias)
            )
        })
        .unwrap_or_default();

    format!(
        "(SELECT {} FROM {} {} {} {} {} ON {}{})",
        select_parts.join(", "),
        left_snap,
        quote_ident(&left_from_alias),
        join_type,
        right_snap,
        quote_ident(&right_from_alias),
        cond_sql,
        where_sql,
    )
}

fn build_join_snapshot(join_type: &str, condition: &Expr, left: &OpTree, right: &OpTree) -> String {
    build_join_snapshot_with_filter(join_type, condition, left, right, None, &build_snapshot_sql)
}

enum SnapshotExprContext<'a> {
    Inline(&'a OpTree),
    SingleAlias { child: &'a OpTree, alias: &'a str },
}

fn is_simple_lateral_child(op: &OpTree) -> bool {
    matches!(
        op,
        OpTree::Scan { .. } | OpTree::CteScan { .. } | OpTree::Subquery { .. }
    )
}

fn resolve_column_against_snapshot_child(
    child: &OpTree,
    table_alias: &str,
    column_name: &str,
    snap_cols: &[String],
) -> Option<String> {
    if let OpTree::Project {
        expressions,
        aliases,
        ..
    } = child
        && let Some(pos) = expressions.iter().position(|expr| {
            matches!(
                expr,
                Expr::ColumnRef {
                    table_alias: Some(a),
                    column_name: c,
                } if a == table_alias && c == column_name
            )
        })
        && let Some(alias) = aliases.get(pos)
    {
        return Some(alias.clone());
    }

    if let Some(disambiguated) = resolve_disambiguated_column(child, table_alias, column_name)
        && snap_cols.contains(&disambiguated)
    {
        return Some(disambiguated);
    }

    if (is_simple_source(child, table_alias) || has_source_alias(child, table_alias))
        && snap_cols.iter().any(|c| c == column_name)
    {
        return Some(column_name.to_string());
    }

    None
}

fn rewrite_expr_for_subquery_alias_except(
    expr: &Expr,
    child: &OpTree,
    target_alias: &str,
    keep_alias: Option<&str>,
) -> Expr {
    let snap_cols = snapshot_output_columns(child);
    rewrite_expr_for_subquery_alias_inner(expr, child, target_alias, keep_alias, &snap_cols)
}

fn rewrite_expr_for_subquery_alias_inner(
    expr: &Expr,
    child: &OpTree,
    target_alias: &str,
    keep_alias: Option<&str>,
    snap_cols: &[String],
) -> Expr {
    match expr {
        Expr::ColumnRef {
            table_alias: Some(alias),
            column_name,
        } => {
            if alias == target_alias || keep_alias == Some(alias.as_str()) {
                return expr.clone();
            }
            if let Some(resolved) =
                resolve_column_against_snapshot_child(child, alias, column_name, snap_cols)
            {
                Expr::ColumnRef {
                    table_alias: Some(target_alias.to_string()),
                    column_name: resolved,
                }
            } else {
                expr.clone()
            }
        }
        Expr::ColumnRef {
            table_alias: None,
            column_name,
        } => {
            if snap_cols.iter().any(|c| c == column_name) {
                return expr.clone();
            }
            if let Some(source_alias) = find_column_source(child, column_name)
                && let Some(resolved) = resolve_column_against_snapshot_child(
                    child,
                    &source_alias,
                    column_name,
                    snap_cols,
                )
            {
                Expr::ColumnRef {
                    table_alias: Some(target_alias.to_string()),
                    column_name: resolved,
                }
            } else {
                expr.clone()
            }
        }
        Expr::BinaryOp { op, left, right } => Expr::BinaryOp {
            op: op.clone(),
            left: Box::new(rewrite_expr_for_subquery_alias_inner(
                left,
                child,
                target_alias,
                keep_alias,
                snap_cols,
            )),
            right: Box::new(rewrite_expr_for_subquery_alias_inner(
                right,
                child,
                target_alias,
                keep_alias,
                snap_cols,
            )),
        },
        Expr::FuncCall { func_name, args } => Expr::FuncCall {
            func_name: func_name.clone(),
            args: args
                .iter()
                .map(|a| {
                    rewrite_expr_for_subquery_alias_inner(
                        a,
                        child,
                        target_alias,
                        keep_alias,
                        snap_cols,
                    )
                })
                .collect(),
        },
        Expr::Raw(sql) => {
            let rewritten = crate::dvm::operators::filter::replace_qualified_column_refs_with(
                sql,
                |raw_alias, column| {
                    if raw_alias == target_alias || keep_alias == Some(raw_alias) {
                        return None;
                    }
                    let resolved =
                        resolve_column_against_snapshot_child(child, raw_alias, column, snap_cols)?;
                    Some(format!(
                        "{}.{}",
                        quote_ident(target_alias),
                        quote_ident(&resolved)
                    ))
                },
            );
            Expr::Raw(rewritten)
        }
        Expr::Literal(_) | Expr::Star { .. } => expr.clone(),
    }
}

fn rewrite_expr_for_inline_base(expr: &Expr, base: &OpTree) -> Expr {
    match base {
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => {
            let (left_alias, right_alias) = join_snapshot_aliases(left, right);
            rewrite_expr_for_join(expr, left, &left_alias, right, &right_alias)
        }
        OpTree::LateralFunction {
            alias: func_alias,
            child,
            ..
        } if !is_simple_lateral_child(child) => {
            rewrite_expr_for_subquery_alias_except(expr, child, child.alias(), Some(func_alias))
        }
        _ => expr.clone(),
    }
}

fn rewrite_expr_for_snapshot_ctx(expr: &Expr, ctx: &SnapshotExprContext<'_>) -> Expr {
    match ctx {
        SnapshotExprContext::Inline(base) => rewrite_expr_for_inline_base(expr, base),
        SnapshotExprContext::SingleAlias { child, alias } => {
            rewrite_expr_for_subquery_alias_except(expr, child, alias, None)
        }
    }
}

fn rewrite_agg_for_snapshot(agg: &AggExpr, ctx: &SnapshotExprContext<'_>) -> AggExpr {
    let rewrite_raw =
        |raw: &str| rewrite_expr_for_snapshot_ctx(&Expr::Raw(raw.to_string()), ctx).to_sql();
    let function = match &agg.function {
        AggFunc::JsonObjectAggStd(raw) => AggFunc::JsonObjectAggStd(rewrite_raw(raw)),
        AggFunc::JsonArrayAggStd(raw) => AggFunc::JsonArrayAggStd(rewrite_raw(raw)),
        AggFunc::ComplexExpression(raw) => AggFunc::ComplexExpression(rewrite_raw(raw)),
        AggFunc::UserDefined(raw) => AggFunc::UserDefined(rewrite_raw(raw)),
        other => other.clone(),
    };
    AggExpr {
        analyzed_argument: agg.analyzed_argument.clone(),
        function,
        argument: agg
            .argument
            .as_ref()
            .map(|e| rewrite_expr_for_snapshot_ctx(e, ctx)),
        alias: agg.alias.clone(),
        is_distinct: agg.is_distinct,
        second_arg: agg
            .second_arg
            .as_ref()
            .map(|e| rewrite_expr_for_snapshot_ctx(e, ctx)),
        filter: agg
            .filter
            .as_ref()
            .map(|e| rewrite_expr_for_snapshot_ctx(e, ctx)),
        order_within_group: agg.order_within_group.as_ref().map(|sorts| {
            sorts
                .iter()
                .map(|s| SortExpr {
                    expr: rewrite_expr_for_snapshot_ctx(&s.expr, ctx),
                    ascending: s.ascending,
                    nulls_first: s.nulls_first,
                })
                .collect()
        }),
        statistical_support: agg.statistical_support.clone(),
    }
}

fn unwrap_filters_for_snapshot(op: &OpTree) -> (Vec<&Expr>, &OpTree) {
    let mut predicates = Vec::new();
    let mut current = op;
    while let OpTree::Filter { predicate, child } = current {
        predicates.push(predicate);
        current = child;
    }
    let can_unwrap = matches!(
        current,
        OpTree::InnerJoin { .. }
            | OpTree::LeftJoin { .. }
            | OpTree::FullJoin { .. }
            | OpTree::LateralFunction { .. }
            | OpTree::Scan { .. }
            | OpTree::CteScan { .. }
            | OpTree::Subquery { .. }
    );
    if can_unwrap {
        predicates.reverse();
        (predicates, current)
    } else {
        (Vec::new(), op)
    }
}

fn prepare_snapshot_source<'a>(
    child: &'a OpTree,
    snap_fn: &dyn Fn(&OpTree) -> String,
    inline_from_fn: &dyn Fn(&OpTree) -> Option<String>,
) -> (String, String, SnapshotExprContext<'a>) {
    let (predicates, base) = unwrap_filters_for_snapshot(child);
    if let Some(from_clause) = inline_from_fn(base) {
        let ctx = SnapshotExprContext::Inline(base);
        let where_sql = if predicates.is_empty() {
            String::new()
        } else {
            let conds: Vec<String> = predicates
                .iter()
                .map(|p| rewrite_expr_for_snapshot_ctx(p, &ctx).to_sql())
                .collect();
            format!(" WHERE {}", conds.join(" AND "))
        };
        (from_clause, where_sql, ctx)
    } else {
        let inner = snap_fn(base);
        let alias = base.alias();
        let from_clause = format!("{inner} {}", quote_ident(alias));
        let ctx = SnapshotExprContext::SingleAlias { child: base, alias };
        let where_sql = if predicates.is_empty() {
            String::new()
        } else {
            let conds: Vec<String> = predicates
                .iter()
                .map(|p| rewrite_expr_for_snapshot_ctx(p, &ctx).to_sql())
                .collect();
            format!(" WHERE {}", conds.join(" AND "))
        };
        (from_clause, where_sql, ctx)
    }
}

fn build_filter_snapshot_sql(
    predicate: &Expr,
    child: &OpTree,
    snap_fn: &dyn Fn(&OpTree) -> String,
) -> String {
    match child {
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => build_join_snapshot_with_filter(
            "JOIN",
            condition,
            left,
            right,
            Some(predicate),
            snap_fn,
        ),
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => build_join_snapshot_with_filter(
            "LEFT JOIN",
            condition,
            left,
            right,
            Some(predicate),
            snap_fn,
        ),
        OpTree::FullJoin {
            condition,
            left,
            right,
        } => build_join_snapshot_with_filter(
            "FULL JOIN",
            condition,
            left,
            right,
            Some(predicate),
            snap_fn,
        ),
        OpTree::Aggregate { .. } => {
            let child_snap = snap_fn(child);
            let pred =
                rewrite_expr_for_subquery_alias_except(predicate, child, "__having_sub", None);
            format!(
                "(SELECT * FROM {} __having_sub WHERE {})",
                child_snap,
                pred.to_sql()
            )
        }
        _ => {
            let child_snap = snap_fn(child);
            let alias = child.alias();
            let pred = rewrite_expr_for_subquery_alias_except(predicate, child, alias, None);
            format!(
                "(SELECT * FROM {} {} WHERE {})",
                child_snap,
                quote_ident(alias),
                pred.to_sql()
            )
        }
    }
}

pub(super) fn build_project_snapshot_sql(
    expressions: &[Expr],
    aliases: &[String],
    child: &OpTree,
    snap_fn: &dyn Fn(&OpTree) -> String,
    inline_from_fn: &dyn Fn(&OpTree) -> Option<String>,
) -> String {
    let child_columns = child.output_columns();
    let (mut from_clause, where_sql, expr_ctx) =
        prepare_snapshot_source(child, snap_fn, inline_from_fn);
    let positional = (matches!(child, OpTree::Aggregate { .. })
        && crate::dvm::diff::has_duplicate_column_names(&child_columns))
    .then(|| {
        let names = crate::dvm::diff::unique_positional_column_names(&child_columns);
        let list = names
            .iter()
            .map(|name| quote_ident(name))
            .collect::<Vec<_>>();
        from_clause.push_str(&format!("({})", list.join(", ")));
        list
    });
    let selects: Vec<String> = expressions
        .iter()
        .zip(aliases.iter())
        .enumerate()
        .map(|(index, (expr, alias))| {
            if let Some(columns) = &positional
                && let OpTree::Aggregate { group_by, .. } = child
                && let Some(pos) =
                    super::project::aggregate_group_position(expressions, group_by, index)
                && let Some(column) = columns.get(pos)
            {
                return format!("{column} AS {}", quote_ident(alias));
            }
            let expr = crate::dvm::operators::project::rewrite_aggregate_projection_expr(
                expr,
                &child_columns,
                child,
            )
            .unwrap_or_else(|| expr.clone());
            let expr = rewrite_expr_for_snapshot_ctx(&expr, &expr_ctx);
            let expr_sql = expr.to_sql();
            let alias_ident = quote_ident(alias);
            if expr_sql == *alias {
                alias_ident
            } else {
                format!("{expr_sql} AS {alias_ident}")
            }
        })
        .collect();
    format!(
        "(SELECT {} FROM {from_clause}{where_sql})",
        selects.join(", ")
    )
}

fn build_aggregate_snapshot_sql(
    group_by: &[Expr],
    aggregates: &[AggExpr],
    child: &OpTree,
    snap_fn: &dyn Fn(&OpTree) -> String,
    inline_from_fn: &dyn Fn(&OpTree) -> Option<String>,
) -> String {
    let (from_clause, where_sql, expr_ctx) =
        prepare_snapshot_source(child, snap_fn, inline_from_fn);
    let mut selects = Vec::with_capacity(group_by.len() + aggregates.len());
    let mut group_by_items = Vec::with_capacity(group_by.len());
    let names = crate::dvm::parser::aggregate_group_names(group_by, aggregates);
    for (expr, name) in group_by.iter().zip(names) {
        let rewritten = rewrite_expr_for_snapshot_ctx(expr, &expr_ctx);
        let rewritten_sql = rewritten.to_sql();
        if rewritten_sql == expr.to_sql() && name == expr.output_name() {
            selects.push(rewritten_sql.clone());
        } else {
            selects.push(format!("{rewritten_sql} AS {}", quote_ident(&name)));
        }
        group_by_items.push(rewritten_sql);
    }
    for agg in aggregates {
        let rewritten_agg = rewrite_agg_for_snapshot(agg, &expr_ctx);
        selects.push(format!(
            "{} AS {}",
            agg_to_rescan_sql(&rewritten_agg),
            quote_ident(&agg.alias),
        ));
    }
    let gb = if group_by_items.is_empty() {
        String::new()
    } else {
        format!(" GROUP BY {}", group_by_items.join(", "))
    };
    format!(
        "(SELECT {} FROM {from_clause}{where_sql}{gb})",
        selects.join(", "),
    )
}

fn build_window_snapshot_sql(
    window_exprs: &[WindowExpr],
    pass_through: &[(Expr, String)],
    child: &OpTree,
    snap_fn: &dyn Fn(&OpTree) -> String,
    inline_from_fn: &dyn Fn(&OpTree) -> Option<String>,
) -> String {
    let (from_clause, where_sql, expr_ctx) =
        prepare_snapshot_source(child, snap_fn, inline_from_fn);
    let mut selects = Vec::with_capacity(pass_through.len() + window_exprs.len());
    for (expr, alias) in pass_through {
        let rewritten = rewrite_expr_for_snapshot_ctx(expr, &expr_ctx);
        let rewritten_sql = rewritten.to_sql();
        if rewritten_sql == *alias {
            selects.push(quote_ident(alias));
        } else {
            selects.push(format!("{rewritten_sql} AS {}", quote_ident(alias)));
        }
    }
    for w in window_exprs {
        let rewritten_w = WindowExpr {
            func_name: w.func_name.clone(),
            args: w
                .args
                .iter()
                .map(|a| rewrite_expr_for_snapshot_ctx(a, &expr_ctx))
                .collect(),
            partition_by: w
                .partition_by
                .iter()
                .map(|p| rewrite_expr_for_snapshot_ctx(p, &expr_ctx))
                .collect(),
            order_by: w
                .order_by
                .iter()
                .map(|s| SortExpr {
                    expr: rewrite_expr_for_snapshot_ctx(&s.expr, &expr_ctx),
                    ascending: s.ascending,
                    nulls_first: s.nulls_first,
                })
                .collect(),
            frame_clause: w.frame_clause.clone(),
            alias: w.alias.clone(),
        };
        selects.push(format!(
            "{} AS {}",
            rewritten_w.to_sql(),
            quote_ident(&w.alias)
        ));
    }
    format!(
        "(SELECT {} FROM {from_clause}{where_sql})",
        selects.join(", "),
    )
}

/// Build an inline pre-change source `(from_sql, where_sql, rewritten_group_by)` for
/// intermediate aggregate old-state rescanning without `EXCEPT ALL` when `SnapshotPlan`
/// supports per-leaf or combined pre-change reconstruction.
pub(crate) fn build_pre_change_aggregate_rescan_parts(
    child: &OpTree,
    group_by: &[Expr],
    aggregates: &[AggExpr],
    scan_delta_ctes: &HashMap<(u32, String), String>,
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
) -> (String, String, Vec<Expr>, Vec<AggExpr>) {
    let snap_fn = |node: &OpTree| {
        build_pre_change_snapshot_sql(node, scan_delta_ctes, policy, st_source_pgt_ids)
    };
    let inline_fn = |node: &OpTree| {
        build_pre_change_inline_from(node, scan_delta_ctes, policy, st_source_pgt_ids)
    };
    let (from_clause, where_sql, expr_ctx) = prepare_snapshot_source(child, &snap_fn, &inline_fn);
    let rewritten_group_by = group_by
        .iter()
        .map(|e| rewrite_expr_for_snapshot_ctx(e, &expr_ctx))
        .collect();
    let rewritten_aggs = aggregates
        .iter()
        .map(|a| rewrite_agg_for_snapshot(a, &expr_ctx))
        .collect();
    (from_clause, where_sql, rewritten_group_by, rewritten_aggs)
}

// ── DI-2: NOT EXISTS anti-join for pre-change snapshot ──────────────────

/// Build the pk_hash expression for a Scan node matching the CDC trigger's
/// hash computation.
///
/// For single- and multi-column keys, emits the typed V3 `SCAN_KEY` identity.
/// For keyless tables: uses all columns as hash input.
fn build_pk_hash_expr(
    alias: &str,
    columns: &[crate::dvm::parser::Column],
    pk_columns: &[String],
) -> String {
    let hash_cols: Vec<&str> = if pk_columns.is_empty() {
        columns.iter().map(|c| c.name.as_str()).collect()
    } else {
        pk_columns.iter().map(|s| s.as_str()).collect()
    };
    let hash_args: Vec<String> = hash_cols
        .iter()
        .map(|c| format!("{}.{}", quote_ident(alias), quote_ident(c)))
        .collect();
    crate::hash::build_row_identity_expr(
        if pk_columns.is_empty() {
            "KEYLESS_ROW"
        } else {
            "SCAN_KEY"
        },
        &hash_args,
    )
}

/// How each Scan leaf's pre-change state is reconstructed.
#[derive(Debug, Default)]
pub struct LeafSnapshotPolicy {
    /// DI-2: sources whose delta is large enough to prefer EXCEPT ALL.
    pub fallback_oids: HashSet<u32>,
    /// Unfiltered bounded sources whose own indexes joins can still probe.
    pub probe_sources: HashMap<u32, String>,
}

/// Type of a source column visible under `alias`, if it is unambiguous.
fn leaf_column_type(tree: &OpTree, alias: &str, column: &str) -> Option<u32> {
    match tree {
        OpTree::Scan {
            alias: scan_alias,
            columns,
            ..
        } if scan_alias == alias => columns
            .iter()
            .find(|candidate| candidate.name == column)
            .map(|candidate| candidate.type_oid),
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => {
            leaf_column_type(left, alias, column).or_else(|| leaf_column_type(right, alias, column))
        }
        OpTree::Filter { child, .. } => leaf_column_type(child, alias, column),
        _ => None,
    }
}

/// Whether a leaf's changed-row filter may run after the expressions above it.
///
/// Flattened leaves let PostgreSQL order that anti-join freely, so a join-level
/// expression may see rows that are not part of the snapshot. Only plain
/// comparisons of built-in types without a narrowing cast are certain not to
/// raise an error for such a row.
pub(crate) fn tolerates_extra_leaf_rows(tree: &OpTree) -> bool {
    fn comparable(left: &Expr, right: &Expr, tree: &OpTree) -> bool {
        // User-defined types can bring their own comparison functions.
        let builtin = |expr: &Expr| match expr {
            Expr::ColumnRef {
                table_alias: Some(alias),
                column_name,
            } => leaf_column_type(tree, alias, column_name)
                .filter(|&oid| oid < pgrx::pg_sys::FirstNormalObjectId),
            _ => None,
        };
        match (left, right) {
            (Expr::Literal(_), Expr::Literal(_)) => true,
            (column, Expr::Literal(_)) | (Expr::Literal(_), column) => builtin(column).is_some(),
            _ => match (builtin(left), builtin(right)) {
                (Some(a), Some(b)) => {
                    // int8, int2 and int4 compare without a cast.
                    a == b || [a, b].iter().all(|oid| matches!(oid, 20 | 21 | 23))
                }
                _ => false,
            },
        }
    }
    fn infallible(expr: &Expr, tree: &OpTree) -> bool {
        match expr {
            Expr::ColumnRef { .. } | Expr::Literal(_) => true,
            Expr::BinaryOp { op, left, right } => match op.to_ascii_uppercase().as_str() {
                "AND" | "OR" => infallible(left, tree) && infallible(right, tree),
                "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" => comparable(left, right, tree),
                _ => false,
            },
            _ => false,
        }
    }
    fn check(tree: &OpTree, in_join: bool) -> bool {
        match tree {
            OpTree::Scan { .. } => true,
            OpTree::InnerJoin {
                condition,
                left,
                right,
            }
            | OpTree::LeftJoin {
                condition,
                left,
                right,
            }
            | OpTree::FullJoin {
                condition,
                left,
                right,
            } => infallible(condition, tree) && check(left, true) && check(right, true),
            // A single-source filter runs on the scan in either leaf form.
            OpTree::Filter { predicate, child } => {
                (infallible(predicate, tree) || matches!(child.as_ref(), OpTree::Scan { .. }))
                    && check(child, in_join)
            }
            OpTree::Project {
                expressions, child, ..
            } => {
                (!in_join || expressions.iter().all(|e| infallible(e, tree)))
                    && check(child, in_join)
            }
            OpTree::Subquery { child, .. } => check(child, in_join),
            // Affected-group filters turn grouping expressions, including those
            // projected below, into join expressions.
            OpTree::Aggregate {
                group_by, child, ..
            } => !in_join && group_by.iter().all(|e| infallible(e, tree)) && check(child, true),
            OpTree::Distinct { child } => !in_join && check(child, true),
            _ => false,
        }
    }
    check(tree, false)
}

/// DI-2: Build a pre-change snapshot for any non-join child operator.
///
/// For `Scan` nodes, generates a NOT EXISTS anti-join against the delta
/// CTE's `__pgt_row_id` (pk_hash match), which replaces the expensive
/// EXCEPT ALL that required sorting/hashing the full base table.
///
/// When a Scan's `table_oid` is in `fallback_oids`, the NOT EXISTS
/// optimisation is bypassed in favour of EXCEPT ALL. This per-leaf
/// conditional fallback (DI-2) is activated when the delta exceeds
/// `max_delta_fraction` for that specific source table, making the
/// hash-based EXCEPT ALL more efficient than indexed NOT EXISTS.
///
/// For non-`Scan` children (Filter, Subquery, Aggregate, etc.), falls
/// back to the traditional EXCEPT ALL approach.
pub fn build_leaf_snapshot_sql(
    op: &OpTree,
    delta_cte: &str,
    data_cols: &[String],
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
) -> String {
    build_filtered_leaf_snapshot_sql(op, delta_cte, data_cols, policy, st_source_pgt_ids, None)
}

/// Apply the same key restriction to every multiset arm before reconstruction;
/// PostgreSQL cannot push an IN subquery through the outer EXCEPT ALL itself.
pub fn build_filtered_leaf_snapshot_sql(
    op: &OpTree,
    delta_cte: &str,
    data_cols: &[String],
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
    predicate: Option<&str>,
) -> String {
    let where_filter = predicate
        .map(|p| format!(" WHERE ({p})"))
        .unwrap_or_default();
    let and_filter = predicate.map(|p| format!(" AND ({p})")).unwrap_or_default();
    let col_list: String = data_cols
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");

    match op {
        OpTree::Scan {
            schema,
            table_name,
            alias,
            columns,
            pk_columns,
            table_oid,
        } => {
            // Keyless rows require bag subtraction to preserve unchanged duplicate copies.
            if pk_columns.is_empty() || policy.fallback_oids.contains(table_oid) {
                let table = build_snapshot_sql(op);
                format!(
                    "(SELECT {col_list} FROM {table} {alias_q}{where_filter} \
                     EXCEPT ALL \
                     SELECT {col_list} FROM {delta_cte} WHERE __pgt_action = 'I'{and_filter} \
                     UNION ALL \
                     SELECT {col_list} FROM {delta_cte} WHERE __pgt_action = 'D'{and_filter})",
                    alias_q = quote_ident(alias),
                )
            } else {
                let pk_hash_expr = if st_source_pgt_ids.contains_key(table_oid) {
                    format!("{}.{}", quote_ident(alias), quote_ident("__pgt_row_id"))
                } else {
                    build_pk_hash_expr(alias, columns, pk_columns)
                };
                if let Some(live) = policy.probe_sources.get(table_oid) {
                    // PostgreSQL hides a source's indexes from outer joins when
                    // its UNION ALL arm has a WHERE clause. Keep both arms bare
                    // and remove future and changed rows above the union.
                    return format!(
                        "(SELECT {col_list} FROM (\
                           SELECT {col_list}, __pgt_future, {pk_hash_expr} AS __pgt_live_row_id \
                           FROM {live} {alias_q} \
                           UNION ALL \
                           SELECT {col_list}, NULL, NULL FROM {delta_cte} WHERE __pgt_action = 'D'\
                         ) __pgt_old \
                         WHERE COALESCE(__pgt_old.__pgt_future::int, 0) <> 1 \
                         AND NOT EXISTS (\
                           SELECT 1 FROM {delta_cte} __pgt_d \
                           WHERE pgtrickle.row_probe_v1(__pgt_d.__pgt_row_id) = pgtrickle.row_probe_v1(__pgt_old.__pgt_live_row_id) \
                             AND __pgt_d.__pgt_row_id = __pgt_old.__pgt_live_row_id\
                         ){and_filter})",
                        alias_q = quote_ident(alias),
                    );
                }
                format!(
                    "(SELECT {col_list} FROM \"{schema}\".\"{table_name}\" {alias_q} \
                     WHERE NOT EXISTS (\
                       SELECT 1 FROM {delta_cte} __pgt_d \
                       WHERE pgtrickle.row_probe_v1(__pgt_d.__pgt_row_id) = pgtrickle.row_probe_v1({pk_hash_expr}) \
                         AND __pgt_d.__pgt_row_id = {pk_hash_expr}\
                     ){and_filter} \
                     UNION ALL \
                     SELECT {col_list} FROM {delta_cte} WHERE __pgt_action = 'D'{and_filter})",
                    schema = schema.replace('"', "\"\""),
                    table_name = table_name.replace('"', "\"\""),
                    alias_q = quote_ident(alias),
                )
            }
        }
        _ => {
            // Fallback: EXCEPT ALL for non-Scan children (Filter, Subquery, etc.)
            let table = build_snapshot_sql(op);
            let alias = op.alias();
            format!(
                "(SELECT {col_list} FROM {table} {alias_q}{where_filter} \
                 EXCEPT ALL \
                 SELECT {col_list} FROM {delta_cte} WHERE __pgt_action = 'I'{and_filter} \
                 UNION ALL \
                 SELECT {col_list} FROM {delta_cte} WHERE __pgt_action = 'D'{and_filter})",
                alias_q = quote_ident(alias),
            )
        }
    }
}

// ── EC01B-1: Per-leaf CTE-based pre-change snapshot ─────────────────────

/// Build a SQL expression for the pre-change (L₀/R₀) snapshot of an
/// operator subtree using per-leaf CTE-based snapshots.
///
/// Instead of the expensive approach of materializing the entire join
/// result and applying `EXCEPT ALL` against the combined join delta, this
/// function decomposes the snapshot into per-leaf pre-change states that
/// are individually cheap to compute, then re-joins them.
///
/// **For Scan leaves**: uses NOT EXISTS anti-join (DI-2) for fast pk-hash
///   matching against the delta CTE.
///
/// **For join nodes**: recursively builds pre-change children and joins
///   them with the original condition and column disambiguation.
///
/// **Semantic equivalence**: For INNER/LEFT/FULL JOINs, the join of
/// per-leaf pre-change states is identical to the pre-change state of
/// the join. This avoids materializing the full join result (which can
/// spill GBs of temp files for deep join trees at any scale factor).
///
/// `scan_delta_ctes` maps each source OID and Scan alias to its delta CTE name, as
/// populated by `diff_scan` during the diff traversal.
///
/// DI-2: For Scan leaves, uses NOT EXISTS anti-join against the delta
/// CTE's `__pgt_row_id` (pk_hash) instead of the expensive EXCEPT ALL.
/// Keyless scans and sources in `fallback_oids` use EXCEPT ALL instead.
pub fn build_pre_change_snapshot_sql(
    op: &OpTree,
    scan_delta_ctes: &HashMap<(u32, String), String>,
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
) -> String {
    match op {
        OpTree::Scan {
            alias,
            columns,
            table_oid,
            ..
        } => {
            if let Some(delta_cte) = scan_delta_ctes.get(&(*table_oid, alias.clone())) {
                // Reconstruct this source's old rows without alias collisions across UNION branches.
                let data_cols: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
                build_leaf_snapshot_sql(op, delta_cte, &data_cols, policy, st_source_pgt_ids)
            } else {
                // No delta for this scan — fall back to current state
                build_snapshot_sql(op)
            }
        }
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => build_pre_change_join_snapshot(
            "JOIN",
            condition,
            left,
            right,
            scan_delta_ctes,
            policy,
            st_source_pgt_ids,
        ),
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => build_pre_change_join_snapshot(
            "LEFT JOIN",
            condition,
            left,
            right,
            scan_delta_ctes,
            policy,
            st_source_pgt_ids,
        ),
        OpTree::FullJoin {
            condition,
            left,
            right,
        } => build_pre_change_join_snapshot(
            "FULL JOIN",
            condition,
            left,
            right,
            scan_delta_ctes,
            policy,
            st_source_pgt_ids,
        ),
        OpTree::Filter { child, predicate } => {
            let snap_fn = |node: &OpTree| {
                build_pre_change_snapshot_sql(node, scan_delta_ctes, policy, st_source_pgt_ids)
            };
            build_filter_snapshot_sql(predicate, child, &snap_fn)
        }
        OpTree::Project {
            expressions,
            aliases,
            child,
        } => {
            let snap_fn = |node: &OpTree| {
                build_pre_change_snapshot_sql(node, scan_delta_ctes, policy, st_source_pgt_ids)
            };
            let inline_fn = |node: &OpTree| {
                build_pre_change_inline_from(node, scan_delta_ctes, policy, st_source_pgt_ids)
            };
            build_project_snapshot_sql(expressions, aliases, child, &snap_fn, &inline_fn)
        }
        OpTree::LateralFunction {
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            with_ordinality,
            is_left_join,
            join_condition,
            child,
        } => {
            let child_snap =
                build_pre_change_snapshot_sql(child, scan_delta_ctes, policy, st_source_pgt_ids);
            build_lateral_function_snapshot(
                func_sql,
                alias,
                column_aliases,
                declared_columns,
                *with_ordinality,
                *is_left_join,
                join_condition.as_ref(),
                child,
                &child_snap,
            )
        }
        OpTree::Subquery {
            column_aliases,
            child,
            ..
        } => {
            if column_aliases.is_empty() {
                build_pre_change_snapshot_sql(child, scan_delta_ctes, policy, st_source_pgt_ids)
            } else {
                // Mirror the ordinal-renaming logic from build_snapshot_sql:
                // wrap the child in a SELECT that renames columns positionally
                // to match the subquery's column aliases.
                let inner = build_pre_change_snapshot_sql(
                    child,
                    scan_delta_ctes,
                    policy,
                    st_source_pgt_ids,
                );
                let child_alias = child.alias();
                let child_cols = child.output_columns();
                let output_columns = op.output_columns();
                let selects: Vec<String> = output_columns
                    .iter()
                    .enumerate()
                    .map(|(i, alias)| format!("__sub.col{} AS {}", i + 1, quote_ident(alias)))
                    .collect();
                format_subquery_snapshot_with_aliases(&inner, child_alias, &child_cols, &selects)
            }
        }
        OpTree::Aggregate {
            group_by,
            aggregates,
            child,
        } => {
            let snap_fn = |node: &OpTree| {
                build_pre_change_snapshot_sql(node, scan_delta_ctes, policy, st_source_pgt_ids)
            };
            let inline_fn = |node: &OpTree| {
                build_pre_change_inline_from(node, scan_delta_ctes, policy, st_source_pgt_ids)
            };
            build_aggregate_snapshot_sql(group_by, aggregates, child, &snap_fn, &inline_fn)
        }
        OpTree::UnionAll { children } => {
            let branches = children
                .iter()
                .enumerate()
                .map(|(index, child)| {
                    format!(
                        "SELECT * FROM {} {}",
                        build_pre_change_snapshot_sql(
                            child,
                            scan_delta_ctes,
                            policy,
                            st_source_pgt_ids,
                        ),
                        quote_ident(&format!("__pgt_union_{index}")),
                    )
                })
                .collect::<Vec<_>>();
            format!("({})", branches.join(" UNION ALL "))
        }
        OpTree::CteScan { alias, body, .. } => {
            let Some(body) = body else {
                return build_snapshot_sql(op);
            };

            // CteScan keeps a clone of its body from before the registry's
            // column-pruning pass. Prune that clone before building its
            // snapshot so its leaf delta CTEs expose the same columns.
            let mut body = body.as_ref().clone();
            body.prune_scan_columns();
            let body_snap =
                build_pre_change_snapshot_sql(&body, scan_delta_ctes, policy, st_source_pgt_ids);
            let body_cols = body.output_columns();
            let effective_cols = op.output_columns();

            if body_cols
                .iter()
                .zip(effective_cols.iter())
                .any(|(body_col, effective_col)| body_col != effective_col)
                || body_cols.len() != effective_cols.len()
            {
                let selects = body_cols
                    .iter()
                    .zip(effective_cols.iter())
                    .map(|(src, dst)| {
                        if src == dst {
                            quote_ident(src)
                        } else {
                            format!("{} AS {}", quote_ident(src), quote_ident(dst))
                        }
                    })
                    .collect::<Vec<_>>();
                format!(
                    "(SELECT {} FROM {} {})",
                    selects.join(", "),
                    body_snap,
                    quote_ident(alias),
                )
            } else {
                body_snap
            }
        }
        // Unsupported nodes still use the current snapshot. SnapshotPlan
        // keeps them off the per-leaf path unless exact reconstruction is
        // added here.
        _ => build_snapshot_sql(op),
    }
}

/// Build an inline FROM clause for a join node using `build_pre_change_snapshot_sql` for each child.
///
/// Mirrors [`build_snapshot_inline_join_from`] but uses the pre-change snapshots so that
/// original table aliases remain accessible when a `Project` node sits directly over the join.
fn build_pre_change_inline_join_from(
    join_type: &str,
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
    scan_delta_ctes: &HashMap<(u32, String), String>,
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
) -> String {
    let snap_fn = |node: &OpTree| {
        build_pre_change_snapshot_sql(node, scan_delta_ctes, policy, st_source_pgt_ids)
    };
    build_inline_join_from_with(join_type, condition, left, right, &snap_fn)
}

/// Pre-change variant of [`build_snapshot_inline_from`].
fn build_pre_change_inline_from(
    op: &OpTree,
    scan_delta_ctes: &HashMap<(u32, String), String>,
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
) -> Option<String> {
    match op {
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => Some(build_pre_change_inline_join_from(
            "JOIN",
            condition,
            left,
            right,
            scan_delta_ctes,
            policy,
            st_source_pgt_ids,
        )),
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => Some(build_pre_change_inline_join_from(
            "LEFT JOIN",
            condition,
            left,
            right,
            scan_delta_ctes,
            policy,
            st_source_pgt_ids,
        )),
        OpTree::FullJoin {
            condition,
            left,
            right,
        } => Some(build_pre_change_inline_join_from(
            "FULL JOIN",
            condition,
            left,
            right,
            scan_delta_ctes,
            policy,
            st_source_pgt_ids,
        )),
        OpTree::LateralFunction {
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            with_ordinality,
            is_left_join,
            join_condition,
            child,
        } => {
            let child_snapshot =
                build_pre_change_snapshot_sql(child, scan_delta_ctes, policy, st_source_pgt_ids);
            Some(build_lateral_function_from_clause(
                func_sql,
                alias,
                column_aliases,
                declared_columns,
                *with_ordinality,
                *is_left_join,
                join_condition.as_ref(),
                child,
                &child_snapshot,
            ))
        }
        _ => None,
    }
}

/// Build a pre-change join snapshot with per-leaf CTE-based sub-snapshots.
///
/// Analogous to [`build_join_snapshot`] but recursively applies per-leaf
/// pre-change snapshots instead of current-state snapshots.
fn build_pre_change_join_snapshot(
    join_type: &str,
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
    scan_delta_ctes: &HashMap<(u32, String), String>,
    policy: &LeafSnapshotPolicy,
    st_source_pgt_ids: &HashMap<u32, i64>,
) -> String {
    let snap_fn = |node: &OpTree| {
        build_pre_change_snapshot_sql(node, scan_delta_ctes, policy, st_source_pgt_ids)
    };
    build_join_snapshot_with_filter(join_type, condition, left, right, None, &snap_fn)
}

/// Return the column names as they appear in a snapshot subquery built by
/// [`build_snapshot_sql`].
///
/// For `Scan` nodes, snapshot columns are the same as `output_columns()`.
/// For join nodes, the snapshot subquery disambiguates names with the child
/// alias prefix (e.g., `customer__c_custkey`), so the returned names must
/// match that format. Using `output_columns()` directly for joins would
/// return the raw un-prefixed names, causing "column X does not exist"
/// errors when a higher-level join references the inner snapshot.
fn snapshot_output_columns(op: &OpTree) -> Vec<String> {
    match op {
        OpTree::Scan { .. } => op.output_columns(),
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => {
            let left_prefix = left.alias();
            let right_prefix = right.alias();
            let mut cols = Vec::new();
            for c in snapshot_output_columns(left) {
                cols.push(snapshot_join_column_name(left_prefix, &c));
            }
            for c in snapshot_output_columns(right) {
                cols.push(snapshot_join_column_name(right_prefix, &c));
            }
            cols
        }
        OpTree::Filter { child, .. } => snapshot_output_columns(child),
        OpTree::Project { aliases, .. } => {
            // Project snapshot uses the project's alias names
            aliases.clone()
        }
        OpTree::Subquery {
            column_aliases,
            child,
            ..
        } => {
            if column_aliases.is_empty() {
                snapshot_output_columns(child)
            } else {
                column_aliases.clone()
            }
        }
        _ => op.output_columns(),
    }
}

// ── Condition rewriting ─────────────────────────────────────────────────

/// Rewrite a join condition for use in a delta or snapshot query.
///
/// Replaces original table alias references with the provided new aliases,
/// handling nested joins by disambiguating column names with the original
/// table alias prefix when the source table is inside a nested join child.
///
/// For a simple case (Scan child), `o.cust_id` → `dl."cust_id"`.
/// For a nested case (Join child), `o.cust_id` → `dl."o__cust_id"`.
pub fn rewrite_join_condition(
    condition: &Expr,
    left: &OpTree,
    new_left: &str,
    right: &OpTree,
    new_right: &str,
) -> String {
    rewrite_expr_for_join(condition, left, new_left, right, new_right).to_sql()
}

/// Recursively rewrite an expression for join delta/snapshot usage.
pub(super) fn rewrite_expr_for_join(
    expr: &Expr,
    left: &OpTree,
    new_left: &str,
    right: &OpTree,
    new_right: &str,
) -> Expr {
    match expr {
        Expr::ColumnRef {
            table_alias: Some(alias),
            column_name,
        } => {
            // Prefer a direct child alias over a same-named alias nested
            // inside the other child.  Nested joins commonly reuse `l`/`r`
            // aliases, but SQL scope gives the outer child alias precedence.
            if has_source_alias(right, alias) && is_simple_source(right, alias) {
                Expr::ColumnRef {
                    table_alias: Some(new_right.to_string()),
                    column_name: column_name.clone(),
                }
            } else if has_source_alias(left, alias) && is_simple_source(left, alias) {
                Expr::ColumnRef {
                    table_alias: Some(new_left.to_string()),
                    column_name: column_name.clone(),
                }
            } else if has_source_alias(left, alias) {
                if let Some(disambiguated) = resolve_disambiguated_column(left, alias, column_name)
                {
                    // Deep disambiguation: trace through nested joins
                    Expr::ColumnRef {
                        table_alias: Some(new_left.to_string()),
                        column_name: disambiguated,
                    }
                } else {
                    // Fallback: single-level disambiguation
                    Expr::ColumnRef {
                        table_alias: Some(new_left.to_string()),
                        column_name: snapshot_join_column_name(alias, column_name),
                    }
                }
            } else if has_source_alias(right, alias) {
                if let Some(disambiguated) = resolve_disambiguated_column(right, alias, column_name)
                {
                    Expr::ColumnRef {
                        table_alias: Some(new_right.to_string()),
                        column_name: disambiguated,
                    }
                } else {
                    Expr::ColumnRef {
                        table_alias: Some(new_right.to_string()),
                        column_name: snapshot_join_column_name(alias, column_name),
                    }
                }
            } else {
                // Alias not found in either child — pass through unchanged
                expr.clone()
            }
        }
        Expr::ColumnRef {
            table_alias: None,
            column_name,
        } => {
            // Unqualified column ref — resolve against left/right children
            // to find the source Scan and disambiguate correctly.
            if let Some(source_alias) = find_column_source(left, column_name) {
                if is_simple_source(left, &source_alias) {
                    Expr::ColumnRef {
                        table_alias: Some(new_left.to_string()),
                        column_name: column_name.clone(),
                    }
                } else if let Some(disambiguated) =
                    resolve_disambiguated_column(left, &source_alias, column_name)
                {
                    Expr::ColumnRef {
                        table_alias: Some(new_left.to_string()),
                        column_name: disambiguated,
                    }
                } else {
                    expr.clone()
                }
            } else if let Some(source_alias) = find_column_source(right, column_name) {
                if is_simple_source(right, &source_alias) {
                    Expr::ColumnRef {
                        table_alias: Some(new_right.to_string()),
                        column_name: column_name.clone(),
                    }
                } else if let Some(disambiguated) =
                    resolve_disambiguated_column(right, &source_alias, column_name)
                {
                    Expr::ColumnRef {
                        table_alias: Some(new_right.to_string()),
                        column_name: disambiguated,
                    }
                } else {
                    expr.clone()
                }
            } else {
                // Column not found in either child — pass through
                expr.clone()
            }
        }
        Expr::BinaryOp {
            op,
            left: l,
            right: r,
        } => Expr::BinaryOp {
            op: op.clone(),
            left: Box::new(rewrite_expr_for_join(l, left, new_left, right, new_right)),
            right: Box::new(rewrite_expr_for_join(r, left, new_left, right, new_right)),
        },
        Expr::FuncCall { func_name, args } => Expr::FuncCall {
            func_name: func_name.clone(),
            args: args
                .iter()
                .map(|a| rewrite_expr_for_join(a, left, new_left, right, new_right))
                .collect(),
        },
        Expr::Star { table_alias } => {
            // Rewrite star expressions: table.* → new_alias.*
            if let Some(alias) = table_alias {
                if has_source_alias(left, alias) {
                    Expr::Star {
                        table_alias: Some(new_left.to_string()),
                    }
                } else if has_source_alias(right, alias) {
                    Expr::Star {
                        table_alias: Some(new_right.to_string()),
                    }
                } else {
                    expr.clone()
                }
            } else {
                expr.clone()
            }
        }
        // Literals and Raw SQL without column references — pass through
        Expr::Literal(_) => expr.clone(),
        Expr::Raw(sql) => {
            // Best-effort: rewrite qualified column references in raw SQL
            // text. For each source alias in left/right children, replace
            // `alias."col"` and `alias.col` patterns with the new alias.
            let mut result = sql.clone();
            let all_aliases = collect_source_aliases(left)
                .into_iter()
                .chain(collect_source_aliases(right));
            for alias in all_aliases {
                let (source, new_alias, is_simple) =
                    if has_source_alias(right, &alias) && is_simple_source(right, &alias) {
                        (right, new_right, true)
                    } else if has_source_alias(left, &alias) && is_simple_source(left, &alias) {
                        (left, new_left, true)
                    } else if has_source_alias(left, &alias) {
                        (left, new_left, false)
                    } else if has_source_alias(right, &alias) {
                        (right, new_right, false)
                    } else {
                        continue;
                    };

                if is_simple {
                    // Simple: replace alias.col → new_alias.col
                    // Match both alias."col" and alias.col patterns.
                    // Also handle quoted form: "alias"."col" → "new_alias"."col"
                    // (Expr::ColumnRef::to_sql() emits double-quoted identifiers)
                    result = crate::dvm::operators::filter::replace_qualified_column_refs_with(
                        &result,
                        |raw_alias, column| {
                            (raw_alias == alias).then(|| {
                                format!("{}.{}", quote_ident(new_alias), quote_ident(column))
                            })
                        },
                    );
                } else {
                    // Resolve every raw qualified reference through the same
                    // recursive naming used to build nested join snapshots.
                    result = crate::dvm::operators::filter::replace_qualified_column_refs_with(
                        &result,
                        |raw_alias, column| {
                            if raw_alias != alias {
                                return None;
                            }
                            let resolved = resolve_disambiguated_column(source, &alias, column)
                                .unwrap_or_else(|| snapshot_join_column_name(&alias, column));
                            Some(format!(
                                "{}.{}",
                                quote_ident(new_alias),
                                quote_ident(&resolved)
                            ))
                        },
                    );
                }
            }
            Expr::Raw(result)
        }
    }
}

/// Collect all source table aliases from an OpTree.
fn collect_source_aliases(op: &OpTree) -> Vec<String> {
    match op {
        OpTree::Scan { alias, .. } => vec![alias.clone()],
        OpTree::Subquery { alias, .. } => vec![alias.clone()],
        OpTree::CteScan { alias, .. } => vec![alias.clone()],
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. }
        | OpTree::SemiJoin { left, right, .. }
        | OpTree::AntiJoin { left, right, .. } => {
            let mut aliases = collect_source_aliases(left);
            aliases.extend(collect_source_aliases(right));
            aliases
        }
        OpTree::Intersect { left, right, .. } | OpTree::Except { left, right, .. } => {
            let mut aliases = collect_source_aliases(left);
            aliases.extend(collect_source_aliases(right));
            aliases
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Distinct { child, .. } => collect_source_aliases(child),
        OpTree::LateralFunction { alias, child, .. } => {
            let mut aliases = collect_source_aliases(child);
            aliases.push(alias.clone());
            aliases
        }
        OpTree::UnionAll { children } => children.iter().flat_map(collect_source_aliases).collect(),
        // Window, LateralSubquery, RecursiveCte, RecursiveSelfRef, etc. return
        // no aliases because they are not accepted as direct join children.
        _ => vec![],
    }
}

/// Rewrite `alias.col` and `alias."col"` patterns in raw SQL text
/// to `new_alias."alias__col"` for nested join disambiguation.
fn rewrite_raw_alias_refs(sql: &str, source: &OpTree, old_alias: &str, new_alias: &str) -> String {
    let prefix = format!("{}.", old_alias);
    let mut result = String::with_capacity(sql.len());
    let mut remaining = sql;

    while let Some(pos) = remaining.find(&prefix) {
        // Copy everything before the match
        result.push_str(&remaining[..pos]);
        remaining = &remaining[pos + prefix.len()..];

        // Extract the column name after the dot
        let col_name = if remaining.starts_with('"') {
            // Quoted identifier: alias."col_name"
            if let Some(end) = remaining[1..].find('"') {
                let name = &remaining[1..1 + end];
                remaining = &remaining[2 + end..];
                name.to_string()
            } else {
                // Unterminated quote — pass through as-is
                result.push_str(&prefix);
                continue;
            }
        } else {
            // Unquoted identifier: read until non-identifier char
            let end = remaining
                .find(|c: char| !c.is_alphanumeric() && c != '_')
                .unwrap_or(remaining.len());
            if end == 0 {
                // Nothing after the dot — pass through
                result.push_str(&prefix);
                continue;
            }
            let name = &remaining[..end];
            remaining = &remaining[end..];
            name.to_string()
        };

        let resolved = resolve_disambiguated_column(source, old_alias, &col_name)
            .unwrap_or_else(|| snapshot_join_column_name(old_alias, &col_name));
        result.push_str(&format!("{}.{}", new_alias, quote_ident(&resolved),));
    }

    // Append the rest
    result.push_str(remaining);
    result
}

/// Rewrite `"alias"."col"` patterns (double-quoted form from `Expr::to_sql()`)
/// to `new_alias."alias__col"` for nested join disambiguation.
fn rewrite_raw_quoted_alias_refs(
    sql: &str,
    source: &OpTree,
    bare_alias: &str,
    new_alias: &str,
) -> String {
    let prefix = format!("\"{}\".", bare_alias.replace('"', "\"\""));
    let mut result = String::with_capacity(sql.len());
    let mut remaining = sql;

    while let Some(pos) = remaining.find(&prefix) {
        result.push_str(&remaining[..pos]);
        remaining = &remaining[pos + prefix.len()..];

        // After "alias"., expect a quoted column name "col"
        let col_name = if remaining.starts_with('"') {
            if let Some(end) = remaining[1..].find('"') {
                let name = &remaining[1..1 + end];
                remaining = &remaining[2 + end..];
                name.to_string()
            } else {
                result.push_str(&prefix);
                continue;
            }
        } else {
            // Unquoted identifier after quoted alias
            let end = remaining
                .find(|c: char| !c.is_alphanumeric() && c != '_')
                .unwrap_or(remaining.len());
            if end == 0 {
                result.push_str(&prefix);
                continue;
            }
            let name = &remaining[..end];
            remaining = &remaining[end..];
            name.to_string()
        };

        let resolved = resolve_disambiguated_column(source, bare_alias, &col_name)
            .unwrap_or_else(|| snapshot_join_column_name(bare_alias, &col_name));
        result.push_str(&format!("{}.{}", new_alias, quote_ident(&resolved),));
    }

    result.push_str(remaining);
    result
}

/// Check if an OpTree contains a source table with the given alias.
///
/// Descends into join children, filters, projects, and subqueries to
/// find whether a specific table alias is accessible from this subtree.
pub fn has_source_alias(op: &OpTree, alias: &str) -> bool {
    match op {
        OpTree::Scan { alias: a, .. } => a == alias,
        OpTree::CteScan { alias: a, .. } => a == alias,
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. }
        | OpTree::SemiJoin { left, right, .. }
        | OpTree::AntiJoin { left, right, .. } => {
            has_source_alias(left, alias) || has_source_alias(right, alias)
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Distinct { child, .. } => has_source_alias(child, alias),
        OpTree::LateralFunction {
            alias: function_alias,
            child,
            ..
        } => function_alias == alias || has_source_alias(child, alias),
        OpTree::Subquery {
            alias: sub_alias,
            child,
            ..
        } => {
            // A Subquery introduces a named scope (e.g., `(SELECT ...) AS revenue0`).
            // Its own alias is a valid source alias for column references.
            sub_alias == alias || has_source_alias(child, alias)
        }
        _ => false,
    }
}

/// Find which source Scan a bare (unqualified) column name belongs to.
///
/// Searches the OpTree for Scan nodes whose columns include `column_name`.
/// Returns the alias of the first matching Scan, or `None` if no Scan has
/// that column.
fn find_column_source(op: &OpTree, column_name: &str) -> Option<String> {
    match op {
        OpTree::Scan { alias, columns, .. } => {
            if columns.iter().any(|c| c.name == column_name) {
                Some(alias.clone())
            } else {
                None
            }
        }
        OpTree::CteScan {
            alias,
            columns,
            cte_def_aliases,
            column_aliases,
            ..
        } => {
            let visible_cols = if !column_aliases.is_empty() {
                column_aliases
            } else if !cte_def_aliases.is_empty() {
                cte_def_aliases
            } else {
                columns
            };
            if visible_cols.iter().any(|c| c == column_name) {
                Some(alias.clone())
            } else {
                None
            }
        }
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. }
        | OpTree::SemiJoin { left, right, .. }
        | OpTree::AntiJoin { left, right, .. } => {
            find_column_source(left, column_name).or_else(|| find_column_source(right, column_name))
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Distinct { child, .. } => find_column_source(child, column_name),
        OpTree::LateralFunction {
            func_sql,
            alias,
            column_aliases,
            declared_columns,
            with_ordinality,
            child,
            ..
        } => {
            if lateral_snapshot_columns(
                func_sql,
                alias,
                column_aliases,
                declared_columns,
                *with_ordinality,
            )
            .iter()
            .any(|column| column == column_name)
            {
                Some(alias.clone())
            } else {
                find_column_source(child, column_name)
            }
        }
        _ => None,
    }
}

/// Resolve a table-qualified column reference to its fully disambiguated
/// name in the context of a specific OpTree.
///
/// For deeply nested joins (e.g., `((supplier ⋈ l1) ⋈ orders) ⋈ nation`),
/// a column like `l1.l_orderkey` is disambiguated through multiple levels:
/// `l1__l_orderkey` → `join__l1__l_orderkey` → `join__join__l1__l_orderkey`.
///
/// This function recursively traces the nesting to produce the correct
/// fully-qualified column name.
fn resolve_disambiguated_column(
    op: &OpTree,
    table_alias: &str,
    column_name: &str,
) -> Option<String> {
    match op {
        OpTree::Scan { alias, .. } if alias == table_alias => {
            // Found the target scan — return alias__column_name
            Some(snapshot_join_column_name(alias, column_name))
        }
        OpTree::CteScan { alias, .. } if alias == table_alias => Some(column_name.to_string()),
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => {
            if has_source_alias(left, table_alias) {
                if is_simple_source(left, table_alias) {
                    // The table IS the left child scan — single level
                    Some(snapshot_join_column_name(table_alias, column_name))
                } else {
                    // Nested — recurse and add the left child's alias prefix
                    let inner = resolve_disambiguated_column(left, table_alias, column_name)?;
                    Some(snapshot_join_column_name(left.alias(), &inner))
                }
            } else if has_source_alias(right, table_alias) {
                if is_simple_source(right, table_alias) {
                    Some(snapshot_join_column_name(table_alias, column_name))
                } else {
                    let inner = resolve_disambiguated_column(right, table_alias, column_name)?;
                    Some(snapshot_join_column_name(right.alias(), &inner))
                }
            } else {
                None
            }
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => {
            resolve_disambiguated_column(child, table_alias, column_name)
        }
        OpTree::LateralFunction { alias, child, .. } => {
            if alias == table_alias || has_source_alias(child, table_alias) {
                Some(column_name.to_string())
            } else {
                None
            }
        }
        // SemiJoin/AntiJoin output only left-side columns. The right
        // side is used for the EXISTS check and doesn't contribute to
        // the output. Recurse into the left child only.
        OpTree::SemiJoin { left, .. } | OpTree::AntiJoin { left, .. } => {
            resolve_disambiguated_column(left, table_alias, column_name)
        }
        _ => None,
    }
}

/// Check if a table alias is directly accessible (no column disambiguation needed).
///
/// Returns `true` if the alias corresponds to a `Scan` that IS the node
/// or is wrapped only by transparent operators (Filter, Project, Subquery).
/// Returns `false` if the alias is inside a nested join, meaning columns
/// are prefixed with the original table alias.
pub fn is_simple_source(op: &OpTree, alias: &str) -> bool {
    match op {
        OpTree::Scan { alias: a, .. } => a == alias,
        OpTree::CteScan { alias: a, .. } => a == alias,
        OpTree::Filter { child, .. } | OpTree::Project { child, .. } => {
            is_simple_source(child, alias)
        }
        OpTree::LateralFunction {
            alias: function_alias,
            child,
            ..
        } => function_alias == alias || is_simple_source(child, alias),
        OpTree::Subquery {
            alias: sub_alias,
            child,
            ..
        } => {
            // If the subquery's own alias matches, this IS the atomic source.
            // Columns are directly accessible without disambiguation (e.g.,
            // a derived table `(SELECT ...) AS revenue0` — columns are
            // accessed as `revenue0.col`, not `revenue0__col`).
            if sub_alias == alias {
                true
            } else {
                is_simple_source(child, alias)
            }
        }
        // SemiJoin/AntiJoin pass through the left child's columns
        OpTree::SemiJoin { left, .. } | OpTree::AntiJoin { left, .. } => {
            is_simple_source(left, alias)
        }
        // For joins, the alias is inside the join — needs disambiguation
        _ => false,
    }
}

/// Check if a child is a "simple source" (Scan or transparent wrapper over Scan).
///
/// Used to determine if semi-join optimization can be applied — the
/// optimization requires filtering a plain table, not a complex subquery.
pub fn is_simple_child(op: &OpTree) -> bool {
    match op {
        OpTree::Scan { .. } => true,
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => is_simple_child(child),
        _ => false,
    }
}

/// Collect disambiguated primary-key column references from a pure InnerJoin
/// tree of keyed Scan leaves when every PK column has a built-in row-id type.
fn collect_inner_join_pk_exprs(
    op: &OpTree,
    alias: &str,
    root: &OpTree,
    registry: &crate::dvm::row_id_v2::TypeRegistry,
    out: &mut Vec<String>,
) -> bool {
    match op {
        OpTree::Scan {
            columns,
            pk_columns,
            alias: scan_alias,
            ..
        } => {
            if pk_columns.is_empty() {
                return false;
            }
            for pk in pk_columns {
                let Some(col) = columns.iter().find(|c| c.name == *pk) else {
                    return false;
                };
                if registry
                    .validate_type(
                        &col.name,
                        col.type_oid,
                        crate::dvm::row_id_v2::SUPPORTED_POSTGRES_MAJORS[0],
                    )
                    .is_err()
                {
                    return false;
                }
                let Some(col_name) = resolve_disambiguated_column(root, scan_alias, &col.name)
                else {
                    return false;
                };
                out.push(format!("{alias}.{}", quote_ident(&col_name)));
            }
            true
        }
        OpTree::InnerJoin { left, right, .. } => {
            collect_inner_join_pk_exprs(left, alias, root, registry, out)
                && collect_inner_join_pk_exprs(right, alias, root, registry, out)
        }
        _ => false,
    }
}

pub fn build_base_table_key_exprs(op: &OpTree, alias: &str) -> Vec<String> {
    let registry = crate::dvm::row_id_v2::TypeRegistry::new();
    match op {
        OpTree::Scan {
            columns,
            pk_columns,
            ..
        } => {
            // Prefer declared primary key columns when all are projected: this
            // avoids hashing or JSON-serializing wide NOT NULL payload columns
            // (such as vector(1536) embeddings or large text bodies).
            let pk_cols: Vec<&crate::dvm::parser::Column> = if !pk_columns.is_empty() {
                let resolved: Vec<_> = pk_columns
                    .iter()
                    .filter_map(|pk| columns.iter().find(|c| c.name == *pk))
                    .collect();
                if resolved.len() == pk_columns.len() {
                    resolved
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            };

            let key_cols = if !pk_cols.is_empty() {
                pk_cols
            } else {
                let non_nullable: Vec<&crate::dvm::parser::Column> =
                    columns.iter().filter(|c| !c.is_nullable).collect();
                if non_nullable.is_empty() {
                    columns.iter().collect::<Vec<_>>()
                } else {
                    non_nullable
                }
            };

            if key_cols.iter().any(|column| {
                registry
                    .validate_type(
                        &column.name,
                        column.type_oid,
                        crate::dvm::row_id_v2::SUPPORTED_POSTGRES_MAJORS[0],
                    )
                    .is_err()
            }) {
                return vec![format!(
                    "row_to_json(ROW({}))::text",
                    key_cols
                        .iter()
                        .map(|column| format!("{alias}.{}", quote_ident(&column.name)))
                        .collect::<Vec<_>>()
                        .join(", ")
                )];
            }

            key_cols
                .iter()
                .map(|column| format!("{alias}.{}", quote_ident(&column.name)))
                .collect()
        }
        OpTree::InnerJoin { .. } => {
            let mut exprs = Vec::new();
            if collect_inner_join_pk_exprs(op, alias, op, &registry, &mut exprs)
                && !exprs.is_empty()
            {
                return exprs;
            }
            vec![format!("row_to_json({alias})::text")]
        }
        _ => {
            // Non-Scan child: fall back to row_to_json
            vec![format!("row_to_json({alias})::text")]
        }
    }
}

/// Restrict the old right and unchanged left inputs of a semi/anti join.
/// Only mandatory equalities are safe. In particular, the null-aware OR
/// introduced for NOT IN must not restrict either snapshot to changed keys.
pub(super) fn membership_key_filters(
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
    delta_left: &str,
    delta_right: &str,
) -> (String, String) {
    // Keep the column names independent of the aliases in each SELECT.
    // Require the same built-in type so UNION ALL cannot coerce the keys.
    let column = |expr: &Expr| {
        let Expr::ColumnRef {
            table_alias: Some(alias),
            column_name,
        } = expr
        else {
            return None;
        };
        let source = match (
            has_source_alias(left, alias),
            has_source_alias(right, alias),
        ) {
            (true, false) => left,
            (false, true) => right,
            _ => return None,
        };
        let oid = leaf_column_type(source, alias, column_name)?;
        if oid >= pgrx::pg_sys::FirstNormalObjectId {
            return None;
        }
        match rewrite_expr_for_join(expr, left, "dl", right, "dr") {
            Expr::ColumnRef {
                table_alias: Some(side),
                column_name,
            } => Some((side, column_name, oid)),
            _ => None,
        }
    };

    let mut keys = Vec::new();
    let mut terms = vec![condition];
    while let Some(term) = terms.pop() {
        let Expr::BinaryOp { op, left, right } = term else {
            continue;
        };
        if op.eq_ignore_ascii_case("AND") {
            terms.push(right);
            terms.push(left);
        } else if op == "="
            && let (Some((a, x, tx)), Some((b, y, ty))) = (column(left), column(right))
            && tx == ty
        {
            match (a.as_str(), b.as_str()) {
                ("dl", "dr") => keys.push((x, y)),
                ("dr", "dl") => keys.push((y, x)),
                _ => {}
            }
        }
    }
    if keys.is_empty() {
        return (String::new(), String::new());
    }

    let columns = |alias: &str, left_side: bool| {
        keys.iter()
            .map(|(l, r)| {
                let name = quote_ident(if left_side { l } else { r });
                format!("{}.{name}", quote_ident(alias))
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let right_key = columns(right.alias(), false);
    let left_key = columns("__left_current", true);
    let dl = columns("dl", true);
    let dr = columns("dr", false);
    // Keep composite keys together. Separate IN lists admit cross-products.
    (
        format!(
            " WHERE ({right_key}) IN (SELECT {dl} FROM {delta_left} dl \
             UNION ALL SELECT {dr} FROM {delta_right} dr)"
        ),
        format!(" WHERE ({left_key}) IN (SELECT {dr} FROM {delta_right} dr)"),
    )
}

/// Extract equi-join key pairs from a condition, with column references
/// rewritten for the given aliases using the same disambiguation logic
/// as [`rewrite_join_condition`].
///
/// Returns `(left_col_sql, right_col_sql)` pairs suitable for building
/// `WHERE left_col IN (SELECT DISTINCT right_col FROM delta)` filters
/// that pre-filter a snapshot scan to only rows matching the delta.
///
/// Falls back gracefully: if the condition is too complex (OR, functions,
/// non-equality operators), returns an empty vec and the optimization is
/// skipped.
pub fn extract_equijoin_keys_aliased(
    condition: &Expr,
    left: &OpTree,
    left_alias: &str,
    right: &OpTree,
    right_alias: &str,
) -> Vec<(String, String)> {
    let mut keys = Vec::new();
    collect_aliased_keys(condition, left, left_alias, right, right_alias, &mut keys);
    keys
}

/// Recursively collect equi-join key pairs with alias rewriting.
fn collect_aliased_keys(
    expr: &Expr,
    left: &OpTree,
    left_alias: &str,
    right: &OpTree,
    right_alias: &str,
    keys: &mut Vec<(String, String)>,
) {
    match expr {
        Expr::BinaryOp {
            op,
            left: l_expr,
            right: r_expr,
        } if op == "=" => {
            let l_rewritten =
                rewrite_expr_for_join(l_expr, left, left_alias, right, right_alias).to_sql();
            let r_rewritten =
                rewrite_expr_for_join(r_expr, left, left_alias, right, right_alias).to_sql();
            keys.push((l_rewritten, r_rewritten));
        }
        Expr::BinaryOp {
            op,
            left: l_expr,
            right: r_expr,
        } if op.eq_ignore_ascii_case("AND") => {
            collect_aliased_keys(l_expr, left, left_alias, right, right_alias, keys);
            collect_aliased_keys(r_expr, left, left_alias, right, right_alias, keys);
        }
        _ => {
            // Non-equality / non-AND: skip.
        }
    }
}

/// Returns true if `op` is (or wraps) a join node, indicating a nested join
/// child for which the EXCEPT ALL approach may interact badly with
/// SemiJoin R_old (causing Q21-type regressions). Subquery/Aggregate
/// children are **not** considered join children — they can safely use the
/// pre-change snapshot.
///
/// Snapshot strategy selection is owned by [`crate::dvm::snapshot::SnapshotPlan`].
pub fn is_join_child(op: &OpTree) -> bool {
    match op {
        OpTree::InnerJoin { .. } | OpTree::LeftJoin { .. } | OpTree::FullJoin { .. } => true,
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => is_join_child(child),
        _ => false,
    }
}

/// Count the number of Scan (base table) nodes in a join subtree.
/// Used by nested-join correction terms and diagnostics.
pub fn join_scan_count(op: &OpTree) -> usize {
    match op {
        OpTree::Scan { .. } => 1,
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => join_scan_count(left) + join_scan_count(right),
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => join_scan_count(child),
        _ => 0, // Non-join nodes (Aggregate, SemiJoin, etc.) — stop counting
    }
}

/// Count the total number of Scan nodes in the operator tree, traversing
/// through ALL node types including Aggregate, Window, Distinct, etc.
/// Used by the DI-11 planner hints to detect deep-join queries.
pub fn total_scan_count(op: &OpTree) -> usize {
    match op {
        OpTree::Scan { .. } => 1,
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => total_scan_count(left) + total_scan_count(right),
        OpTree::SemiJoin { left, right, .. } | OpTree::AntiJoin { left, right, .. } => {
            total_scan_count(left) + total_scan_count(right)
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => total_scan_count(child),
        OpTree::Aggregate { child, .. }
        | OpTree::Window { child, .. }
        | OpTree::Distinct { child, .. } => total_scan_count(child),
        OpTree::UnionAll { children, .. } => children.iter().map(total_scan_count).sum(),
        OpTree::CteScan { body, .. } => body.as_ref().map_or(0, |b| total_scan_count(b)),
        OpTree::RecursiveCte {
            base, recursive, ..
        } => total_scan_count(base) + total_scan_count(recursive),
        OpTree::RecursiveSelfRef { .. } => 0,
        // Intersect, Except, LateralFunction, Values, etc.
        _ => 0,
    }
}

/// EC-01 / EC-01b: Returns `true` when the operator tree contains any
/// join-shaped node (InnerJoin, LeftJoin, FullJoin, SemiJoin, AntiJoin)
/// at any depth.
///
/// This is the gating predicate for `cleanup_cross_cycle_phantoms`: only
/// join-bearing queries can leave stale `__pgt_row_id` values in the
/// stream table after a partial delta application, so non-join queries
/// can skip the reconciliation pass entirely.
///
/// Comma-joins (`FROM a, b WHERE a.x = b.y`) are normalised to `InnerJoin`
/// nodes by the parser, so this helper covers them too.
pub fn tree_contains_join(op: &OpTree) -> bool {
    match op {
        OpTree::InnerJoin { .. }
        | OpTree::LeftJoin { .. }
        | OpTree::FullJoin { .. }
        | OpTree::SemiJoin { .. }
        | OpTree::AntiJoin { .. } => true,
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Window { child, .. }
        | OpTree::Distinct { child, .. } => tree_contains_join(child),
        OpTree::UnionAll { children, .. } => children.iter().any(tree_contains_join),
        OpTree::Intersect { left, right, .. } | OpTree::Except { left, right, .. } => {
            tree_contains_join(left) || tree_contains_join(right)
        }
        OpTree::CteScan { body, .. } => body.as_ref().is_some_and(|b| tree_contains_join(b)),
        OpTree::RecursiveCte {
            base, recursive, ..
        } => tree_contains_join(base) || tree_contains_join(recursive),
        OpTree::ScalarSubquery {
            subquery, child, ..
        } => tree_contains_join(subquery) || tree_contains_join(child),
        OpTree::LateralFunction { child, .. } | OpTree::LateralSubquery { child, .. } => {
            tree_contains_join(child)
        }
        OpTree::Scan { .. } | OpTree::RecursiveSelfRef { .. } => false,
        // Values and any future variant — conservatively no join.
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;
    use crate::dvm::snapshot::SnapshotPlan;

    fn use_pre_change_snapshot(child: &OpTree, inside_semijoin: bool, _threshold: usize) -> bool {
        SnapshotPlan::for_tree_in_context(child, inside_semijoin).uses_pre_change()
    }

    fn lateral_normalizer(child: OpTree) -> OpTree {
        OpTree::LateralFunction {
            func_sql: "mdm_graph.normalize_text(r.raw_value)".into(),
            alias: "n".into(),
            column_aliases: vec![],
            declared_columns: vec![
                Column {
                    name: "state".into(),
                    type_oid: 25,
                    is_nullable: true,
                },
                Column {
                    name: "normalized".into(),
                    type_oid: 25,
                    is_nullable: true,
                },
            ],
            with_ordinality: false,
            is_left_join: false,
            join_condition: None,
            child: Box::new(child),
        }
    }

    // ── build_snapshot_sql tests ────────────────────────────────

    #[test]
    fn test_snapshot_scan() {
        let node = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let snap = build_snapshot_sql(&node);
        assert_eq!(snap, "\"public\".\"orders\"");
    }

    #[test]
    fn test_snapshot_partial_alias_wrappers_preserve_remainder() {
        let child = scan(1, "t", "public", "t", &["id", "name", "qty"]);
        let subquery = subquery("sq", vec!["renamed_id"], child.clone());
        let sql = build_snapshot_sql(&subquery);
        assert_sql_contains(&sql, "__sub.col1 AS \"renamed_id\"");
        assert_sql_contains(&sql, "__sub.col2 AS \"name\"");
        assert_sql_contains(&sql, "__sub.col3 AS \"qty\"");

        let cte = OpTree::CteScan {
            cte_id: 0,
            cte_name: "x".into(),
            alias: "y".into(),
            columns: vec!["id".into(), "name".into(), "qty".into()],
            cte_def_aliases: vec!["base_id".into()],
            column_aliases: vec!["ref_id".into()],
            body: Some(Box::new(child)),
        };
        let sql = build_snapshot_sql(&cte);
        assert_sql_contains(&sql, "\"id\" AS \"ref_id\"");
        assert_sql_contains(&sql, "\"name\"");
        assert_sql_contains(&sql, "\"qty\"");
    }

    #[test]
    fn test_snapshot_inner_join() {
        let left = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let node = inner_join(cond, left, right);
        let snap = build_snapshot_sql(&node);

        // Should be a subquery with disambiguated column names
        assert!(snap.starts_with('('));
        assert!(snap.contains("\"o__id\""));
        assert!(snap.contains("\"o__cust_id\""));
        assert!(snap.contains("\"c__id\""));
        assert!(snap.contains("\"c__name\""));
        assert!(snap.contains("JOIN"));
    }

    #[test]
    fn test_snapshot_left_join() {
        let left = scan(1, "a", "public", "a", &["id"]);
        let right = scan(2, "b", "public", "b", &["id"]);
        let cond = eq_cond("a", "id", "b", "id");
        let node = left_join(cond, left, right);
        let snap = build_snapshot_sql(&node);

        assert!(snap.contains("LEFT JOIN"));
    }

    #[test]
    fn test_snapshot_nested_join() {
        // (orders o JOIN customers c) JOIN products p
        let o = scan(1, "orders", "public", "o", &["id", "cust_id", "prod_id"]);
        let c = scan(2, "customers", "public", "c", &["id", "name"]);
        let inner = inner_join(eq_cond("o", "cust_id", "c", "id"), o, c);
        let p = scan(3, "products", "public", "p", &["id", "price"]);
        let outer = inner_join(eq_cond("o", "prod_id", "p", "id"), inner, p);

        let snap = build_snapshot_sql(&outer);
        // Outer join should reference a subquery for the inner join
        assert!(snap.contains("\"join\""));
        assert!(snap.contains("\"p\""));
    }

    #[test]
    fn test_snapshot_filter_over_scan() {
        let child = scan(1, "t", "public", "t", &["id", "status"]);
        let node = filter(binop("=", qcolref("t", "status"), lit("'active'")), child);
        let snap = build_snapshot_sql(&node);
        assert!(snap.contains("SELECT *"));
        assert!(snap.contains("WHERE"));
    }

    #[test]
    fn test_snapshot_lateral_function_as_direct_join_source() {
        let lateral = lateral_normalizer(scan(
            1,
            "records",
            "public",
            "r",
            &["source_record_key", "raw_value"],
        ));
        let source_records = scan(
            2,
            "source_records",
            "mdm_graph",
            "sr",
            &["source_record_key", "source_record_id"],
        );
        let tree = inner_join(
            eq_cond("r", "source_record_key", "sr", "source_record_key"),
            lateral,
            source_records,
        );

        let snap = build_snapshot_sql(&tree);
        assert!(snap.contains("CROSS JOIN LATERAL mdm_graph.normalize_text(r.raw_value)"));
        assert!(snap.contains("AS \"n\" (\"state\", \"normalized\")"));
        assert!(snap.contains("\"n\".\"source_record_key\" = \"sr\".\"source_record_key\""));
    }

    #[test]
    fn test_snapshot_project_over_lateral_function_preserves_source_aliases() {
        let lateral = lateral_normalizer(scan(
            1,
            "records",
            "public",
            "r",
            &["source_record_key", "raw_value"],
        ));
        let tree = project(
            vec![
                qcolref("r", "source_record_key"),
                qcolref("n", "normalized"),
            ],
            vec!["source_record_key", "normalized"],
            lateral,
        );

        let snap = build_snapshot_sql(&tree);
        assert!(snap.contains("\"r\".\"source_record_key\" AS \"source_record_key\""));
        assert!(snap.contains("\"n\".\"normalized\" AS \"normalized\""));
        assert!(snap.contains("FROM \"public\".\"records\" AS \"r\" CROSS JOIN LATERAL"));
    }

    #[test]
    fn test_snapshot_union_subquery_as_direct_join_source() {
        let branch = |oid, table: &str| {
            let pairs = scan(
                oid,
                table,
                "public",
                "p",
                &[
                    "left_source_record_id",
                    "right_source_record_id",
                    "left_sort_key",
                    "right_sort_key",
                ],
            );
            let left = scan(
                oid + 100,
                &format!("{table}_left"),
                "public",
                "l0",
                &["source_record_id", "value"],
            );
            let pair_with_left = left_join(
                eq_cond("p", "left_source_record_id", "l0", "source_record_id"),
                pairs,
                left,
            );
            let right = scan(
                oid + 200,
                &format!("{table}_right"),
                "public",
                "r0",
                &["source_record_id", "value"],
            );
            let joined = left_join(
                eq_cond("p", "right_source_record_id", "r0", "source_record_id"),
                pair_with_left,
                right,
            );
            let left_1 = scan(
                oid + 300,
                &format!("{table}_left_1"),
                "public",
                "l1",
                &["source_record_id", "state", "value"],
            );
            let joined = left_join(
                eq_cond("p", "left_source_record_id", "l1", "source_record_id"),
                joined,
                left_1,
            );
            let right_1 = scan(
                oid + 400,
                &format!("{table}_right_1"),
                "public",
                "r1",
                &["source_record_id", "state", "value"],
            );
            let joined = left_join(
                eq_cond("p", "right_source_record_id", "r1", "source_record_id"),
                joined,
                right_1,
            );
            project(
                vec![
                    qcolref("p", "left_source_record_id"),
                    qcolref("p", "right_source_record_id"),
                    qcolref("p", "left_sort_key"),
                    qcolref("p", "right_sort_key"),
                    qcolref("l0", "value"),
                    qcolref("r0", "value"),
                    Expr::Raw(
                        "CASE WHEN \"l0\".\"value\" = \"r0\".\"value\" AND \"l1\".\"state\" = \"r1\".\"state\" THEN \"l1\".\"value\" ELSE \"r1\".\"value\" END"
                            .into(),
                    ),
                ],
                vec![
                    "left_source_record_id",
                    "right_source_record_id",
                    "left_sort_key",
                    "right_sort_key",
                    "left_value",
                    "right_value",
                    "composite_value",
                ],
                joined,
            )
        };
        let evidence = subquery(
            "evidence",
            vec![],
            union_all(vec![
                branch(1, "evidence_1"),
                branch(2, "evidence_2"),
                branch(3, "evidence_3"),
                branch(4, "evidence_4"),
            ]),
        );
        let tree = left_join(
            lit("false"),
            evidence,
            scan(5, "dependency", "public", "dependency_0", &["id"]),
        );

        let snap = build_snapshot_sql(&tree);
        assert_eq!(snap.matches(" UNION ALL ").count(), 3, "{snap}");
        assert!(snap.contains("LEFT JOIN"), "{snap}");
        assert!(snap.contains("\"evidence\""), "{snap}");
        assert!(
            snap.contains(
                "SELECT * FROM (SELECT \"left_join\".\"left_join__left_join__p__left_source_record_id\" AS \"left_source_record_id\""
            ),
            "{snap}"
        );
        assert!(
            !snap.contains(
                "SELECT * FROM (SELECT \"p\".\"left_source_record_id\" AS \"left_source_record_id\""
            ),
            "{snap}"
        );
        assert!(
            snap.contains(
                "\"left_join\".\"left_join__left_join__l0__value\" = \"left_join\".\"left_join__r0__value\""
            ),
            "{snap}"
        );
        assert!(
            snap.contains("\"left_join\".\"l1__state\" = \"r1\".\"state\""),
            "{snap}"
        );

        let scan_deltas = HashMap::from([
            ((1, "p".to_string()), "delta_p".to_string()),
            ((101, "l0".to_string()), "delta_l0".to_string()),
            ((201, "r0".to_string()), "delta_r0".to_string()),
            ((301, "l1".to_string()), "delta_l1".to_string()),
            ((401, "r1".to_string()), "delta_r1".to_string()),
        ]);
        let pre_change = build_pre_change_snapshot_sql(
            &tree,
            &scan_deltas,
            &LeafSnapshotPolicy::default(),
            &HashMap::new(),
        );
        assert!(pre_change.contains("delta_p"), "{pre_change}");
        assert!(pre_change.contains("delta_l0"), "{pre_change}");
        assert!(pre_change.contains("delta_r0"), "{pre_change}");
        assert!(pre_change.contains("delta_l1"), "{pre_change}");
        assert!(pre_change.contains("delta_r1"), "{pre_change}");
        assert!(
            pre_change.contains(
                "SELECT * FROM (SELECT \"left_join\".\"left_join__left_join__p__left_source_record_id\" AS \"left_source_record_id\""
            ),
            "{pre_change}"
        );
    }

    #[test]
    fn test_snapshot_deep_join_column_names_are_bounded_and_collision_resistant() {
        let mut comparator = snapshot_join_column_name("evidence", "comparator");
        let mut comparator_version = snapshot_join_column_name("evidence", "comparator_version");
        for _ in 0..18 {
            comparator = snapshot_join_column_name("left_join", &comparator);
            comparator_version = snapshot_join_column_name("left_join", &comparator_version);
            assert!(comparator.len() <= MAX_POSTGRES_IDENTIFIER_BYTES);
            assert!(comparator_version.len() <= MAX_POSTGRES_IDENTIFIER_BYTES);
            assert_ne!(comparator, comparator_version);
        }

        let mut child = scan(
            1,
            "evidence",
            "public",
            "evidence",
            &["comparator", "comparator_version"],
        );
        for index in 0..18 {
            let alias = format!("dependency_{index}");
            child = left_join(
                lit("false"),
                child,
                scan(100 + index, &alias, "public", &alias, &["dependency_value"]),
            );
        }
        let (project_comparator, project_comparator_version) = match &child {
            OpTree::LeftJoin { left, .. } => (
                resolve_disambiguated_column(left, "evidence", "comparator")
                    .expect("evidence comparator must resolve"),
                resolve_disambiguated_column(left, "evidence", "comparator_version")
                    .expect("evidence comparator_version must resolve"),
            ),
            _ => unreachable!("fixture builds a left join chain"),
        };
        let tree = project(
            vec![
                qcolref("evidence", "comparator"),
                qcolref("evidence", "comparator_version"),
            ],
            vec!["comparator", "comparator_version"],
            child,
        );

        let snapshot = build_snapshot_sql(&tree);
        assert!(
            snapshot.contains(&format!(
                "\"left_join\".{}",
                quote_ident(&project_comparator)
            )),
            "{snapshot}"
        );
        assert!(
            snapshot.contains(&format!(
                "\"left_join\".{}",
                quote_ident(&project_comparator_version)
            )),
            "{snapshot}"
        );

        let pre_change = build_pre_change_snapshot_sql(
            &tree,
            &HashMap::new(),
            &LeafSnapshotPolicy::default(),
            &HashMap::new(),
        );
        assert!(
            pre_change.contains(&format!(
                "\"left_join\".{}",
                quote_ident(&project_comparator)
            )),
            "{pre_change}"
        );
        assert!(
            pre_change.contains(&format!(
                "\"left_join\".{}",
                quote_ident(&project_comparator_version)
            )),
            "{pre_change}"
        );
    }

    #[test]
    fn test_pre_change_snapshot_rebuilds_lateral_from_old_child_rows() {
        let tree = lateral_normalizer(scan(
            1,
            "records",
            "public",
            "r",
            &["source_record_key", "raw_value"],
        ));
        let scan_deltas = HashMap::from([((1, "r".to_string()), "scan_r_delta".to_string())]);

        let snap = build_pre_change_snapshot_sql(
            &tree,
            &scan_deltas,
            &LeafSnapshotPolicy::default(),
            &HashMap::new(),
        );
        assert!(snap.contains("scan_r_delta"));
        assert!(snap.contains("__pgt_action = 'D'"));
        assert!(snap.contains("CROSS JOIN LATERAL mdm_graph.normalize_text(r.raw_value)"));
    }

    // ── has_source_alias tests ──────────────────────────────────

    #[test]
    fn test_has_source_alias_scan() {
        let node = scan(1, "orders", "public", "o", &["id"]);
        assert!(has_source_alias(&node, "o"));
        assert!(!has_source_alias(&node, "x"));
    }

    #[test]
    fn test_has_source_alias_nested_join() {
        let o = scan(1, "orders", "public", "o", &["id"]);
        let c = scan(2, "customers", "public", "c", &["id"]);
        let node = inner_join(eq_cond("o", "id", "c", "id"), o, c);
        assert!(has_source_alias(&node, "o"));
        assert!(has_source_alias(&node, "c"));
        assert!(!has_source_alias(&node, "x"));
    }

    // ── is_simple_source tests ──────────────────────────────────

    #[test]
    fn test_is_simple_source_scan() {
        let node = scan(1, "t", "public", "t", &["id"]);
        assert!(is_simple_source(&node, "t"));
    }

    #[test]
    fn test_is_simple_source_filter_over_scan() {
        let node = filter(lit("TRUE"), scan(1, "t", "public", "t", &["id"]));
        assert!(is_simple_source(&node, "t"));
    }

    #[test]
    fn test_is_simple_source_nested_join() {
        let o = scan(1, "orders", "public", "o", &["id"]);
        let c = scan(2, "customers", "public", "c", &["id"]);
        let node = inner_join(eq_cond("o", "id", "c", "id"), o, c);
        // "o" is inside a join → not simple
        assert!(!is_simple_source(&node, "o"));
        assert!(!is_simple_source(&node, "c"));
    }

    // ── rewrite_join_condition tests ────────────────────────────

    #[test]
    fn test_rewrite_simple_condition() {
        let o = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let c = scan(2, "customers", "public", "c", &["id"]);
        let cond = eq_cond("o", "cust_id", "c", "id");

        let rewritten = rewrite_join_condition(&cond, &o, "dl", &c, "r");
        assert!(rewritten.contains("\"dl\"."));
        assert!(rewritten.contains("\"r\"."));
    }

    #[test]
    fn test_rewrite_nested_condition() {
        // Outer join: (orders ⋈ customers) ⋈ products
        // Condition: o.prod_id = p.id
        let o = scan(1, "orders", "public", "o", &["id", "prod_id"]);
        let c = scan(2, "customers", "public", "c", &["id"]);
        let inner = inner_join(eq_cond("o", "id", "c", "id"), o, c);
        let p = scan(3, "products", "public", "p", &["id"]);

        let cond = eq_cond("o", "prod_id", "p", "id");
        let rewritten = rewrite_join_condition(&cond, &inner, "dl", &p, "r");

        // "o" is inside the inner join → disambiguated to "o__prod_id"
        assert!(
            rewritten.contains("o__prod_id"),
            "expected o__prod_id, got: {rewritten}"
        );
        // "p" is a simple Scan → plain "id"
        assert!(rewritten.contains("\"r\"."));
    }

    #[test]
    fn test_rewrite_prefers_outer_right_alias_on_collision() {
        let left_inner = inner_join(
            eq_cond("l", "id", "r", "id"),
            scan(1, "left", "public", "l", &["id", "grp"]),
            scan(2, "right_inner", "public", "r", &["id", "grp"]),
        );
        let right_outer = scan(3, "right_outer", "public", "r", &["grp"]);

        let rewritten =
            rewrite_join_condition(&qcolref("r", "grp"), &left_inner, "dl", &right_outer, "dr");

        assert_eq!(rewritten, "\"dr\".\"grp\"");
    }

    #[test]
    fn test_rewrite_both_sides_nested() {
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let left = inner_join(eq_cond("a", "id", "b", "id"), a, b);

        let c = scan(3, "c", "public", "c", &["id"]);
        let d = scan(4, "d", "public", "d", &["id"]);
        let right = inner_join(eq_cond("c", "id", "d", "id"), c, d);

        let cond = eq_cond("a", "id", "c", "id");
        let rewritten = rewrite_join_condition(&cond, &left, "dl", &right, "r");
        assert!(
            rewritten.contains("a__id"),
            "expected a__id, got: {rewritten}"
        );
        assert!(
            rewritten.contains("c__id"),
            "expected c__id, got: {rewritten}"
        );
    }

    // ── is_simple_child tests ───────────────────────────────────

    #[test]
    fn test_is_simple_child_scan() {
        assert!(is_simple_child(&scan(1, "t", "public", "t", &["id"])));
    }

    #[test]
    fn test_is_simple_child_filter_over_scan() {
        let node = filter(lit("TRUE"), scan(1, "t", "public", "t", &["id"]));
        assert!(is_simple_child(&node));
    }

    #[test]
    fn test_is_simple_child_join() {
        let o = scan(1, "a", "public", "a", &["id"]);
        let c = scan(2, "b", "public", "b", &["id"]);
        let node = inner_join(eq_cond("a", "id", "b", "id"), o, c);
        assert!(!is_simple_child(&node));
    }

    // ── build_base_table_key_exprs tests ────────────────────────

    #[test]
    fn test_key_exprs_scan_non_nullable() {
        let node = scan_not_null(1, "orders", "public", "o", &["id", "name"]);
        let exprs = build_base_table_key_exprs(&node, "r");
        assert!(exprs.iter().any(|e| e.contains("r.\"id\"")));
    }

    #[test]
    fn test_key_exprs_non_scan_fallback() {
        let o = scan(1, "a", "public", "a", &["id"]);
        let c = scan(2, "b", "public", "b", &["id"]);
        let node = inner_join(eq_cond("a", "id", "b", "id"), o, c);
        let exprs = build_base_table_key_exprs(&node, "l");
        assert_eq!(exprs, vec!["row_to_json(l)::text"]);
    }

    #[test]
    fn test_key_exprs_prefers_pk_columns_over_wide_non_null_payloads() {
        let mut node = scan_not_null(1, "results", "embedding_demo", "e", &["id", "embedding"]);
        if let OpTree::Scan {
            columns,
            pk_columns,
            ..
        } = &mut node
        {
            // Simulate custom pgvector OID on a NOT NULL payload column.
            columns[1].type_oid = 99999;
            pk_columns.push("id".to_string());
        }
        assert_eq!(build_base_table_key_exprs(&node, "dr"), vec!["dr.\"id\""]);
    }

    #[test]
    fn test_key_exprs_nested_keyed_inner_join_avoids_row_to_json() {
        let d = scan_with_pk(
            1,
            "documents",
            "embedding_demo",
            "d",
            &["id", "body"],
            &["id"],
        );
        let a = scan_with_pk(
            2,
            "access",
            "live_rag",
            "a",
            &["document_id", "visible"],
            &["document_id"],
        );
        let node = inner_join(eq_cond("d", "id", "a", "document_id"), d, a);
        assert_eq!(
            build_base_table_key_exprs(&node, "l"),
            vec!["l.\"d__id\"", "l.\"a__document_id\""]
        );
    }

    #[test]
    fn test_nested_pk_shortening_matches_each_snapshot_level() {
        let pk = "k".repeat(62);
        let a = scan_with_pk(1, "a", "public", "a", &[&pk, "k"], &[&pk]);
        let b = scan_with_pk(2, "b", "public", "b", &["id"], &["id"]);
        let c = scan_with_pk(3, "c", "public", "c", &["id"], &["id"]);
        let ab = inner_join(eq_cond("a", "k", "b", "id"), a, b);
        let inner = snapshot_join_column_name("a", &pk);
        let expected = snapshot_join_column_name(ab.alias(), &inner);
        let abc = inner_join(eq_cond("b", "id", "c", "id"), ab, c);
        assert_eq!(
            build_base_table_key_exprs(&abc, "l")[0],
            format!("l.\"{expected}\"")
        );
    }

    // ── Raw SQL alias rewriting (quoted identifiers) ────────────

    #[test]
    fn test_rewrite_raw_with_quoted_aliases() {
        // Simulates the Expr::Raw produced by parse_all_sublink:
        // Expr::ColumnRef::to_sql() emits "alias"."col" (double-quoted).
        let left = scan(1, "products", "public", "p", &["id", "price"]);
        let right = scan(2, "competitors", "public", "c", &["price"]);
        let raw_cond =
            Expr::Raw(r#"(("c"."price") IS NULL OR NOT ("p"."price" < "c"."price"))"#.to_string());
        let rewritten = rewrite_join_condition(&raw_cond, &left, "dl", &right, "r");
        // "p" → "dl", "c" → "r"
        assert!(
            rewritten.contains("\"dl\".\"price\""),
            "expected dl.price, got: {rewritten}"
        );
        assert!(
            rewritten.contains("\"r\".\"price\""),
            "expected r.price, got: {rewritten}"
        );
        assert!(
            !rewritten.contains("\"p\"."),
            "should not contain old alias p, got: {rewritten}"
        );
        assert!(
            !rewritten.contains("\"c\"."),
            "should not contain old alias c, got: {rewritten}"
        );
    }

    #[test]
    fn test_rewrite_raw_with_mixed_quoted_and_unquoted() {
        let left = scan(1, "t1", "public", "a", &["id"]);
        let right = scan(2, "t2", "public", "b", &["val"]);
        // Mix of quoted and unquoted references
        let raw = Expr::Raw(r#"("a"."id" = b.val AND a.id > 0)"#.to_string());
        let rewritten = rewrite_join_condition(&raw, &left, "dl", &right, "r");
        assert!(
            !rewritten.contains("\"a\"."),
            "should not contain old alias a (quoted), got: {rewritten}"
        );
        assert!(
            !rewritten.contains("b."),
            "should not contain old alias b, got: {rewritten}"
        );
    }

    // ── SF-5: EC-01 boundary tests for use_pre_change_snapshot ──────

    #[test]
    fn test_pre_change_snapshot_simple_scan() {
        let child = scan(1, "t", "public", "t", &["id"]);
        assert!(
            use_pre_change_snapshot(&child, false, 999),
            "Simple scan should use pre-change snapshot"
        );
    }

    #[test]
    fn test_pre_change_snapshot_2_scan_join() {
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let j = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        assert!(
            use_pre_change_snapshot(&j, false, 999),
            "2-scan join should use pre-change snapshot (EC-01 applies)"
        );
    }

    #[test]
    fn test_pre_change_snapshot_3_scan_join_uses_per_leaf_cte() {
        // EC01B-1: the ≤2-scan threshold was removed.  All non-semijoin join
        // subtrees (including ≥3 scans) now use the per-leaf CTE-based
        // pre-change snapshot strategy.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let j_ab = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let j_abc = inner_join(eq_cond("a", "id", "c", "id"), j_ab, c);
        assert!(
            use_pre_change_snapshot(&j_abc, false, 999),
            "3-scan join should use per-leaf pre-change snapshot (EC01B-1)"
        );
    }

    #[test]
    fn test_pre_change_snapshot_semijoin_forces_fallback() {
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let j = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        // inside_semijoin=true forces fallback regardless of scan count
        assert!(
            !use_pre_change_snapshot(&j, true, 999),
            "Inside semijoin should fall back even for 2-scan join"
        );
    }

    #[test]
    fn test_pre_change_snapshot_non_join_child() {
        // Aggregate/Subquery children are not join children → safe for snapshot
        let child = aggregate(
            vec![colref("region")],
            vec![count_star("cnt")],
            scan(1, "t", "public", "t", &["id", "region"]),
        );
        assert!(
            use_pre_change_snapshot(&child, false, 999),
            "Non-join child (Aggregate) should use pre-change snapshot"
        );
    }

    #[test]
    fn test_pre_change_snapshot_join_with_missing_cte_body_falls_back() {
        let parent = scan(1, "parent", "public", "p", &["id"]);
        let aggregate_cte = cte_scan(0, "agg", "a", vec!["parent_id", "count"], vec![], vec![]);
        let child = left_join(eq_cond("p", "id", "a", "parent_id"), parent, aggregate_cte);

        assert!(
            !use_pre_change_snapshot(&child, false, 999),
            "A join containing a CTE scan cannot reconstruct an exact pre-change snapshot"
        );
    }

    // ── G17-EC01B: ≥3-scan join subtrees now use per-leaf CTE-based
    //    pre-change snapshots (EC01B-1, v0.12.0)
    //
    // These tests assert that `use_pre_change_snapshot` returns true for
    // pure InnerJoin/LeftJoin chains of any depth (no SemiJoin/AntiJoin).
    // The EC01B-1 per-leaf CTE strategy enables correct pre-change
    // snapshots without the temp_file_limit spillover that the old
    // full-snapshot EXCEPT ALL caused.

    #[test]
    fn test_ec01b_three_way_join_uses_pre_change_snapshot() {
        // a ⋈ b ⋈ c → 3 scan nodes → now uses per-leaf pre-change snapshot
        let a = scan(1, "a", "public", "a", &["id", "b_id"]);
        let b = scan(2, "b", "public", "b", &["id", "c_id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let inner = inner_join(eq_cond("b", "c_id", "c", "id"), b, c);
        let outer = inner_join(eq_cond("a", "b_id", "b", "id"), a, inner);
        assert_eq!(join_scan_count(&outer), 3);
        assert!(
            use_pre_change_snapshot(&outer, false, 999),
            "≥3-scan join subtree should use per-leaf pre-change snapshot (EC01B-1)"
        );
    }

    #[test]
    fn test_ec01b_four_way_join_uses_pre_change_snapshot() {
        // a ⋈ b ⋈ c ⋈ d → 4 scan nodes
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let d = scan(4, "d", "public", "d", &["id"]);
        let bc = inner_join(eq_cond("b", "id", "c", "id"), b, c);
        let bcd = inner_join(eq_cond("c", "id", "d", "id"), bc, d);
        let abcd = inner_join(eq_cond("a", "id", "b", "id"), a, bcd);
        assert_eq!(join_scan_count(&abcd), 4);
        assert!(
            use_pre_change_snapshot(&abcd, false, 999),
            "4-scan join subtree should use per-leaf pre-change snapshot (EC01B-1)"
        );
    }

    #[test]
    fn test_ec01b_right_subtree_three_scans_uses_pre_change_snapshot() {
        // For a join (left ⋈ right) where right has 3 scans, the right
        // side now uses per-leaf pre-change snapshot.
        let r1 = scan(2, "r1", "public", "r1", &["id"]);
        let r2 = scan(3, "r2", "public", "r2", &["id"]);
        let r3 = scan(4, "r3", "public", "r3", &["id"]);
        let right_inner = inner_join(eq_cond("r1", "id", "r2", "id"), r1, r2);
        let right_outer = inner_join(eq_cond("r2", "id", "r3", "id"), right_inner, r3);
        assert_eq!(join_scan_count(&right_outer), 3);
        assert!(
            use_pre_change_snapshot(&right_outer, false, 999),
            "Right subtree with 3 scans should use per-leaf pre-change snapshot (EC01B-1)"
        );
    }

    #[test]
    fn test_ec01b_boundary_two_scan_join_allows_pre_change_snapshot() {
        // 2-scan join → IS allowed (the boundary is > 2)
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let j = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        assert_eq!(join_scan_count(&j), 2);
        assert!(
            use_pre_change_snapshot(&j, false, 999),
            "2-scan join should allow pre-change snapshot"
        );
    }

    // ── SnapshotPlan replaces the former depth heuristic ──────────

    #[test]
    fn test_snapshot_plan_keeps_deep_pure_join_per_leaf() {
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let d = scan(4, "d", "public", "d", &["id"]);
        let ab = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let abc = inner_join(eq_cond("b", "id", "c", "id"), ab, c);
        let abcd = inner_join(eq_cond("c", "id", "d", "id"), abc, d);
        assert_eq!(join_scan_count(&abcd), 4);
        assert!(
            use_pre_change_snapshot(&abcd, false, 4),
            "SnapshotPlan selects per-leaf reconstruction for pure joins"
        );
    }

    #[test]
    fn test_snapshot_plan_keeps_three_scan_join_per_leaf() {
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let ab = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let abc = inner_join(eq_cond("b", "id", "c", "id"), ab, c);
        assert_eq!(join_scan_count(&abc), 3);
        assert!(
            use_pre_change_snapshot(&abc, false, 4),
            "3-scan join at threshold=4 should keep L₀"
        );
    }

    #[test]
    fn test_snapshot_plan_keeps_scan_combined() {
        let child = scan(1, "t", "public", "t", &["id"]);
        assert!(
            use_pre_change_snapshot(&child, false, 1),
            "Simple scan should always use L₀ even at threshold=1"
        );
    }

    // ── DI-2: NOT EXISTS anti-join snapshot tests ───────────────────

    #[test]
    fn test_di2_leaf_snapshot_scan_single_pk() {
        // DI-2: Scan with single-column PK uses NOT EXISTS + pg_trickle_hash.
        let op = scan_with_pk(1, "orders", "public", "o", &["id", "amount"], &["id"]);
        let no_fallback = LeafSnapshotPolicy::default();
        let sql = build_leaf_snapshot_sql(
            &op,
            "scan_o",
            &["id".into(), "amount".into()],
            &no_fallback,
            &HashMap::new(),
        );
        assert!(
            sql.contains("NOT EXISTS"),
            "DI-2: single-PK Scan should use NOT EXISTS\n{sql}"
        );
        assert!(
            sql.contains("pgtrickle.encode_row_id_v3('SCAN_KEY'"),
            "DI-2: single-PK should use V3 identity\n{sql}"
        );
        assert!(
            sql.contains("__pgt_action = 'D'"),
            "DI-2: should UNION ALL with delete rows\n{sql}"
        );
        // Should NOT contain EXCEPT ALL
        assert!(
            !sql.contains("EXCEPT ALL"),
            "DI-2: Scan should NOT use EXCEPT ALL\n{sql}"
        );
    }

    #[test]
    fn test_tolerates_extra_leaf_rows_rejects_fallible_join_expressions() {
        let left = || scan(1, "a", "public", "a", &["id", "v"]);
        let right = || scan(2, "b", "public", "b", &["id", "v"]);
        let equal = || eq_cond("a", "id", "b", "id");
        let divides = || binop("<", binop("/", lit("10"), qcolref("a", "v")), lit("3"));
        assert!(tolerates_extra_leaf_rows(&inner_join(
            equal(),
            left(),
            right()
        )));
        assert!(!tolerates_extra_leaf_rows(&inner_join(
            binop("AND", equal(), divides()),
            left(),
            right()
        )));
        // Above the join the anti-join may still be pending; on a scan it cannot.
        assert!(!tolerates_extra_leaf_rows(&filter(
            divides(),
            inner_join(equal(), left(), right())
        )));
        assert!(tolerates_extra_leaf_rows(&inner_join(
            equal(),
            filter(divides(), left()),
            right()
        )));
        // A cast can overflow, and a user-defined type can compare with any code.
        let typed = |id: u32, alias: &str, type_oid: u32| {
            let mut op = scan(id, alias, "public", alias, &["id"]);
            if let OpTree::Scan { columns, .. } = &mut op {
                columns[0].type_oid = type_oid;
            }
            op
        };
        for (a, b, tolerated) in [
            (20, 23, true),
            (25, 25, true),
            (1700, 701, false),
            (90_000, 90_000, false),
        ] {
            let join = inner_join(equal(), typed(1, "a", a), typed(2, "b", b));
            assert_eq!(tolerates_extra_leaf_rows(&join), tolerated, "{a} = {b}");
        }
        // Affected groups are matched by a join on the grouping expression.
        let ratio = || binop("/", lit("10"), qcolref("a", "v"));
        let joined = || inner_join(equal(), left(), right());
        for (group, tolerated) in [(qcolref("a", "v"), true), (ratio(), false)] {
            let tree = aggregate(vec![group], vec![count_star("n")], joined());
            assert_eq!(tolerates_extra_leaf_rows(&tree), tolerated);
        }
        assert!(!tolerates_extra_leaf_rows(&aggregate(
            vec![colref("m")],
            vec![count_star("n")],
            project(vec![ratio()], vec!["m"], joined()),
        )));
    }

    #[test]
    fn test_leaf_snapshot_probe_source_keeps_union_arms_unfiltered() {
        let op = scan_with_pk(1, "orders", "public", "o", &["id", "amount"], &["id"]);
        let policy = LeafSnapshotPolicy {
            probe_sources: HashMap::from([(1, "pg_temp.\"live_o\"".into())]),
            ..Default::default()
        };
        let sql = build_filtered_leaf_snapshot_sql(
            &op,
            "scan_o",
            &["id".into(), "amount".into()],
            &policy,
            &HashMap::new(),
            Some("\"id\" IN (SELECT 1)"),
        );
        // A WHERE clause on the live arm would hide the source's indexes.
        assert!(
            sql.contains("FROM pg_temp.\"live_o\" \"o\" UNION ALL"),
            "{sql}"
        );
        assert!(
            sql.contains("COALESCE(__pgt_old.__pgt_future::int, 0) <> 1"),
            "{sql}"
        );
        assert!(sql.contains("NOT EXISTS"), "{sql}");
        assert!(sql.ends_with("AND (\"id\" IN (SELECT 1)))"), "{sql}");
        assert!(!sql.contains("\"public\".\"orders\""), "{sql}");
    }

    #[test]
    fn test_di2_leaf_snapshot_scan_multi_pk() {
        // DI-2: Scan with multi-column PK uses pg_trickle_hash_multi.
        let op = scan_with_pk(1, "t", "public", "t", &["a", "b", "val"], &["a", "b"]);
        let no_fallback = LeafSnapshotPolicy::default();
        let sql = build_leaf_snapshot_sql(
            &op,
            "scan_t",
            &["a".into(), "b".into(), "val".into()],
            &no_fallback,
            &HashMap::new(),
        );
        assert!(
            sql.contains("pgtrickle.encode_row_id_v3('SCAN_KEY'"),
            "DI-2: multi-PK should use V3 identity\n{sql}"
        );
        assert!(
            sql.contains(r#""t"."a""#) && sql.contains(r#""t"."b""#),
            "DI-2: identity should reference both PK columns\n{sql}"
        );
    }

    #[test]
    fn test_pre_change_snapshot_scopes_reused_alias_by_source() {
        let deltas = HashMap::from([
            ((1, "l".to_owned()), "delta_first".to_owned()),
            ((2, "l".to_owned()), "delta_second".to_owned()),
        ]);
        let snapshots: Vec<String> = [(1, "first"), (2, "second")]
            .into_iter()
            .map(|(oid, table)| {
                build_pre_change_snapshot_sql(
                    &scan(oid, table, "public", "l", &["value"]),
                    &deltas,
                    &LeafSnapshotPolicy::default(),
                    &HashMap::new(),
                )
            })
            .collect();
        assert_eq!(
            snapshots,
            [
                "(SELECT \"value\" FROM \"public\".\"first\" \"l\" EXCEPT ALL SELECT \"value\" FROM delta_first WHERE __pgt_action = 'I' UNION ALL SELECT \"value\" FROM delta_first WHERE __pgt_action = 'D')",
                "(SELECT \"value\" FROM \"public\".\"second\" \"l\" EXCEPT ALL SELECT \"value\" FROM delta_second WHERE __pgt_action = 'I' UNION ALL SELECT \"value\" FROM delta_second WHERE __pgt_action = 'D')",
            ]
        );
    }

    #[test]
    fn test_di2_leaf_snapshot_scan_keyless() {
        let op = scan(1, "t", "public", "t", &["x", "y"]);
        let no_fallback = LeafSnapshotPolicy::default();
        let sql = build_leaf_snapshot_sql(
            &op,
            "scan_t",
            &["x".into(), "y".into()],
            &no_fallback,
            &HashMap::new(),
        );
        assert_eq!(
            sql,
            "(SELECT \"x\", \"y\" FROM \"public\".\"t\" \"t\" EXCEPT ALL SELECT \"x\", \"y\" FROM scan_t WHERE __pgt_action = 'I' UNION ALL SELECT \"x\", \"y\" FROM scan_t WHERE __pgt_action = 'D')"
        );
    }

    #[test]
    fn test_filtered_leaf_snapshot_restricts_every_multiset_arm() {
        let source = scan_with_pk(42, "orders", "public", "o", &["id", "region"], &["id"]);
        let aggregate = aggregate(
            vec![colref("region")],
            vec![count_star("cnt")],
            source.clone(),
        );
        let predicate = "region IN (SELECT region FROM other_delta)";
        for (op, fallback, columns, arms) in [
            (
                &source,
                HashSet::new(),
                vec!["id".into(), "region".into()],
                2,
            ),
            (
                &source,
                HashSet::from([42]),
                vec!["id".into(), "region".into()],
                3,
            ),
            (
                &aggregate,
                HashSet::new(),
                vec!["region".into(), "cnt".into()],
                3,
            ),
        ] {
            let fallback = LeafSnapshotPolicy {
                fallback_oids: fallback,
                ..Default::default()
            };
            let sql = build_filtered_leaf_snapshot_sql(
                op,
                "source_delta",
                &columns,
                &fallback,
                &HashMap::new(),
                Some(predicate),
            );
            assert_eq!(sql.matches(predicate).count(), arms, "{sql}");
            assert!(
                sql.contains(&format!("__pgt_action = 'D' AND ({predicate})")),
                "{sql}"
            );
            if arms == 3 {
                assert!(
                    sql.contains(&format!("WHERE ({predicate}) EXCEPT ALL")),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!("__pgt_action = 'I' AND ({predicate})")),
                    "{sql}"
                );
            } else {
                assert!(
                    sql.contains(&format!(") AND ({predicate}) UNION ALL")),
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn test_di2_leaf_snapshot_non_scan_falls_back() {
        // DI-2: Non-Scan child (Aggregate) falls back to EXCEPT ALL.
        let child = aggregate(
            vec![colref("region")],
            vec![count_star("cnt")],
            scan(1, "t", "public", "t", &["id", "region"]),
        );
        let no_fallback = LeafSnapshotPolicy::default();
        let sql = build_leaf_snapshot_sql(
            &child,
            "agg_delta",
            &["region".into(), "cnt".into()],
            &no_fallback,
            &HashMap::new(),
        );
        assert!(
            sql.contains("EXCEPT ALL"),
            "DI-2: non-Scan child should fall back to EXCEPT ALL\n{sql}"
        );
        assert!(
            !sql.contains("NOT EXISTS"),
            "DI-2: non-Scan child should NOT use NOT EXISTS\n{sql}"
        );
    }

    #[test]
    fn test_di2_per_leaf_fallback_scan_uses_except_all() {
        // DI-2 per-leaf fallback: when source OID is in fallback set,
        // Scan uses EXCEPT ALL instead of NOT EXISTS.
        let op = scan_with_pk(42, "orders", "public", "o", &["id", "amount"], &["id"]);
        let mut fallback = LeafSnapshotPolicy::default();
        fallback.fallback_oids.insert(42u32);
        let sql = build_leaf_snapshot_sql(
            &op,
            "scan_o",
            &["id".into(), "amount".into()],
            &fallback,
            &HashMap::new(),
        );
        assert!(
            sql.contains("EXCEPT ALL"),
            "DI-2 fallback: Scan with OID in fallback set should use EXCEPT ALL\n{sql}"
        );
        assert!(
            !sql.contains("NOT EXISTS"),
            "DI-2 fallback: Scan with OID in fallback set should NOT use NOT EXISTS\n{sql}"
        );
        assert!(
            sql.contains("__pgt_action = 'I'") && sql.contains("__pgt_action = 'D'"),
            "DI-2 fallback: should have both I and D branches\n{sql}"
        );
    }

    #[test]
    fn test_di2_per_leaf_fallback_other_oid_keeps_not_exists() {
        // DI-2 per-leaf fallback: unrelated OID in fallback set does not
        // affect this Scan.
        let op = scan_with_pk(42, "orders", "public", "o", &["id", "amount"], &["id"]);
        let mut fallback = LeafSnapshotPolicy::default();
        fallback.fallback_oids.insert(99u32); // different OID
        let sql = build_leaf_snapshot_sql(
            &op,
            "scan_o",
            &["id".into(), "amount".into()],
            &fallback,
            &HashMap::new(),
        );
        assert!(
            sql.contains("NOT EXISTS"),
            "DI-2: Scan with different OID should keep NOT EXISTS\n{sql}"
        );
        assert!(
            !sql.contains("EXCEPT ALL"),
            "DI-2: Scan with different OID should NOT use EXCEPT ALL\n{sql}"
        );
    }

    #[test]
    fn test_snapshot_aggregate_over_inner_join_inlines_from() {
        let a = scan_with_pk(1, "a", "r", "a", &["id", "k"], &["id"]);
        let b = scan_with_pk(2, "b", "r", "b", &["k", "name"], &["k"]);
        let agg = aggregate(
            vec![qcolref("b", "k")],
            vec![count_star("n")],
            inner_join(eq_cond("b", "k", "a", "k"), a, b),
        );
        let snap = build_snapshot_sql(&agg);
        assert!(
            snap.contains(
                r#"(SELECT "b"."k", COUNT(*) AS "n" FROM "r"."a" "a" JOIN "r"."b" "b" ON ("b"."k" = "a"."k") GROUP BY "b"."k")"#
            ),
            "{snap}"
        );
        assert!(!snap.contains(r#""join""#), "{snap}");

        let scan_deltas = HashMap::from([
            ((1, "a".to_string()), "delta_a".to_string()),
            ((2, "b".to_string()), "delta_b".to_string()),
        ]);
        let pre = build_pre_change_snapshot_sql(
            &agg,
            &scan_deltas,
            &LeafSnapshotPolicy::default(),
            &HashMap::new(),
        );
        assert!(pre.contains("delta_a"), "{pre}");
        assert!(pre.contains("delta_b"), "{pre}");
        assert!(pre.contains(r#"GROUP BY "b"."k""#), "{pre}");
        assert!(!pre.contains(r#""join""#), "{pre}");
    }

    #[test]
    fn test_snapshot_aggregate_over_three_way_join_rewrites_nested_aliases() {
        let a = scan_with_pk(1, "a", "r", "a", &["id", "k", "val"], &["id"]);
        let b = scan_with_pk(2, "b", "r", "b", &["k", "name"], &["k"]);
        let d = scan_with_pk(3, "d", "r", "d", &["k", "extra"], &["k"]);
        let ab = inner_join(eq_cond("b", "k", "a", "k"), a, b);
        let abd = inner_join(eq_cond("d", "k", "b", "k"), ab, d);
        let agg = aggregate(
            vec![qcolref("b", "k")],
            vec![
                sum_col_expr(qcolref("a", "val"), "total_a"),
                sum_col_expr(qcolref("d", "extra"), "total_d"),
            ],
            abd,
        );

        let snap = build_snapshot_sql(&agg);
        assert!(snap.contains(r#""join"."b__k" AS "k""#), "{snap}");
        assert!(
            snap.contains(r#"SUM("join"."a__val") AS "total_a""#),
            "{snap}"
        );
        assert!(snap.contains(r#"SUM("d"."extra") AS "total_d""#), "{snap}");
        assert!(snap.contains(r#"GROUP BY "join"."b__k""#), "{snap}");

        let scan_deltas = HashMap::from([((1, "a".to_string()), "delta_a".to_string())]);
        let pre = build_pre_change_snapshot_sql(
            &agg,
            &scan_deltas,
            &LeafSnapshotPolicy::default(),
            &HashMap::new(),
        );
        assert!(pre.contains(r#""join"."b__k" AS "k""#), "{pre}");
        assert!(pre.contains(r#"GROUP BY "join"."b__k""#), "{pre}");
        assert!(pre.contains("delta_a"), "{pre}");
    }

    #[test]
    fn test_snapshot_aggregate_over_filter_over_join_and_scan_preserves_where() {
        let a = scan_with_pk(1, "a", "r", "a", &["id", "k"], &["id"]);
        let b = scan_with_pk(2, "b", "r", "b", &["k", "name"], &["k"]);
        let filtered_join = filter(
            binop(">", qcolref("a", "id"), lit("5")),
            inner_join(eq_cond("b", "k", "a", "k"), a.clone(), b),
        );
        let agg_join = aggregate(
            vec![qcolref("b", "k")],
            vec![count_star("n")],
            filtered_join,
        );
        let snap_join = build_snapshot_sql(&agg_join);
        assert!(
            snap_join.contains(r#"WHERE ("a"."id" > 5) GROUP BY "b"."k""#),
            "{snap_join}"
        );

        let filtered_scan = filter(binop(">", qcolref("a", "id"), lit("5")), a);
        let agg_scan = aggregate(
            vec![qcolref("a", "k")],
            vec![count_star("n")],
            filtered_scan,
        );
        let snap_scan = build_snapshot_sql(&agg_scan);
        assert_eq!(
            snap_scan,
            r#"(SELECT "a"."k", COUNT(*) AS "n" FROM "r"."a" "a" WHERE ("a"."id" > 5) GROUP BY "a"."k")"#
        );
    }

    #[test]
    fn test_snapshot_having_filter_over_aggregate_preserved_in_pre_change() {
        let a = scan_with_pk(1, "a", "r", "a", &["id", "k"], &["id"]);
        let b = scan_with_pk(2, "b", "r", "b", &["k", "name"], &["k"]);
        let agg = aggregate(
            vec![qcolref("b", "k")],
            vec![count_star("n")],
            inner_join(eq_cond("b", "k", "a", "k"), a, b),
        );
        let having = filter(binop(">", colref("n"), lit("1")), agg);

        let snap = build_snapshot_sql(&having);
        assert!(snap.contains("__having_sub WHERE (n > 1)"), "{snap}");

        let scan_deltas = HashMap::from([((1, "a".to_string()), "delta_a".to_string())]);
        let pre = build_pre_change_snapshot_sql(
            &having,
            &scan_deltas,
            &LeafSnapshotPolicy::default(),
            &HashMap::new(),
        );
        assert!(pre.contains("__having_sub WHERE (n > 1)"), "{pre}");
        assert!(pre.contains("delta_a"), "{pre}");
    }

    #[test]
    fn test_snapshot_bushy_join_disambiguates_duplicate_child_aliases() {
        let a = scan_with_pk(1, "a", "r", "a", &["id", "k"], &["id"]);
        let b = scan_with_pk(2, "b", "r", "b", &["k"], &["k"]);
        let c = scan_with_pk(3, "c", "r", "c", &["id", "k"], &["id"]);
        let d = scan_with_pk(4, "d", "r", "d", &["k"], &["k"]);
        let left = inner_join(eq_cond("a", "k", "b", "k"), a, b);
        let right = inner_join(eq_cond("c", "k", "d", "k"), c, d);
        let bushy = inner_join(eq_cond("b", "k", "d", "k"), left, right);
        let agg = aggregate(vec![qcolref("b", "k")], vec![count_star("n")], bushy);

        let snap = build_snapshot_sql(&agg);
        assert!(snap.contains(r#""join_l" JOIN"#), "{snap}");
        assert!(snap.contains(r#""join_r" ON"#), "{snap}");
        assert!(snap.contains(r#""join_l"."b__k" AS "k""#), "{snap}");
        assert!(snap.contains(r#"GROUP BY "join_l"."b__k""#), "{snap}");
    }

    #[test]
    fn test_snapshot_window_over_join_inlines_from() {
        let a = scan_with_pk(1, "a", "r", "a", &["id", "k"], &["id"]);
        let b = scan_with_pk(2, "b", "r", "b", &["k"], &["k"]);
        let w = OpTree::Window {
            window_exprs: vec![crate::dvm::parser::WindowExpr {
                func_name: "row_number".into(),
                args: vec![],
                partition_by: vec![qcolref("b", "k")],
                order_by: vec![crate::dvm::parser::SortExpr {
                    expr: qcolref("a", "id"),
                    ascending: true,
                    nulls_first: false,
                }],
                frame_clause: None,
                alias: "rn".into(),
            }],
            partition_by: vec![qcolref("b", "k")],
            pass_through: vec![(qcolref("b", "k"), "k".into())],
            child: Box::new(inner_join(eq_cond("b", "k", "a", "k"), a, b)),
        };

        let snap = build_snapshot_sql(&w);
        assert!(
            snap.contains(r#"FROM "r"."a" "a" JOIN "r"."b" "b""#),
            "{snap}"
        );
        assert!(snap.contains(r#"PARTITION BY "b"."k""#), "{snap}");
        assert!(snap.contains(r#"ORDER BY "a"."id""#), "{snap}");
    }

    fn sum_col_expr(arg: Expr, alias: &str) -> crate::dvm::parser::AggExpr {
        crate::dvm::parser::AggExpr {
            analyzed_argument: None,
            function: crate::dvm::parser::AggFunc::Sum,
            argument: Some(arg),
            alias: alias.to_string(),
            is_distinct: false,
            second_arg: None,
            filter: None,
            order_within_group: None,
            statistical_support: None,
        }
    }
}
