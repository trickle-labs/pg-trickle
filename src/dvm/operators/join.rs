//! Inner join differentiation.
//!
//! ΔI(Q ⋈C R) = (ΔQ_I ⋈C R₁) + (ΔQ_D ⋈C R₀) + (Q₀ ⋈C ΔR)
//!
//! Where:
//! - R₁ = current state of R (post-change, i.e. live table)
//! - R₀ = pre-change state of R, reconstructed as
//!   R_current EXCEPT ALL Δ_inserts UNION ALL Δ_deletes
//! - Q₀ = pre-change state of Q, reconstructed similarly
//! - ΔQ_I, ΔQ_D = insert and delete deltas for the left side
//! - ΔR = delta for the right side
//!
//! ## EC-01 fix: R₀ for DELETE deltas in Part 1
//!
//! The original formula `(ΔQ ⋈ R₁)` reads the right side AFTER all
//! changes. When the old join partner on the right is deleted before
//! the delta runs, the DELETE half finds no match and is silently
//! dropped, leaving a stale row in the stream table.
//!
//! The fix splits Part 1 into:
//! - **Part 1a**: ΔQ_inserts ⋈ R₁ (post-change right — new rows need current partners)
//! - **Part 1b**: ΔQ_deletes ⋈ R₀ (pre-change right — old rows need old partners)
//!
//! R₀ is computed identically to Q₀: `R_current EXCEPT ALL ΔR_I UNION ALL ΔR_D`.
//! The split is applied when `use_r0` is true (simple right children).
//!
//! Using Q₀ (pre-change) in Part 2 instead of Q₁ (post-change) avoids
//! double-counting when both sides change simultaneously: Part 1 already
//! handles (ΔQ ⋈ R₁), and using Q₀ excludes newly-inserted Q rows that
//! would duplicate Part 1's contribution.
//!
//! Q₀ is computed via EXCEPT ALL for:
//! - **Scan children**: one table scan + small delta (cheap)
//! - **Subquery/Aggregate children**: snapshot + delta EXCEPT ALL
//!   (critical for correlated sources like Q15 where revenue0 and
//!   MAX(total_revenue) both depend on lineitem)
//! - **Non-SemiJoin join children (≤ 2 tables)**: full join snapshot +
//!   EXCEPT ALL.  Limited to small subtrees (≤ 2 scan nodes) because
//!   larger join snapshots spill multiple GB of temp files at SF=0.01.
//!   Safe because the Q21 regression only affects SemiJoin interactions.
//!
//! For **SemiJoin-containing join children**, Q₀ via EXCEPT ALL interacts
//! badly with SemiJoin R_old (Q21 numwait regression), so Q₁ is used
//! with a correction term for shallow cases (Part 3).
//!
//! ## Nested join children — correction term (Part 3)
//!
//! For Scan children, Q₀ is computed cheaply via EXCEPT ALL / UNION ALL.
//! For nested join children (multi-table chains), computing Q₀ requires
//! the full join snapshot plus EXCEPT ALL — prohibitively expensive.
//! Instead, Part 2 uses Q₁ (post-change) and a **correction term** (Part 3)
//! that subtracts the double-counted rows:
//!
//! ```text
//! Error = (Q₁ − Q₀) ⋈ ΔR = (ΔQ_I − ΔQ_D) ⋈ ΔR
//! ```
//!
//! Part 3 joins ΔQ with ΔR directly:
//! - For ΔQ_I rows (inserts): emit with FLIPPED dr action (cancels excess)
//! - For ΔQ_D rows (deletes): emit with dr action (adds missing contribution)
//!
//! The correction is applied whenever the left child is a nested join. The
//! `part3_max_scan_count` GUC controls whether PostgreSQL is forced to inline
//! the child delta CTE; it never suppresses a correction required for exact
//! results.
//!
//! ## Semi-join optimization
//!
//! When the base table is scanned for the "current" side of the join,
//! a semi-join filter limits the scan to rows whose join keys appear in
//! the delta of the other side. For example, Part 2 becomes:
//!
//! ```sql
//! FROM (SELECT * FROM left_table
//!       WHERE left_key IN (SELECT DISTINCT right_key FROM delta_right)
//! ) l
//! JOIN delta_right dr ON ...
//! ```
//!
//! This converts a full sequential scan of the base table into an indexed
//! lookup when the join key has an index, providing 10x+ speedup at low
//! change rates.

use crate::config;
use crate::dvm::diff::{DiffContext, DiffResult, quote_ident};
use crate::dvm::operators::join_common::{
    build_base_table_key_exprs, build_filtered_leaf_snapshot_sql, build_snapshot_sql,
    is_join_child, is_simple_child, rewrite_expr_for_join, rewrite_join_condition,
    snapshot_join_column_name, total_scan_count,
};
use crate::dvm::parser::{Expr, OpTree};
use crate::dvm::snapshot::SnapshotPlan;
use crate::error::PgTrickleError;
use crate::join_plan::{Boundary, Term};

fn endpoint_key_columns(
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
) -> Option<(String, String, u32)> {
    let (
        OpTree::Scan {
            alias: la,
            columns: lc,
            pk_columns: lp,
            ..
        },
        OpTree::Scan {
            alias: ra,
            columns: rc,
            pk_columns: rp,
            ..
        },
    ) = (left, right)
    else {
        return None;
    };
    if la == ra
        || lp.is_empty()
        || rp.is_empty()
        || !lp.iter().all(|pk| lc.iter().any(|c| c.name == *pk))
        || !rp.iter().all(|pk| rc.iter().any(|c| c.name == *pk))
    {
        return None;
    }
    let mut bindings = std::collections::HashSet::new();
    for (alias, columns) in [(la, lc), (ra, rc)] {
        for column in columns {
            if matches!(column.name.as_str(), "__pgt_row_id" | "__pgt_action")
                || !bindings.insert(snapshot_join_column_name(alias, &column.name))
            {
                return None;
            }
        }
    }
    let Expr::BinaryOp {
        op,
        left: a,
        right: b,
    } = condition
    else {
        return None;
    };
    if op != "=" {
        return None;
    }
    let (
        Expr::ColumnRef {
            table_alias: Some(aa),
            column_name: ac,
        },
        Expr::ColumnRef {
            table_alias: Some(ba),
            column_name: bc,
        },
    ) = (a.as_ref(), b.as_ref())
    else {
        return None;
    };
    let (lk, rk) = if aa == la && ba == ra {
        (ac, bc)
    } else if aa == ra && ba == la {
        (bc, ac)
    } else {
        return None;
    };
    let lt = lc.iter().find(|c| c.name == *lk)?.type_oid;
    let rt = rc.iter().find(|c| c.name == *rk)?.type_oid;
    (lt == rt && crate::join_plan::admitted_equality_type(lt)).then(|| (lk.clone(), rk.clone(), lt))
}

fn unwrap_filters(mut tree: &OpTree) -> &OpTree {
    while let OpTree::Filter { child, .. } = tree {
        tree = child;
    }
    tree
}

fn project_has_computed_expression(expressions: &[Expr]) -> bool {
    expressions
        .iter()
        .any(|e| !matches!(e, Expr::ColumnRef { .. } | Expr::Literal(_)))
}

fn any_child(tree: &OpTree, mut f: impl FnMut(&OpTree) -> bool) -> bool {
    match tree {
        OpTree::Scan { .. } | OpTree::ConstantSelect { .. } | OpTree::RecursiveSelfRef { .. } => {
            false
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Distinct { child }
        | OpTree::Window { child, .. }
        | OpTree::LateralFunction { child, .. }
        | OpTree::LateralSubquery { child, .. } => f(child),
        OpTree::CteScan { body, .. } => body.as_deref().is_some_and(f),
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. }
        | OpTree::SemiJoin { left, right, .. }
        | OpTree::AntiJoin { left, right, .. }
        | OpTree::Intersect { left, right, .. }
        | OpTree::Except { left, right, .. } => f(left) || f(right),
        OpTree::ScalarSubquery {
            child, subquery, ..
        } => f(child) || f(subquery),
        OpTree::RecursiveCte {
            base, recursive, ..
        } => f(base) || f(recursive),
        OpTree::UnionAll { children } => children.iter().any(f),
    }
}

fn tree_needs_endpoints(tree: &OpTree, in_computed_projection: bool) -> bool {
    match tree {
        OpTree::Project {
            expressions, child, ..
        } => {
            let has_computed = project_has_computed_expression(expressions);
            let join_node = unwrap_filters(child);
            if has_computed {
                if let OpTree::InnerJoin {
                    condition,
                    left,
                    right,
                } = join_node
                    && endpoint_key_columns(condition, left, right).is_some()
                {
                    return true;
                }
                if nested_endpoint_join_recompute_is_eligible(join_node) {
                    if all_computed_expressions_resolve_aliases(expressions, join_node) {
                        return true;
                    }
                    if !in_computed_projection {
                        return false;
                    }
                }
            }
            tree_needs_endpoints(child, in_computed_projection || has_computed)
        }
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => {
            (in_computed_projection
                && (endpoint_key_columns(condition, left, right).is_some()
                    || nested_endpoint_join_recompute_is_eligible(tree)))
                || tree_needs_endpoints(left, in_computed_projection)
                || tree_needs_endpoints(right, in_computed_projection)
        }
        OpTree::LeftJoin { left, right, .. } => {
            (in_computed_projection && nested_endpoint_join_recompute_is_eligible(tree))
                || tree_needs_endpoints(left, in_computed_projection)
                || tree_needs_endpoints(right, in_computed_projection)
        }
        _ => any_child(tree, |child| {
            tree_needs_endpoints(child, in_computed_projection)
        }),
    }
}

pub(crate) fn computed_projection_needs_endpoints(tree: &OpTree) -> bool {
    tree_needs_endpoints(tree, false)
}

pub(crate) fn parse_result_needs_endpoints(result: &crate::dvm::parser::ParseResult) -> bool {
    computed_projection_needs_endpoints(&result.tree)
        || result
            .cte_registry
            .entries
            .iter()
            .any(|(_, body)| computed_projection_needs_endpoints(body))
}

fn tree_needs_builtin_equality_with_context(tree: &OpTree, in_computed_projection: bool) -> bool {
    match tree {
        OpTree::Project {
            expressions, child, ..
        } => {
            let next_computed =
                in_computed_projection || project_has_computed_expression(expressions);
            tree_needs_builtin_equality_with_context(child, next_computed)
        }
        OpTree::InnerJoin { left, right, .. } => {
            in_computed_projection
                || matches!(left.as_ref(), OpTree::LateralFunction { .. })
                || tree_needs_builtin_equality_with_context(left, in_computed_projection)
                || tree_needs_builtin_equality_with_context(right, in_computed_projection)
        }
        OpTree::LeftJoin { left, right, .. } => {
            in_computed_projection
                || tree_needs_builtin_equality_with_context(left, in_computed_projection)
                || tree_needs_builtin_equality_with_context(right, in_computed_projection)
        }
        _ => any_child(tree, |child| {
            tree_needs_builtin_equality_with_context(child, in_computed_projection)
        }),
    }
}

pub(crate) fn parse_result_needs_builtin_equality(
    result: &crate::dvm::parser::ParseResult,
) -> bool {
    tree_needs_builtin_equality_with_context(&result.tree, false)
        || result
            .cte_registry
            .entries
            .iter()
            .any(|(_, body)| tree_needs_builtin_equality_with_context(body, false))
}

fn has_nested_join(tree: &OpTree) -> bool {
    fn contains_join(tree: &OpTree) -> bool {
        match tree {
            OpTree::InnerJoin { .. } | OpTree::LeftJoin { .. } | OpTree::FullJoin { .. } => true,
            OpTree::Filter { child, .. }
            | OpTree::Project { child, .. }
            | OpTree::Subquery { child, .. } => contains_join(child),
            _ => false,
        }
    }

    match tree {
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => contains_join(left) || contains_join(right),
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => has_nested_join(child),
        _ => false,
    }
}

fn is_boolean_join_literal(condition: &Expr) -> Option<bool> {
    match condition {
        Expr::Literal(value) if value.eq_ignore_ascii_case("TRUE") => Some(true),
        Expr::Literal(value) if value.eq_ignore_ascii_case("FALSE") => Some(false),
        _ => None,
    }
}

fn endpoint_join_equality_type(condition: &Expr, left: &OpTree, right: &OpTree) -> Option<u32> {
    let (first_alias, first_column, second_alias, second_column) =
        is_simple_equi_condition(condition)?;
    let (left_column, right_column) = if scan_column_type(left, &first_alias, &first_column)
        .is_some()
        && scan_column_type(right, &second_alias, &second_column).is_some()
    {
        ((first_alias, first_column), (second_alias, second_column))
    } else if scan_column_type(left, &second_alias, &second_column).is_some()
        && scan_column_type(right, &first_alias, &first_column).is_some()
    {
        ((second_alias, second_column), (first_alias, first_column))
    } else {
        return None;
    };
    let left_type = scan_column_type(left, &left_column.0, &left_column.1)?;
    let right_type = scan_column_type(right, &right_column.0, &right_column.1)?;
    (left_type == right_type && crate::join_plan::admitted_equality_type(left_type))
        .then_some(left_type)
}

pub(crate) fn nested_endpoint_join_recompute_is_eligible(tree: &OpTree) -> bool {
    has_nested_join(tree) && all_endpoint_joins_have_keys(tree)
}

fn all_endpoint_joins_have_keys(tree: &OpTree) -> bool {
    match tree {
        OpTree::Scan {
            alias,
            columns,
            pk_columns,
            ..
        } => {
            !alias.is_empty()
                && !pk_columns.is_empty()
                && pk_columns
                    .iter()
                    .all(|key| columns.iter().any(|column| column.name == *key))
        }
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => {
            endpoint_join_equality_type(condition, left, right).is_some()
                && all_endpoint_joins_have_keys(left)
                && all_endpoint_joins_have_keys(right)
        }
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => {
            (endpoint_join_equality_type(condition, left, right).is_some()
                || is_boolean_join_literal(condition).is_some())
                && all_endpoint_joins_have_keys(left)
                && all_endpoint_joins_have_keys(right)
        }
        _ => false,
    }
}

fn all_computed_expressions_resolve_aliases(expressions: &[Expr], source_tree: &OpTree) -> bool {
    expressions.iter().all(|expression| {
        if matches!(expression, Expr::ColumnRef { .. } | Expr::Literal(_)) {
            return true;
        }
        let mut aliases = Vec::new();
        collect_qualified_aliases(expression, &mut aliases, source_tree)
    })
}

fn has_cross_source_computed_expression(expressions: &[Expr], source_tree: &OpTree) -> bool {
    expressions.iter().any(|expression| {
        if matches!(expression, Expr::ColumnRef { .. } | Expr::Literal(_)) {
            return false;
        }
        let mut aliases = Vec::new();
        if collect_qualified_aliases(expression, &mut aliases, source_tree) {
            aliases.sort_unstable();
            aliases.dedup();
            aliases.len() > 1
        } else {
            false
        }
    })
}

fn nested_endpoint_recompute_is_eligible_parts(expressions: &[Expr], child: &OpTree) -> bool {
    let effective_child = unwrap_filters(child);
    nested_endpoint_join_recompute_is_eligible(effective_child)
        && all_computed_expressions_resolve_aliases(expressions, effective_child)
        && has_cross_source_computed_expression(expressions, effective_child)
}

#[cfg(test)]
fn nested_endpoint_recompute_is_eligible(tree: &OpTree) -> bool {
    let OpTree::Project {
        expressions, child, ..
    } = tree
    else {
        return false;
    };
    nested_endpoint_recompute_is_eligible_parts(expressions, child)
}

fn is_simple_equi_condition(condition: &Expr) -> Option<(String, String, String, String)> {
    let Expr::BinaryOp { op, left, right } = condition else {
        return None;
    };
    if op != "=" {
        return None;
    }
    let (
        Expr::ColumnRef {
            table_alias: Some(left_alias),
            column_name: left_column,
        },
        Expr::ColumnRef {
            table_alias: Some(right_alias),
            column_name: right_column,
        },
    ) = (left.as_ref(), right.as_ref())
    else {
        return None;
    };
    Some((
        left_alias.clone(),
        left_column.clone(),
        right_alias.clone(),
        right_column.clone(),
    ))
}

fn scan_column_type(tree: &OpTree, alias: &str, column: &str) -> Option<u32> {
    match tree {
        OpTree::Scan {
            alias: scan_alias,
            columns,
            ..
        } if scan_alias == alias => columns
            .iter()
            .find(|candidate| candidate.name == column)
            .map(|candidate| candidate.type_oid),
        OpTree::InnerJoin { left, right, .. } | OpTree::LeftJoin { left, right, .. } => {
            scan_column_type(left, alias, column).or_else(|| scan_column_type(right, alias, column))
        }
        OpTree::Filter { child, .. } | OpTree::LateralFunction { child, .. } => {
            scan_column_type(child, alias, column)
        }
        _ => None,
    }
}

fn cast_parts(sql: &str) -> Option<(&str, &str)> {
    let sql = sql.trim();
    if !sql.get(..5)?.eq_ignore_ascii_case("CAST(") {
        return None;
    }
    let body = sql.strip_suffix(')')?.get(5..)?;
    let split = body.to_ascii_uppercase().rfind(" AS ")?;
    Some((body[..split].trim(), body[split + 4..].trim()))
}

fn parse_sql_identifier_prefix(sql: &str) -> Option<(String, &str)> {
    let sql = sql.trim_start();
    if let Some(quoted) = sql.strip_prefix('"') {
        let mut value = String::new();
        let mut chars = quoted.char_indices().peekable();
        while let Some((index, ch)) = chars.next() {
            if ch == '"' {
                if chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                    value.push('"');
                } else {
                    return Some((value, &quoted[index + 1..]));
                }
            } else {
                value.push(ch);
            }
        }
        return None;
    }
    let end = sql
        .char_indices()
        .find(|(index, ch)| {
            if *index == 0 {
                !(*ch == '_' || ch.is_ascii_alphabetic())
            } else {
                !(*ch == '_' || *ch == '$' || ch.is_ascii_alphanumeric())
            }
        })
        .map_or(sql.len(), |(index, _)| index);
    (end > 0).then(|| (sql[..end].to_string(), &sql[end..]))
}

fn parse_qualified_sql_column(sql: &str) -> Option<(String, String)> {
    let (alias, rest) = parse_sql_identifier_prefix(sql)?;
    let rest = rest.trim_start().strip_prefix('.')?;
    let (column, rest) = parse_sql_identifier_prefix(rest)?;
    rest.trim().is_empty().then_some((alias, column))
}

fn is_simple_sql_literal(sql: &str) -> bool {
    let sql = sql.trim();
    if sql.starts_with('\'') && sql.ends_with('\'') && sql.len() >= 2 {
        return !sql[1..sql.len() - 1].replace("''", "").contains('\'');
    }
    if matches!(sql.to_ascii_uppercase().as_str(), "NULL" | "TRUE" | "FALSE") {
        return true;
    }
    let numeric = sql.strip_prefix(['+', '-']).unwrap_or(sql);
    !numeric.is_empty()
        && numeric.chars().all(|ch| ch.is_ascii_digit() || ch == '.')
        && numeric.chars().any(|ch| ch.is_ascii_digit())
        && numeric.chars().filter(|ch| *ch == '.').count() <= 1
}

fn identity_cast_type_oid(type_name: &str) -> Option<u32> {
    let normalized = type_name
        .replace('"', "")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    match normalized.as_str() {
        "text" | "pg_catalog.text" => Some(25),
        "timestamptz"
        | "timestamp with time zone"
        | "pg_catalog.timestamptz"
        | "pg_catalog.timestamp with time zone" => Some(1184),
        _ => None,
    }
}

fn raw_expression_aliases(sql: &str, tree: &OpTree, aliases: &mut Vec<String>) -> bool {
    if let Some((argument, type_name)) = cast_parts(sql) {
        if is_simple_sql_literal(argument) {
            return identity_cast_type_oid(type_name).is_some();
        }
        if let Some((alias, column)) = parse_qualified_sql_column(argument)
            && identity_cast_type_oid(type_name)
                .is_some_and(|target| scan_column_type(tree, &alias, &column) == Some(target))
        {
            aliases.push(alias);
            return true;
        }
    }
    collect_raw_sql_aliases(sql, tree, aliases)
}

#[derive(Debug, PartialEq, Eq)]
enum RawSqlToken {
    Identifier(String),
    Literal,
    Symbol(String),
}

fn raw_sql_tokens(sql: &str) -> Option<Vec<RawSqlToken>> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
        } else if byte == b'\'' {
            index += 1;
            while index < bytes.len() {
                if bytes[index] == b'\'' {
                    if bytes.get(index + 1) == Some(&b'\'') {
                        index += 2;
                    } else {
                        index += 1;
                        break;
                    }
                } else {
                    index += 1;
                }
            }
            if index > bytes.len() || bytes.get(index.saturating_sub(1)) != Some(&b'\'') {
                return None;
            }
            tokens.push(RawSqlToken::Literal);
        } else if byte == b'"' {
            index += 1;
            let mut identifier = String::new();
            let mut closed = false;
            while index < bytes.len() {
                if bytes[index] == b'"' {
                    if bytes.get(index + 1) == Some(&b'"') {
                        identifier.push('"');
                        index += 2;
                    } else {
                        index += 1;
                        closed = true;
                        break;
                    }
                } else {
                    identifier.push(bytes[index] as char);
                    index += 1;
                }
            }
            if !closed {
                return None;
            }
            tokens.push(RawSqlToken::Identifier(identifier));
        } else if byte.is_ascii_alphabetic() || byte == b'_' {
            let start = index;
            index += 1;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || matches!(bytes[index], b'_' | b'$'))
            {
                index += 1;
            }
            tokens.push(RawSqlToken::Identifier(
                sql[start..index].to_ascii_lowercase(),
            ));
        } else if byte.is_ascii_digit() {
            index += 1;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || matches!(bytes[index], b'.' | b'_'))
            {
                index += 1;
            }
            tokens.push(RawSqlToken::Literal);
        } else if matches!(bytes.get(index..index + 2), Some(b"::")) {
            tokens.push(RawSqlToken::Symbol("::".into()));
            index += 2;
        } else {
            tokens.push(RawSqlToken::Symbol((byte as char).to_string()));
            index += 1;
        }
    }
    Some(tokens)
}

fn collect_raw_sql_aliases(sql: &str, tree: &OpTree, aliases: &mut Vec<String>) -> bool {
    let Some(tokens) = raw_sql_tokens(sql) else {
        return false;
    };
    let keywords = [
        "and", "as", "between", "case", "distinct", "else", "end", "false", "from", "in", "is",
        "like", "not", "null", "or", "then", "true", "when",
    ];
    let cast_types = [
        "bigint",
        "bool",
        "boolean",
        "bytea",
        "char",
        "character",
        "date",
        "decimal",
        "double",
        "float4",
        "float8",
        "int",
        "int2",
        "int4",
        "int8",
        "integer",
        "interval",
        "json",
        "jsonb",
        "name",
        "numeric",
        "oid",
        "precision",
        "real",
        "regclass",
        "smallint",
        "text",
        "time",
        "timestamp",
        "timestamptz",
        "uuid",
        "varchar",
        "varying",
        "xml",
    ];
    let mut index = 0;
    while index < tokens.len() {
        match &tokens[index] {
            RawSqlToken::Literal | RawSqlToken::Symbol(_) => index += 1,
            RawSqlToken::Identifier(identifier) => {
                if let [RawSqlToken::Symbol(dot), RawSqlToken::Identifier(next)] =
                    tokens.get(index + 1..index + 3).unwrap_or(&[])
                    && dot == "."
                {
                    let is_scan_alias = tree_has_scan_alias(tree, identifier);
                    let is_function = matches!(tokens.get(index + 3), Some(RawSqlToken::Symbol(open)) if open == "(");
                    if is_scan_alias {
                        if is_function {
                            return false;
                        }
                        aliases.push(identifier.clone());
                        index += 3;
                    } else if is_function
                        || (identifier.eq_ignore_ascii_case("pg_catalog")
                            && cast_types.contains(&next.as_str()))
                        || (tokens.get(index.wrapping_sub(1))
                            == Some(&RawSqlToken::Symbol("::".into()))
                            && cast_types.contains(&next.as_str()))
                    {
                        index += 3;
                    } else {
                        return false;
                    }
                } else if keywords.contains(&identifier.as_str())
                    || cast_types.contains(&identifier.as_str())
                    || matches!(tokens.get(index + 1), Some(RawSqlToken::Symbol(open)) if open == "(")
                    || (tokens.get(index.wrapping_sub(1))
                        == Some(&RawSqlToken::Symbol("::".into()))
                        && cast_types.contains(&identifier.as_str()))
                    || (identifier == "e" && tokens.get(index + 1) == Some(&RawSqlToken::Literal))
                {
                    index += 1;
                } else {
                    return false;
                }
            }
        }
    }
    !aliases.is_empty()
}

fn tree_has_scan_alias(tree: &OpTree, alias: &str) -> bool {
    match tree {
        OpTree::Scan {
            alias: scan_alias, ..
        } => scan_alias == alias,
        OpTree::InnerJoin { left, right, .. } | OpTree::LeftJoin { left, right, .. } => {
            tree_has_scan_alias(left, alias) || tree_has_scan_alias(right, alias)
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => tree_has_scan_alias(child, alias),
        _ => false,
    }
}

fn nested_inner_endpoint_recompute_is_eligible(tree: &OpTree) -> bool {
    nested_endpoint_join_recompute_is_eligible(tree)
}

pub(crate) fn nested_endpoint_operators_are_builtin(
    tree: &OpTree,
    is_builtin_equality: &impl Fn(u32) -> bool,
) -> bool {
    match tree {
        OpTree::Scan { .. } => true,
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => {
            endpoint_join_equality_type(condition, left, right).is_some_and(is_builtin_equality)
                && nested_endpoint_operators_are_builtin(left, is_builtin_equality)
                && nested_endpoint_operators_are_builtin(right, is_builtin_equality)
        }
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => {
            (is_boolean_join_literal(condition).is_some()
                || endpoint_join_equality_type(condition, left, right)
                    .is_some_and(is_builtin_equality))
                && nested_endpoint_operators_are_builtin(left, is_builtin_equality)
                && nested_endpoint_operators_are_builtin(right, is_builtin_equality)
        }
        _ => false,
    }
}

fn collect_qualified_aliases(expression: &Expr, aliases: &mut Vec<String>, tree: &OpTree) -> bool {
    match expression {
        Expr::ColumnRef {
            table_alias: Some(alias),
            ..
        } => {
            aliases.push(alias.clone());
            true
        }
        Expr::ColumnRef {
            table_alias: None, ..
        }
        | Expr::Star { .. } => false,
        Expr::Raw(sql) => raw_expression_aliases(sql, tree, aliases),
        Expr::Literal(_) => true,
        Expr::BinaryOp { left, right, .. } => {
            collect_qualified_aliases(left, aliases, tree)
                && collect_qualified_aliases(right, aliases, tree)
        }
        Expr::FuncCall { args, .. } => args
            .iter()
            .all(|argument| collect_qualified_aliases(argument, aliases, tree)),
    }
}

fn root_project_needs_non_endpoint_fallback(tree: &OpTree) -> bool {
    fn projection_has_unsafe_cross_source_expression(
        expressions: &[Expr],
        source_tree: &OpTree,
    ) -> bool {
        expressions.iter().any(|expression| {
            if matches!(expression, Expr::ColumnRef { .. } | Expr::Literal(_)) {
                return false;
            }
            let mut aliases = Vec::new();
            if !collect_qualified_aliases(expression, &mut aliases, source_tree) {
                return true;
            }
            aliases.sort_unstable();
            aliases.dedup();
            aliases.len() > 1
        })
    }

    match tree {
        OpTree::Filter { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Distinct { child }
        | OpTree::Window { child, .. } => root_project_needs_non_endpoint_fallback(child),
        OpTree::Project {
            expressions, child, ..
        } => {
            let effective_child = unwrap_filters(child);
            has_nested_join(effective_child)
                && projection_has_unsafe_cross_source_expression(expressions, effective_child)
                && !nested_endpoint_recompute_is_eligible_parts(expressions, effective_child)
        }
        _ => false,
    }
}

fn tree_needs_builtin_equality_fallback(
    tree: &OpTree,
    is_builtin_equality: &dyn Fn(u32) -> bool,
    in_computed_projection: bool,
) -> bool {
    match tree {
        OpTree::Project {
            expressions, child, ..
        } => {
            let effective_child = unwrap_filters(child);
            let has_computed = project_has_computed_expression(expressions);
            let next_computed = in_computed_projection || has_computed;
            if next_computed
                && nested_endpoint_join_recompute_is_eligible(effective_child)
                && !nested_endpoint_operators_are_builtin(effective_child, &|oid| {
                    is_builtin_equality(oid)
                })
            {
                return true;
            }
            tree_needs_builtin_equality_fallback(child, is_builtin_equality, next_computed)
        }
        OpTree::InnerJoin { left, right, .. } | OpTree::LeftJoin { left, right, .. } => {
            if in_computed_projection
                && nested_endpoint_join_recompute_is_eligible(tree)
                && !nested_endpoint_operators_are_builtin(tree, &|oid| is_builtin_equality(oid))
            {
                return true;
            }
            tree_needs_builtin_equality_fallback(left, is_builtin_equality, in_computed_projection)
                || tree_needs_builtin_equality_fallback(
                    right,
                    is_builtin_equality,
                    in_computed_projection,
                )
        }
        _ => any_child(tree, |child| {
            tree_needs_builtin_equality_fallback(child, is_builtin_equality, in_computed_projection)
        }),
    }
}

fn tree_needs_nested_join_fallback(
    tree: &OpTree,
    is_builtin_equality: Option<&dyn Fn(u32) -> bool>,
    in_computed_projection: bool,
) -> bool {
    root_project_needs_non_endpoint_fallback(tree)
        || is_builtin_equality.is_some_and(|is_builtin| {
            tree_needs_builtin_equality_fallback(tree, is_builtin, in_computed_projection)
        })
}

/// Unsafe nested computed projections use endpoint recomputation only for
/// keyed inner/left join trees with supported endpoint predicates.
pub(crate) fn computed_projection_needs_nested_join_fallback(tree: &OpTree) -> bool {
    tree_needs_nested_join_fallback(tree, None, false)
}

pub(crate) fn computed_projection_needs_nested_join_fallback_with_equality(
    tree: &OpTree,
    is_builtin_equality: impl Fn(u32) -> bool,
) -> bool {
    tree_needs_nested_join_fallback(tree, Some(&is_builtin_equality), false)
}

pub(crate) fn parse_result_needs_nested_join_fallback_with_equality(
    result: &crate::dvm::parser::ParseResult,
    is_builtin_equality: impl Fn(u32) -> bool,
) -> bool {
    tree_needs_nested_join_fallback(&result.tree, Some(&is_builtin_equality), false)
        || result.cte_registry.entries.iter().any(|(_, body)| {
            tree_needs_nested_join_fallback(body, Some(&is_builtin_equality), false)
        })
}

fn scoped_source_endpoints(
    ctx: &mut DiffContext,
    source: &OpTree,
    delta: &DiffResult,
    key: &str,
    keys: &str,
) -> Result<(String, String), PgTrickleError> {
    let OpTree::Scan { pk_columns, .. } = source else {
        return Err(PgTrickleError::InternalError(
            "endpoint source must be a keyed base scan".into(),
        ));
    };
    let fields = |alias: &str| {
        delta
            .columns
            .iter()
            .map(|c| format!("{alias}.{}", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let columns = delta
        .columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let key = quote_ident(key);
    let predicate = |alias: &str| format!("{alias}.{key} IN (SELECT __pgt_scope_key FROM {keys})");
    let identity = crate::hash::build_row_identity_expr(
        "SCAN_KEY",
        &pk_columns
            .iter()
            .map(|c| format!("b.{}", quote_ident(c)))
            .collect::<Vec<_>>(),
    );
    let table = build_snapshot_sql(source);
    let new = ctx.next_cte_name("join_source_new");
    ctx.add_cte(
        new.clone(),
        format!(
            "SELECT {fields} FROM {table} b WHERE {predicate}",
            fields = fields("b"),
            predicate = predicate("b")
        ),
    );
    // Rewind complete signed images; deferred keys need every captured event.
    let rewind = format!(
        "SELECT {identity} AS __pgt_row_id,'I'::text AS __pgt_action,{current} FROM {table} b WHERE {current_predicate} \
         UNION ALL SELECT d.__pgt_row_id,CASE WHEN d.__pgt_action='I' THEN 'D' ELSE 'I' END,{captured} \
         FROM {delta} d WHERE {captured_predicate}",
        current = fields("b"),
        captured = fields("d"),
        current_predicate = predicate("b"),
        captured_predicate = predicate("d"),
        delta = delta.cte_name,
    );
    let old = ctx.next_cte_name("join_source_old");
    let weighted = crate::cdc_elision::keyed_weight_sql(&rewind, &columns);
    ctx.add_cte(
        old.clone(),
        format!("SELECT {columns} FROM {weighted} __pgt_old WHERE __pgt_action='I'"),
    );
    Ok((old, new))
}

fn diff_keyed_endpoints(
    ctx: &mut DiffContext,
    condition: &Expr,
    left: &OpTree,
    right: &OpTree,
    dl: &DiffResult,
    dr: &DiffResult,
    (left_key, right_key): (&str, &str),
) -> Result<DiffResult, PgTrickleError> {
    let keys = ctx.next_cte_name("join_scope_keys");
    let mut key_arms = Vec::new();
    for (include, delta, key) in [
        (crate::join_plan::scope_pair(true, false), dl, left_key),
        (crate::join_plan::scope_pair(false, true), dr, right_key),
    ] {
        if include {
            key_arms.push(format!(
                "SELECT {} AS __pgt_scope_key FROM {}",
                quote_ident(key),
                delta.cte_name
            ));
        }
    }
    if key_arms.is_empty() {
        key_arms.push(format!(
            "SELECT {} AS __pgt_scope_key FROM {} WHERE false",
            quote_ident(left_key),
            dl.cte_name
        ));
    }
    ctx.add_cte(keys.clone(), key_arms.join(" UNION ALL "));
    let (l0, l1) = scoped_source_endpoints(ctx, left, dl, left_key, &keys)?;
    let (r0, r1) = scoped_source_endpoints(ctx, right, dr, right_key, &keys)?;
    let mut output = Vec::new();
    let mut selects = Vec::new();
    for (source, result, alias) in [(left, dl, "l"), (right, dr, "r")] {
        for column in &result.columns {
            let name = snapshot_join_column_name(source.alias(), column);
            selects.push(format!(
                "{alias}.{} AS {}",
                quote_ident(column),
                quote_ident(&name)
            ));
            output.push(name);
        }
    }
    let mut identity_parts = build_base_table_key_exprs(left, "l");
    identity_parts.extend(build_base_table_key_exprs(right, "r"));
    let identity = crate::hash::build_composite_hash_expr(&identity_parts);
    let predicate = rewrite_join_condition(condition, left, "l", right, "r");
    let old = ctx.next_cte_name("join_endpoint_old");
    let new = ctx.next_cte_name("join_endpoint_new");
    for (name, l, r) in [(&old, &l0, &r0), (&new, &l1, &r1)] {
        ctx.add_cte(
            name.clone(),
            format!(
                "SELECT {identity} AS __pgt_row_id,{columns} FROM {l} l JOIN {r} r ON {predicate}",
                columns = selects.join(", "),
            ),
        );
    }
    let insert = Term {
        left_scan: 0,
        right_scan: 1,
        left_boundary: Boundary::After,
        right_boundary: Boundary::After,
        retract: false,
    };
    let delete = Term {
        left_boundary: Boundary::Before,
        right_boundary: Boundary::Before,
        retract: true,
        ..insert
    };
    let sql = crate::join_plan::endpoint_changes_sql(&old, &new, &output, insert, delete)
        .ok_or_else(|| {
            PgTrickleError::InternalError(
                "endpoint join plan has inconsistent source bindings, signs or snapshots".into(),
            )
        })?;
    let name = ctx.next_cte_name("join_endpoint_delta");
    ctx.add_cte(name.clone(), sql);
    ctx.record_endpoint_join(&name);
    let left_output = dl
        .columns
        .iter()
        .map(|c| snapshot_join_column_name(left.alias(), c))
        .collect::<Vec<_>>();
    let right_output = dr
        .columns
        .iter()
        .map(|c| snapshot_join_column_name(right.alias(), c))
        .collect::<Vec<_>>();
    Ok(DiffResult {
        cte_name: name,
        columns: output,
        schema: dl
            .schema
            .renamed(&left_output)
            .concat(&dr.schema.renamed(&right_output)),
        is_deduplicated: false,
        has_key_changed: false,
    })
}

// PostgreSQL reserves lower OIDs for built-in catalog types and operators.
const FIRST_NORMAL_OBJECT_ID: u32 = 16_384;

// A44-1 (v0.43.0): Part 3 child-delta inlining threshold is controlled by the
// `pg_trickle.part3_max_scan_count` GUC (default 5).
// A44-1 (v0.43.0): Deep-join L0 snapshot threshold is now controlled
// by the `pg_trickle.deep_join_l0_scan_threshold` GUC (default 4, previously hardcoded).

/// Returns true if `op` is a join whose **both** children are simple (Scan)
/// nodes.  Previously this gated Part 3 correction term generation — now
/// used only for diagnostics; Part 3 is generated for all join children
/// via `is_join_child()` to fix Q07-type double-counting errors.
fn is_shallow_join(op: &OpTree) -> bool {
    match op {
        OpTree::InnerJoin { left, right, .. } | OpTree::LeftJoin { left, right, .. } => {
            is_simple_child(left) && is_simple_child(right)
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. } => is_shallow_join(child),
        _ => false,
    }
}

/// Differentiate an InnerJoin node.
pub fn diff_inner_join(ctx: &mut DiffContext, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
    let OpTree::InnerJoin {
        condition,
        left,
        right,
    } = op
    else {
        return Err(PgTrickleError::InternalError(
            "diff_inner_join called on non-InnerJoin node".into(),
        ));
    };

    // Differentiate both children
    let left_result = ctx.diff_node(left)?;
    let right_result = ctx.diff_node(right)?;

    if ctx.endpoint_join_required
        && let Some((lk, rk, oid)) = endpoint_key_columns(condition, left, right)
        && ctx.has_builtin_equality(oid)
        && let (OpTree::Scan { table_oid: lo, .. }, OpTree::Scan { table_oid: ro, .. }) =
            (left.as_ref(), right.as_ref())
        && (ctx.source_endpoint_is_fenced(*lo) || ctx.source_endpoint_is_bounded(*lo))
        && (ctx.source_endpoint_is_fenced(*ro) || ctx.source_endpoint_is_bounded(*ro))
        && matches!(
            ctx.delta_source(),
            crate::dvm::diff::DeltaSource::ChangeBuffer
        )
    {
        return diff_keyed_endpoints(
            ctx,
            condition,
            left,
            right,
            &left_result,
            &right_result,
            (&lk, &rk),
        );
    }

    // Get the base table references for the current snapshot.
    // For Scan children this is the table name; for nested joins
    // this is a snapshot subquery with disambiguated columns.
    let left_table = build_snapshot_sql(left);
    let right_table = build_snapshot_sql(right);

    let left_cols = &left_result.columns;
    let right_cols = &right_result.columns;

    // Disambiguate output columns using table-alias prefixed names.
    // This prevents collisions when both sides have columns with the same
    // name (e.g., both have "id", "val"). The project diff knows how to
    // resolve qualified ColumnRef(table="l", col="id") → "l__id".
    let left_prefix = left.alias();
    let right_prefix = right.alias();

    let mut output_cols = Vec::with_capacity(left_cols.len() + right_cols.len());
    let mut all_cols_part1 = String::with_capacity((left_cols.len() + right_cols.len()) * 32);
    let mut all_cols_part2 = String::with_capacity((left_cols.len() + right_cols.len()) * 32);
    let mut all_cols_correction = String::with_capacity((left_cols.len() + right_cols.len()) * 32);

    let push_aliased_col = |buf: &mut String, alias: &str, src: &str, dst: &str| {
        if !buf.is_empty() {
            buf.push_str(", ");
        }
        buf.push_str(alias);
        buf.push('.');
        crate::dvm::diff::push_quoted_ident(buf, src);
        buf.push_str(" AS ");
        crate::dvm::diff::push_quoted_ident(buf, dst);
    };

    for c in left_cols {
        let joined_name = snapshot_join_column_name(left_prefix, c);
        push_aliased_col(&mut all_cols_part1, "dl", c, &joined_name);
        push_aliased_col(&mut all_cols_part2, "l", c, &joined_name);
        push_aliased_col(&mut all_cols_correction, "dl", c, &joined_name);
        output_cols.push(joined_name);
    }
    for c in right_cols {
        let joined_name = snapshot_join_column_name(right_prefix, c);
        push_aliased_col(&mut all_cols_part1, "r", c, &joined_name);
        push_aliased_col(&mut all_cols_part2, "dr", c, &joined_name);
        push_aliased_col(&mut all_cols_correction, "dr", c, &joined_name);
        output_cols.push(joined_name);
    }

    // Row ID: hash of both sides' PK / non-nullable key columns.
    //
    // CRITICAL: Part 1 and Part 2 MUST produce the SAME row_id for the
    // same logical output row.  We use direct PK columns from both sides
    // (always in left-first, right-second order) rather than mixing
    // pre-computed __pgt_row_id with raw PK columns.  Mixing them leads
    // to hash(hash(L), R) vs hash(L, hash(R)) which are NOT equal, causing
    // phantom row accumulation in the stream table (UNIQUE_VIOLATION in the
    // soak test).
    //
    // EC01-1 (v0.24.0): Part 1b (ΔL_D ⋈ R₀) uses the SAME hash formula
    // as Part 1a (ΔL_I ⋈ R₁): hash(left_pks, right_pks).  Because PKs
    // are immutable, the right-side PK values are identical in R₀ and R₁
    // for any given join partner, guaranteeing hash convergence across
    // insert/delete pairs spanning multiple refresh cycles.
    //
    // For Scan nodes: uses non-nullable (PK) columns directly.
    // For nested join children: falls back to row_to_json for the snapshot
    // side.
    let right_key_exprs_r = build_base_table_key_exprs(right, "r");
    let right_key_exprs_dr = build_base_table_key_exprs(right, "dr");
    let left_key_exprs_l = build_base_table_key_exprs(left, "l");
    let left_key_exprs_dl = build_base_table_key_exprs(left, "dl");

    // Part 1: delta_left ⋈ base_right → hash(left_pks_from_dl, right_pks_from_r)
    let mut hash1_args = left_key_exprs_dl.clone();
    hash1_args.extend(right_key_exprs_r);
    let hash_part1 = crate::hash::build_composite_hash_expr(&hash1_args);

    // Part 2: base_left ⋈ delta_right → hash(left_pks_from_l, right_pks_from_dr)
    let mut hash2_args = left_key_exprs_l;
    hash2_args.extend(right_key_exprs_dr.clone());
    let hash_part2 = crate::hash::build_composite_hash_expr(&hash2_args);

    // Rewrite join condition with aliases for each part.
    // The original condition uses the source table aliases (e.g. o.cust_id = c.id).
    // Part 1 needs: dl (delta left) + r (base right).
    // Part 2 needs: l (pre-change left) + dr (delta right).
    //
    // For nested join children, column names are disambiguated with the
    // original table alias prefix (e.g., o.cust_id → dl."o__cust_id").
    let join_cond_part1 = rewrite_join_condition(condition, left, "dl", right, "r");
    let join_cond_part2 = rewrite_join_condition(condition, left, "l", right, "dr");

    // Part 3 correction condition: dl (delta left) + dr (delta right).
    // Used when Part 2 uses L₁ (post-change) instead of L₀. The correction
    // cancels the (ΔL ⋈ ΔR) double-counting error introduced by using L₁.
    // It is required for correctness at every nested-join depth.
    //
    // The configured scan threshold controls whether the child delta CTE is
    // forced inline or left to PostgreSQL's default materialization choice.
    //
    // The correction is computed eagerly here but only needed when `!use_l0`
    // (see `correction_sql` below). Count every scan, including those below a
    // semi/anti join, so this GUC controls only the inline/materialize hint.
    let left_scan_count = total_scan_count(left);
    let part3_max_scan_count = config::pg_trickle_part3_max_scan_count();
    let join_cond_correction = if !is_simple_child(left) && is_join_child(left) {
        Some(rewrite_join_condition(condition, left, "dl", right, "dr"))
    } else {
        None
    };

    // Extract equi-join key pairs for semi-join optimization.
    // If we can identify (left_key, right_key) pairs from the condition,
    // we filter the base table scan to only matching keys from the delta.
    //
    // Resolve nested output names before extracting keys, using the same
    // mapping as the join condition and snapshots.
    let rewritten_condition =
        rewrite_expr_for_join(condition, left, "__pgt_left", right, "__pgt_right");
    let equi_keys = extract_equijoin_keys(&rewritten_condition, "__pgt_left", "__pgt_right");

    if ctx.endpoint_join_required && nested_endpoint_join_recompute_is_eligible(op) {
        if !nested_endpoint_operators_are_builtin(op, &|oid| ctx.has_builtin_equality(oid)) {
            return Err(PgTrickleError::UnsupportedOperator(
                "nested endpoint recomputation requires visible pg_catalog equality operators"
                    .into(),
            ));
        }
        let safe_scope_keys = equi_keys
            .iter()
            .filter(|(left_key, right_key)| {
                has_builtin_type_for_sql_column(&left_result.schema, left, left_key)
                    && has_builtin_type_for_sql_column(&right_result.schema, right, right_key)
            })
            .cloned()
            .collect::<Vec<_>>();
        if safe_scope_keys.is_empty() {
            return Err(PgTrickleError::InternalError(
                "nested endpoint plan lost its admitted equality scope".into(),
            ));
        }
        return diff_join_by_endpoints(ctx, op, &left_result, &right_result, &safe_scope_keys);
    }

    // Cross-epoch pairs in the algebraic delta can fail while PostgreSQL
    // evaluates the join predicate, before their signed rows cancel. For
    // anything beyond direct cross-side equality keys, compare only affected
    // old and new endpoint joins instead.
    if !is_safe_equi_join_condition(
        &rewritten_condition,
        &left_result.schema,
        &right_result.schema,
        left,
        right,
    ) {
        let safe_scope_keys = equi_keys
            .iter()
            .filter(|(left_key, right_key)| {
                has_builtin_type_for_sql_column(&left_result.schema, left, left_key)
                    && has_builtin_type_for_sql_column(&right_result.schema, right, right_key)
            })
            .cloned()
            .collect::<Vec<_>>();
        return diff_join_by_endpoints(ctx, op, &left_result, &right_result, &safe_scope_keys);
    }

    if !equi_keys.is_empty() {
        // Key probes add references; keep unused child identity expressions prunable.
        ctx.mark_cte_not_materialized(&left_result.cte_name);
        ctx.mark_cte_not_materialized(&right_result.cte_name);
    }

    // Build semi-join-filtered table references.
    // Part 1: right base table filtered by delta-left join keys
    let right_table_filtered = build_semijoin_subquery(
        &right_table,
        &equi_keys,
        &left_result.cte_name,
        JoinSide::Right,
    );
    // ── Pre-change snapshot for Part 2 ────────────────────────────
    //
    // Standard DBSP: ΔJ = (ΔL ⋈ R₁) + (L₀ ⋈ ΔR)
    //
    // L₀ = the state of the left child BEFORE the current cycle's changes.
    // Reconstructed as: L_current EXCEPT ALL Δ_inserts UNION ALL Δ_deletes.
    //
    // For Scan children and Subquery/Aggregate children, L₀ is computed
    // via EXCEPT ALL on the snapshot. For Subquery children (e.g.
    // revenue0 in Q15), this is critical when the inner subquery and
    // outer child share a common source table — using L₁ instead of L₀
    // causes missed DELETE rows and duplicate INSERT rows.
    //
    // For nested join children that contain SemiJoin/AntiJoin operators,
    // computing L₀ via EXCEPT ALL interacts badly with SemiJoin R_old
    // (Q21 numwait regression). These use L₁ + correction term for
    // shallow joins, or plain L₁ for deeper chains.
    //
    // For nested join children WITHOUT SemiJoin/AntiJoin (pure InnerJoin/
    // LeftJoin chains), L₀ is computed using the per-leaf CTE-based
    // snapshot strategy (EC01B-1): each leaf Scan's pre-change state is
    // reconstructed individually, then re-joined. This avoids the
    // full-snapshot EXCEPT ALL that spilled multi-GB temp files.
    //
    // Additionally, joins inside a SemiJoin/AntiJoin ancestor must use
    // L₁ to avoid Q21-type regressions where sub-join EXCEPT ALL
    // interacts with the SemiJoin's R_old computation.
    let left_plan = SnapshotPlan::for_tree_in_context(left, ctx.inside_semijoin);
    let use_per_leaf_l0 = left_plan.uses_per_leaf();
    let use_l0 = left_plan.uses_pre_change();
    debug_assert_eq!(use_per_leaf_l0, left_plan.uses_per_leaf());
    debug_assert_eq!(use_l0, left_plan.uses_pre_change());

    let left_part2_source = if use_l0 {
        if use_per_leaf_l0 {
            // DI-1: Register per-leaf pre-change snapshot as a named CTE.
            // Subsequent references to the same subtree reuse the CTE,
            // eliminating redundant EXCEPT ALL evaluations.
            let pre_change = ctx.get_or_register_snapshot_cte(left);

            // Mark all leaf delta CTEs as NOT MATERIALIZED since they're
            // now referenced in both the inner join delta and the per-leaf
            // EXCEPT ALL sub-selects.
            mark_leaf_delta_ctes_not_materialized(left, ctx);

            // Apply semi-join filter to L₀ if equi-keys are available
            if equi_keys.is_empty() {
                pre_change
            } else {
                let filter =
                    build_semijoin_filter_expr(&equi_keys, &right_result.cte_name, JoinSide::Left);
                format!("(SELECT * FROM {pre_change} __l0 WHERE {filter})")
            }
        } else {
            // Scan, Subquery/Aggregate child: use L₀ via single-table
            // snapshot (DI-2: NOT EXISTS for Scan, EXCEPT ALL fallback)
            let filter = if equi_keys.is_empty() {
                String::new()
            } else {
                build_semijoin_filter_expr(&equi_keys, &right_result.cte_name, JoinSide::Left)
            };
            build_filtered_leaf_snapshot_sql(
                left,
                &left_result.cte_name,
                left_cols,
                ctx.leaf_policy(),
                ctx.st_source_pgt_ids(),
                (!filter.is_empty()).then_some(filter.as_str()),
            )
        }
    } else {
        // SemiJoin-containing nested join child: use post-change L₁ with
        // semi-join filter (L₀ via EXCEPT ALL interacts badly with
        // SemiJoin R_old, causing Q21-type regressions).
        // Shallow join children get a correction term (Part 3) below.
        build_semijoin_subquery(
            &left_table,
            &equi_keys,
            &right_result.cte_name,
            JoinSide::Left,
        )
    };

    // ── EC-01: Pre-change snapshot for Part 1 (right side) ──────────
    //
    // Standard formula: ΔJ = (ΔL ⋈ R₁) + (L₀ ⋈ ΔR)
    //
    // Part 1 joins delta_left with the right side. When a left-side row's
    // join key changes AND the old right partner is simultaneously
    // deleted, the DELETE half of Part 1 finds no match in R₁ (current
    // right) and the stale row is silently retained in the stream table.
    //
    // Fix: split Part 1 into two arms:
    //   Part 1a: ΔL_inserts ⋈ R₁  (inserts need current right partners)
    //   Part 1b: ΔL_deletes ⋈ R₀  (deletes need pre-change right partners)
    //
    // R₀ = R_current EXCEPT ALL ΔR_inserts UNION ALL ΔR_deletes
    //
    // The same child-type heuristics as use_l0 apply: Scan and simple
    // children use R₀; SemiJoin-containing deep chains fall back to R₁.
    //
    // IMPORTANT: When use_l0 is true (Part 2 uses L₀), the standard
    // DBSP formula ΔL ⋈ R₁ + L₀ ⋈ ΔR is already mathematically exact:
    //
    //   ΔL ⋈ R₁ + L₀ ⋈ ΔR
    //   = (L₁ - L₀) ⋈ R₁ + L₀ ⋈ (R₁ - R₀)
    //   = L₁⋈R₁ - L₀⋈R₁ + L₀⋈R₁ - L₀⋈R₀
    //   = J₁ - J₀  ✓
    //
    // Splitting Part 1 into 1a (ΔL_I ⋈ R₁) + 1b (ΔL_D ⋈ R₀) when L₀
    // is already available introduces an uncorrected error of ΔL_D ⋈ ΔR.
    // The EC-02 correction term cancels this within a single refresh, but
    // under sustained load with keyless join stream tables (non-unique
    // __pgt_row_id), the weight aggregation can fail to fully cancel the
    // phantom rows across many concurrent-change cycles, causing monotonic
    // row accumulation (G17-SOAK soak_join correctness violation).
    //
    // The EC-01 split is only needed when Part 2 uses L₁ (!use_l0),
    // because in that case the standard formula has its own error term
    // (ΔL ⋈ ΔR) and the EC-01 split halves the error to ΔL_I ⋈ ΔR
    // (which Part 3 then corrects).
    let right_plan = SnapshotPlan::for_tree_in_context(right, ctx.inside_semijoin);
    let use_r0 = if use_l0 {
        // L₀ available → standard formula is exact → no split needed.
        false
    } else {
        right_plan.uses_pre_change()
    };

    let right_part1_source = if use_r0 {
        if right_plan.uses_per_leaf() {
            // DI-1: Named CTE snapshot for right pre-change state.
            let pre_change = ctx.get_or_register_snapshot_cte(right);

            // Mark leaf delta CTEs NOT MATERIALIZED
            mark_leaf_delta_ctes_not_materialized(right, ctx);

            // Apply semi-join filter to R₀
            if equi_keys.is_empty() {
                pre_change
            } else {
                let filter =
                    build_semijoin_filter_expr(&equi_keys, &left_result.cte_name, JoinSide::Right);
                format!("(SELECT * FROM {pre_change} __r0 WHERE {filter})")
            }
        } else {
            // Scan, Subquery/Aggregate child: use R₀ via single-table
            // snapshot (DI-2: NOT EXISTS for Scan, EXCEPT ALL fallback)
            let filter = if equi_keys.is_empty() {
                String::new()
            } else {
                build_semijoin_filter_expr(&equi_keys, &left_result.cte_name, JoinSide::Right)
            };
            build_filtered_leaf_snapshot_sql(
                right,
                &right_result.cte_name,
                right_cols,
                ctx.leaf_policy(),
                ctx.st_source_pgt_ids(),
                (!filter.is_empty()).then_some(filter.as_str()),
            )
        }
    } else {
        // Nested/complex right child: fall back to R₁ (current right).
        // Part 1 is NOT split in this case — kept as-is for safety.
        right_table_filtered.clone()
    };

    let cte_name = ctx.next_cte_name("join");

    // ── Correction term for nested join children (Part 3) ───────────
    //
    // Standard DBSP: ΔJ = (ΔL ⋈ R₁) + (L₀ ⋈ ΔR)
    //
    // When using L₁ (post-change) instead of L₀ (pre-change) for nested
    // join children in Part 2, the error is:
    //   Error = (L₁ - L₀) ⋈ ΔR = (ΔL_I - ΔL_D) ⋈ ΔR
    //
    // Part 3 corrects this by joining the delta CTEs. If Part 1 uses R₀,
    // its left deletes are already correct and Part 3 filters to ΔL_I;
    // otherwise both left actions need the four-way signed correction.
    //
    // This avoids computing L₀ for nested joins (expensive EXCEPT ALL on
    // full snapshot) and doesn't change the SemiJoin operator's inputs,
    // avoiding the Q21 regression that the previous L₀ approach caused.
    //
    // Only applied when Part 2 uses L₁ (!use_l0).  When L₀ is used
    // directly, the correction is unnecessary (no double-counting error).
    let correction_sql = if !use_l0 {
        if let Some(cond) = &join_cond_correction {
            // The correction adds a second FROM-clause reference to
            // delta_left.  PostgreSQL (12+) auto-materializes CTEs with
            // >= 2 references, which can spill huge temp files for join
            // delta CTEs. Force inlining only for smaller join trees; larger
            // delta CTEs keep PostgreSQL's default materialization choice.
            if left_scan_count <= part3_max_scan_count {
                ctx.mark_cte_not_materialized(&left_result.cte_name);
            }

            // Row ID for correction rows: hash of both sides' PK columns,
            // using the same canonical left-first, right-second order as
            // Part 1 and Part 2 to ensure consistent row_ids.
            let mut hash_corr_args = left_key_exprs_dl.clone();
            hash_corr_args.extend(right_key_exprs_dr.clone());
            let hash_correction = crate::hash::build_composite_hash_expr(&hash_corr_args);
            let correction_action = crate::join_plan::nested_correction_action_sql(use_r0);
            let correction_left_filter =
                crate::join_plan::nested_correction_left_filter_sql(use_r0);

            format!(
                "

UNION ALL

-- Part 3: Correction for nested join L₁ → L₀
-- The action and left-action filter depend on whether Part 1 already used R₀.
SELECT {hash_correction} AS __pgt_row_id,
       {correction_action} AS __pgt_action,
       {all_cols_correction}
FROM {delta_left} dl
JOIN {delta_right} dr ON {cond} AND ({correction_left_filter})",
                delta_left = left_result.cte_name,
                delta_right = right_result.cte_name,
                correction_action = correction_action,
                correction_left_filter = correction_left_filter,
            )
        } else {
            // The left child is not a nested join, so no Part 3 term applies.
            String::new()
        }
    } else {
        // L₀ is used directly — the standard formula is exact, no
        // correction needed.  The former EC-02 correction for the EC-01
        // split is no longer reachable here because use_r0 is now false
        // whenever use_l0 is true.
        String::new()
    };

    // When use_r0 is true, R₀ via EXCEPT ALL references the right delta CTE
    // multiple times (for the EXCEPT ALL sub-selects). Mark it NOT MATERIALIZED
    // to prevent PostgreSQL from spilling temp files for CTE materialization.
    if use_r0 {
        ctx.mark_cte_not_materialized(&right_result.cte_name);
    }

    let sql = if use_r0 {
        // ── EC-01: Split Part 1 into 1a (inserts ⋈ R₁) + 1b (deletes ⋈ R₀)
        format!(
            "\
-- Part 1a: delta_left INSERTS JOIN current_right R₁ (semi-join filtered)
SELECT {hash_part1} AS __pgt_row_id,
       dl.__pgt_action,
       {all_cols_part1}
FROM {delta_left} dl
JOIN {right_table_filtered} r ON {join_cond_part1}
WHERE dl.__pgt_action = 'I'

UNION ALL

-- Part 1b: delta_left DELETES JOIN pre-change_right R₀ (EC-01 fix)
-- R₀ = R_current NOT EXISTS ΔR + old rows (DI-2)
-- Ensures deleted left rows find their old right partner even when
-- the right partner was simultaneously deleted.
SELECT {hash_part1} AS __pgt_row_id,
       dl.__pgt_action,
       {all_cols_part1}
FROM {delta_left} dl
JOIN {right_part1_source} r ON {join_cond_part1}
WHERE dl.__pgt_action = 'D'

UNION ALL

-- Part 2: pre-change_left JOIN delta_right
-- For Scan children: L₀ via NOT EXISTS anti-join (DI-2)
-- For nested joins: L₁ = current snapshot (semi-join filtered, corrected below)
SELECT {hash_part2} AS __pgt_row_id,
       dr.__pgt_action,
       {all_cols_part2}
FROM {left_part2_source} l
JOIN {delta_right} dr ON {join_cond_part2}{correction_sql}",
            delta_left = left_result.cte_name,
            delta_right = right_result.cte_name,
        )
    } else {
        // Right child is complex — keep Part 1 unsplit (no regression).
        format!(
            "\
-- Part 1: delta_left JOIN current_right (semi-join filtered)
SELECT {hash_part1} AS __pgt_row_id,
       dl.__pgt_action,
       {all_cols_part1}
FROM {delta_left} dl
JOIN {right_table_filtered} r ON {join_cond_part1}

UNION ALL

-- Part 2: pre-change_left JOIN delta_right
-- For Scan children: L₀ via NOT EXISTS anti-join (DI-2)
-- For nested joins: L₁ = current snapshot (semi-join filtered, corrected below)
SELECT {hash_part2} AS __pgt_row_id,
       dr.__pgt_action,
       {all_cols_part2}
FROM {left_part2_source} l
JOIN {delta_right} dr ON {join_cond_part2}{correction_sql}",
            delta_left = left_result.cte_name,
            delta_right = right_result.cte_name,
        )
    };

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
        .concat(&right_result.schema.renamed(&right_output_cols));

    Ok(DiffResult {
        cte_name,
        columns: output_cols.clone(),
        schema,
        is_deduplicated: false,
        has_key_changed: false,
    })
}

/// Recompute the affected output bag at each coherent endpoint, then subtract
/// the old bag from the new one. This keeps erroring ON expressions away from
/// cross-snapshot row combinations while preserving duplicate multiplicities.
pub(crate) fn diff_join_by_endpoints(
    ctx: &mut DiffContext,
    op: &OpTree,
    left_result: &DiffResult,
    right_result: &DiffResult,
    equi_keys: &[EquiKeyPair],
) -> Result<DiffResult, PgTrickleError> {
    let (condition, left, right, is_left_join) = match op {
        OpTree::InnerJoin {
            condition,
            left,
            right,
        } => (condition, left, right, false),
        OpTree::LeftJoin {
            condition,
            left,
            right,
        } => (condition, left, right, true),
        _ => {
            return Err(PgTrickleError::InternalError(
                "endpoint delta called on a non-inner/non-left join node".into(),
            ));
        }
    };
    let left_prefix = left.alias();
    let right_prefix = right.alias();

    for (side, tree) in [("left", left), ("right", right)] {
        let plan = SnapshotPlan::for_tree(tree);
        if !plan.uses_pre_change() {
            return Err(PgTrickleError::UnsupportedOperator(format!(
                "error-safe endpoint join delta requires an exact pre-change {side} snapshot; planner selected {}",
                plan.kind()
            )));
        }
    }

    let left_old = ctx.get_or_register_snapshot_cte(left);
    let right_old = ctx.get_or_register_snapshot_cte(right);
    let left_new = build_snapshot_sql(left);
    let right_new = build_snapshot_sql(right);
    let left_cols = &left_result.columns;
    let right_cols = &right_result.columns;
    let left_output_cols: Vec<String> = left_cols
        .iter()
        .map(|column| snapshot_join_column_name(left_prefix, column))
        .collect();
    let right_output_cols: Vec<String> = right_cols
        .iter()
        .map(|column| snapshot_join_column_name(right_prefix, column))
        .collect();
    let output_cols = [left_output_cols.as_slice(), right_output_cols.as_slice()].concat();

    let key_type = |result: &DiffResult, key: &str| {
        result
            .schema
            .0
            .iter()
            .find(|c| quote_ident(&c.name) == key)
            .map(|c| c.type_oid)
    };
    let scope = if is_left_join {
        left_endpoint_scope_condition(
            condition,
            equi_keys,
            &left_result.cte_name,
            &right_result.cte_name,
        )
    } else if matches!(left.as_ref(), OpTree::LateralFunction { child, .. } if matches!(child.as_ref(), OpTree::Scan { .. }))
        && matches!(right.as_ref(), OpTree::Scan { .. })
        && let [(lk, rk)] = equi_keys
        && let Some(oid) = key_type(left_result, lk)
        && key_type(right_result, rk) == Some(oid)
        && crate::join_plan::admitted_equality_type(oid)
        && ctx.has_builtin_equality(oid)
    {
        // Matched keys are equal, so both probes can run before the lateral expansion.
        format!(
            "(l.{lk} IN (SELECT {rk} FROM {}) OR l.{lk} IN (SELECT {lk} FROM {}))",
            right_result.cte_name, left_result.cte_name
        )
    } else {
        endpoint_scope_condition(
            equi_keys,
            left_cols,
            right_cols,
            &left_result.cte_name,
            &right_result.cte_name,
        )
    };
    let mut hash_args = build_base_table_key_exprs(left, "l");
    hash_args.extend(build_base_table_key_exprs(right, "r"));
    let row_id = crate::hash::build_composite_hash_expr(&hash_args);
    let selected_cols = left_cols
        .iter()
        .map(|column| {
            format!(
                "l.{} AS {}",
                quote_ident(column),
                quote_ident(&snapshot_join_column_name(left_prefix, column))
            )
        })
        .chain(right_cols.iter().map(|column| {
            format!(
                "r.{} AS {}",
                quote_ident(column),
                quote_ident(&snapshot_join_column_name(right_prefix, column))
            )
        }))
        .collect::<Vec<_>>()
        .join(", ");
    let condition_sql = rewrite_join_condition(condition, left, "l", right, "r");
    let join_keyword = if is_left_join { "LEFT JOIN" } else { "JOIN" };
    let endpoint = |left_source: &str, right_source: &str| {
        format!(
            "SELECT {row_id} AS __pgt_row_id, {selected_cols} \
             FROM {left_source} l {join_keyword} {right_source} r ON {condition_sql} \
             WHERE {scope}"
        )
    };

    let new_cte = ctx.next_cte_name("join_endpoint_new");
    ctx.add_materialized_cte(new_cte.clone(), endpoint(&left_new, &right_new));
    let old_cte = ctx.next_cte_name("join_endpoint_old");
    ctx.add_materialized_cte(old_cte.clone(), endpoint(&left_old, &right_old));

    let selected_output_cols = output_cols
        .iter()
        .map(|column| quote_ident(column))
        .collect::<Vec<_>>()
        .join(", ");
    // SQL equality (e.g. 1 month = 30 days) can cancel distinct stored images.
    let signed = format!(
        "SELECT __pgt_row_id, 'I'::text AS __pgt_action, {selected_output_cols} FROM {new_cte} \
         UNION ALL \
         SELECT __pgt_row_id, 'D'::text AS __pgt_action, {selected_output_cols} FROM {old_cte}"
    );
    let sql = crate::refresh::build_keyless_weight_agg(&signed, &selected_output_cols);
    let cte_name = ctx.next_cte_name("join");
    ctx.add_cte(cte_name.clone(), sql);

    let right_schema = right_result.schema.renamed(&right_output_cols);
    let right_schema = if is_left_join {
        right_schema.nullable()
    } else {
        right_schema
    };
    let schema = left_result
        .schema
        .renamed(&left_output_cols)
        .concat(&right_schema);
    Ok(DiffResult {
        cte_name,
        columns: output_cols,
        schema,
        is_deduplicated: false,
        has_key_changed: false,
    })
}

fn left_endpoint_scope_condition(
    condition: &Expr,
    equi_keys: &[EquiKeyPair],
    delta_left: &str,
    delta_right: &str,
) -> String {
    if !equi_keys.is_empty() {
        let key_match = |delta: &str, match_right_key: bool| {
            let predicates = equi_keys
                .iter()
                .map(|(left_key, right_key)| {
                    let changed_key = if match_right_key { right_key } else { left_key };
                    format!("l.{left_key} IS NOT DISTINCT FROM __pgt_changed.{changed_key}")
                })
                .collect::<Vec<_>>()
                .join(" AND ");
            format!("EXISTS (SELECT 1 FROM {delta} __pgt_changed WHERE {predicates})")
        };
        return format!(
            "({} OR {})",
            key_match(delta_left, false),
            key_match(delta_right, true),
        );
    }

    match is_boolean_join_literal(condition) {
        Some(true) => {
            format!("(EXISTS (SELECT 1 FROM {delta_left}) OR EXISTS (SELECT 1 FROM {delta_right}))")
        }
        Some(false) => format!("EXISTS (SELECT 1 FROM {delta_left})"),
        None => "FALSE".to_string(),
    }
}

/// Restrict endpoint recomputation to join-key values touched by either child.
/// Non-equi joins without equality keys are restricted to changed child rows.
fn endpoint_scope_condition(
    equi_keys: &[EquiKeyPair],
    left_cols: &[String],
    right_cols: &[String],
    delta_left: &str,
    delta_right: &str,
) -> String {
    if !equi_keys.is_empty() {
        let left_changed = equi_keys
            .iter()
            .map(|(left_key, right_key)| {
                format!("l.{left_key} IN (SELECT {right_key} FROM {delta_right})")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let right_changed = equi_keys
            .iter()
            .map(|(left_key, right_key)| {
                format!("r.{right_key} IN (SELECT {left_key} FROM {delta_left})")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        return format!("(({left_changed}) OR ({right_changed}))");
    }

    let changed_rows = |alias: &str, columns: &[String], delta: &str| {
        let endpoint_row = columns
            .iter()
            .map(|column| format!("{alias}.{}", quote_ident(column)))
            .collect::<Vec<_>>()
            .join(", ");
        let changed_row = columns
            .iter()
            .map(|column| format!("__pgt_changed.{}", quote_ident(column)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "EXISTS (SELECT 1 FROM {delta} __pgt_changed \
             WHERE row_to_json(ROW({endpoint_row}))::text = \
                   row_to_json(ROW({changed_row}))::text)"
        )
    };
    format!(
        "({} OR {})",
        changed_rows("l", left_cols, delta_left),
        changed_rows("r", right_cols, delta_right)
    )
}

fn is_safe_equi_join_condition(
    condition: &Expr,
    left_schema: &crate::dvm::schema::RelationSchema,
    right_schema: &crate::dvm::schema::RelationSchema,
    left_tree: &OpTree,
    right_tree: &OpTree,
) -> bool {
    match condition {
        Expr::BinaryOp {
            op,
            left: left_expr,
            right: right_expr,
        } if op.eq_ignore_ascii_case("AND") => {
            is_safe_equi_join_condition(left_expr, left_schema, right_schema, left_tree, right_tree)
                && is_safe_equi_join_condition(
                    right_expr,
                    left_schema,
                    right_schema,
                    left_tree,
                    right_tree,
                )
        }
        Expr::BinaryOp { op, left, right } if op == "=" => match (&**left, &**right) {
            (
                Expr::ColumnRef {
                    table_alias: Some(left_alias),
                    column_name: left_column,
                },
                Expr::ColumnRef {
                    table_alias: Some(right_alias),
                    column_name: right_column,
                },
            ) if left_alias == "__pgt_left" && right_alias == "__pgt_right" => {
                has_builtin_type_for_column(left_schema, left_tree, left_column)
                    && has_builtin_type_for_column(right_schema, right_tree, right_column)
            }
            (
                Expr::ColumnRef {
                    table_alias: Some(left_alias),
                    column_name: left_column,
                },
                Expr::ColumnRef {
                    table_alias: Some(right_alias),
                    column_name: right_column,
                },
            ) if left_alias == "__pgt_right" && right_alias == "__pgt_left" => {
                has_builtin_type_for_column(left_schema, left_tree, right_column)
                    && has_builtin_type_for_column(right_schema, right_tree, left_column)
            }
            (
                Expr::ColumnRef {
                    table_alias: Some(alias),
                    column_name,
                },
                Expr::Literal(_),
            )
            | (
                Expr::Literal(_),
                Expr::ColumnRef {
                    table_alias: Some(alias),
                    column_name,
                },
            ) => match alias.as_str() {
                "__pgt_left" => has_builtin_type_for_column(left_schema, left_tree, column_name),
                "__pgt_right" => has_builtin_type_for_column(right_schema, right_tree, column_name),
                _ => false,
            },
            _ => false,
        },
        _ => false,
    }
}

fn has_builtin_type_for_column(
    schema: &crate::dvm::schema::RelationSchema,
    tree: &OpTree,
    column_name: &str,
) -> bool {
    schema
        .0
        .iter()
        .find(|column| column.name == column_name)
        .map(|column| column.type_oid)
        .filter(|oid| *oid > 0)
        .or_else(|| output_column_type_oid(tree, column_name))
        .is_some_and(|oid| oid < FIRST_NORMAL_OBJECT_ID)
}

pub(crate) fn has_builtin_type_for_sql_column(
    schema: &crate::dvm::schema::RelationSchema,
    tree: &OpTree,
    column_sql: &str,
) -> bool {
    schema
        .0
        .iter()
        .find(|column| column.name == column_sql || quote_ident(&column.name) == column_sql)
        .map(|column| (column.name.as_str(), column.type_oid))
        .and_then(|(name, oid)| {
            (oid > 0)
                .then_some(oid)
                .or_else(|| output_column_type_oid(tree, name))
        })
        .or_else(|| {
            tree.output_columns()
                .iter()
                .find(|name| **name == column_sql || quote_ident(name) == column_sql)
                .and_then(|name| output_column_type_oid(tree, name))
        })
        .is_some_and(|oid| oid < FIRST_NORMAL_OBJECT_ID)
}

fn output_column_type_oid(tree: &OpTree, name: &str) -> Option<u32> {
    match tree {
        OpTree::Scan { columns, .. } => columns
            .iter()
            .find(|column| column.name == name)
            .map(|column| column.type_oid),
        OpTree::CteScan { body, .. } => {
            let body = body.as_deref()?;
            let index = tree
                .output_columns()
                .iter()
                .position(|column| column == name)?;
            let body_columns = body.output_columns();
            let source_name = body_columns.get(index)?;
            output_column_type_oid(body, source_name)
        }
        OpTree::Aggregate {
            group_by,
            child,
            aggregates,
        } => {
            let keys = crate::dvm::parser::aggregate_group_names(group_by, aggregates);
            let expression = group_by.get(keys.iter().position(|key| key == name)?)?;
            let Expr::ColumnRef { column_name, .. } = expression else {
                return None;
            };
            output_column_type_oid(child, column_name)
        }
        OpTree::Project {
            expressions,
            aliases,
            child,
        } => {
            let index = aliases.iter().position(|alias| alias == name)?;
            let Expr::ColumnRef { column_name, .. } = expressions.get(index)? else {
                return None;
            };
            output_column_type_oid(child, column_name)
        }
        OpTree::Subquery {
            column_aliases,
            child,
            ..
        } if !column_aliases.is_empty() => {
            let index = tree
                .output_columns()
                .iter()
                .position(|column| column == name)?;
            let child_columns = child.output_columns();
            let source_name = child_columns.get(index)?;
            output_column_type_oid(child, source_name)
        }
        OpTree::Filter { child, .. }
        | OpTree::Subquery { child, .. }
        | OpTree::Distinct { child }
        | OpTree::Window { child, .. } => output_column_type_oid(child, name),
        _ => None,
    }
}

/// Which side of the join we are filtering.
enum JoinSide {
    /// We are filtering the left base table using right-side delta keys.
    Left,
    /// We are filtering the right base table using left-side delta keys.
    Right,
}

/// An equi-join key pair: `(left_column_sql, right_column_sql)`.
type EquiKeyPair = (String, String);

/// Extract equi-join key pairs from a join condition expression.
///
/// Walks the expression tree looking for `col_a = col_b` patterns,
/// including through AND conjunctions. Returns pairs of
/// `(left_table_key, right_table_key)` where each key is normalized
/// so the first element belongs to the left child and the second to
/// the right child, based on table alias matching.
///
/// Falls back gracefully: if the condition is too complex (OR, functions,
/// non-equality operators), returns an empty vec and we skip the
/// semi-join optimization.
pub(crate) fn extract_equijoin_keys(
    condition: &Expr,
    left_alias: &str,
    right_alias: &str,
) -> Vec<EquiKeyPair> {
    let mut keys = Vec::new();
    collect_equijoin_keys(condition, left_alias, right_alias, &mut keys);
    keys
}

/// Recursively collect equi-join key pairs from an expression.
///
/// Table qualifiers are stripped in the output because the keys are used
/// inside semi-join subqueries where the original table aliases are not
/// in scope. However, qualifiers are inspected first to correctly orient
/// each `(left_key, right_key)` pair based on which table alias each
/// side of the `=` belongs to.
fn collect_equijoin_keys(
    expr: &Expr,
    left_alias: &str,
    right_alias: &str,
    keys: &mut Vec<EquiKeyPair>,
) {
    match expr {
        Expr::BinaryOp { op, left, right } if op == "=" => {
            // Found an equality — determine which side belongs to which table.

            let left_belongs_to = classify_column_side(left, left_alias, right_alias);
            let right_belongs_to = classify_column_side(right, left_alias, right_alias);

            match (left_belongs_to, right_belongs_to) {
                (ColumnSide::Left, ColumnSide::Right) => {
                    // Normal order: left_of_= is left-table, right_of_= is right-table
                    keys.push((
                        quote_ident(&left.strip_qualifier().output_name()),
                        quote_ident(&right.strip_qualifier().output_name()),
                    ));
                }
                (ColumnSide::Right, ColumnSide::Left) => {
                    // Swapped: left_of_= is right-table, right_of_= is left-table
                    keys.push((
                        quote_ident(&right.strip_qualifier().output_name()),
                        quote_ident(&left.strip_qualifier().output_name()),
                    ));
                }
                _ => {
                    // Both same side or unknown — skip this key pair
                    // (semi-join optimization won't apply for this key)
                }
            }
        }
        Expr::BinaryOp { op, left, right } if op.eq_ignore_ascii_case("AND") => {
            // AND conjunction — recurse into both sides
            collect_equijoin_keys(left, left_alias, right_alias, keys);
            collect_equijoin_keys(right, left_alias, right_alias, keys);
        }
        _ => {
            // Non-equality / non-AND: skip (don't add anything).
            // The optimization will be skipped if no keys are found.
        }
    }
}

/// Which side of the join a column belongs to.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ColumnSide {
    Left,
    Right,
    Unknown,
}

/// Determine which side of the join a column expression belongs to,
/// based on its table alias.
fn classify_column_side(expr: &Expr, left_alias: &str, right_alias: &str) -> ColumnSide {
    if let Expr::ColumnRef {
        table_alias: Some(alias),
        ..
    } = expr
    {
        if alias == left_alias {
            ColumnSide::Left
        } else if alias == right_alias {
            ColumnSide::Right
        } else {
            ColumnSide::Unknown
        }
    } else {
        ColumnSide::Unknown
    }
}

/// Build a semi-join-filtered subquery for a base table.
///
/// Given equi-join key pairs and the delta CTE name, wraps the base table
/// in a subquery that filters to only rows matching the delta's join keys.
///
/// For `JoinSide::Left`, we filter the left table using right-side keys
/// from the right delta CTE:
/// ```sql
/// (SELECT * FROM left_table WHERE left_key IN
///    (SELECT DISTINCT right_key FROM delta_right))
/// ```
///
/// If no equi-join keys were extracted, returns the plain table reference
/// (no optimization applied).
/// Build a single semi-join predicate over `equi_keys`.
///
/// For a single key pair, emits `k IN (SELECT DISTINCT d_k FROM delta_cte)`.
/// For composite multi-key joins (2+ key pairs), emits a single row-constructor
/// predicate `(k1, k2, ...) IN (SELECT DISTINCT d1, d2, ... FROM delta_cte)`
/// so PostgreSQL executes one semi-join (and can use composite indexes) instead
/// of stacking `K` independent `Hash Semi Join`s and re-evaluating `delta_cte`
/// `K` times. NULL semantics are preserved because any NULL component makes
/// both the `INNER JOIN` equality and the row-constructor `IN` evaluate to
/// UNKNOWN (filtered out).
fn build_semijoin_filter_expr(
    equi_keys: &[EquiKeyPair],
    delta_cte: &str,
    side: JoinSide,
) -> String {
    if equi_keys.len() == 1 {
        let (left_key, right_key) = &equi_keys[0];
        return match side {
            JoinSide::Left => {
                format!("{left_key} IN (SELECT DISTINCT {right_key} FROM {delta_cte})")
            }
            JoinSide::Right => {
                format!("{right_key} IN (SELECT DISTINCT {left_key} FROM {delta_cte})")
            }
        };
    }
    let (target_keys, delta_keys): (Vec<&str>, Vec<&str>) = equi_keys
        .iter()
        .map(|(left_key, right_key)| match side {
            JoinSide::Left => (left_key.as_str(), right_key.as_str()),
            JoinSide::Right => (right_key.as_str(), left_key.as_str()),
        })
        .unzip();
    format!(
        "({target}) IN (SELECT DISTINCT {delta} FROM {delta_cte})",
        target = target_keys.join(", "),
        delta = delta_keys.join(", "),
    )
}

fn build_semijoin_subquery(
    base_table: &str,
    equi_keys: &[EquiKeyPair],
    delta_cte: &str,
    side: JoinSide,
) -> String {
    if equi_keys.is_empty() {
        return base_table.to_string();
    }

    let filter = build_semijoin_filter_expr(equi_keys, delta_cte, side);
    format!("(SELECT * FROM {base_table} WHERE {filter})")
}

/// Get the current-state table reference for a node.
/// Delegates to `join_common::build_snapshot_sql` for the actual implementation.
/// Kept as a local alias for backward compatibility with test assertions.
#[cfg(test)]
fn get_current_table_ref(op: &OpTree) -> String {
    build_snapshot_sql(op)
}

/// EC01B-1: Walk a join subtree and mark all leaf Scan delta CTEs as
/// NOT MATERIALIZED.
///
/// When the per-leaf CTE-based pre-change snapshot is used, each leaf's
/// delta CTE is referenced in both the inner join delta computation AND
/// the EXCEPT ALL sub-selects of the pre-change snapshot. PostgreSQL
/// auto-materializes CTEs with ≥2 references, which would spill temp files.
/// Marking them NOT MATERIALIZED forces PostgreSQL to inline the CTE.
pub fn mark_leaf_delta_ctes_not_materialized(op: &OpTree, ctx: &mut DiffContext) {
    match op {
        OpTree::Scan {
            alias, table_oid, ..
        } => {
            if let Some(cte_name) = ctx
                .scan_delta_ctes()
                .get(&(*table_oid, alias.clone()))
                .cloned()
            {
                ctx.mark_cte_not_materialized(&cte_name);
            }
        }
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. } => {
            mark_leaf_delta_ctes_not_materialized(left, ctx);
            mark_leaf_delta_ctes_not_materialized(right, ctx);
        }
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::LateralFunction { child, .. } => {
            mark_leaf_delta_ctes_not_materialized(child, ctx);
        }
        OpTree::CteScan {
            body: Some(body), ..
        } => {
            mark_leaf_delta_ctes_not_materialized(body, ctx);
        }
        OpTree::UnionAll { children } => {
            for child in children {
                mark_leaf_delta_ctes_not_materialized(child, ctx);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::join_common::join_scan_count;
    use crate::dvm::operators::test_helpers::*;
    use proptest::prelude::*;

    // ── diff_inner_join tests ───────────────────────────────────────

    #[test]
    fn test_computed_join_admits_only_fenced_builtin_endpoint_plans() {
        let left = scan_with_pk(1, "l_src", "public", "l", &["id", "v"], &["id"]);
        let right = scan_with_pk(2, "r_src", "public", "r", &["id", "v"], &["id"]);
        let tree = project(
            vec![binop(
                "/",
                lit("100"),
                binop("-", qcolref("l", "v"), qcolref("r", "v")),
            )],
            vec!["quotient"],
            inner_join(eq_cond("l", "id", "r", "id"), left, right),
        );
        assert!(computed_projection_needs_endpoints(&tree));
        for (builtin, fenced, expected) in [
            (true, vec![1, 2], true),
            (false, vec![1, 2], false),
            (true, vec![1], false),
            (true, vec![], false),
        ] {
            let mut ctx = test_ctx().with_decision_trace();
            if builtin {
                ctx.set_builtin_equality_types([23].into_iter().collect());
            }
            ctx.set_fenced_endpoint_sources(fenced.into_iter().collect());
            ctx.set_source_deferred_keys([1, 2].into_iter().collect());
            let sql = ctx.differentiate(&tree).unwrap();
            assert_eq!(sql.contains("join_endpoint_delta"), expected, "{sql}");
            assert!(
                !ctx.endpoint_join_required,
                "projection policy must be restored"
            );
            let witnessed = ctx
                .decision_trace()
                .unwrap()
                .events
                .iter()
                .any(|event| event.operator == "JoinEndpoint");
            assert_eq!(witnessed, expected);
            if expected {
                assert!(sql.contains("pg_catalog.record_image_eq("), "{sql}");
                assert!(
                    sql.contains("dense_rank()"),
                    "deferred histories rewind complete images: {sql}"
                );
                assert!(sql.contains("AS __pgt_scope_key"), "{sql}");
            }
        }
    }

    #[test]
    fn test_nested_projection_fallback_requires_cross_source_expression() {
        let left = scan(1, "left_src", "public", "l", &["id", "v"]);
        let right = scan(2, "right_src", "public", "r", &["id", "v"]);
        let first = inner_join(eq_cond("l", "id", "r", "id"), left, right);
        let dim = scan(3, "dim_src", "public", "d", &["id"]);
        let nested = inner_join(eq_cond("r", "id", "d", "id"), first, dim);

        let single_source_expression = project(
            vec![binop("+", qcolref("r", "id"), lit("0"))],
            vec!["id"],
            nested.clone(),
        );
        assert!(!computed_projection_needs_nested_join_fallback(
            &single_source_expression
        ));

        let mixed_source_expression = project(
            vec![binop(
                "/",
                lit("100"),
                binop("-", qcolref("l", "v"), qcolref("r", "v")),
            )],
            vec!["quotient"],
            nested,
        );
        assert!(computed_projection_needs_nested_join_fallback(
            &mixed_source_expression
        ));
    }

    #[test]
    fn test_nested_projection_identity_casts_do_not_force_full_fallback() {
        let mut left = scan_with_pk(
            1,
            "left_src",
            "public",
            "l",
            &["id", "email", "changed_at"],
            &["id"],
        );
        if let OpTree::Scan { columns, .. } = &mut left {
            columns
                .iter_mut()
                .find(|column| column.name == "email")
                .unwrap()
                .type_oid = 25;
            columns
                .iter_mut()
                .find(|column| column.name == "changed_at")
                .unwrap()
                .type_oid = 1184;
        }
        let lateral = OpTree::LateralFunction {
            func_sql: "normalize_text(l.email)".into(),
            alias: "normalized".into(),
            column_aliases: vec!["value".into()],
            declared_columns: vec![],
            with_ordinality: false,
            is_left_join: false,
            join_condition: None,
            child: Box::new(left),
        };
        let middle = scan_with_pk(2, "middle_src", "public", "m", &["id", "left_id"], &["id"]);
        let nested = inner_join(
            eq_cond("m", "id", "d", "id"),
            inner_join(eq_cond("l", "id", "m", "left_id"), lateral, middle),
            scan_with_pk(3, "dim_src", "public", "d", &["id"], &["id"]),
        );

        let safe = project(
            vec![
                Expr::Raw("CAST(\"l\".\"email\" AS text)".into()),
                Expr::Raw("CAST(\"l\".\"changed_at\" AS timestamp with time zone)".into()),
                Expr::Raw("CAST('policy' AS text)".into()),
            ],
            vec!["email", "changed_at", "source_name"],
            nested.clone(),
        );
        assert!(!computed_projection_needs_nested_join_fallback(&safe));

        for unsafe_expression in [
            "CAST(\"l\".\"email\" AS timestamp with time zone)",
            "CAST(\"l\".\"email\" || \"m\".\"name\" AS text)",
            "CASE WHEN \"l\".\"email\" IS NULL THEN '' ELSE \"l\".\"email\" END",
        ] {
            let unsafe_tree = project(
                vec![Expr::Raw(unsafe_expression.into())],
                vec!["value"],
                nested.clone(),
            );
            assert!(
                computed_projection_needs_nested_join_fallback(&unsafe_tree),
                "expression must remain fail-closed: {unsafe_expression}"
            );
        }
    }

    #[test]
    fn test_nested_raw_case_with_qualified_sources_uses_endpoint_route() {
        let nested = left_join(
            eq_cond("b", "id", "c", "id"),
            inner_join(
                eq_cond("a", "id", "b", "id"),
                scan_with_pk(1, "a_src", "public", "a", &["id", "value"], &["id"]),
                scan_with_pk(2, "b_src", "public", "b", &["id", "value"], &["id"]),
            ),
            scan_with_pk(3, "c_src", "public", "c", &["id", "value"], &["id"]),
        );
        let safe = project(
            vec![Expr::Raw(
                "CAST(CASE WHEN \"c\".\"id\" IS NULL THEN 0 ELSE \
                 (CAST(100 AS pg_catalog.numeric) / (\"a\".\"value\" - \
                 \"c\".\"value\")) END AS pg_catalog.numeric)"
                    .into(),
            )],
            vec!["combined"],
            nested.clone(),
        );
        assert!(!computed_projection_needs_nested_join_fallback(&safe));
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(&safe, |oid| oid == 23)
        );

        let unresolved = project(
            vec![Expr::Raw(
                "CASE WHEN v IS NULL THEN 0 ELSE a.v + b.v END".into(),
            )],
            vec!["combined"],
            nested,
        );
        assert!(computed_projection_needs_nested_join_fallback(&unresolved));
    }

    #[test]
    fn test_nested_projection_uses_endpoint_route_only_for_keyed_inner_tree() {
        let left = scan_with_pk(1, "left_src", "public", "l", &["id", "v"], &["id"]);
        let right = scan_with_pk(2, "right_src", "public", "r", &["id", "v"], &["id"]);
        let first = inner_join(eq_cond("l", "id", "r", "id"), left, right);
        let dim = scan_with_pk(3, "dim_src", "public", "d", &["id"], &["id"]);
        let nested = inner_join(eq_cond("r", "id", "d", "id"), first, dim);
        let tree = project(
            vec![binop(
                "/",
                lit("100"),
                binop("-", qcolref("l", "v"), qcolref("r", "v")),
            )],
            vec!["quotient"],
            nested,
        );

        assert!(nested_endpoint_recompute_is_eligible(&tree));
        assert!(computed_projection_needs_endpoints(&tree));
        assert!(!computed_projection_needs_nested_join_fallback(&tree));

        let unresolved_expression = project(
            vec![
                binop(
                    "/",
                    lit("100"),
                    binop("-", qcolref("l", "v"), qcolref("r", "v")),
                ),
                Expr::Raw("unresolved_sql()".into()),
            ],
            vec!["quotient", "unresolved"],
            match &tree {
                OpTree::Project { child, .. } => child.as_ref().clone(),
                _ => unreachable!(),
            },
        );
        assert!(!nested_endpoint_recompute_is_eligible(
            &unresolved_expression
        ));
        assert!(!computed_projection_needs_endpoints(&unresolved_expression));
        assert!(computed_projection_needs_nested_join_fallback(
            &unresolved_expression
        ));
    }

    #[test]
    fn test_nested_left_join_projection_uses_endpoint_route_for_null_extension() {
        let first = left_join(
            eq_cond("a", "id", "b", "id"),
            scan_with_pk(1, "a_src", "public", "a", &["id", "v"], &["id"]),
            scan_with_pk(2, "b_src", "public", "b", &["id", "v"], &["id"]),
        );
        let nested = left_join(
            Expr::Literal("FALSE".into()),
            first,
            scan_with_pk(3, "c_src", "public", "c", &["id", "v"], &["id"]),
        );
        let tree = project(
            vec![binop("+", qcolref("a", "v"), qcolref("b", "v"))],
            vec!["combined"],
            nested,
        );

        assert!(nested_endpoint_recompute_is_eligible(&tree));
        assert!(computed_projection_needs_endpoints(&tree));
        assert!(!computed_projection_needs_nested_join_fallback(&tree));
        assert!(nested_endpoint_operators_are_builtin(
            match &tree {
                OpTree::Project { child, .. } => child,
                _ => unreachable!(),
            },
            &|oid| oid == 23,
        ));
    }

    #[test]
    fn test_nested_left_join_projection_rejects_unsupported_predicate() {
        let first = left_join(
            eq_cond("a", "id", "b", "id"),
            scan_with_pk(1, "a_src", "public", "a", &["id", "v"], &["id"]),
            scan_with_pk(2, "b_src", "public", "b", &["id", "v"], &["id"]),
        );
        let nested = left_join(
            binop("<", qcolref("b", "id"), qcolref("c", "id")),
            first,
            scan_with_pk(3, "c_src", "public", "c", &["id", "v"], &["id"]),
        );
        let tree = project(
            vec![binop("+", qcolref("a", "v"), qcolref("b", "v"))],
            vec!["combined"],
            nested,
        );

        assert!(!nested_endpoint_recompute_is_eligible(&tree));
        assert!(computed_projection_needs_nested_join_fallback(&tree));
    }

    #[test]
    fn test_nested_projection_endpoint_route_requires_visible_bytea_equality() {
        let with_bytea_key = |mut tree: OpTree| {
            if let OpTree::Scan { columns, .. } = &mut tree {
                columns
                    .iter_mut()
                    .find(|column| column.name == "key")
                    .expect("key column exists")
                    .type_oid = 17;
            }
            tree
        };
        let left = with_bytea_key(scan_with_pk(
            1,
            "left_src",
            "public",
            "l",
            &["id", "key", "v"],
            &["id"],
        ));
        let middle = with_bytea_key(scan_with_pk(
            2,
            "middle_src",
            "public",
            "m",
            &["id", "key"],
            &["id"],
        ));
        let right = with_bytea_key(scan_with_pk(
            3,
            "right_src",
            "public",
            "r",
            &["id", "key", "v"],
            &["id"],
        ));
        let tree = project(
            vec![binop(
                "/",
                lit("100"),
                binop("-", qcolref("l", "v"), qcolref("r", "v")),
            )],
            vec!["quotient"],
            inner_join(
                eq_cond("m", "key", "r", "key"),
                inner_join(eq_cond("l", "key", "m", "key"), left, middle),
                right,
            ),
        );

        assert!(nested_endpoint_recompute_is_eligible(&tree));
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(&tree, |oid| oid == 17,)
        );
        assert!(computed_projection_needs_nested_join_fallback_with_equality(&tree, |_| false,));
    }

    #[test]
    fn test_union_all_nested_uuid_join_computed_projection_endpoint_detection() {
        use crate::dvm::diff::{DeltaSource, TransitionTableNames};
        use crate::dvm::parser::{CteRegistry, ParseResult};
        use std::collections::HashMap;

        let with_uuid_types = |mut tree: OpTree, uuid_cols: &[&str]| {
            if let OpTree::Scan { columns, .. } = &mut tree {
                for col in columns.iter_mut() {
                    if uuid_cols.contains(&col.name.as_str()) {
                        col.type_oid = 2950;
                    } else if col.name == "meta" {
                        col.type_oid = 114;
                    } else {
                        col.type_oid = 25;
                    }
                }
            }
            tree
        };

        let membership = with_uuid_types(
            scan_with_pk(
                1,
                "membership",
                "public",
                "m",
                &["id", "org_id", "prod_id"],
                &["id"],
            ),
            &["id", "org_id", "prod_id"],
        );
        let org = with_uuid_types(
            scan_with_pk(2, "org", "public", "o", &["id", "name"], &["id"]),
            &["id"],
        );
        let prod = with_uuid_types(
            scan_with_pk(3, "prod", "public", "p", &["id", "meta"], &["id"]),
            &["id"],
        );
        let other = with_uuid_types(
            scan_with_pk(4, "other_src", "public", "x", &["id", "meta"], &["id"]),
            &["id"],
        );

        let nested_join = inner_join(
            eq_cond("m", "prod_id", "p", "id"),
            inner_join(eq_cond("o", "id", "m", "org_id"), membership, org),
            prod,
        );
        let branch1 = project(
            vec![
                Expr::Raw("\"o\".\"id\"::text || ':' || \"p\".\"id\"::text".into()),
                Expr::Raw("CAST(\"p\".\"meta\" AS text)".into()),
            ],
            vec!["computed_id", "payload"],
            nested_join,
        );
        let branch2 = project(
            vec![
                Expr::Raw("CAST(\"x\".\"id\" AS text)".into()),
                Expr::Raw("CAST(\"x\".\"meta\" AS text)".into()),
            ],
            vec!["computed_id", "payload"],
            other,
        );
        let tree = union_all(vec![branch1, branch2]);
        let parse_result = ParseResult {
            tree: tree.clone(),
            cte_registry: CteRegistry::default(),
            warnings: vec![],
            has_recursion: false,
            window_strategy: None,
        };

        assert!(computed_projection_needs_endpoints(&tree));
        assert!(parse_result_needs_endpoints(&parse_result));
        assert!(parse_result_needs_builtin_equality(&parse_result));
        assert!(!computed_projection_needs_nested_join_fallback(&tree));
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(&tree, |oid| oid == 2950)
        );
        assert!(computed_projection_needs_nested_join_fallback_with_equality(&tree, |_| false));

        // Simulate IMMEDIATE mode transition-table differentiation.
        let mut tables = HashMap::new();
        tables.insert(
            4,
            TransitionTableNames {
                new_name: None,
                old_name: Some("__pgt_oldtable_4".into()),
            },
        );
        let mut ctx = test_ctx().with_delta_source(DeltaSource::TransitionTable {
            tables: tables.clone(),
        });
        ctx.set_builtin_equality_types([2950].into_iter().collect());
        let sql = ctx.differentiate(&tree).expect("IVM diff should succeed");
        assert!(sql.contains("join_endpoint_new"), "{sql}");
        assert!(sql.contains("join_endpoint_old"), "{sql}");

        // Without visible pg_catalog UUID equality, endpoint safety must fail closed.
        let mut missing_ctx = test_ctx().with_delta_source(DeltaSource::TransitionTable { tables });
        let err = missing_ctx
            .differentiate(&tree)
            .expect_err("missing builtin equality must fail closed");
        assert!(
            err.to_string().contains(
                "nested endpoint recomputation requires visible pg_catalog equality operators"
            ),
            "{err}"
        );
    }

    #[test]
    fn test_nested_join_computed_projection_under_filter_subquery_and_cte() {
        use crate::dvm::parser::{CteRegistry, ParseResult};

        let make_scan =
            |oid, name, alias| scan_with_pk(oid, name, "public", alias, &["id", "k", "v"], &["id"]);
        let nested = inner_join(
            eq_cond("m", "k", "r", "k"),
            inner_join(
                eq_cond("l", "k", "m", "k"),
                make_scan(1, "l_src", "l"),
                make_scan(2, "m_src", "m"),
            ),
            make_scan(3, "r_src", "r"),
        );

        // 1. WHERE filter between Project and nested join.
        let filtered_project = project(
            vec![binop("+", qcolref("l", "v"), qcolref("r", "v"))],
            vec!["sum_v"],
            filter(binop(">", qcolref("l", "v"), lit("0")), nested.clone()),
        );
        assert!(computed_projection_needs_endpoints(&filtered_project));
        assert!(!computed_projection_needs_nested_join_fallback(
            &filtered_project
        ));
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(
                &filtered_project,
                |oid| oid == 23
            )
        );
        assert!(
            computed_projection_needs_nested_join_fallback_with_equality(&filtered_project, |_| {
                false
            })
        );

        // 2. Single-source computed projection on a nested join still triggers
        // endpoint recomputation in diff_project -> diff_inner_join.
        let single_source_nested = project(
            vec![binop("+", qcolref("l", "v"), lit("1"))],
            vec!["next_v"],
            nested.clone(),
        );
        assert!(computed_projection_needs_endpoints(&single_source_nested));
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(
                &single_source_nested,
                |oid| oid == 23
            )
        );
        assert!(
            computed_projection_needs_nested_join_fallback_with_equality(
                &single_source_nested,
                |_| false
            )
        );

        // 3. Nested join + computed projection inside a CTE body.
        let cte_body = project(
            vec![binop("-", qcolref("l", "v"), qcolref("r", "v"))],
            vec!["diff_v"],
            nested,
        );
        let cte_registry = CteRegistry {
            entries: vec![("joined".into(), cte_body)],
        };
        let cte_scan = OpTree::CteScan {
            cte_id: 0,
            cte_name: "joined".into(),
            alias: "j".into(),
            columns: vec!["diff_v".into()],
            cte_def_aliases: vec![],
            column_aliases: vec![],
            body: None,
        };
        let cte_result = ParseResult {
            tree: union_all(vec![cte_scan, scan(4, "other", "public", "o", &["diff_v"])]),
            cte_registry,
            warnings: vec![],
            has_recursion: false,
            window_strategy: None,
        };
        assert!(parse_result_needs_endpoints(&cte_result));
        assert!(parse_result_needs_builtin_equality(&cte_result));
        assert!(!parse_result_needs_nested_join_fallback_with_equality(
            &cte_result,
            |oid| oid == 23
        ));
        assert!(parse_result_needs_nested_join_fallback_with_equality(
            &cte_result,
            |_| false
        ));

        // 4. Aggregate, Distinct, and Window wrappers over nested join + computed projection.
        let agg = OpTree::Aggregate {
            group_by: vec![colref("diff_v")],
            aggregates: vec![],
            child: Box::new(filtered_project.clone()),
        };
        let distinct = OpTree::Distinct {
            child: Box::new(filtered_project.clone()),
        };
        let window = OpTree::Window {
            partition_by: vec![colref("diff_v")],
            pass_through: vec![],
            window_exprs: vec![],
            child: Box::new(filtered_project),
        };
        for wrapped in [&agg, &distinct, &window] {
            assert!(computed_projection_needs_endpoints(wrapped));
            assert!(
                !computed_projection_needs_nested_join_fallback_with_equality(wrapped, |oid| {
                    oid == 23
                })
            );
            assert!(
                computed_projection_needs_nested_join_fallback_with_equality(wrapped, |_| false)
            );
        }

        // 5. Expanded cast list (`jsonb`) resolves cleanly without false fallback, and
        // non-endpoint LeftJoin + LateralFunction trees inside UNION ALL / Subquery
        // (such as pg-mdm `normalized/birth_date` and `evidence/person`) do not trigger
        // a false FULL-refresh fallback.
        let meta_col = scan_with_pk(10, "docs", "public", "d", &["id", "meta"], &["id"]);
        let joined_meta = OpTree::InnerJoin {
            condition: eq_cond("m", "oid_a", "a", "id"),
            left: Box::new(OpTree::InnerJoin {
                condition: eq_cond("m", "oid_b", "d", "id"),
                left: Box::new(scan_with_pk(
                    1,
                    "mem",
                    "public",
                    "m",
                    &["id", "oid_a", "oid_b"],
                    &["id"],
                )),
                right: Box::new(meta_col.clone()),
            }),
            right: Box::new(scan_with_pk(
                11,
                "att",
                "public",
                "a",
                &["id", "tag"],
                &["id"],
            )),
        };
        let jsonb_cast_project = project(
            vec![Expr::Raw("d.meta::jsonb".into())],
            vec!["meta_b"],
            joined_meta,
        );
        assert!(computed_projection_needs_endpoints(&jsonb_cast_project));
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(
                &jsonb_cast_project,
                |oid| oid == 23
            )
        );

        let mdm_like_union = union_all(vec![project(
            vec![binop("::", qcolref("d", "meta"), lit("text"))],
            vec!["raw_value"],
            OpTree::InnerJoin {
                condition: eq_cond("m", "oid_a", "a", "id"),
                left: Box::new(OpTree::LateralFunction {
                    func_sql: "normalize_date(m.oid_b)".into(),
                    alias: "n".into(),
                    column_aliases: vec!["state".into()],
                    declared_columns: vec![],
                    with_ordinality: false,
                    is_left_join: false,
                    join_condition: None,
                    child: Box::new(scan_with_pk(
                        1,
                        "mem",
                        "public",
                        "m",
                        &["id", "oid_a", "oid_b"],
                        &["id"],
                    )),
                }),
                right: Box::new(meta_col),
            },
        )]);
        assert!(
            !computed_projection_needs_nested_join_fallback_with_equality(
                &mdm_like_union,
                |oid| oid == 23
            )
        );
    }

    #[test]
    fn test_plain_projection_keeps_existing_join_path() {
        let tree = project(
            vec![qcolref("l", "id")],
            vec!["id"],
            inner_join(
                eq_cond("l", "id", "r", "id"),
                scan_with_pk(1, "l_src", "public", "l", &["id"], &["id"]),
                scan_with_pk(2, "r_src", "public", "r", &["id"], &["id"]),
            ),
        );
        assert!(!computed_projection_needs_endpoints(&tree));
    }

    #[test]
    fn test_endpoint_admission_rejects_ambiguous_output_bindings() {
        let left = scan_with_pk(1, "left_src", "public", "a", &["id", "b__x"], &["id"]);
        let right = scan_with_pk(2, "right_src", "public", "a__b", &["id", "x"], &["id"]);
        assert!(endpoint_key_columns(&eq_cond("a", "id", "a__b", "id"), &left, &right).is_none());
    }

    #[test]
    fn test_lateral_endpoint_probes_require_matching_builtin_equality() {
        for (visible, right_oid, pushed) in
            [(true, 23, true), (false, 23, false), (true, 20, false)]
        {
            let mut ctx = test_ctx();
            if visible {
                ctx.set_builtin_equality_types([20, 23].into_iter().collect());
            }
            let lateral = OpTree::LateralFunction {
                func_sql: "generate_series(1, s.id)".into(),
                alias: "v".into(),
                column_aliases: vec!["n".into()],
                declared_columns: vec![],
                with_ordinality: false,
                is_left_join: false,
                join_condition: None,
                child: Box::new(scan(1, "items", "public", "s", &["id"])),
            };
            let mut right = scan(2, "links", "public", "t", &["k", "active"]);
            if let OpTree::Scan { columns, .. } = &mut right {
                columns[0].type_oid = right_oid;
            }
            let condition = binop("AND", eq_cond("s", "id", "t", "k"), qcolref("t", "active"));
            let result = diff_inner_join(&mut ctx, &inner_join(condition, lateral, right)).unwrap();
            let sql = ctx.build_with_query(&result.cte_name);
            assert_eq!(sql.matches("l.\"id\" IN (SELECT \"k\"").count(), 2, "{sql}");
            let probe = if pushed { "l.\"id\"" } else { "r.\"k\"" };
            assert_eq!(
                sql.matches(&format!("{probe} IN (SELECT \"id\"")).count(),
                2,
                "{sql}"
            );
        }
    }

    #[test]
    fn test_diff_inner_join_basic() {
        let mut ctx = test_ctx();
        let left = scan(1, "orders", "public", "o", &["id", "cust_id", "amount"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = inner_join(cond, left, right);
        let result = diff_inner_join(&mut ctx, &tree).unwrap();

        // Output columns should be disambiguated with table prefixes
        assert!(result.columns.contains(&"o__id".to_string()));
        assert!(result.columns.contains(&"o__cust_id".to_string()));
        assert!(result.columns.contains(&"c__id".to_string()));
        assert!(result.columns.contains(&"c__name".to_string()));
    }

    #[test]
    fn test_builtin_column_literal_equality_uses_algebraic_delta() {
        for condition in [
            binop("=", qcolref("m", "id"), Expr::Literal("1".into())),
            binop("=", Expr::Literal("1".into()), qcolref("m", "id")),
        ] {
            let mut ctx = test_ctx();
            let tree = inner_join(
                condition,
                scan(1, "items", "public", "i", &["id"]),
                scan(2, "metadata", "public", "m", &["id"]),
            );
            let result = diff_inner_join(&mut ctx, &tree).unwrap();
            let sql = ctx.build_with_query(&result.cte_name);

            assert!(
                !sql.contains("join_endpoint"),
                "built-in column/literal equality should use the algebraic path: {sql}"
            );
        }
    }

    #[test]
    fn test_diff_inner_join_two_parts() {
        let mut ctx = test_ctx();
        let left = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = inner_join(cond, left, right);
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // When L₀ is available (Scan ⋈ Scan), Part 1 is NOT split — standard
        // formula is exact. Part 1 uses ΔL ⋈ R₁, Part 2 uses L₀ ⋈ ΔR.
        assert_sql_contains(&sql, "Part 1");
        assert_sql_contains(&sql, "Part 2");
        assert_sql_contains(&sql, "pre-change_left");
        // R₀ is not used when L₀ is available (no EC-01 split).
        assert_sql_not_contains(&sql, "Part 1a");
        assert_sql_not_contains(&sql, "Part 1b");
    }

    #[test]
    fn test_diff_inner_join_pre_change_snapshot() {
        let mut ctx = test_ctx();
        let left = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = inner_join(cond, left, right);
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Part 2 should use L₀ via NOT EXISTS anti-join (DI-2).
        // R₀ is NOT used when L₀ is available (standard formula is exact).
        assert!(
            !sql.contains("join_endpoint"),
            "simple equijoin left fast path: {sql}"
        );
        assert_sql_contains(&sql, "NOT EXISTS");
        assert_sql_contains(&sql, "__pgt_action = 'D'");
        // Only L₀ needs NOT EXISTS (no R₀ split).
        let ne_count = sql.matches("NOT EXISTS").count();
        assert!(
            ne_count >= 1,
            "expected ≥1 NOT EXISTS (L₀), got {ne_count}\n{sql}"
        );
    }

    #[test]
    fn test_diff_inner_join_erroring_predicate_uses_endpoint_bag_difference() {
        let mut ctx = test_ctx();
        let left = scan(1, "review_l", "public", "l", &["id", "v"]);
        let right = scan(2, "review_r", "public", "r", &["id", "v"]);
        let cond = binop(
            "AND",
            eq_cond("l", "id", "r", "id"),
            binop(
                ">",
                binop(
                    "/",
                    Expr::Literal("10".to_string()),
                    binop("-", qcolref("l", "v"), qcolref("r", "v")),
                ),
                Expr::Literal("0".to_string()),
            ),
        );
        let tree = inner_join(cond, left, right);
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(&sql, "USING OPERATOR(pg_catalog.*<)");
        assert_sql_contains(&sql, "__pgt_cte_join_endpoint_new_");
        assert_sql_contains(&sql, "__pgt_cte_join_endpoint_old_");
        assert_sql_contains(&sql, "l.\"id\" IN (SELECT \"id\" FROM");
        assert!(
            !sql.contains("Part 1:"),
            "unsafe predicate used algebraic delta: {sql}"
        );
    }

    #[test]
    fn test_custom_type_equality_uses_endpoint_and_row_image_scope() {
        let mut ctx = test_ctx();
        let scan = |oid, table: &str, alias: &str| OpTree::Scan {
            table_oid: oid,
            table_name: table.to_string(),
            schema: "public".to_string(),
            columns: vec![crate::dvm::parser::Column {
                name: "id".to_string(),
                type_oid: FIRST_NORMAL_OBJECT_ID,
                is_nullable: false,
            }],
            pk_columns: vec!["id".to_string()],
            alias: alias.to_string(),
        };
        let tree = inner_join(
            eq_cond("l", "id", "r", "id"),
            scan(1, "custom_l", "l"),
            scan(2, "custom_r", "r"),
        );
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(&sql, "join_endpoint_new");
        assert_sql_contains(&sql, "row_to_json(ROW(l.\"id\"))::text");
        assert!(!sql.contains("l.id IN (SELECT id FROM"));
    }

    #[test]
    fn test_diff_inner_join_not_deduplicated() {
        let mut ctx = test_ctx();
        let left = scan(1, "a", "public", "a", &["id"]);
        let right = scan(2, "b", "public", "b", &["id"]);
        let cond = eq_cond("a", "id", "b", "id");
        let tree = inner_join(cond, left, right);
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        assert!(!result.is_deduplicated);
    }

    #[test]
    fn test_diff_inner_join_error_on_non_join_node() {
        let mut ctx = test_ctx();
        let tree = scan(1, "t", "public", "t", &["id"]);
        let result = diff_inner_join(&mut ctx, &tree);
        assert!(result.is_err());
    }

    // ── extract_equijoin_keys tests ─────────────────────────────────

    #[test]
    fn test_extract_equijoin_keys_simple_equality() {
        // Condition: o.cust_id = c.id → left alias "o", right alias "c"
        let cond = eq_cond("o", "cust_id", "c", "id");
        let keys = extract_equijoin_keys(&cond, "o", "c");
        assert_eq!(keys.len(), 1);
        // Normalized: (left_table_key, right_table_key)
        assert!(keys[0].0.contains("cust_id"));
        assert!(keys[0].1.contains("id"));
    }

    #[test]
    fn test_extract_equijoin_keys_swapped_order() {
        // Condition: c.id = o.cust_id (right-table col on LEFT of =)
        let cond = eq_cond("c", "id", "o", "cust_id");
        let keys = extract_equijoin_keys(&cond, "o", "c");
        assert_eq!(keys.len(), 1);
        // Should be normalized: (left_table_key, right_table_key)
        assert!(keys[0].0.contains("cust_id"));
        assert!(keys[0].1.contains("id"));
    }

    #[test]
    fn test_extract_equijoin_keys_quotes_identifiers() {
        let cond = eq_cond("l", "Case Key", "r", "Case Key");
        let keys = extract_equijoin_keys(&cond, "l", "r");

        assert_eq!(
            keys,
            vec![(quote_ident("Case Key"), quote_ident("Case Key"))]
        );
        let sql = build_semijoin_subquery(
            "\"public\".\"right_table\"",
            &keys,
            "__pgt_delta",
            JoinSide::Right,
        );
        assert!(
            sql.contains("WHERE \"Case Key\" IN (SELECT DISTINCT \"Case Key\" FROM __pgt_delta)")
        );
    }

    #[test]
    fn test_extract_equijoin_keys_and_condition() {
        let cond = binop(
            "AND",
            eq_cond("o", "a", "c", "b"),
            eq_cond("o", "x", "c", "y"),
        );
        let keys = extract_equijoin_keys(&cond, "o", "c");
        assert_eq!(keys.len(), 2);
    }

    #[test]
    fn test_extract_equijoin_keys_escapes_quoted_identifiers() {
        // USING keys with spaces, reserved words, and embedded quotes
        // must stay quoted after qualifiers are removed for semi-join probes.
        for name in ["Case Key", "from", "a\"b"] {
            let cond = eq_cond("o", name, "c", name);
            let keys = extract_equijoin_keys(&cond, "o", "c");
            let quoted = quote_ident(name);
            assert_eq!(keys, vec![(quoted.clone(), quoted.clone())]);

            let sql = build_semijoin_subquery(
                "\"public\".\"customers\"",
                &keys,
                "__pgt_cte_delta",
                JoinSide::Right,
            );
            assert!(
                sql.contains(&format!(
                    "WHERE {quoted} IN (SELECT DISTINCT {quoted} FROM __pgt_cte_delta)"
                )),
                "invalid semi-join probe for {name:?}: {sql}"
            );
        }
    }

    #[test]
    fn test_extract_equijoin_keys_non_equality_returns_empty() {
        let cond = binop(">", qcolref("o", "a"), qcolref("c", "b"));
        let keys = extract_equijoin_keys(&cond, "o", "c");
        assert!(keys.is_empty());
    }

    // ── build_semijoin_subquery tests ───────────────────────────────

    #[test]
    fn test_build_semijoin_subquery_right_side() {
        let keys = vec![("\"cust_id\"".to_string(), "\"id\"".to_string())];
        let result = build_semijoin_subquery(
            "\"public\".\"customers\"",
            &keys,
            "__pgt_cte_scan_1",
            JoinSide::Right,
        );
        assert!(result.contains("SELECT *"));
        assert!(result.contains("WHERE"));
        assert!(result.contains("IN (SELECT DISTINCT"));
    }

    #[test]
    fn test_build_semijoin_subquery_no_keys_returns_plain() {
        let result = build_semijoin_subquery(
            "\"public\".\"customers\"",
            &[],
            "__pgt_cte_1",
            JoinSide::Right,
        );
        assert_eq!(result, "\"public\".\"customers\"");
    }

    #[test]
    fn test_build_semijoin_subquery_composite_keys_uses_single_tuple_in() {
        let keys = vec![
            ("\"d__id\"".to_string(), "\"document_id\"".to_string()),
            ("\"d__revision\"".to_string(), "\"revision\"".to_string()),
            (
                "\"a__model_version\"".to_string(),
                "\"model_version\"".to_string(),
            ),
        ];
        let result = build_semijoin_subquery(
            "\"embedding_demo\".\"results\"",
            &keys,
            "__pgt_cte_join_11",
            JoinSide::Right,
        );
        assert_eq!(
            result,
            "(SELECT * FROM \"embedding_demo\".\"results\" WHERE (\"document_id\", \"revision\", \"model_version\") IN (SELECT DISTINCT \"d__id\", \"d__revision\", \"a__model_version\" FROM __pgt_cte_join_11))"
        );
        assert_eq!(result.matches("SELECT DISTINCT").count(), 1);
    }

    // ── get_current_table_ref tests ─────────────────────────────────

    #[test]
    fn test_get_current_table_ref_scan() {
        let node = scan(1, "orders", "public", "o", &["id"]);
        assert_eq!(get_current_table_ref(&node), "\"public\".\"orders\"");
    }

    #[test]
    #[should_panic]
    fn test_get_current_table_ref_non_scan() {
        let node = OpTree::Distinct {
            child: Box::new(scan(1, "t", "public", "t", &["id"])),
        };
        get_current_table_ref(&node);
    }

    // ── build_base_table_key_exprs tests ────────────────────────────

    #[test]
    fn test_build_base_table_key_exprs_non_nullable() {
        let node = scan_not_null(1, "orders", "public", "o", &["id", "name"]);
        let exprs = build_base_table_key_exprs(&node, "r");
        assert!(exprs.iter().any(|e| e.contains("r.\"id\"")));
        assert!(exprs.iter().any(|e| e.contains("r.\"name\"")));
    }

    #[test]
    fn test_build_base_table_key_exprs_serializes_unsupported_types() {
        let mut node = scan_not_null(1, "orders", "public", "o", &["id", "name"]);
        if let OpTree::Scan { columns, .. } = &mut node {
            columns[1].type_oid = 19;
        }
        assert_eq!(
            build_base_table_key_exprs(&node, "r"),
            vec!["row_to_json(ROW(r.\"id\", r.\"name\"))::text"]
        );
    }

    #[test]
    fn test_build_base_table_key_exprs_all_nullable_fallback() {
        let node = scan(1, "orders", "public", "o", &["id", "name"]);
        let exprs = build_base_table_key_exprs(&node, "r");
        // All nullable → uses all columns
        assert_eq!(exprs.len(), 2);
    }

    #[test]
    fn test_build_base_table_key_exprs_non_scan_fallback() {
        let node = OpTree::Distinct {
            child: Box::new(scan(1, "t", "public", "t", &["id"])),
        };
        let exprs = build_base_table_key_exprs(&node, "x");
        assert_eq!(exprs, vec!["row_to_json(x)::text"]);
    }

    // ── Nested join tests ───────────────────────────────────────────

    #[test]
    fn test_diff_inner_join_nested_three_tables() {
        // (orders ⋈ customers) ⋈ products — 3-table nested inner join.
        // The left child (orders ⋈ customers) is a non-SemiJoin join chain,
        // so Part 2 uses L₀ via EXCEPT ALL (no correction term needed).
        let o = scan(1, "orders", "public", "o", &["id", "cust_id", "prod_id"]);
        let c = scan(2, "customers", "public", "c", &["id", "name"]);
        let inner = inner_join(eq_cond("o", "cust_id", "c", "id"), o, c);
        let p = scan(3, "products", "public", "p", &["id", "price"]);
        let tree = inner_join(eq_cond("o", "prod_id", "p", "id"), inner, p);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "nested 3-table inner join should diff: {result:?}"
        );
        let dr = result.unwrap();
        let sql = ctx.build_with_query(&dr.cte_name);
        // Should produce Part 1 + Part 2 (with L₀ via NOT EXISTS)
        assert_sql_contains(&sql, "Part 1");
        assert_sql_contains(&sql, "Part 2");
        // L₀ uses NOT EXISTS anti-join for pre-change snapshot (DI-2)
        assert_sql_contains(&sql, "NOT EXISTS");
        // Outer join: left child is a nested join (not a Scan), so the
        // outer join's CTE does NOT emit an EC-02 correction.
        // (The inner 2-Scan join may have its own EC-02 correction.)
        let outer_cte_marker = format!("{} AS", dr.cte_name);
        let outer_sql = sql.split(&outer_cte_marker).last().unwrap_or("");
        assert_sql_not_contains(outer_sql, "EC-02 correction");
        assert_sql_not_contains(outer_sql, "Correction for nested join");
    }

    #[test]
    fn test_diff_inner_join_deep_chain_no_correction() {
        // ((a ⋈ b) ⋈ c) ⋈ d — 4-table chain.
        // EC01B-1: all levels use per-leaf CTE-based L₀ snapshot → no
        // L₁+Part3 correction term at any level.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let inner1 = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let c = scan(3, "c", "public", "c", &["id"]);
        let inner2 = inner_join(eq_cond("a", "id", "c", "id"), inner1, c);
        let d = scan(4, "d", "public", "d", &["id"]);
        let tree = inner_join(eq_cond("a", "id", "d", "id"), inner2, d);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        // EC01B-1: per-leaf CTE snapshot replaces L₁+Part3 → zero corrections
        let correction_count = sql.matches("Correction for nested join").count();
        assert_eq!(
            correction_count, 0,
            "expected 0 correction terms (EC01B-1 per-leaf CTE), got {correction_count}\n{sql}"
        );
    }

    #[test]
    fn test_diff_inner_join_nested_uses_l0_via_except_all() {
        // Non-SemiJoin nested join children use L₀ via EXCEPT ALL,
        // eliminating the need for a correction term.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let inner = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let c = scan(3, "c", "public", "c", &["id"]);
        let tree = inner_join(eq_cond("a", "id", "c", "id"), inner, c);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // L₀ via NOT EXISTS should be present in the outer join's Part 2
        assert_sql_contains(&sql, "NOT EXISTS");
        // Outer join: left is nested join (not Scan) → no EC-02 or L₁ correction.
        // (The inner 2-Scan join may have its own EC-02 correction.)
        let outer_cte_marker = format!("{} AS", result.cte_name);
        let outer_sql = sql.split(&outer_cte_marker).last().unwrap_or("");
        assert_sql_not_contains(outer_sql, "Correction for nested join");
        assert_sql_not_contains(outer_sql, "EC-02 correction");
        // Should still have valid structure: Part 1 + Part 2
        assert_sql_contains(&sql, "Part 1");
        assert_sql_contains(&sql, "Part 2");
    }

    #[test]
    fn test_diff_inner_join_scan_no_correction() {
        // For Scan ⋈ Scan with L₀ available, NO correction is needed — the
        // standard formula is exact. Neither EC-02 nor L₁ correction appears.
        let left = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = inner_join(cond, left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // No correction terms — standard formula is exact when L₀ is used.
        assert_sql_not_contains(&sql, "EC-02 correction");
        assert_sql_not_contains(&sql, "Correction for nested join");
    }

    #[test]
    fn test_diff_inner_join_nested_filters_disambiguated_keys() {
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let inner = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let c = scan(3, "c", "public", "c", &["id"]);
        let tree = inner_join(eq_cond("a", "id", "c", "id"), inner, c);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        let outer_cte_marker = format!("{} AS", result.cte_name);
        let outer_sql = sql.split(&outer_cte_marker).last().unwrap_or("");

        // Semi-join keys are rendered as identifiers, not bare SQL text.
        // Preserve quoting even for ordinary names so mixed-case and
        // whitespace-containing USING keys use the same safe path.

        assert_sql_contains(outer_sql, "WHERE \"id\" IN (SELECT DISTINCT \"a__id\" FROM");
        assert_sql_contains(outer_sql, "WHERE \"a__id\" IN (SELECT DISTINCT \"id\" FROM");
        assert!(sql.lines().any(|line| {
            line.starts_with("__pgt_cte_join_") && line.ends_with(" AS NOT MATERIALIZED (")
        }));
    }

    #[test]
    fn test_diff_inner_join_nested_uses_snapshot_subquery() {
        // The nested child should appear as a subquery snapshot, not a plain table ref
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let inner = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let c = scan(3, "c", "public", "c", &["id"]);
        let tree = inner_join(eq_cond("a", "id", "c", "id"), inner, c);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        // The nested join snapshot should generate SQL with JOIN in the snapshot subquery
        assert_sql_contains(&sql, "JOIN");
    }

    #[test]
    fn test_diff_inner_join_aggregate_cte_uses_exact_per_leaf_plan() {
        let cte_body = aggregate(
            vec![colref("parent_id")],
            vec![count_star("count")],
            scan(2, "child", "public", "c", &["parent_id"]),
        );
        let aggregate_cte = OpTree::CteScan {
            cte_id: 0,
            cte_name: "agg".into(),
            alias: "a".into(),
            columns: vec!["parent_id".into(), "count".into()],
            cte_def_aliases: Vec::new(),
            column_aliases: Vec::new(),
            body: Some(Box::new(cte_body.clone())),
        };
        let tree = inner_join(
            eq_cond("a", "parent_id", "p", "id"),
            aggregate_cte,
            scan(1, "parent", "public", "p", &["id"]),
        );
        let registry = crate::dvm::parser::CteRegistry {
            entries: vec![("agg".into(), cte_body)],
        };

        assert_eq!(SnapshotPlan::for_tree(&tree), SnapshotPlan::ExactPerLeaf);
        let mut ctx = test_ctx().with_cte_registry(registry);
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        assert_sql_contains(&sql, "EXCEPT ALL");
        assert_sql_not_contains(&sql, "l0_snap");
    }

    // ── NATURAL JOIN diff tests ─────────────────────────────────────

    #[test]
    fn test_diff_inner_join_with_natural_condition() {
        // Simulate what the parser produces for NATURAL JOIN:
        // two tables sharing "id" column → equi-join on id
        let left = scan(1, "orders", "public", "o", &["id", "amount"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = natural_join_cond(&left, &right);
        let tree = inner_join(cond, left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        // Should produce valid SQL with two parts (delta_left JOIN right, left JOIN delta_right)
        assert_sql_contains(&sql, "Part 1");
        assert_sql_contains(&sql, "Part 2");
        assert_sql_contains(&sql, "UNION ALL");
    }

    #[test]
    fn test_diff_inner_join_natural_multiple_common_cols() {
        // Two tables sharing both "id" and "region"
        let left = scan(1, "a", "public", "a", &["id", "region", "val"]);
        let right = scan(2, "b", "public", "b", &["id", "region", "score"]);
        let cond = natural_join_cond(&left, &right);
        let tree = inner_join(cond, left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        // Should have disambiguated columns from both sides
        assert!(result.columns.contains(&"a__id".to_string()));
        assert!(result.columns.contains(&"a__region".to_string()));
        assert!(result.columns.contains(&"b__id".to_string()));
        assert!(result.columns.contains(&"b__score".to_string()));
    }

    #[test]
    fn test_diff_inner_join_natural_no_common_columns() {
        // No common columns → condition is TRUE (cross join)
        let left = scan(1, "orders", "public", "o", &["order_id", "amount"]);
        let right = scan(2, "customers", "public", "c", &["cust_id", "name"]);
        let cond = natural_join_cond(&left, &right);
        assert_eq!(cond.to_sql(), "TRUE");
        let tree = inner_join(cond, left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        // Should still produce valid diff SQL
        assert!(!result.columns.is_empty());
    }

    #[test]
    fn test_diff_inner_join_inside_semijoin_uses_l1() {
        // When inside_semijoin is true (i.e. this inner join is a child of
        // a SemiJoin/AntiJoin), non-SemiJoin join children should fall back
        // to L₁ (post-change snapshot) to avoid the Q21-type regression.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let inner = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let c = scan(3, "c", "public", "c", &["id"]);
        let tree = inner_join(eq_cond("a", "id", "c", "id"), inner, c);

        let mut ctx = test_ctx();
        // Simulate being inside a SemiJoin ancestor
        ctx.inside_semijoin = true;
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // inside_semijoin → L₁ used for the left join child, so the
        // EXCEPT ALL approach is NOT used for the outer join's Part 2
        // left snapshot.  Instead, the correction term (Part 3) appears
        // for the shallow nested join child.
        assert_sql_contains(&sql, "Part 1");
        assert_sql_contains(&sql, "Part 2");
        assert_sql_contains(&sql, "Part 3");
        // L₁ with correction, not L₀ via EXCEPT ALL at the outer level
        assert_sql_contains(&sql, "Correction for nested join");
    }

    #[test]
    fn test_join_scan_count() {
        let a = scan(1, "a", "public", "a", &["id"]);
        assert_eq!(join_scan_count(&a), 1);

        let b = scan(2, "b", "public", "b", &["id"]);
        let j2 = inner_join(eq_cond("a", "id", "b", "id"), a.clone(), b.clone());
        assert_eq!(join_scan_count(&j2), 2);

        let c = scan(3, "c", "public", "c", &["id"]);
        let j3 = inner_join(eq_cond("a", "id", "c", "id"), j2.clone(), c.clone());
        assert_eq!(join_scan_count(&j3), 3);

        let d = scan(4, "d", "public", "d", &["id"]);
        let j4 = inner_join(eq_cond("a", "id", "d", "id"), j3, d);
        assert_eq!(join_scan_count(&j4), 4);
    }

    #[test]
    fn test_deep_join_no_correction_with_per_leaf_cte() {
        // EC01B-1: per-leaf CTE-based pre-change snapshot replaces L₁+Part3
        // at all depths.  Both 3-table and 4-table chains use EXCEPT ALL at
        // the per-leaf level and emit no correction term.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);

        // left = a ⋈ b (2 scans) — per-leaf CTE snapshot with NOT EXISTS (DI-2)
        let j_ab = inner_join(eq_cond("a", "id", "b", "id"), a.clone(), b);
        let tree_3 = inner_join(eq_cond("a", "id", "c", "id"), j_ab, c);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree_3).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);
        assert_sql_contains(&sql, "NOT EXISTS");

        // left = a ⋈ b ⋈ c (3 scans) — EC01B-1: per-leaf CTE, no Part 3
        let a2 = scan(1, "a", "public", "a", &["id"]);
        let b2 = scan(2, "b", "public", "b", &["id"]);
        let c2 = scan(3, "c", "public", "c", &["id"]);
        let d2 = scan(4, "d", "public", "d", &["id"]);
        let j_ab2 = inner_join(eq_cond("a", "id", "b", "id"), a2, b2);
        let j_abc = inner_join(eq_cond("a", "id", "c", "id"), j_ab2, c2);
        let tree_4 = inner_join(eq_cond("a", "id", "d", "id"), j_abc, d2);

        let mut ctx2 = test_ctx();
        let result2 = diff_inner_join(&mut ctx2, &tree_4).unwrap();
        let sql2 = ctx2.build_with_query(&result2.cte_name);
        // Per-leaf CTE: NOT EXISTS present at leaf level; no L₁→L₀ nested-join
        // correction (note: EC-02 still uses "Part 3" label for Scan⋈Scan inner
        // joins, so we only check for the specific nested-join correction marker).
        assert_sql_contains(&sql2, "NOT EXISTS");
        assert_sql_not_contains(&sql2, "Correction for nested join");
    }

    #[test]
    fn test_part3_correction_for_nested_semijoin_child() {
        // Build a left child with four ordinary join scans and a semi-join.
        // This triggers `use_l0 = false` and requires Part 3 at the outer join.
        //
        // Structure: inner_join(
        //   left = inner_join(
        //     left = inner_join(
        //       left = inner_join(A, B),  // 2 scans
        //       right = C                  // 1 scan
        //     ),  // 3 scans
        //     right = D                    // 1 scan
        //   ),  // 4 scans, no semi-join here
        //   right = semi_join(E, F)       // 0 scan_count
        // )  → left has scan_count = 4, contains_semijoin due to right
        //
        // Actually, the right side being a semi_join makes the diff
        // dispatch go to diff_semi_join for the right child. Instead,
        // wrap the semi-join inside the left subtree.
        //
        // Use structure where left child = inner_join(chain4, semi_join(E, F)):
        //   chain4 = (A ⋈ B) ⋈ C ⋈ D  (4 scans)
        //   left = chain4 ⋈ semi_join(E, F)  → join_scan_count = 4
        //   contains_semijoin(left) = true
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let d = scan(4, "d", "public", "d", &["id"]);
        let e = scan(5, "e", "public", "e", &["id"]);
        let f = scan(6, "f", "public", "f", &["id"]);
        let g = scan(7, "g", "public", "g", &["id"]);

        // chain4: (((a ⋈ b) ⋈ c) ⋈ d)
        let j_ab = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let j_abc = inner_join(eq_cond("a", "id", "c", "id"), j_ab, c);
        let chain4 = inner_join(eq_cond("a", "id", "d", "id"), j_abc, d);

        // left: chain4 ⋈ semi_join(e, f)
        // The semi_join is wrapped inside the left's inner_join,
        // but inner_join dispatches diff_inner_join for itself,
        // calling diff_node on each child separately.
        // The outer diff_inner_join sees left = inner_join(chain4, semi_join(e,f))
        // → is_join_child(left) = true, contains_semijoin(left) = true
        // → join_scan_count(left) = 4; total_scan_count(left) = 6
        let sj = semi_join(eq_cond("e", "id", "f", "id"), e, f);
        let left = inner_join(eq_cond("a", "id", "e", "id"), chain4, sj);

        // Verify preconditions
        assert_eq!(join_scan_count(&left), 4);
        assert_eq!(total_scan_count(&left), 6);
        assert!(is_join_child(&left));

        // Outer join: left ⋈ g
        let tree = inner_join(eq_cond("a", "id", "g", "id"), left, g);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // The nested cross-delta correction is emitted for this semijoin tree.
        assert_sql_contains(&sql, "Correction for nested join");
    }

    #[test]
    fn test_di5_part3_preserved_above_inline_threshold() {
        // The Part 3 correction remains required above the configured inline
        // threshold. Only the CTE materialization hint changes with depth.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let d = scan(4, "d", "public", "d", &["id"]);
        let e = scan(5, "e", "public", "e", &["id"]);
        let f = scan(6, "f", "public", "f", &["id"]);
        let g = scan(7, "g", "public", "g", &["id"]);
        let h = scan(8, "h", "public", "h", &["id"]);
        let i = scan(9, "i", "public", "i", &["id"]);

        // chain6: ((((a ⋈ b) ⋈ c) ⋈ d) ⋈ e) ⋈ f — 6 scans
        let j_ab = inner_join(eq_cond("a", "id", "b", "id"), a, b);
        let j_abc = inner_join(eq_cond("a", "id", "c", "id"), j_ab, c);
        let j_abcd = inner_join(eq_cond("a", "id", "d", "id"), j_abc, d);
        let j_abcde = inner_join(eq_cond("a", "id", "e", "id"), j_abcd, e);
        let chain6 = inner_join(eq_cond("a", "id", "f", "id"), j_abcde, f);

        // left: chain6 ⋈ semi_join(g, h) → scan_count = 6 + 0 = 6
        let sj = semi_join(eq_cond("g", "id", "h", "id"), g, h);
        let left = inner_join(eq_cond("a", "id", "g", "id"), chain6, sj);

        assert_eq!(join_scan_count(&left), 6);
        assert_eq!(total_scan_count(&left), 8);

        let tree = inner_join(eq_cond("a", "id", "i", "id"), left, i);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();

        // The outermost CTE is result.cte_name. Extract its SQL body.
        let outer_cte_sql = ctx
            .cte_sql(&result.cte_name)
            .expect("outer CTE should exist");

        // The left child has six join scans (eight including the semi join),
        // above the test threshold of five, but suppressing the correction
        // would lose the simultaneous-change cross term.
        assert!(
            outer_cte_sql.contains("Correction for nested join"),
            "Outermost CTE should retain the Part 3 correction, got:\n{}",
            &outer_cte_sql[..outer_cte_sql.len().min(500)]
        );
    }

    // ── EC-01: R₀ via EXCEPT ALL tests ──────────────────────────────

    #[test]
    fn test_ec01_simple_join_no_split_when_l0_available() {
        // Two simple Scan children → L₀ is available, so Part 1 is NOT
        // split. The standard formula ΔL ⋈ R₁ + L₀ ⋈ ΔR is exact.
        let left = scan(1, "orders", "public", "o", &["id", "cust_id"]);
        let right = scan(2, "customers", "public", "c", &["id", "name"]);
        let cond = eq_cond("o", "cust_id", "c", "id");
        let tree = inner_join(cond, left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // Part 1 is unsplit: ΔL ⋈ R₁ (no action filter)
        assert_sql_contains(&sql, "Part 1");
        assert_sql_not_contains(&sql, "Part 1a");
        assert_sql_not_contains(&sql, "Part 1b");
        assert_sql_not_contains(&sql, "EC-01 fix");

        // Part 2 uses L₀
        assert_sql_contains(&sql, "Part 2");
        assert_sql_contains(&sql, "pre-change_left");
    }

    #[test]
    fn test_ec01_no_r0_when_l0_available() {
        // When L₀ is available, R₀ is not used — standard formula is exact.
        let left = scan(1, "a", "public", "a", &["id", "key"]);
        let right = scan(2, "b", "public", "b", &["id", "val"]);
        let cond = eq_cond("a", "key", "b", "id");
        let tree = inner_join(cond, left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // L₀ uses NOT EXISTS anti-join (DI-2)
        assert_sql_contains(&sql, "NOT EXISTS");
        // Only L₀ needs NOT EXISTS (no R₀ split)
        assert_sql_not_contains(&sql, "Part 1a");
        assert_sql_not_contains(&sql, "Part 1b");
    }

    #[test]
    fn test_ec01_nested_right_child_3_scans_no_split_when_l0() {
        // Left child is a simple Scan → L₀ is available → Part 1 is NOT
        // split at the outer join level. The standard formula is exact.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let right_inner = inner_join(eq_cond("b", "id", "c", "id"), b, c);
        let d = scan(4, "d", "public", "d", &["id"]);
        let right_deep = inner_join(eq_cond("b", "id", "d", "id"), right_inner, d);
        let tree = inner_join(eq_cond("a", "id", "b", "id"), a, right_deep);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        let outer_cte_marker = format!("{} AS", result.cte_name);
        let outer_sql = sql.split(&outer_cte_marker).last().unwrap_or("");
        // L₀ available → no EC-01 split at the outer join
        assert_sql_not_contains(outer_sql, "Part 1a");
        assert_sql_not_contains(outer_sql, "Part 1b");
        assert_sql_contains(outer_sql, "Part 1");
    }

    #[test]
    fn test_ec01_nested_right_child_2_scans_no_split_when_l0() {
        // Left child is a simple Scan → L₀ is available → Part 1 is NOT
        // split even though the right child is a nested join.
        let a = scan(1, "a", "public", "a", &["id"]);
        let b = scan(2, "b", "public", "b", &["id"]);
        let c = scan(3, "c", "public", "c", &["id"]);
        let right_join = inner_join(eq_cond("b", "id", "c", "id"), b, c);
        let tree = inner_join(eq_cond("a", "id", "b", "id"), a, right_join);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // L₀ available → no EC-01 split
        assert_sql_not_contains(&sql, "Part 1a");
        assert_sql_not_contains(&sql, "Part 1b");
    }

    #[test]
    fn test_ec01_two_union_all_arms_when_l0_available() {
        // Simple 2-table join with L₀ available: Part 1 + Part 2 = 2 arms
        // (no EC-01 split when standard formula is exact)
        let left = scan(1, "l", "public", "l", &["id"]);
        let right = scan(2, "r", "public", "r", &["id"]);
        let tree = inner_join(eq_cond("l", "id", "r", "id"), left, right);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree).unwrap();
        let sql = ctx.build_with_query(&result.cte_name);

        // The join CTE should contain Part 1 and Part 2.
        let outer_cte_marker = format!("{} AS", result.cte_name);
        let outer_sql = sql.split(&outer_cte_marker).last().unwrap_or("");
        let union_count = outer_sql.matches("UNION ALL").count();
        assert!(
            union_count >= 1,
            "expected ≥1 UNION ALL (Part1+Part2), got {union_count}"
        );
    }

    // ── Multi-table join chain tests ────────────────────────────────

    /// `(A LEFT JOIN B) INNER JOIN C` — left child is a LEFT join.
    ///
    /// This is one of the most common 3-table patterns. The inner join wraps a
    /// left join, so the left child sub-tree has nullable right columns.
    /// The inner join differentiator must propagate the nullable columns from
    /// the left join without stripping them.
    #[test]
    fn test_diff_inner_join_left_join_as_left_child() {
        // A LEFT JOIN B: orders LEFT JOIN customers on o.cust_id = c.id
        let a = scan(1, "orders", "public", "o", &["id", "cust_id", "amount"]);
        let b = scan(2, "customers", "public", "c", &["id", "name"]);
        let left_subtree = left_join(eq_cond("o", "cust_id", "c", "id"), a, b);

        // (A LEFT JOIN B) INNER JOIN C: above LEFT JOIN inner-joined to regions
        let c = scan(3, "regions", "public", "r", &["id", "country"]);
        // Join on o.amount == r.id (contrived key for testing)
        let tree = inner_join(eq_cond("o", "id", "r", "id"), left_subtree, c);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "(A LEFT JOIN B) INNER JOIN C should succeed: {result:?}"
        );

        let dr = result.unwrap();
        let sql = ctx.build_with_query(&dr.cte_name);

        // Output must include columns from all three tables (A, B, C)
        assert!(
            dr.columns
                .iter()
                .any(|c| c.contains("o__id") || c.contains("id")),
            "output should contain columns from A; got {:?}",
            dr.columns
        );
        // SQL itself must have parts
        assert_sql_contains(&sql, "UNION ALL");

        // Verify it uses the pre-change snapshot (NOT EXISTS) for correctness
        assert_sql_contains(&sql, "NOT EXISTS");
    }

    /// `A INNER JOIN (B INNER JOIN C)` — right child is a nested inner join.
    ///
    /// Three-table inner join chain where all joins feed into the outermost
    /// inner join. Verifies that column disambiguation works at all levels.
    #[test]
    fn test_diff_inner_join_with_nested_right_inner_join() {
        // B INNER JOIN C: lineitems INNER JOIN parts
        let b = scan(
            2,
            "lineitems",
            "public",
            "l",
            &["order_id", "part_id", "qty"],
        );
        let c = scan(3, "parts", "public", "p", &["id", "type"]);
        let inner_bc = inner_join(eq_cond("l", "part_id", "p", "id"), b, c);

        // A INNER JOIN (B INNER JOIN C): orders INNER JOIN above
        let a = scan(1, "orders", "public", "o", &["id", "region"]);
        let tree = inner_join(eq_cond("o", "id", "l", "order_id"), a, inner_bc);

        let mut ctx = test_ctx();
        let result = diff_inner_join(&mut ctx, &tree);
        assert!(
            result.is_ok(),
            "A INNER JOIN (B INNER JOIN C) should succeed: {result:?}"
        );

        let dr = result.unwrap();
        let sql = ctx.build_with_query(&dr.cte_name);
        assert_sql_contains(&sql, "UNION ALL");
        // Output must reference all three scans
        assert!(
            sql.to_lowercase().contains("orders"),
            "SQL must reference orders"
        );
        assert!(
            sql.to_lowercase().contains("lineitems"),
            "SQL must reference lineitems"
        );
        assert!(
            sql.to_lowercase().contains("parts"),
            "SQL must reference parts"
        );
    }

    // ── P2-4 property tests ───────────────────────────────────────────────
    //
    // Verify structural invariants of diff_inner_join() output SQL for
    // arbitrarily generated column name sets using proptest.

    proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(200))]

        /// For any non-empty left/right column sets the output always contains
        /// UNION ALL (the two-part delta decomposition).
        #[test]
        fn prop_diff_inner_join_sql_always_has_union_all(
            left_cols in proptest::collection::vec("[a-z]{2,6}", 1..4usize),
            right_cols in proptest::collection::vec("[a-z]{2,6}", 1..4usize),
        ) {
            // Prefix ensures left/right column names never collide.
            let lcols: Vec<String> = left_cols.iter().enumerate()
                .map(|(i, c)| format!("lc{i}_{c}")).collect();
            let rcols: Vec<String> = right_cols.iter().enumerate()
                .map(|(i, c)| format!("rc{i}_{c}")).collect();
            let lrefs: Vec<&str> = lcols.iter().map(|s| s.as_str()).collect();
            let rrefs: Vec<&str> = rcols.iter().map(|s| s.as_str()).collect();

            let left  = scan(1, "left_t",  "public", "l", &lrefs);
            let right = scan(2, "right_t", "public", "r", &rrefs);
            let tree  = inner_join(eq_cond("l", &lcols[0], "r", &rcols[0]), left, right);

            let mut ctx = test_ctx();
            let result  = diff_inner_join(&mut ctx, &tree);
            prop_assert!(result.is_ok(), "diff_inner_join must not fail: {result:?}");

            let sql = ctx.build_with_query(&result.unwrap().cte_name);
            prop_assert!(sql.contains("UNION ALL"),
                "inner join delta must contain UNION ALL");
        }

        /// The output column count equals left.len() + right.len() for a
        /// 2-table inner join (both sides contribute all columns).
        #[test]
        fn prop_diff_inner_join_output_col_count(
            left_cols in proptest::collection::vec("[a-z]{2,6}", 1..4usize),
            right_cols in proptest::collection::vec("[a-z]{2,6}", 1..4usize),
        ) {
            let lcols: Vec<String> = left_cols.iter().enumerate()
                .map(|(i, c)| format!("lc{i}_{c}")).collect();
            let rcols: Vec<String> = right_cols.iter().enumerate()
                .map(|(i, c)| format!("rc{i}_{c}")).collect();
            let lrefs: Vec<&str> = lcols.iter().map(|s| s.as_str()).collect();
            let rrefs: Vec<&str> = rcols.iter().map(|s| s.as_str()).collect();

            let left  = scan(1, "left_t",  "public", "l", &lrefs);
            let right = scan(2, "right_t", "public", "r", &rrefs);
            let tree  = inner_join(eq_cond("l", &lcols[0], "r", &rcols[0]), left, right);

            let mut ctx = test_ctx();
            let result  = diff_inner_join(&mut ctx, &tree).unwrap();

            prop_assert_eq!(
                result.columns.len(),
                lcols.len() + rcols.len(),
                "inner join must output all left + right columns"
            );
        }
    }
}
