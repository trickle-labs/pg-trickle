use crate::error::PgTrickleError;
use pgrx::prelude::*;

// The view name is stable. PostgreSQL evaluates its generation selector
// using the consuming statement's snapshot.
const SCHEMAS: [&str; 2] = ["ga", "gb"];

fn schema_of(oid: pg_sys::Oid, name: &str) -> Result<Option<String>, PgTrickleError> {
    Spi::get_one_with_args::<String>(
        "SELECT (SELECT n.nspname::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           WHERE c.oid=$1 AND c.relname=$2 AND n.nspname IN ('ga','gb'))",
        &[oid.into(), name.into()],
    ).map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

pub(crate) fn is_read_view(schema: &str, name: &str) -> bool {
    SCHEMAS.contains(&schema) && name == "source"
}

pub(crate) fn anchor_for_scan(oid: pg_sys::Oid) -> Result<pg_sys::Oid, PgTrickleError> {
    if let Some(schema) = schema_of(oid, "source")? {
        return Spi::get_one_with_args::<pg_sys::Oid>(
            "SELECT pg_catalog.to_regclass($1)::oid",
            &[format!("{schema}.engine").as_str().into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?
          .ok_or_else(|| PgTrickleError::InvalidArgument("generation read view has no anchor".into()));
    }
    if schema_of(oid, "engine")?.is_some() {
        return Err(PgTrickleError::InvalidArgument(
            "generation anchor cannot be used as an upstream read; use its source view".into(),
        ));
    }
    Ok(oid)
}

pub(crate) fn read_view(anchor: pg_sys::Oid) -> Result<Option<String>, PgTrickleError> {
    let Some(schema) = schema_of(anchor, "engine")? else { return Ok(None) };
    let name = format!("{schema}.source");
    if Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT FROM pg_class WHERE oid=to_regclass($1) AND relkind='v')",
        &[name.as_str().into()],
    ).map_err(|e| PgTrickleError::SpiError(e.to_string()))? != Some(true) {
        return Err(PgTrickleError::InvalidArgument("generation source view is missing".into()));
    }
    Ok(Some(name))
}

pub(crate) fn read_acl_oid(anchor: pg_sys::Oid) -> Result<pg_sys::Oid, PgTrickleError> {
    let Some(view) = read_view(anchor)? else { return Ok(anchor) };
    Spi::get_one_with_args::<pg_sys::Oid>("SELECT pg_catalog.to_regclass($1)::oid", &[view.as_str().into()])
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InvalidArgument("generation read view is missing".into()))
}

pub(crate) fn supported(tree: &crate::dvm::parser::OpTree) -> bool {
    use crate::dvm::parser::{AggFunc, Expr, OpTree::*};
    fn expression(expr: &Expr) -> bool {
        match expr {
            Expr::ColumnRef { .. } | Expr::Literal(_) => true,
            Expr::BinaryOp { op, left, right } => op == "=" && expression(left) && expression(right),
            _ => false,
        }
    }
    match tree {
        Scan { .. } => true,
        Project { expressions, child, .. } => expressions.iter().all(expression) && supported(child),
        Filter { predicate, child } => expression(predicate) && supported(child),
        Aggregate { group_by, aggregates, child } => {
            group_by.iter().all(expression) && aggregates.iter().all(|agg|
                matches!(agg.function, AggFunc::Count | AggFunc::CountStar | AggFunc::Sum | AggFunc::Min)
                && !agg.is_distinct && agg.filter.is_none() && agg.second_arg.is_none()
                && agg.order_within_group.is_none()
                && agg.argument.as_ref().is_none_or(|arg| matches!(arg, Expr::Star { .. }) || expression(arg))
            ) && supported(child)
        }
        Distinct { child, .. } => supported(child),
        InnerJoin { condition, left, right } => expression(condition) && supported(left) && supported(right),
        UnionAll { children } => children.iter().all(supported),
        _ => false,
    }
}

pub(crate) fn reject_physical_snapshot(st: &crate::catalog::StreamTableMeta) -> Result<(), PgTrickleError> {
    if read_view(st.pgt_relid)?.is_some() {
        return Err(PgTrickleError::InvalidArgument("physical snapshots are unavailable for a generation anchor".into()));
    }
    Ok(())
}

pub(crate) fn reject_child_fallback(st: &crate::catalog::StreamTableMeta) -> Result<(), PgTrickleError> {
    for dep in crate::catalog::StDependency::get_for_st(st.pgt_id)? {
        if dep.source_type == "STREAM_TABLE" && read_view(dep.source_relid)?.is_some() {
            return Err(PgTrickleError::InvalidArgument(
                "generation graph consumer cannot fall back to FULL; use explicit reinitialization".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_manual_rebuild(st: &crate::catalog::StreamTableMeta) -> Result<(), PgTrickleError> {
    for dep in crate::catalog::StDependency::get_for_st(st.pgt_id)? {
        if dep.source_type != "STREAM_TABLE" || read_view(dep.source_relid)?.is_none() {
            continue;
        }
        if st.needs_reinit && matches!(st.refresh_mode, crate::dag::RefreshMode::Differential) {
            return crate::refresh::with_stream_owner(st, || {
                let parsed = crate::dvm::parse_defining_query_full(&st.defining_query)?;
                if !supported(&parsed.tree) {
                    return Err(PgTrickleError::InvalidArgument("unsupported generation graph reinitialization".into()));
                }
                Ok(())
            });
        }
        return reject_child_fallback(st);
    }
    Ok(())
}

pub(crate) fn require_selector_access(anchor: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let Some(schema) = schema_of(anchor, "engine")? else { return Ok(()) };
    let allowed = Spi::get_one_with_args::<bool>(
        "SELECT has_function_privilege($1,'EXECUTE') AND has_schema_privilege($2,'USAGE')",
        &[format!("{schema}.selected()").as_str().into(), schema.as_str().into()],
    ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    if allowed != Some(true) {
        return Err(PgTrickleError::PermissionDenied("generation selector requires EXECUTE and schema USAGE".into()));
    }
    Ok(())
}
