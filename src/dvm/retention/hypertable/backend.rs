//! Read-only candidate adapter. Call under with_stream_owner for the saved
//! path. It does not lock or authorize retention execution.
use super::*;
use crate::error::PgTrickleError;
use pgrx::{PgList, Spi, pg_sys};

fn invalid(reason: &str) -> PgTrickleError {
    PgTrickleError::InvalidArgument(format!("hypertable retention proof: {reason}"))
}

enum Key {
    Exact,
    Bucket(pg_sys::Oid, pg_sys::Interval),
}

/// PG18 stores the original GROUP BY expressions in the group RTE. Only
/// characterize a single projected key on a direct, inherited source scan.
/// Aggregate and policy eligibility remain separate checks.
fn key(query: &str, dimension: Dimension) -> Result<Key, PgTrickleError> {
    let analyzed = crate::api::helpers::analyze_query_tree(query)?;
    let unsupported = || invalid("expected a projected group on the raw time dimension");
    // SAFETY: parse_analyze_fixedparams owns the Query and its typed lists in
    // the current context. Check node tags before downcasts and copy the
    // fixed-length, pass-by-reference interval before leaving this scope.
    unsafe {
        let q = &*analyzed;
        let rtable = PgList::<pg_sys::RangeTblEntry>::from_pg(q.rtable);
        if q.commandType != pg_sys::CmdType::CMD_SELECT
            || !q.hasAggs
            || !q.hasGroupRTE
            || !q.groupingSets.is_null()
            || !q.setOperations.is_null()
            || !q.havingQual.is_null()
            || q.hasWindowFuncs
            || q.hasSubLinks
            || q.hasTargetSRFs
            || !q.cteList.is_null()
            || !q.limitCount.is_null()
            || !q.limitOffset.is_null()
            || !q.distinctClause.is_null()
            || rtable.len() != 2
            || pg_sys::list_length(q.groupClause) != 1
        {
            return Err(unsupported());
        }
        let source = &*rtable.get_ptr(0).ok_or_else(unsupported)?;
        let group = &*rtable.get_ptr(1).ok_or_else(unsupported)?;
        if source.rtekind != pg_sys::RTEKind::RTE_RELATION
            || !source.inh
            || !source.tablesample.is_null()
            || source.relid.to_u32() != dimension.source
            || group.rtekind != pg_sys::RTEKind::RTE_GROUP
            || pg_sys::list_length(group.groupexprs) != 1
        {
            return Err(unsupported());
        }
        let clause = pg_sys::list_nth(q.groupClause, 0).cast::<pg_sys::SortGroupClause>();
        let target = pg_sys::get_sortgroupclause_tle(clause, q.targetList);
        if target.as_ref().is_none_or(|t| t.resjunk) {
            return Err(unsupported());
        }
        let direct = |node: *mut pg_sys::Node| {
            if !pgrx::is_a(node, pg_sys::NodeTag::T_Var) {
                return false;
            }
            let var = &*node.cast::<pg_sys::Var>();
            var.varno == 1
                && var.varlevelsup == 0
                && var.varattno == dimension.attnum
                && var.vartype.to_u32() == dimension.type_oid
        };
        let expr = pg_sys::list_nth(group.groupexprs, 0).cast::<pg_sys::Node>();
        if direct(expr) {
            return Ok(Key::Exact);
        }
        if !pgrx::is_a(expr, pg_sys::NodeTag::T_FuncExpr) {
            return Err(unsupported());
        }
        let func = &*expr.cast::<pg_sys::FuncExpr>();
        if pg_sys::list_length(func.args) != 2
            || func.funcresulttype.to_u32() != dimension.type_oid
            || !direct(pg_sys::list_nth(func.args, 1).cast())
        {
            return Err(invalid(
                "unsupported bucket signature, origin, offset, zone or input",
            ));
        }
        let width = pg_sys::list_nth(func.args, 0).cast::<pg_sys::Node>();
        if !pgrx::is_a(width, pg_sys::NodeTag::T_Const) {
            return Err(invalid("bucket interval must be constant"));
        }
        let width = &*width.cast::<pg_sys::Const>();
        if width.consttype != pg_sys::INTERVALOID
            || width.constisnull
            || width.constbyval
            || width.constlen as usize != size_of::<pg_sys::Interval>()
        {
            return Err(invalid("expected a non-null interval"));
        }
        Ok(Key::Bucket(
            func.funcid,
            *width.constvalue.cast_mut_ptr::<pg_sys::Interval>(),
        ))
    }
}

pub(crate) fn inspect(
    source: pg_sys::Oid,
    members: &[u32],
    query: &str,
    cut: RetentionBound,
) -> Result<AlignedPrefix, PgTrickleError> {
    let spi = |e: pgrx::spi::Error| PgTrickleError::SpiError(format!("hypertable {source:?}: {e}"));
    let proof = |e: Rejection| invalid(&format!("source {source:?}: {e:?}"));
    let layout = super::super::with_retention_guc_scope(|| {
        Spi::run("SET LOCAL search_path = pg_catalog, pg_temp").map_err(spi)?;
        if !crate::cdc::is_timescaledb_hypertable(source)?
            || Spi::get_one::<bool>(TRUST_SQL).map_err(spi)? != Some(true)
        {
            return Err(invalid("unverified hypertable or unsupported metadata"));
        }
        let data = Spi::get_one_with_args::<pgrx::JsonB>(OBSERVE_SQL, &[source.into()])
            .map_err(spi)?
            .ok_or_else(|| invalid("missing metadata"))?;
        let observation: Observation = serde_json::from_value(data.0)
            .map_err(|e| invalid(&format!("invalid range metadata: {e}")))?;
        observation
            .normalize(source.to_u32(), members)
            .map_err(proof)
    })?;
    let group = match key(query, layout.dimension)? {
        Key::Exact => layout.exact(),
        Key::Bucket(oid, width) => {
            let trusted = super::super::with_retention_guc_scope(|| {
                Spi::run("SET LOCAL search_path = pg_catalog, pg_temp").map_err(spi)?;
                Spi::get_one_with_args::<bool>(
                    FUNCTION_SQL,
                    &[
                        oid.into(),
                        pg_sys::Oid::from(layout.dimension.type_oid).into(),
                    ],
                )
                .map_err(spi)
            })?;
            layout
                .bucket(trusted == Some(true), width.month, width.day, width.time)
                .map_err(proof)?
        }
    };
    layout.analyze(group, cut).map_err(proof)
}

/// Build a candidate from the same current logical membership used by CDC
/// reconciliation. The returned proof is stale as soon as topology changes.
pub(crate) fn inspect_current(
    source: pg_sys::Oid,
    query: &str,
    cut: RetentionBound,
) -> Result<(Vec<u32>, AlignedPrefix), PgTrickleError> {
    let members = crate::catalog::current_hypertable_chunk_oids(source)?;
    let proof = inspect(source, &members, query, cut)?;
    Ok((members, proof))
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pgrx::pg_extern(schema = "pgtrickle")]
fn hypertable_proof_test(
    source: pg_sys::Oid,
    members: Vec<pg_sys::Oid>,
    query: &str,
    cutoff: pgrx::JsonB,
) -> String {
    let cut = serde_json::from_value(cutoff.0)
        .unwrap_or_else(|e| pgrx::error!("invalid test cutoff: {e}"));
    let members = members
        .into_iter()
        .map(|oid| oid.to_u32())
        .collect::<Vec<_>>();
    match inspect(source, &members, query, cut) {
        Ok(ranges) => format!(
            "aligned {}",
            ranges.layout().iter().filter(|r| r.expired).count()
        ),
        Err(e) => e.to_string(),
    }
}

/// Test-only integration of the stored retention query and shared topology
/// reader. The result is a candidate observation; it cannot authorize DDL.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pgrx::pg_extern(schema = "pgtrickle")]
fn hypertable_retention_candidate_test(pgt_id: i64, cutoff: pgrx::JsonB) -> String {
    let result = (|| -> Result<String, PgTrickleError> {
        let st = crate::catalog::StreamTableMeta::get_by_id(pgt_id)?
            .ok_or_else(|| PgTrickleError::NotFound(format!("stream table {pgt_id}")))?;
        let cut: RetentionBound = serde_json::from_value(cutoff.0)
            .map_err(|error| invalid(&format!("invalid test cutoff: {error}")))?;
        let (source, members, proof) = crate::refresh::with_stream_owner(&st, || {
            let source = crate::dvm::retention::retention_source(&st)?;
            let tree = crate::dvm::parser::parse_defining_query(&st.defining_query)?;
            crate::dvm::retention::validate_retention_group_collations(&tree, source)?;
            crate::dvm::retention::validate_builtin_aggregates(&st.defining_query, &tree)?;
            let (members, proof) = inspect_current(source, &st.defining_query, cut)?;
            Ok((source, members, proof))
        })?;
        let expired = proof.layout().iter().filter(|range| range.expired).count();
        Ok(format!(
            "candidate-only source={} members={} aligned_ranges={} expired_ranges={expired}",
            source.to_u32(),
            members.len(),
            proof.layout().len(),
        ))
    })();
    result.unwrap_or_else(|error| format!("rejected: {error}"))
}
