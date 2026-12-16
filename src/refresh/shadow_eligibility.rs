//! Eligibility matrix, availability policy decisions, disk headroom checks,
//! and canonical SHA-256 storage-contract fingerprints for shadow FULL refresh
//! (#1519 Phase 2, §5.1–§5.2).

use crate::api::alter::check_storage_authorization_is_replaceable;
use crate::api::helpers::{
    collect_transitive_view_oids, compute_function_hashes_json,
    differential_storage_auxiliary_columns, extract_source_relations, normalize_source_relations,
    quote_identifier, row_identity_columns, validate_defining_query,
};
use crate::api::publication::check_storage_replacement_allowed_readonly;
use crate::api::{any_source_lacks_primary_key, run_query_rewrite_pipeline};
use crate::catalog::{CdcMode, StDependency, StreamTableMeta};
use crate::config::{FullRefreshStrategy, ShadowFullFallback};
use crate::dvm::IncrementalAdmission;
use crate::dvm::parser::{CteRegistry, OpTree};
use crate::error::PgTrickleError;
use crate::refresh::shadow_lifecycle::{
    FrozenExecutionContract, FrozenSourceDep, FrozenSourceEntry,
};
use pgrx::prelude::*;
use sha2::{Digest, Sha256};

/// Result of §5.1 preflight eligibility evaluation for a stream table.
#[derive(Debug, Clone)]
pub enum ShadowEligibility {
    Eligible(ShadowPreflightInfo),
    Ineligible { code: &'static str, detail: String },
}

/// Metadata captured during Phase 0 eligibility & fingerprinting.
#[derive(Debug, Clone)]
pub struct ShadowPreflightInfo {
    pub storage_fingerprint: Vec<u8>,
    pub frozen_sources: Vec<FrozenSourceEntry>,
    pub live_bytes: i64,
    pub cloned_user_indexes: Vec<ClonedUserIndex>,
    pub frozen_contract: FrozenExecutionContract,
}

/// Definition of an eligible non-unique, non-expression, non-partial, non-ANN
/// user B-tree index on `live` to be cloned onto `__pgt_shadow_*` in Phase 2b.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClonedUserIndex {
    pub live_index_oid: pg_sys::Oid,
    pub live_index_name: String,
    pub index_def_sql: String,
}

/// Strategy decision for a FULL refresh entrypoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShadowExecutionDecision {
    LockedFull,
    ShadowFull,
    Defer { code: String, detail: String },
    Error { code: String, detail: String },
}

/// Strategy decision when an in-flight shadow FULL build aborts at runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShadowAbortFallbackDecision {
    ReturnToDifferentialOrDefer,
    LockedFull,
    Defer { code: String, detail: String },
    Error { code: String, detail: String },
}

/// Pure policy resolver implementing the §5.2 availability strategy matrix.
pub fn decide_full_refresh_execution(
    strategy: FullRefreshStrategy,
    fallback: ShadowFullFallback,
    is_manual: bool,
    live_bytes: i64,
    min_bytes: i64,
    ineligible: Option<(&str, &str)>,
) -> ShadowExecutionDecision {
    match strategy {
        FullRefreshStrategy::Locked => ShadowExecutionDecision::LockedFull,
        FullRefreshStrategy::ShadowRequired => match ineligible {
            None => ShadowExecutionDecision::ShadowFull,
            Some((code, detail)) => {
                let prefixed = format!("SHADOW_REQUIRED_INELIGIBLE_{code}");
                if is_manual {
                    ShadowExecutionDecision::Error {
                        code: prefixed,
                        detail: detail.to_string(),
                    }
                } else {
                    ShadowExecutionDecision::Defer {
                        code: prefixed,
                        detail: detail.to_string(),
                    }
                }
            }
        },
        FullRefreshStrategy::ShadowPreferred => match ineligible {
            None => ShadowExecutionDecision::ShadowFull,
            Some((code, detail)) => match fallback {
                ShadowFullFallback::Locked => ShadowExecutionDecision::LockedFull,
                ShadowFullFallback::Defer => {
                    let full_code = format!("SHADOW_INELIGIBLE_{code}");
                    if is_manual {
                        ShadowExecutionDecision::Error {
                            code: full_code,
                            detail: detail.to_string(),
                        }
                    } else {
                        ShadowExecutionDecision::Defer {
                            code: full_code,
                            detail: detail.to_string(),
                        }
                    }
                }
            },
        },
        FullRefreshStrategy::Auto => match ineligible {
            None => {
                if live_bytes >= min_bytes.max(0) {
                    ShadowExecutionDecision::ShadowFull
                } else {
                    ShadowExecutionDecision::LockedFull
                }
            }
            Some((code, detail)) => match fallback {
                ShadowFullFallback::Locked => ShadowExecutionDecision::LockedFull,
                ShadowFullFallback::Defer => {
                    let full_code = format!("SHADOW_INELIGIBLE_{code}");
                    if is_manual {
                        ShadowExecutionDecision::Error {
                            code: full_code,
                            detail: detail.to_string(),
                        }
                    } else {
                        ShadowExecutionDecision::Defer {
                            code: full_code,
                            detail: detail.to_string(),
                        }
                    }
                }
            },
        },
    }
}

/// Pure policy resolver for runtime aborts during Phases 1–4 (§5.2).
pub fn decide_runtime_abort_fallback(
    strategy: FullRefreshStrategy,
    fallback: ShadowFullFallback,
    is_elective_auto: bool,
    is_manual: bool,
    abort_code: &str,
    abort_detail: &str,
) -> ShadowAbortFallbackDecision {
    match strategy {
        FullRefreshStrategy::Locked => ShadowAbortFallbackDecision::LockedFull,
        FullRefreshStrategy::ShadowRequired => {
            // shadow_required NEVER falls back to blocking FULL.
            if is_manual {
                ShadowAbortFallbackDecision::Error {
                    code: abort_code.to_string(),
                    detail: abort_detail.to_string(),
                }
            } else {
                ShadowAbortFallbackDecision::Defer {
                    code: abort_code.to_string(),
                    detail: abort_detail.to_string(),
                }
            }
        }
        FullRefreshStrategy::ShadowPreferred | FullRefreshStrategy::Auto => {
            if is_elective_auto {
                ShadowAbortFallbackDecision::ReturnToDifferentialOrDefer
            } else {
                match fallback {
                    ShadowFullFallback::Locked => ShadowAbortFallbackDecision::LockedFull,
                    ShadowFullFallback::Defer => {
                        if is_manual {
                            ShadowAbortFallbackDecision::Error {
                                code: abort_code.to_string(),
                                detail: abort_detail.to_string(),
                            }
                        } else {
                            ShadowAbortFallbackDecision::Defer {
                                code: abort_code.to_string(),
                                detail: abort_detail.to_string(),
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Pure policy resolver for v0.109.0 Shadow FULL containment (#1519).
///
/// Returns `Ok(())` when ordinary locked FULL execution is permitted, or
/// `Err((code, detail))` when configured availability policy requires refusing
/// blocking locked FULL rather than running it while Shadow FULL is disabled.
pub(crate) fn check_containment_decision(
    strategy: FullRefreshStrategy,
    fallback: ShadowFullFallback,
    is_manual: bool,
    live_bytes: i64,
    min_bytes: i64,
    is_populated: bool,
    needs_reinit: bool,
) -> Result<(), (&'static str, &'static str)> {
    if !is_populated || needs_reinit {
        return Ok(());
    }
    match strategy {
        FullRefreshStrategy::Locked => Ok(()),
        FullRefreshStrategy::ShadowRequired => Err((
            "SHADOW_FULL_CONTAINED",
            "shadow FULL execution is contained/unavailable in v0.109.0 (#1519); \
             cannot execute blocking FULL refresh while pg_trickle.full_refresh_strategy = 'shadow_required'",
        )),
        FullRefreshStrategy::ShadowPreferred => match fallback {
            ShadowFullFallback::Locked => Ok(()),
            ShadowFullFallback::Defer => Err((
                "SHADOW_FULL_CONTAINED",
                "shadow FULL execution is contained/unavailable in v0.109.0 (#1519); \
                 deferring FULL refresh while pg_trickle.full_refresh_strategy = 'shadow_preferred' \
                 and pg_trickle.shadow_full_fallback = 'defer'",
            )),
        },
        FullRefreshStrategy::Auto => match fallback {
            ShadowFullFallback::Locked => Ok(()),
            ShadowFullFallback::Defer => {
                if is_manual || live_bytes >= min_bytes.max(0) {
                    Err((
                        "SHADOW_FULL_CONTAINED",
                        "shadow FULL execution is contained/unavailable in v0.109.0 (#1519); \
                         deferring FULL refresh while pg_trickle.full_refresh_strategy = 'auto' \
                         and pg_trickle.shadow_full_fallback = 'defer'",
                    ))
                } else {
                    Ok(())
                }
            }
        },
    }
}

/// Enforce v0.109.0 Shadow FULL containment (#1519) before blocking FULL execution.
pub(crate) fn check_shadow_containment_for_full_refresh(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    is_manual: bool,
) -> Result<(), PgTrickleError> {
    if !crate::config::shadow_full_execution_contained()
        || schema != st.pgt_schema
        || table_name != st.pgt_name
        || !st.is_populated
        || st.needs_reinit
    {
        return Ok(());
    }
    let strategy = crate::config::pg_trickle_full_refresh_strategy();
    let fallback = crate::config::pg_trickle_shadow_full_fallback();
    let min_bytes = crate::config::pg_trickle_shadow_full_min_bytes();
    let live_bytes = if strategy == FullRefreshStrategy::Auto
        && fallback == ShadowFullFallback::Defer
        && !is_manual
    {
        Spi::get_one_with_args::<i64>(
            "SELECT pg_catalog.pg_total_relation_size($1)::bigint",
            &[st.pgt_relid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(0)
    } else {
        0
    };
    check_containment_decision(
        strategy,
        fallback,
        is_manual,
        live_bytes,
        min_bytes,
        st.is_populated,
        st.needs_reinit,
    )
    .map_err(|(code, detail)| PgTrickleError::ShadowBuildAborted {
        code: code.to_string(),
        detail: format!("{detail} (target: {schema}.{table_name})"),
    })
}

/// Pure AST check enforcing the shadow FULL query-shape boundary (Phase 2 + Phase 5 #1562):
/// scans, filters, projections, subqueries, `UNION ALL`, joins (inner/left/full/semi/anti),
/// aggregates, `DISTINCT`, and non-recursive CTEs.
/// Excludes `INTERSECT`/`EXCEPT`, window functions, recursive CTEs, LATERAL, and scalar subqueries.
pub fn is_phase2_shadow_eligible_tree(
    tree: &OpTree,
    cte_registry: &CteRegistry,
) -> Result<(), String> {
    for (cte_name, cte_body) in &cte_registry.entries {
        check_tree_node(cte_body)
            .map_err(|reason| format!("CTE '{cte_name}' is ineligible in shadow FULL: {reason}"))?;
    }
    check_tree_node(tree)
}

fn check_tree_node(tree: &OpTree) -> Result<(), String> {
    match tree {
        OpTree::Scan { .. } => Ok(()),
        OpTree::Filter { child, .. }
        | OpTree::Project { child, .. }
        | OpTree::Subquery { child, .. }
        | OpTree::Aggregate { child, .. }
        | OpTree::Distinct { child } => check_tree_node(child),
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. }
        | OpTree::SemiJoin { left, right, .. }
        | OpTree::AntiJoin { left, right, .. } => {
            check_tree_node(left)?;
            check_tree_node(right)
        }
        OpTree::CteScan { body, .. } => {
            if let Some(cte_body) = body {
                check_tree_node(cte_body)?;
            }
            Ok(())
        }
        OpTree::UnionAll { children } => {
            if children.is_empty() {
                return Err("empty UNION ALL is ineligible in shadow FULL".to_string());
            }
            for child in children {
                check_tree_node(child)?;
            }
            Ok(())
        }
        other => Err(format!(
            "operator '{}' is ineligible in shadow FULL (unsupported: setops INTERSECT/EXCEPT, window, recursive CTE, LATERAL, scalar subquery)",
            other.node_kind()
        )),
    }
}

pub(crate) type DiskHeadroomPair = (u64, u64);
pub(crate) type DiskHeadroomCheckResult = Result<DiskHeadroomPair, DiskHeadroomPair>;

/// Check filesystem free space in PostgreSQL's `data_directory` against
/// `live_bytes * factor`. Returns `(available_bytes, required_bytes)`.
pub(crate) fn check_disk_headroom(
    live_bytes: i64,
    factor: f64,
) -> Result<DiskHeadroomCheckResult, PgTrickleError> {
    let data_dir = Spi::get_one::<String>("SELECT pg_catalog.current_setting('data_directory')")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("data_directory setting is NULL".into()))?;
    let available = filesystem_available_bytes(&data_dir)?;
    let required = ((live_bytes.max(0) as f64) * factor.max(1.0)).ceil();
    let required_u64 = if !required.is_finite() || required <= 0.0 {
        0
    } else if required >= u64::MAX as f64 {
        u64::MAX
    } else {
        required as u64
    };
    if available < required_u64 {
        Ok(Err((available, required_u64)))
    } else {
        Ok(Ok((available, required_u64)))
    }
}

#[cfg(unix)]
fn filesystem_available_bytes(path: &str) -> Result<u64, PgTrickleError> {
    let c_path = std::ffi::CString::new(path).map_err(|_| {
        PgTrickleError::InternalError("data_directory contains interior NUL byte".into())
    })?;
    // SAFETY: `statvfs` writes to a stack-allocated `libc::statvfs` struct for
    // the NUL-terminated path `c_path`. On error it returns -1 without UB.
    unsafe {
        let mut stat: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c_path.as_ptr(), &raw mut stat) != 0 {
            return Err(PgTrickleError::InternalError(format!(
                "statvfs failed for data_directory {path:?}"
            )));
        }
        #[allow(clippy::unnecessary_cast)]
        let frsize = stat.f_frsize as u64;
        #[allow(clippy::unnecessary_cast)]
        let bavail = stat.f_bavail as u64;
        Ok(bavail.saturating_mul(frsize))
    }
}

#[cfg(not(unix))]
fn filesystem_available_bytes(_path: &str) -> Result<u64, PgTrickleError> {
    // Non-Unix targets lack POSIX `statvfs`; skip the OS free-space probe.
    Ok(u64::MAX)
}

/// Compute a deterministic SHA-256 canonical storage-contract fingerprint
/// over `relid`'s complete catalog state (§5.1).
pub(crate) fn compute_storage_fingerprint(relid: pg_sys::Oid) -> Result<Vec<u8>, PgTrickleError> {
    let mut hasher = Sha256::new();
    let mut feed_section = |tag: &str, values: &[String]| {
        hasher.update(tag.as_bytes());
        hasher.update(b"\n");
        hasher.update((values.len() as u64).to_le_bytes());
        for v in values {
            hasher.update((v.len() as u64).to_le_bytes());
            hasher.update(v.as_bytes());
        }
    };

    // 1. pg_class core contract
    let class_rows = select_strings(
        "SELECT concat_ws('|',
                    c.relnamespace::bigint,
                    c.relkind::text,
                    c.relpersistence::text,
                    c.reltablespace::bigint,
                    COALESCE(array_to_string(c.reloptions, ','), '<NULL>'),
                    COALESCE(c.relacl::text, '<NULL>'),
                    c.relrowsecurity::text,
                    c.relforcerowsecurity::text,
                    c.relowner::bigint
                )
           FROM pg_catalog.pg_class c
          WHERE c.oid = $1",
        &[relid.into()],
    )?;
    if class_rows.is_empty() {
        return Err(PgTrickleError::NotFound(format!(
            "relation OID {} disappeared during storage fingerprint",
            relid.to_u32()
        )));
    }
    feed_section("pg_class", &class_rows);

    // 2. pg_attribute + pg_attrdef
    let attr_rows = select_strings(
        "SELECT concat_ws('|',
                    a.attnum,
                    a.attname::text,
                    a.atttypid::bigint,
                    a.atttypmod,
                    a.attcollation::bigint,
                    a.attnotnull::text,
                    a.attstorage::text,
                    ascii(a.attcompression::text),
                    a.attidentity::text,
                    a.attgenerated::text,
                    COALESCE(a.attacl::text, '<NULL>'),
                    a.atthasdef::text,
                    COALESCE(pg_catalog.pg_get_expr(ad.adbin, ad.adrelid), '<NULL>')
                )
           FROM pg_catalog.pg_attribute a
           LEFT JOIN pg_catalog.pg_attrdef ad
             ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
          WHERE a.attrelid = $1
            AND a.attnum > 0
            AND NOT a.attisdropped
          ORDER BY a.attnum",
        &[relid.into()],
    )?;
    feed_section("pg_attribute", &attr_rows);

    // 3. pg_index (all indexes on relation)
    let index_rows = select_strings(
        "SELECT concat_ws('|',
                    i.indexrelid::bigint,
                    c.relname::text,
                    pg_catalog.pg_get_indexdef(i.indexrelid),
                    i.indisunique::text,
                    i.indisprimary::text,
                    i.indisexclusion::text,
                    i.indimmediate::text,
                    i.indisvalid::text,
                    i.indisready::text,
                    i.indislive::text,
                    i.indisclustered::text,
                    COALESCE(pg_catalog.pg_get_expr(i.indpred, i.indrelid), '<NULL>'),
                    c.reltablespace::bigint,
                    COALESCE(array_to_string(c.reloptions, ','), '<NULL>')
                )
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
          WHERE i.indrelid = $1
          ORDER BY i.indexrelid",
        &[relid.into()],
    )?;
    feed_section("pg_index", &index_rows);

    // 4. pg_constraint
    let con_rows = select_strings(
        "SELECT concat_ws('|',
                    con.oid::bigint,
                    con.conname::text,
                    con.contype::text,
                    pg_catalog.pg_get_constraintdef(con.oid, true)
                )
           FROM pg_catalog.pg_constraint con
          WHERE con.conrelid = $1
          ORDER BY con.conname, con.contype, con.oid",
        &[relid.into()],
    )?;
    feed_section("pg_constraint", &con_rows);

    // 5. pg_trigger
    let trig_rows = select_strings(
        "SELECT concat_ws('|',
                    tr.oid::bigint,
                    tr.tgname::text,
                    tr.tgenabled::text,
                    tr.tgfoid::bigint,
                    tr.tgisinternal::text,
                    pg_catalog.pg_get_triggerdef(tr.oid, true)
                )
           FROM pg_catalog.pg_trigger tr
          WHERE tr.tgrelid = $1
          ORDER BY tr.tgname, tr.oid",
        &[relid.into()],
    )?;
    feed_section("pg_trigger", &trig_rows);

    // 6. pg_policy
    let policy_rows = select_strings(
        "SELECT concat_ws('|',
                    p.polname::text,
                    p.polcmd::text,
                    p.polpermissive::text,
                    COALESCE(array_to_string(p.polroles::bigint[], ','), '<NULL>'),
                    COALESCE(pg_catalog.pg_get_expr(p.polqual, p.polrelid), '<NULL>'),
                    COALESCE(pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid), '<NULL>')
                )
           FROM pg_catalog.pg_policy p
          WHERE p.polrelid = $1
          ORDER BY p.polname",
        &[relid.into()],
    )?;
    feed_section("pg_policy", &policy_rows);

    // 7. pg_statistic_ext
    let stat_rows = select_strings(
        "SELECT concat_ws('|',
                    s.stxname::text,
                    array_to_string(s.stxkind, ','),
                    s.stxkeys::text
                )
           FROM pg_catalog.pg_statistic_ext s
          WHERE s.stxrelid = $1
          ORDER BY s.stxname",
        &[relid.into()],
    )?;
    feed_section("pg_statistic_ext", &stat_rows);

    // 8. pg_description & pg_seclabel
    let desc_rows = select_strings(
        "SELECT concat_ws('|', d.objsubid, d.description)
           FROM pg_catalog.pg_description d
          WHERE d.classoid = 'pg_catalog.pg_class'::regclass
            AND d.objoid = $1
          ORDER BY d.objsubid",
        &[relid.into()],
    )?;
    feed_section("pg_description", &desc_rows);

    let seclabel_rows = select_strings(
        "SELECT concat_ws('|', l.objsubid, l.provider, l.label)
           FROM pg_catalog.pg_seclabel l
          WHERE l.classoid = 'pg_catalog.pg_class'::regclass
            AND l.objoid = $1
          ORDER BY l.objsubid, l.provider",
        &[relid.into()],
    )?;
    feed_section("pg_seclabel", &seclabel_rows);

    // 9. Publication membership (explicit, schema, FOR ALL TABLES)
    let pub_rows = select_strings(
        "SELECT concat_ws('|', 'ALL', p.oid::bigint, p.pubname::text)
           FROM pg_catalog.pg_publication p
          WHERE p.puballtables
         UNION ALL
         SELECT concat_ws('|', 'NS', pn.pnnspid::bigint, p.pubname::text)
           FROM pg_catalog.pg_publication_namespace pn
           JOIN pg_catalog.pg_publication p ON p.oid = pn.pnpubid
           JOIN pg_catalog.pg_class c ON c.oid = $1
          WHERE pn.pnnspid = c.relnamespace
         UNION ALL
         SELECT concat_ws('|', 'REL', pr.prrelid::bigint, p.pubname::text)
           FROM pg_catalog.pg_publication_rel pr
           JOIN pg_catalog.pg_publication p ON p.oid = pr.prpubid
          WHERE pr.prrelid = $1
          ORDER BY 1",
        &[relid.into()],
    )?;
    feed_section("pg_publication", &pub_rows);

    // 10. External pg_depend dependents on relid or its composite/array types
    let ext_depend_rows = select_strings(
        "WITH target_class AS (
             SELECT c.oid AS relid, c.reltype, c.reltoastrelid,
                    t.typarray
               FROM pg_catalog.pg_class c
               LEFT JOIN pg_catalog.pg_type t ON t.oid = c.reltype
              WHERE c.oid = $1
         ), internal_objs AS (
             SELECT relid AS objid FROM target_class
             UNION ALL
             SELECT reltype FROM target_class WHERE reltype <> 0
             UNION ALL
             SELECT typarray FROM target_class WHERE typarray IS NOT NULL AND typarray <> 0
             UNION ALL
             SELECT reltoastrelid FROM target_class WHERE reltoastrelid <> 0
             UNION ALL
             SELECT i.indexrelid FROM pg_catalog.pg_index i, target_class tc
              WHERE i.indrelid = tc.relid OR i.indrelid = tc.reltoastrelid
             UNION ALL
             SELECT con.oid FROM pg_catalog.pg_constraint con WHERE con.conrelid = $1
             UNION ALL
             SELECT ad.oid FROM pg_catalog.pg_attrdef ad WHERE ad.adrelid = $1
             UNION ALL
             SELECT tr.oid FROM pg_catalog.pg_trigger tr WHERE tr.tgrelid = $1
         )
         SELECT concat_ws('|', d.classid::bigint, d.objid::bigint, d.objsubid, d.deptype::text)
           FROM pg_catalog.pg_depend d
          WHERE d.refobjid IN (
                    SELECT relid FROM target_class
                    UNION ALL
                    SELECT reltype FROM target_class WHERE reltype <> 0
                    UNION ALL
                    SELECT typarray FROM target_class WHERE typarray IS NOT NULL AND typarray <> 0
                )
            AND d.objid NOT IN (SELECT objid FROM internal_objs)
          ORDER BY d.classid, d.objid, d.objsubid, d.deptype",
        &[relid.into()],
    )?;
    feed_section("pg_depend_external", &ext_depend_rows);

    // 11. pg_default_acl for owner / schema
    let defacl_rows = select_strings(
        "SELECT concat_ws('|', d.defaclrole::bigint, d.defaclnamespace::bigint, d.defaclobjtype::text, d.defaclacl::text)
           FROM pg_catalog.pg_default_acl d
           JOIN pg_catalog.pg_class c ON c.oid = $1
          WHERE d.defaclobjtype = 'r'
            AND d.defaclrole IN (
                    c.relowner,
                    (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user)
                )
            AND d.defaclnamespace IN (0, c.relnamespace)
          ORDER BY d.defaclrole, d.defaclnamespace",
        &[relid.into()],
    )?;
    feed_section("pg_default_acl", &defacl_rows);

    Ok(hasher.finalize().to_vec())
}

fn select_strings(
    sql: &str,
    args: &[pgrx::datum::DatumWithOid<'_>],
) -> Result<Vec<String>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client.select(sql, None, args)?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(s) = row.get::<String>(1)? {
                out.push(s);
            }
        }
        Ok(out)
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))
}

fn select_opt_string(
    sql: &str,
    args: &[pgrx::datum::DatumWithOid<'_>],
) -> Result<Option<String>, PgTrickleError> {
    Spi::connect(|client| {
        let mut rows = client.select(sql, None, args)?;
        if let Some(row) = rows.next() {
            row.get::<String>(1)
        } else {
            Ok(None)
        }
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))
}

/// Evaluate the complete §5.1 eligibility matrix and §6.5 capacity/headroom gates.
pub(crate) fn check_shadow_eligibility(
    st: &StreamTableMeta,
    is_in_tx_block: bool,
) -> Result<ShadowEligibility, PgTrickleError> {
    macro_rules! ineligible {
        ($code:expr, $detail:expr) => {
            return Ok(ShadowEligibility::Ineligible {
                code: $code,
                detail: $detail,
            })
        };
    }

    if is_in_tx_block {
        ineligible!(
            "TX_BLOCK",
            "cannot run multi-transaction shadow FULL inside an explicit transaction block"
                .to_string()
        );
    }
    if crate::refresh::current_graph_refresh_id().is_some() {
        ineligible!(
            "GRAPH_CONTEXT",
            "shadow FULL is ineligible inside atomic/strict graph orchestration".to_string()
        );
    }
    if st.orchestration_mode.eq_ignore_ascii_case("EXTERNAL") {
        ineligible!(
            "EXTERNAL_ORCHESTRATION",
            "EXTERNAL orchestration stream tables are ineligible for shadow FULL".to_string()
        );
    }
    if st.topk_limit.is_some() {
        ineligible!(
            "TOPK",
            "TopK stream tables are ineligible in Phase 2 shadow FULL".to_string()
        );
    }
    if st.scc_id.is_some() {
        ineligible!(
            "CYCLIC_SCC",
            "cyclic/recursive SCC stream tables are ineligible in Phase 2 shadow FULL".to_string()
        );
    }
    if st.temporal_mode {
        ineligible!(
            "TEMPORAL",
            "temporal stream tables are ineligible in Phase 2 shadow FULL".to_string()
        );
    }
    if st.st_partition_key.is_some() {
        ineligible!(
            "PARTITIONED_TARGET",
            "partitioned stream tables are ineligible in Phase 2 shadow FULL".to_string()
        );
    }
    if st.storage_backend != "heap" || st.st_placement != "local" {
        ineligible!(
            "STORAGE_BACKEND",
            format!(
                "storage backend '{}' / placement '{}' is ineligible in Phase 2 shadow FULL",
                st.storage_backend, st.st_placement
            )
        );
    }
    if st
        .window_strategy
        .as_ref()
        .is_some_and(|plan| !plan.nodes.is_empty())
    {
        ineligible!(
            "WINDOW_STATE",
            "window-state stream tables are ineligible in Phase 2 shadow FULL".to_string()
        );
    }

    // Retention & adaptive-centroid checks
    if crate::dvm::retention::has_unreconstructible_history(st.pgt_id)? {
        ineligible!(
            "RETAIN_HISTORY",
            "streams with sealed RETAIN history are ineligible for shadow FULL".to_string()
        );
    }
    let has_centroid_state = Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.to_regclass('pgtrickle.pgt_centroid_states') IS NOT NULL
            AND EXISTS (SELECT 1 FROM pgtrickle.pgt_centroid_states WHERE pgt_id = $1)",
        &[st.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if has_centroid_state {
        ineligible!(
            "CENTROID_STATE",
            "adaptive centroid state tables are ineligible for shadow FULL".to_string()
        );
    }

    // Query shape, frozen contract & ADR-006 admission under stream owner
    let owner_oid = crate::api::security_context::stream_execution_context(st)?.owner_oid;
    struct FrozenContractDraft {
        defining_query: String,
        defining_query_hash: i64,
        has_keyless_source: bool,
        functions_used: Vec<String>,
        function_hashes: Option<String>,
        view_oids: Vec<u32>,
        aux_columns: Vec<(String, String)>,
        extracted_sources: Vec<(u32, String)>,
    }

    let draft_res: Result<FrozenContractDraft, (&'static str, String)> =
        crate::refresh::with_stream_owner(st, || {
            let (frozen_query, view_oids, nested_window_rewritten) = if st.needs_reinit {
                if let Some(orig) = st.original_query.as_deref() {
                    let rw = match run_query_rewrite_pipeline(orig) {
                        Ok(rw) => rw,
                        Err(e) => {
                            return Ok(Err((
                                "REINIT_QUERY_INVALID",
                                format!("reinit query rewrite failed: {e}"),
                            )));
                        }
                    };
                    let vo = match collect_transitive_view_oids(&[], &[orig, rw.query.as_str()]) {
                        Ok(vo) => vo.into_iter().map(|o| o.to_u32()).collect(),
                        Err(e) => {
                            return Ok(Err((
                                "REINIT_QUERY_INVALID",
                                format!("failed to collect transitive view dependencies: {e}"),
                            )));
                        }
                    };
                    (rw.query, vo, rw.had_nested_window_rewrite)
                } else {
                    (st.defining_query.clone(), Vec::new(), false)
                }
            } else {
                (st.defining_query.clone(), Vec::new(), false)
            };

            if nested_window_rewritten
                || crate::dvm::query_needs_dual_count(&frozen_query)
                || crate::dvm::query_has_recursive_cte(&frozen_query)?
            {
                return Ok(Err((
                    "QUERY_SHAPE",
                    "setop (INTERSECT/EXCEPT), nested-window, or recursive query shape is ineligible in shadow FULL"
                        .to_string(),
                )));
            }
            let parsed = match crate::dvm::parse_defining_query_full(&frozen_query) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(Err((
                        "QUERY_PARSE",
                        format!("failed to parse defining query: {e}"),
                    )));
                }
            };
            let admission = match crate::dvm::check_ivm_support_with_registry(&parsed) {
                Ok(()) => IncrementalAdmission::Proven,
                Err(e) => {
                    return Ok(Err((
                        "NOT_IVM_ADMITTED",
                        format!("defining query is not incrementally admitted: {e}"),
                    )));
                }
            };
            if admission != IncrementalAdmission::Proven {
                return Ok(Err((
                    "NOT_IVM_ADMITTED",
                    "defining query is not incrementally admitted".to_string(),
                )));
            }
            if let Err(reason) = is_phase2_shadow_eligible_tree(&parsed.tree, &parsed.cte_registry)
            {
                return Ok(Err(("QUERY_SHAPE", reason)));
            }

            let functions_used = parsed.functions_used();
            let function_hashes = compute_function_hashes_json(&functions_used)?;
            let aux_columns = if st.refresh_mode == crate::dag::RefreshMode::Differential {
                differential_storage_auxiliary_columns(&frozen_query)?
            } else {
                Vec::new()
            };

            let (defining_query_hash, has_keyless_source, extracted_sources) = if st.needs_reinit {
                let (user_cols, _) = match validate_defining_query(&frozen_query) {
                    Ok(v) => v,
                    Err(e) => {
                        return Ok(Err((
                            "REINIT_QUERY_INVALID",
                            format!("reinit query validation failed: {e}"),
                        )));
                    }
                };
                // Output column names and exact PostgreSQL types must still match live.
                let live_user_cols: Vec<(String, u32, i32)> = Spi::connect(|client| {
                    let rows = client.select(
                        "SELECT a.attname::text, a.atttypid::bigint, a.atttypmod
                           FROM pg_catalog.pg_attribute a
                          WHERE a.attrelid = $1
                            AND a.attnum > 0
                            AND NOT a.attisdropped
                            AND NOT pg_catalog.starts_with(a.attname::text, '__pgt_')
                          ORDER BY a.attnum",
                        None,
                        &[st.pgt_relid.into()],
                    )?;
                    let mut out = Vec::new();
                    for row in rows {
                        out.push((
                            row.get::<String>(1)?.unwrap_or_default(),
                            row.get::<i64>(2)?.unwrap_or(0) as u32,
                            row.get::<i32>(3)?.unwrap_or(-1),
                        ));
                    }
                    Ok(out)
                })
                .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;
                if live_user_cols.len() != user_cols.len()
                    || live_user_cols
                        .iter()
                        .zip(user_cols.iter())
                        .any(|((n, tid, tm), c)| {
                            n != &c.name || *tid != c.type_oid.value().to_u32() || *tm != c.typmod
                        })
                {
                    return Ok(Err((
                        "REINIT_SCHEMA_CHANGED",
                        "reinitialized query output schema differs from live storage columns"
                            .to_string(),
                    )));
                }
                let id_cols = row_identity_columns(&user_cols, Some(&parsed));
                let type_registry = crate::dvm::row_id_v2::TypeRegistry::new();
                if let Some(err) = id_cols.iter().find_map(|c| {
                    type_registry
                        .validate_type(
                            &c.name,
                            c.type_oid.value().to_u32(),
                            crate::dvm::row_id_v2::SUPPORTED_POSTGRES_MAJORS[0],
                        )
                        .err()
                }) {
                    return Ok(Err((
                        "REINIT_ROW_ID_UNSUPPORTED",
                        format!("reinit query row identity unsupported in V3: {err}"),
                    )));
                }
                let extracted =
                    normalize_source_relations(extract_source_relations(&frozen_query)?);
                let keyless = any_source_lacks_primary_key(
                    extracted.iter().map(|(oid, rtype)| (*oid, rtype.as_str())),
                ) || crate::dvm::query_has_incomplete_join_pk(&frozen_query);
                let hash = crate::catalog::compute_defining_query_hash(&frozen_query);
                let srcs = extracted
                    .into_iter()
                    .map(|(oid, rt)| (oid.to_u32(), rt))
                    .collect();
                (hash, keyless, srcs)
            } else {
                (st.defining_query_hash, st.has_keyless_source, Vec::new())
            };

            Ok(Ok(FrozenContractDraft {
                defining_query: frozen_query,
                defining_query_hash,
                has_keyless_source,
                functions_used,
                function_hashes,
                view_oids,
                aux_columns,
                extracted_sources,
            }))
        })?;
    let draft = match draft_res {
        Ok(d) => d,
        Err((code, detail)) => ineligible!(code, detail),
    };

    // Pending retirements & per-DB concurrency limits (§5.1 & §6.5)
    let pending_retirements: i64 = Spi::get_one_with_args::<i64>(
        "SELECT count(*)::bigint
           FROM pgtrickle.pgt_shadow_builds
          WHERE pgt_id = $1 AND state = 'RETIRED_PENDING_DROP'",
        &[st.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(0);
    let max_retirements = i64::from(crate::config::pg_trickle_shadow_max_pending_retirements());
    if pending_retirements >= max_retirements {
        ineligible!(
            "PENDING_RETIREMENT",
            format!(
                "stream table {}.{} already has {pending_retirements} pending retired relation(s) (max {max_retirements})",
                st.pgt_schema, st.pgt_name
            )
        );
    }
    let active_for_st: i64 = Spi::get_one_with_args::<i64>(
        "SELECT count(*)::bigint
           FROM pgtrickle.pgt_shadow_builds
          WHERE pgt_id = $1 AND state NOT IN ('COMPLETED', 'ABORTED', 'FAILED')",
        &[st.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(0);
    if active_for_st > 0 {
        ineligible!(
            "ACTIVE_BUILD_EXISTS",
            format!(
                "stream table {}.{} already has an active shadow build",
                st.pgt_schema, st.pgt_name
            )
        );
    }

    let active_in_db: i64 = Spi::get_one::<i64>(
        "SELECT count(*)::bigint
           FROM pgtrickle.pgt_shadow_builds
          WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED', 'RETIRED_PENDING_DROP')",
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(0);
    let max_concurrent = i64::from(crate::config::pg_trickle_shadow_max_concurrent_builds());
    if active_in_db >= max_concurrent {
        ineligible!(
            "CONCURRENCY_LIMIT",
            format!(
                "active shadow build count ({active_in_db}) reached pg_trickle.shadow_max_concurrent_builds ({max_concurrent})"
            )
        );
    }

    // Sources & CDC checks (§5.1)
    let mut deps: Vec<StDependency> = StDependency::get_for_st(st.pgt_id)?
        .into_iter()
        .filter(|d| d.source_type != "VIEW")
        .collect();
    if deps.is_empty() {
        ineligible!(
            "NO_SOURCES",
            "source-less stream tables are ineligible in Phase 2 shadow FULL".to_string()
        );
    }
    deps.sort_by_key(|d| d.source_relid.to_u32());
    if st.needs_reinit {
        let mut current_dep_keys: Vec<(u32, String)> = deps
            .iter()
            .map(|d| (d.source_relid.to_u32(), d.source_type.clone()))
            .collect();
        current_dep_keys.sort();
        let mut new_dep_keys: Vec<(u32, String)> = draft
            .extracted_sources
            .iter()
            .filter(|(_, rt)| rt != "VIEW")
            .cloned()
            .collect();
        new_dep_keys.sort();
        if new_dep_keys != current_dep_keys {
            ineligible!(
                "REINIT_SOURCES_CHANGED",
                "reinitialized query source dependencies differ from tracked sources; falling back to locked reinit"
                    .to_string()
            );
        }
    }

    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let mut frozen_sources = Vec::with_capacity(deps.len());
    let mut source_oids_u32 = Vec::with_capacity(deps.len());
    for dep in &deps {
        if dep.source_type != "TABLE" {
            ineligible!(
                "SOURCE_TYPE",
                format!(
                    "source type '{}' is ineligible in Phase 2 shadow FULL (only local TABLE)",
                    dep.source_type
                )
            );
        }
        if dep.cdc_mode != CdcMode::Trigger {
            ineligible!(
                "CDC_MODE",
                format!(
                    "source OID {} uses cdc_mode '{}' (only TRIGGER is eligible in Phase 2)",
                    dep.source_relid.to_u32(),
                    dep.cdc_mode.as_str()
                )
            );
        }
        let src_info: Option<(String, String, bool)> = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT c.relkind::text, c.relpersistence::text,
                        EXISTS (
                            SELECT 1 FROM pg_catalog.pg_inherits i
                             WHERE i.inhrelid = c.oid OR i.inhparent = c.oid
                        )
                   FROM pg_catalog.pg_class c
                  WHERE c.oid = $1",
                None,
                &[dep.source_relid.into()],
            )?;
            if let Some(row) = rows.next() {
                Ok(Some((
                    row.get::<String>(1)?.unwrap_or_default(),
                    row.get::<String>(2)?.unwrap_or_default(),
                    row.get::<bool>(3)?.unwrap_or(true),
                )))
            } else {
                Ok(None)
            }
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

        let Some((relkind, relpersistence, has_inherits)) = src_info else {
            ineligible!(
                "SOURCE_MISSING",
                format!("source OID {} not found", dep.source_relid.to_u32())
            );
        };
        if relkind != "r" {
            ineligible!(
                "SOURCE_RELKIND",
                format!(
                    "source OID {} has relkind '{}' (partitioned/non-heap sources are ineligible in Phase 2)",
                    dep.source_relid.to_u32(),
                    relkind
                )
            );
        }
        if relpersistence != "p" {
            ineligible!(
                "UNLOGGED_SOURCE",
                format!(
                    "source OID {} has relpersistence '{}' (only logged 'p' tables are eligible)",
                    dep.source_relid.to_u32(),
                    relpersistence
                )
            );
        }
        if has_inherits {
            ineligible!(
                "SOURCE_INHERITANCE",
                format!(
                    "source OID {} participates in pg_inherits (partitioned/inherited sources are ineligible in Phase 2)",
                    dep.source_relid.to_u32()
                )
            );
        }

        // Verify change buffer exists, is plain logged table ('r', 'p')
        let buf_name = crate::cdc::buffer_base_name_for_oid(dep.source_relid);
        let buf_info: Option<(pg_sys::Oid, String, String)> = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT c.oid, c.relkind::text, c.relpersistence::text
                   FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1 AND c.relname = $2",
                None,
                &[change_schema.as_str().into(), buf_name.as_str().into()],
            )?;
            if let Some(row) = rows.next() {
                Ok(Some((
                    row.get::<pg_sys::Oid>(1)?.unwrap_or(pg_sys::InvalidOid),
                    row.get::<String>(2)?.unwrap_or_default(),
                    row.get::<String>(3)?.unwrap_or_default(),
                )))
            } else {
                Ok(None)
            }
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

        let Some((buf_oid, buf_kind, buf_persist)) = buf_info else {
            ineligible!(
                "BUFFER_MISSING",
                format!(
                    "change buffer {change_schema}.{buf_name} for source OID {} is missing",
                    dep.source_relid.to_u32()
                )
            );
        };
        if buf_kind != "r" || buf_persist != "p" {
            ineligible!(
                "UNLOGGED_BUFFER",
                format!(
                    "change buffer {change_schema}.{buf_name} has relkind='{buf_kind}', relpersistence='{buf_persist}' (only logged 'p' plain buffers are eligible)"
                )
            );
        }

        source_oids_u32.push(dep.source_relid.to_u32());
        frozen_sources.push(FrozenSourceEntry {
            source_oid: dep.source_relid.to_u32(),
            buffer_oid: Some(buf_oid.to_u32()),
            relkind,
        });
    }

    if let Some(rls_source) = crate::cdc::first_rls_source_for_role(&source_oids_u32, owner_oid)? {
        ineligible!(
            "SOURCE_RLS",
            format!("source '{rls_source}' has active RLS for stream owner")
        );
    }

    let missing_select: Option<u32> = crate::refresh::with_stream_owner(st, || {
        for &oid_u32 in &source_oids_u32 {
            let can_select = Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.has_table_privilege($1::oid, 'SELECT')",
                &[pg_sys::Oid::from(oid_u32).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
            if !can_select {
                return Ok(Some(oid_u32));
            }
        }
        Ok(None)
    })?;
    if let Some(oid_u32) = missing_select {
        ineligible!(
            "SOURCE_PRIVILEGE",
            format!("stream owner lacks SELECT privilege on source OID {oid_u32}")
        );
    }

    // Target physical layout & metadata checks (§5.1)
    type TargetClassInfo = (String, String, u32, Option<Vec<String>>, i64);
    let target_info: Option<TargetClassInfo> = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT c.relkind::text, c.relpersistence::text,
                        c.reltablespace::bigint, c.reloptions,
                        pg_catalog.pg_total_relation_size(c.oid)::bigint
                   FROM pg_catalog.pg_class c
                  WHERE c.oid = $1",
            None,
            &[st.pgt_relid.into()],
        )?;
        if let Some(row) = rows.next() {
            Ok(Some((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<String>(2)?.unwrap_or_default(),
                row.get::<i64>(3)?.unwrap_or(0) as u32,
                row.get::<Vec<String>>(4)?,
                row.get::<i64>(5)?.unwrap_or(0),
            )))
        } else {
            Ok(None)
        }
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

    let Some((t_kind, t_persist, t_tablespace, t_reloptions, live_bytes)) = target_info else {
        ineligible!(
            "TARGET_MISSING",
            format!("live relation OID {} missing", st.pgt_relid.to_u32())
        );
    };
    if t_kind != "r" || t_persist != "p" || t_tablespace != 0 {
        ineligible!(
            "TARGET_STORAGE_LAYOUT",
            format!(
                "target relation has relkind='{t_kind}', relpersistence='{t_persist}', reltablespace={t_tablespace}"
            )
        );
    }
    if let Some(opts) = t_reloptions {
        let expected_opt = st
            .storage_fillfactor
            .map(|ff| format!("fillfactor={}", ff.clamp(10, 100)));
        let unexpected = opts
            .iter()
            .any(|o| expected_opt.as_deref() != Some(o.as_str()));
        if unexpected {
            ineligible!(
                "TARGET_RELOPTIONS",
                format!("unsupported reloptions on target: {opts:?}")
            );
        }
    }

    // Columns: standard storage/compression, no identity/generated columns
    let bad_col = select_opt_string(
        "SELECT a.attname::text
           FROM pg_catalog.pg_attribute a
           JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
          WHERE a.attrelid = $1
            AND a.attnum > 0
            AND NOT a.attisdropped
            AND (
                a.attstorage <> t.typstorage
                OR ascii(a.attcompression::text) <> 0
                OR a.attidentity <> ''
                OR a.attgenerated <> ''
            )
          ORDER BY a.attnum
          LIMIT 1",
        &[st.pgt_relid.into()],
    )?;
    if let Some(col_name) = bad_col {
        ineligible!(
            "COLUMN_STORAGE_CONTRACT",
            format!(
                "column '{col_name}' uses non-default storage/compression/identity/generated attributes"
            )
        );
    }

    // Extended stats, comments, seclabels
    let has_extra_meta = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_statistic_ext WHERE stxrelid = $1)
             OR EXISTS (SELECT 1 FROM pg_catalog.pg_description
                         WHERE classoid = 'pg_catalog.pg_class'::regclass AND objoid = $1)
             OR EXISTS (SELECT 1 FROM pg_catalog.pg_seclabel
                         WHERE classoid = 'pg_catalog.pg_class'::regclass AND objoid = $1)",
        &[st.pgt_relid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true);
    if has_extra_meta {
        ineligible!(
            "TARGET_EXTENDED_METADATA",
            "target has extended statistics, comments, or security labels".to_string()
        );
    }

    // Constraints: only PG18 NOT NULL ('n') constraints allowed
    let bad_constraint = select_opt_string(
        "SELECT conname::text || ' (' || contype::text || ')'
           FROM pg_catalog.pg_constraint
          WHERE conrelid = $1 AND contype <> 'n'
          ORDER BY conname
          LIMIT 1",
        &[st.pgt_relid.into()],
    )?;
    if let Some(con) = bad_constraint {
        ineligible!(
            "USER_CONSTRAINT",
            format!("unsupported constraint '{con}' on target")
        );
    }

    // Indexes: __pgt_row_id index + eligible non-unique, non-expression, non-partial, non-ANN B-trees
    let row_id_idx_name = format!("{}_row_id_idx", st.pgt_name);
    let mut has_row_id_idx = false;
    let mut cloned_user_indexes = Vec::new();
    type CatalogIndexRow = (
        pg_sys::Oid,
        String,
        String,
        bool,
        bool,
        bool,
        bool,
        bool,
        bool,
        bool,
        String,
    );
    let idx_rows: Vec<CatalogIndexRow> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT i.indexrelid,
                        c.relname::text,
                        am.amname::text,
                        i.indisunique,
                        i.indisprimary,
                        i.indisexclusion,
                        (i.indexprs IS NOT NULL),
                        (i.indpred IS NOT NULL),
                        (i.indisvalid AND i.indisready AND i.indislive),
                        EXISTS (
                            SELECT 1 FROM pgtrickle.pgt_ann_maintenance_claims ac
                             WHERE ac.pgt_id = $2
                        ),
                        pg_catalog.pg_get_indexdef(i.indexrelid)
                   FROM pg_catalog.pg_index i
                   JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                   JOIN pg_catalog.pg_am am ON am.oid = c.relam
                  WHERE i.indrelid = $1
                  ORDER BY i.indexrelid",
            None,
            &[st.pgt_relid.into(), st.pgt_id.into()],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push((
                row.get::<pg_sys::Oid>(1)?.unwrap_or(pg_sys::InvalidOid),
                row.get::<String>(2)?.unwrap_or_default(),
                row.get::<String>(3)?.unwrap_or_default(),
                row.get::<bool>(4)?.unwrap_or(true),
                row.get::<bool>(5)?.unwrap_or(true),
                row.get::<bool>(6)?.unwrap_or(true),
                row.get::<bool>(7)?.unwrap_or(true),
                row.get::<bool>(8)?.unwrap_or(true),
                row.get::<bool>(9)?.unwrap_or(false),
                row.get::<bool>(10)?.unwrap_or(false),
                row.get::<String>(11)?.unwrap_or_default(),
            ));
        }
        Ok(out)
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

    for (
        idx_oid,
        idx_name,
        amname,
        is_unique,
        is_primary,
        is_excl,
        has_expr,
        has_pred,
        is_live,
        has_ann_claims,
        idx_def,
    ) in idx_rows
    {
        if !is_live {
            ineligible!(
                "INVALID_INDEX",
                format!("index '{idx_name}' on target is invalid/not ready")
            );
        }
        if idx_name == row_id_idx_name {
            has_row_id_idx = true;
            continue;
        }
        if amname != "btree"
            || is_unique
            || is_primary
            || is_excl
            || has_expr
            || has_pred
            || has_ann_claims
        {
            ineligible!(
                "INELIGIBLE_INDEX",
                format!(
                    "user index '{idx_name}' (am={amname}, unique={is_unique}, expr={has_expr}, partial={has_pred}) is ineligible in Phase 2 shadow FULL"
                )
            );
        }
        cloned_user_indexes.push(ClonedUserIndex {
            live_index_oid: idx_oid,
            live_index_name: idx_name,
            index_def_sql: idx_def,
        });
    }
    if !has_row_id_idx {
        ineligible!(
            "MISSING_ROW_ID_INDEX",
            format!("expected row-id index '{row_id_idx_name}' missing on target")
        );
    }

    // External OID dependents
    let ext_dep = select_opt_string(
        "WITH target_class AS (
             SELECT c.oid AS relid, c.reltype, c.reltoastrelid, t.typarray
               FROM pg_catalog.pg_class c
               LEFT JOIN pg_catalog.pg_type t ON t.oid = c.reltype
              WHERE c.oid = $1
         ), internal_objs AS (
             SELECT relid AS objid FROM target_class
             UNION ALL SELECT reltype FROM target_class WHERE reltype <> 0
             UNION ALL SELECT typarray FROM target_class WHERE typarray IS NOT NULL AND typarray <> 0
             UNION ALL SELECT reltoastrelid FROM target_class WHERE reltoastrelid <> 0
             UNION ALL
             SELECT i.indexrelid FROM pg_catalog.pg_index i, target_class tc
              WHERE i.indrelid = tc.relid OR i.indrelid = tc.reltoastrelid
             UNION ALL SELECT con.oid FROM pg_catalog.pg_constraint con WHERE con.conrelid = $1
             UNION ALL SELECT ad.oid FROM pg_catalog.pg_attrdef ad WHERE ad.adrelid = $1
             UNION ALL SELECT tr.oid FROM pg_catalog.pg_trigger tr WHERE tr.tgrelid = $1
         )
         SELECT pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid)
           FROM pg_catalog.pg_depend d
          WHERE d.refobjid IN (
                    SELECT relid FROM target_class
                    UNION ALL SELECT reltype FROM target_class WHERE reltype <> 0
                    UNION ALL SELECT typarray FROM target_class WHERE typarray IS NOT NULL AND typarray <> 0
                )
            AND d.objid NOT IN (SELECT objid FROM internal_objs)
          LIMIT 1",
        &[st.pgt_relid.into()],
    )?;
    if let Some(desc) = ext_dep {
        ineligible!(
            "EXTERNAL_DEPENDENT",
            format!("external object depends on target OID: {desc}")
        );
    }

    // Authorization (read-only), user triggers, publications
    if let Err(e) = check_storage_authorization_is_replaceable(st) {
        ineligible!("AUTHORIZATION", e.to_string());
    }
    if crate::cdc::has_user_triggers(st.pgt_relid)? {
        ineligible!(
            "USER_TRIGGERS",
            "user triggers on stream table are ineligible in Phase 2 shadow FULL".to_string()
        );
    }
    if let Err(e) = check_storage_replacement_allowed_readonly(st) {
        ineligible!("PUBLICATION", e.to_string());
    }
    let pub_name = select_opt_string(
        "SELECT p.pubname::text
           FROM pg_catalog.pg_publication p
           JOIN pg_catalog.pg_class c ON c.oid = $1
          WHERE p.puballtables
             OR EXISTS (
                    SELECT 1 FROM pg_catalog.pg_publication_namespace pn
                     WHERE pn.pnpubid = p.oid AND pn.pnnspid = c.relnamespace
                )
             OR EXISTS (
                    SELECT 1 FROM pg_catalog.pg_publication_rel pr
                     WHERE pr.prpubid = p.oid AND pr.prrelid = c.oid
                )
          LIMIT 1",
        &[st.pgt_relid.into()],
    )?;
    if let Some(pub_name) = pub_name {
        ineligible!(
            "PUBLICATION",
            format!("target belongs to PostgreSQL logical publication '{pub_name}'")
        );
    }

    // Phase 3 propagates deferred ST consumers through the shadow diff.
    let has_non_st_consumers = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_output_delta_consumers
              WHERE pgt_id = $1 AND state <> 'DROPPED'
         ) OR EXISTS (
             SELECT 1 FROM pgtrickle.pgt_distance_subscriptions
              WHERE pgt_id = $1
         )",
        &[st.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true)
        || crate::api::outbox::get_outbox_table_name(st.pgt_id)?.is_some();
    let has_immediate_downstream = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_dependencies d
             JOIN pgtrickle.pgt_stream_tables downstream USING (pgt_id)
              WHERE d.source_relid = $1
                AND d.source_type = 'STREAM_TABLE'
                AND downstream.refresh_mode = 'IMMEDIATE'
         )",
        &[st.pgt_relid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true);
    if has_non_st_consumers || has_immediate_downstream {
        ineligible!(
            "DOWNSTREAM_CONSUMERS",
            "only deferred stream-table consumers are supported by shadow FULL".to_string()
        );
    }

    // Disk headroom budget (§6.5)
    let factor = crate::config::pg_trickle_shadow_min_disk_headroom_factor();
    if let Err((avail, req)) = check_disk_headroom(live_bytes, factor)? {
        ineligible!(
            "INSUFFICIENT_DISK_HEADROOM",
            format!(
                "available disk {avail} bytes is below required {req} bytes (live_bytes={live_bytes}, factor={factor})"
            )
        );
    }

    let storage_fingerprint = compute_storage_fingerprint(st.pgt_relid)?;
    let _ = quote_identifier(&st.pgt_name); // keep helper import clean
    let frozen_contract = FrozenExecutionContract {
        is_reinit: st.needs_reinit,
        defining_query: draft.defining_query,
        defining_query_hash: draft.defining_query_hash,
        has_keyless_source: draft.has_keyless_source,
        functions_used: draft.functions_used,
        function_hashes: draft.function_hashes,
        source_deps: deps
            .iter()
            .map(|d| FrozenSourceDep {
                source_relid: d.source_relid.to_u32(),
                source_type: d.source_type.clone(),
                columns_used: d.columns_used.clone(),
            })
            .collect(),
        view_oids: draft.view_oids,
        aux_columns: draft.aux_columns,
    };

    Ok(ShadowEligibility::Eligible(ShadowPreflightInfo {
        storage_fingerprint,
        frozen_sources,
        live_bytes,
        cloned_user_indexes,
        frozen_contract,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::parser::{Column, Expr};

    fn dummy_scan(name: &str) -> OpTree {
        OpTree::Scan {
            table_oid: 1,
            table_name: name.to_string(),
            schema: "public".to_string(),
            alias: name.to_string(),
            columns: vec![Column {
                name: "id".to_string(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec!["id".to_string()],
        }
    }

    #[test]
    fn test_phase2_query_shape_classifier() {
        let empty_ctes = CteRegistry::default();
        let scan = dummy_scan("t");
        assert!(is_phase2_shadow_eligible_tree(&scan, &empty_ctes).is_ok());

        let filtered = OpTree::Filter {
            predicate: Expr::Literal("true".to_string()),
            child: Box::new(scan.clone()),
        };
        let projected = OpTree::Project {
            expressions: vec![Expr::ColumnRef {
                table_alias: None,
                column_name: "id".to_string(),
            }],
            aliases: vec!["id".to_string()],
            child: Box::new(filtered),
        };
        let subq = OpTree::Subquery {
            alias: "s".to_string(),
            column_aliases: vec![],
            child: Box::new(projected.clone()),
        };
        let union_all = OpTree::UnionAll {
            children: vec![subq, dummy_scan("t2")],
        };
        assert!(is_phase2_shadow_eligible_tree(&union_all, &empty_ctes).is_ok());

        let distinct = OpTree::Distinct {
            child: Box::new(scan.clone()),
        };
        assert!(is_phase2_shadow_eligible_tree(&distinct, &empty_ctes).is_ok());

        let join = OpTree::InnerJoin {
            condition: Expr::Literal("true".to_string()),
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
        };
        assert!(is_phase2_shadow_eligible_tree(&join, &empty_ctes).is_ok());

        let left_join = OpTree::LeftJoin {
            condition: Expr::Literal("true".to_string()),
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
        };
        assert!(is_phase2_shadow_eligible_tree(&left_join, &empty_ctes).is_ok());

        let full_join = OpTree::FullJoin {
            condition: Expr::Literal("true".to_string()),
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
        };
        assert!(is_phase2_shadow_eligible_tree(&full_join, &empty_ctes).is_ok());

        let semi_join = OpTree::SemiJoin {
            condition: Expr::Literal("true".to_string()),
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
        };
        assert!(is_phase2_shadow_eligible_tree(&semi_join, &empty_ctes).is_ok());

        let anti_join = OpTree::AntiJoin {
            condition: Expr::Literal("true".to_string()),
            null_aware_keys: None,
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
        };
        assert!(is_phase2_shadow_eligible_tree(&anti_join, &empty_ctes).is_ok());

        let agg = OpTree::Aggregate {
            group_by: vec![],
            aggregates: vec![],
            child: Box::new(scan.clone()),
        };
        assert!(is_phase2_shadow_eligible_tree(&agg, &empty_ctes).is_ok());

        let mut non_empty_ctes = CteRegistry::default();
        non_empty_ctes.entries.push(("c".to_string(), scan.clone()));
        let cte_scan = OpTree::CteScan {
            cte_id: 0,
            cte_name: "c".to_string(),
            alias: "c".to_string(),
            columns: vec!["id".to_string()],
            cte_def_aliases: vec![],
            column_aliases: vec![],
            body: Some(Box::new(scan.clone())),
        };
        assert!(is_phase2_shadow_eligible_tree(&cte_scan, &non_empty_ctes).is_ok());

        let intersect = OpTree::Intersect {
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
            all: false,
        };
        assert!(is_phase2_shadow_eligible_tree(&intersect, &empty_ctes).is_err());

        let except = OpTree::Except {
            left: Box::new(scan.clone()),
            right: Box::new(dummy_scan("t2")),
            all: true,
        };
        assert!(is_phase2_shadow_eligible_tree(&except, &empty_ctes).is_err());

        let window = OpTree::Window {
            window_exprs: vec![],
            partition_by: vec![],
            pass_through: vec![],
            child: Box::new(scan.clone()),
        };
        assert!(is_phase2_shadow_eligible_tree(&window, &empty_ctes).is_err());

        let mut window_cte = CteRegistry::default();
        window_cte.entries.push(("w".to_string(), window.clone()));
        assert!(is_phase2_shadow_eligible_tree(&scan, &window_cte).is_err());
    }

    #[test]
    fn test_full_refresh_strategy_matrix() {
        use ShadowExecutionDecision::*;

        // Locked always runs locked FULL regardless of eligibility.
        assert_eq!(
            decide_full_refresh_execution(
                FullRefreshStrategy::Locked,
                ShadowFullFallback::Defer,
                false,
                100,
                1000,
                Some(("JOIN", "join"))
            ),
            LockedFull
        );

        // ShadowRequired never runs locked FULL.
        assert_eq!(
            decide_full_refresh_execution(
                FullRefreshStrategy::ShadowRequired,
                ShadowFullFallback::Locked,
                false,
                100,
                1000,
                None
            ),
            ShadowFull
        );
        assert!(matches!(
            decide_full_refresh_execution(
                FullRefreshStrategy::ShadowRequired,
                ShadowFullFallback::Locked,
                false,
                100,
                1000,
                Some(("EXTERNAL_DEPENDENT", "view"))
            ),
            Defer { code, .. } if code == "SHADOW_REQUIRED_INELIGIBLE_EXTERNAL_DEPENDENT"
        ));
        assert!(matches!(
            decide_full_refresh_execution(
                FullRefreshStrategy::ShadowRequired,
                ShadowFullFallback::Locked,
                true,
                100,
                1000,
                Some(("TX_BLOCK", "in tx"))
            ),
            Error { code, .. } if code == "SHADOW_REQUIRED_INELIGIBLE_TX_BLOCK"
        ));

        // ShadowPreferred respects shadow_full_fallback.
        assert_eq!(
            decide_full_refresh_execution(
                FullRefreshStrategy::ShadowPreferred,
                ShadowFullFallback::Locked,
                false,
                100,
                1000,
                Some(("JOIN", "join"))
            ),
            LockedFull
        );
        assert!(matches!(
            decide_full_refresh_execution(
                FullRefreshStrategy::ShadowPreferred,
                ShadowFullFallback::Defer,
                false,
                100,
                1000,
                Some(("JOIN", "join"))
            ),
            Defer { .. }
        ));

        // Auto uses shadow_full_min_bytes when eligible, fallback when ineligible.
        assert_eq!(
            decide_full_refresh_execution(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Defer,
                false,
                500,
                1000,
                None
            ),
            LockedFull
        );
        assert_eq!(
            decide_full_refresh_execution(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Defer,
                false,
                1000,
                1000,
                None
            ),
            ShadowFull
        );
        assert!(matches!(
            decide_full_refresh_execution(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Defer,
                false,
                5000,
                1000,
                Some(("PUBLICATION", "pub"))
            ),
            Defer { .. }
        ));
    }

    #[test]
    fn test_runtime_abort_fallback_matrix() {
        assert_eq!(
            decide_runtime_abort_fallback(
                FullRefreshStrategy::ShadowPreferred,
                ShadowFullFallback::Locked,
                true,
                false,
                "SHADOW_CUTOVER_TIMEOUT",
                "busy"
            ),
            ShadowAbortFallbackDecision::ReturnToDifferentialOrDefer
        );
        assert_eq!(
            decide_runtime_abort_fallback(
                FullRefreshStrategy::ShadowPreferred,
                ShadowFullFallback::Locked,
                false,
                false,
                "SHADOW_CUTOVER_TIMEOUT",
                "busy"
            ),
            ShadowAbortFallbackDecision::LockedFull
        );
        assert!(matches!(
            decide_runtime_abort_fallback(
                FullRefreshStrategy::ShadowRequired,
                ShadowFullFallback::Locked,
                false,
                false,
                "SHADOW_CUTOVER_TIMEOUT",
                "busy"
            ),
            ShadowAbortFallbackDecision::Defer { .. }
        ));
        assert!(matches!(
            decide_runtime_abort_fallback(
                FullRefreshStrategy::ShadowRequired,
                ShadowFullFallback::Locked,
                false,
                true,
                "SHADOW_CUTOVER_TIMEOUT",
                "busy"
            ),
            ShadowAbortFallbackDecision::Error { .. }
        ));
    }

    #[test]
    fn test_shadow_containment_decision_matrix() {
        assert!(!crate::config::shadow_full_execution_contained());

        // Locked strategy always permits ordinary FULL refresh.
        assert!(
            check_containment_decision(
                FullRefreshStrategy::Locked,
                ShadowFullFallback::Defer,
                false,
                100_000,
                0,
                true,
                false,
            )
            .is_ok()
        );

        // Unpopulated initial populate & needs_reinit always permit locked FULL.
        for strategy in [
            FullRefreshStrategy::ShadowRequired,
            FullRefreshStrategy::ShadowPreferred,
            FullRefreshStrategy::Auto,
        ] {
            assert!(
                check_containment_decision(
                    strategy,
                    ShadowFullFallback::Defer,
                    false,
                    100_000,
                    0,
                    false,
                    false,
                )
                .is_ok()
            );
            assert!(
                check_containment_decision(
                    strategy,
                    ShadowFullFallback::Defer,
                    true,
                    100_000,
                    0,
                    true,
                    true,
                )
                .is_ok()
            );
        }

        // ShadowRequired always fails closed on populated non-reinit STs.
        for fallback in [ShadowFullFallback::Defer, ShadowFullFallback::Locked] {
            for is_manual in [false, true] {
                let res = check_containment_decision(
                    FullRefreshStrategy::ShadowRequired,
                    fallback,
                    is_manual,
                    0,
                    64_000_000,
                    true,
                    false,
                );
                assert_eq!(res.unwrap_err().0, "SHADOW_FULL_CONTAINED");
            }
        }

        // ShadowPreferred respects fallback: Defer fails closed; Locked runs locked FULL.
        assert_eq!(
            check_containment_decision(
                FullRefreshStrategy::ShadowPreferred,
                ShadowFullFallback::Defer,
                false,
                0,
                64_000_000,
                true,
                false,
            )
            .unwrap_err()
            .0,
            "SHADOW_FULL_CONTAINED"
        );
        assert!(
            check_containment_decision(
                FullRefreshStrategy::ShadowPreferred,
                ShadowFullFallback::Locked,
                true,
                100_000,
                0,
                true,
                false,
            )
            .is_ok()
        );

        // Auto with Defer fails closed for manual or when live_bytes >= min_bytes,
        // and allows small scheduled locked FULL below min_bytes.
        assert!(
            check_containment_decision(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Defer,
                false,
                100,
                1000,
                true,
                false,
            )
            .is_ok()
        );
        assert_eq!(
            check_containment_decision(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Defer,
                false,
                1000,
                1000,
                true,
                false,
            )
            .unwrap_err()
            .0,
            "SHADOW_FULL_CONTAINED"
        );
        assert_eq!(
            check_containment_decision(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Defer,
                true,
                100,
                1000,
                true,
                false,
            )
            .unwrap_err()
            .0,
            "SHADOW_FULL_CONTAINED"
        );
        assert!(
            check_containment_decision(
                FullRefreshStrategy::Auto,
                ShadowFullFallback::Locked,
                true,
                100_000,
                0,
                true,
                false,
            )
            .is_ok()
        );
    }
}
