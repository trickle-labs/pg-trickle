//! Refresh executor — handles full, differential, and reinitialize refreshes.
//!
//! The executor is called by the scheduler for automated refreshes and by
//! `pgtrickle.refresh_stream_table()` for manual refreshes.
//!
//! ## Delta SQL Caching
//!
//! The differential refresh path caches the delta SQL template and MERGE
//! SQL template per `pgt_id` in thread-local storage. On subsequent
//! refreshes, the cached templates are resolved with actual frontier LSN
//! values — skipping SQL parsing, DVM differentiation, and MERGE SQL
//! string formatting. This eliminates ~45ms of overhead per refresh
//! (29.6ms planning + 15ms generate_delta).
//!
//! ## ARCH-1B: Module structure
//!
//! - [`orchestrator`] — RefreshAction, determine_refresh_action, adaptive cost model,
//!   execute_reinitialize_refresh
//! - [`codegen`]      — SQL template builders, MERGE SQL cache, planner hints,
//!   change-buffer cleanup, ST-to-ST delta capture
//! - [`merge`]        — execute_differential_refresh, execute_full_refresh,
//!   execute_topk_refresh, execute_no_data_refresh,
//!   partition-aware MERGE helpers
//! - [`phd1`]         — PH-D1 phantom-cleanup DELETE+INSERT strategy,
//!   cross-cycle phantom cleanup (EC01-2)

use crate::catalog::{RefreshRecord, StreamTableMeta};
use crate::error::PgTrickleError;
use pgrx::{Spi, prelude::TimestampWithTimeZone};
use std::cell::RefCell;

pub(crate) mod centroid_cost;
pub(crate) mod codegen;
pub(crate) mod delta_stage;
// Retain the historical SQL composer only as a test fixture, not an executor.
#[cfg(test)]
mod fused;
pub(crate) mod merge;
pub(crate) mod orchestrator;
pub(crate) mod phd1;
pub(crate) mod pipeline;
pub(crate) mod shadow_build;
pub(crate) mod shadow_catchup;
pub(crate) mod shadow_cutover;
pub(crate) mod shadow_eligibility;
pub(crate) mod shadow_lifecycle;
pub(crate) mod sql_fragments;
pub(crate) mod vectorized_agg;

// SCAL-2 (v0.30.0): Explicit re-export lists enforce module boundary discipline.
// Adding a new public symbol to a sub-module no longer silently promotes it;
// each export is intentional and visible at a glance.
// SCAL-2 (v0.30.0): Make the external public API explicit so that callers
// outside this crate see a well-defined surface.  Crate-internal access
// (including tests via `use super::*`) is preserved via `pub(crate) use *`
// globs; the named `pub use` lines promote specific items to fully public.
//
// Precedence: explicit `pub use` overrides the `pub(crate) use *` glob for
// the same name, giving those items public (not just crate) visibility.
pub(crate) use codegen::*;
pub(crate) use orchestrator::*;

// ── External public API surface ─────────────────────────────────────────
// Only items that are actually imported via the `crate::refresh::*` path
// (rather than the full `crate::refresh::codegen::*` path) need to appear here.
pub(crate) use codegen::DEEP_JOIN_SCAN_THRESHOLD;
pub use codegen::{
    clear_fallback_leaf_oids, flush_local_template_cache, flush_pending_cleanups_for_oids,
    get_fallback_leaf_oids, get_st_user_columns, invalidate_merge_cache, prewarm_merge_cache,
};
pub(crate) use merge::compute_amplification_ratio;
pub use merge::{
    execute_differential_refresh, execute_differential_refresh_with_tuning, execute_full_refresh,
    execute_no_data_refresh, execute_topk_refresh, poll_foreign_table_sources_for_st,
    post_full_refresh_cleanup,
};
pub use orchestrator::{
    RefreshAction, determine_refresh_action, execute_reinitialize_refresh, validate_topk_metadata,
};

/// Policy carried by a graph refresh while it executes its members.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FullPolicy {
    Allow,
    Error,
}

/// State shared by every refresh operation in one caller transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RefreshContext {
    pub(crate) safe_bound: Option<String>,
    pub(crate) full_policy: FullPolicy,
    pub(crate) graph_refresh_id: Option<i64>,
    pub(crate) graph_sources_locked: bool,
    pub(crate) source_boundary_digest: Option<Vec<u8>>,
    pub(crate) retention_catchup: bool,
    pub(crate) retention_partition_key: Option<(i64, String)>,
}

impl RefreshContext {
    pub(crate) fn manual() -> Self {
        Self {
            safe_bound: None,
            full_policy: FullPolicy::Allow,
            graph_refresh_id: None,
            graph_sources_locked: false,
            source_boundary_digest: None,
            retention_catchup: false,
            retention_partition_key: None,
        }
    }

    pub(crate) fn graph(safe_bound: &str, full_policy: FullPolicy) -> Self {
        Self {
            safe_bound: Some(safe_bound.to_string()),
            full_policy,
            graph_refresh_id: None,
            graph_sources_locked: false,
            source_boundary_digest: None,
            retention_catchup: false,
            retention_partition_key: None,
        }
    }

    pub(crate) fn retention(safe_bound: &str, partition_key: Option<(i64, String)>) -> Self {
        Self {
            retention_catchup: true,
            retention_partition_key: partition_key,
            ..Self::graph(safe_bound, FullPolicy::Error)
        }
    }

    pub(crate) fn graph_result(
        safe_bound: &str,
        full_policy: FullPolicy,
        graph_refresh_id: i64,
        graph_sources_locked: bool,
        source_boundary_digest: Vec<u8>,
    ) -> Self {
        Self {
            safe_bound: Some(safe_bound.to_string()),
            full_policy,
            graph_refresh_id: Some(graph_refresh_id),
            graph_sources_locked,
            source_boundary_digest: Some(source_boundary_digest),
            retention_catchup: false,
            retention_partition_key: None,
        }
    }
}

thread_local! {
    static ACTIVE_CONTEXT: RefCell<Option<RefreshContext>> = const { RefCell::new(None) };
}

struct ContextRestoreGuard(Option<RefreshContext>);

impl Drop for ContextRestoreGuard {
    fn drop(&mut self) {
        ACTIVE_CONTEXT.with(|context| context.replace(self.0.take()));
    }
}

/// Run a refresh inside a transaction-scoped context and restore the previous
/// context on both ordinary and unwinding exits.
pub(crate) fn with_refresh_context<T>(
    context: RefreshContext,
    refresh: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    let previous = ACTIVE_CONTEXT.with(|value| value.replace(Some(context)));
    let _restore = ContextRestoreGuard(previous);
    refresh()
}

pub(crate) fn current_safe_bound() -> Option<String> {
    ACTIVE_CONTEXT.with(|context| {
        context
            .borrow()
            .as_ref()
            .and_then(|context| context.safe_bound.clone())
    })
}

pub(crate) fn current_full_policy() -> FullPolicy {
    ACTIVE_CONTEXT.with(|context| {
        context
            .borrow()
            .as_ref()
            .map_or(FullPolicy::Allow, |context| context.full_policy)
    })
}

pub(crate) fn is_retention_catchup() -> bool {
    ACTIVE_CONTEXT.with(|context| {
        context
            .borrow()
            .as_ref()
            .is_some_and(|c| c.retention_catchup)
    })
}

pub(crate) fn retention_partition_key(pgt_id: i64) -> Option<String> {
    ACTIVE_CONTEXT.with(|context| {
        context.borrow().as_ref().and_then(|c| {
            c.retention_partition_key
                .as_ref()
                .and_then(|(id, key)| (*id == pgt_id).then(|| key.clone()))
        })
    })
}

pub(crate) fn current_graph_refresh_id() -> Option<i64> {
    ACTIVE_CONTEXT.with(|context| context.borrow().as_ref().and_then(|c| c.graph_refresh_id))
}

/// True when every graph source is locked across the shared refresh cut.
pub(crate) fn current_graph_sources_locked() -> bool {
    ACTIVE_CONTEXT.with(|context| {
        context
            .borrow()
            .as_ref()
            .is_some_and(|c| c.graph_refresh_id.is_some() && c.graph_sources_locked)
    })
}

pub(crate) fn current_source_boundary_digest() -> Option<Vec<u8>> {
    ACTIVE_CONTEXT.with(|context| {
        context
            .borrow()
            .as_ref()
            .and_then(|c| c.source_boundary_digest.clone())
    })
}

pub(crate) fn current_initiated_by() -> Option<&'static str> {
    current_graph_refresh_id().map(|_| "EXTERNAL_GRAPH")
}

/// Reject a whole-query FULL transition when the active graph forbids it.
pub(crate) fn ensure_full_policy(
    st: &StreamTableMeta,
    transition: &str,
) -> Result<(), PgTrickleError> {
    crate::dvm::retention::ensure_history_reconstructible(st.pgt_id)?;
    ensure_scoped_full_policy(st, transition)
}

/// Permit a protected FULL replacement only when the caller separately proves
/// which groups can be reconstructed without touching sealed history.
pub(crate) fn ensure_scoped_full_policy(
    st: &StreamTableMeta,
    transition: &str,
) -> Result<(), PgTrickleError> {
    if current_full_policy() == FullPolicy::Error {
        return Err(PgTrickleError::IntegrationError {
            code: "PGT_EXT_FULL_POLICY",
            detail: format!(
                "{}.{}, {} requires a whole-query FULL refresh",
                st.pgt_schema, st.pgt_name, transition
            ),
        });
    }
    Ok(())
}

/// Run definition-derived SQL with the stream storage owner's role, stored
/// search path, and RLS policy. Privileged callers resume their original
/// identity before refresh metadata or private CDC state is finalized.
pub(crate) fn with_stream_owner<T>(
    st: &StreamTableMeta,
    f: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    let context = crate::api::security_context::stream_execution_context(st)?;
    crate::api::security_context::with_stream_owner_context(&context, f)
}

pub(crate) fn stream_owner_name(st: &StreamTableMeta) -> Result<String, PgTrickleError> {
    let context = crate::api::security_context::stream_execution_context(st)?;
    Spi::get_one_with_args::<String>(
        "SELECT rolname::text FROM pg_catalog.pg_roles WHERE oid = $1",
        &[context.owner_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::InternalError(format!(
            "stream owner OID {} is missing",
            context.owner_oid.to_u32()
        ))
    })
}

#[derive(Clone)]
pub(crate) struct UserTriggerState {
    name: String,
    enabled: String,
}

/// Disable enabled application triggers during a FULL replacement, leaving
/// pg_trickle's IVM triggers active and preserving each trigger's mode.
pub(crate) fn disable_user_triggers(
    st: &StreamTableMeta,
) -> Result<Vec<UserTriggerState>, PgTrickleError> {
    with_stream_owner(st, || {
        let table = format!(
            "{}.{}",
            crate::sql_builder::ident(&st.pgt_schema),
            crate::sql_builder::ident(&st.pgt_name),
        );
        // nosemgrep: rust.spi.run.dynamic-format — table is built with quote_ident from catalog identifiers.
        Spi::run(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
            .map_err(|e| PgTrickleError::SpiError(format!("Could not lock {table}: {e}")))?;

        let triggers = Spi::connect(|client| {
            let query = format!(
                "SELECT tr.tgname::text, tr.tgenabled::text \
                 FROM pg_catalog.pg_trigger tr \
                 WHERE tr.tgrelid = $1::oid AND NOT tr.tgisinternal \
                   AND NOT EXISTS ( \
                     SELECT 1 \
                     FROM pg_catalog.pg_proc fn \
                     JOIN pg_catalog.pg_namespace ns ON ns.oid = fn.pronamespace \
                     WHERE fn.oid = tr.tgfoid \
                       AND ns.nspname = 'pgtrickle' \
                       AND fn.proname::text ~ '{}' \
                   ) \
                 ORDER BY tr.tgname",
                crate::ivm::IVM_TRIGGER_FUNCTION_PATTERN,
            );
            let rows = client.select(&query, None, &[st.pgt_relid.into()])?;
            rows.map(|row| {
                Ok(UserTriggerState {
                    name: row.get::<String>(1)?.unwrap_or_default(),
                    enabled: row.get::<String>(2)?.unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>, pgrx::spi::SpiError>>()
        })
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        for trigger in triggers.iter().filter(|trigger| trigger.enabled != "D") {
            let trigger_name = crate::sql_builder::ident(&trigger.name);
            // nosemgrep: rust.spi.run.dynamic-format — table and trigger_name are built with quote_ident from catalog identifiers.
            Spi::run(&format!(
                "ALTER TABLE {table} DISABLE TRIGGER {trigger_name}"
            ))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Could not disable trigger {} on {table}: {e}",
                    trigger.name
                ))
            })?;
        }
        Ok(triggers)
    })
}

/// Restore application-trigger states saved by [`disable_user_triggers`].
pub(crate) fn restore_user_triggers(
    st: &StreamTableMeta,
    triggers: &[UserTriggerState],
) -> Result<(), PgTrickleError> {
    with_stream_owner(st, || {
        let table = format!(
            "{}.{}",
            crate::sql_builder::ident(&st.pgt_schema),
            crate::sql_builder::ident(&st.pgt_name),
        );
        for trigger in triggers.iter().filter(|trigger| trigger.enabled != "D") {
            let trigger_name = crate::sql_builder::ident(&trigger.name);
            let mode = match trigger.enabled.as_str() {
                "O" => "",
                "R" => "REPLICA ",
                "A" => "ALWAYS ",
                other => {
                    return Err(PgTrickleError::InternalError(format!(
                        "Unexpected enabled state {other:?} for trigger {} on {table}",
                        trigger.name
                    )));
                }
            };
            // nosemgrep: rust.spi.run.dynamic-format — identifiers are quote_ident-escaped and mode is a fixed enum value.
            Spi::run(&format!(
                "ALTER TABLE {table} ENABLE {mode}TRIGGER {trigger_name}"
            ))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Could not restore trigger {} on {table}: {e}",
                    trigger.name
                ))
            })?;
        }
        Ok(())
    })
}

pub(crate) fn source_visibility_key(
    source_oid: pgrx::pg_sys::Oid,
) -> Result<(String, Vec<String>), PgTrickleError> {
    let source_table = Spi::get_one_with_args::<String>(
        "SELECT format('%I.%I', n.nspname, c.relname) \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::NotFound(format!("source relation with OID {}", source_oid.to_u32()))
    })?;
    let columns = if StreamTableMeta::pgt_id_for_relid(source_oid).is_some() {
        crate::cdc::resolve_st_output_columns(source_oid)?
    } else {
        let pk_columns = crate::cdc::resolve_pk_columns(source_oid)?;
        if pk_columns.is_empty() {
            // Keyless trigger and polling CDC hashes every source column.
            // Visibility checks must use the identical key, even when the
            // stream definition references only a subset of those columns.
            crate::cdc::resolve_source_column_defs(source_oid)?
        } else {
            pk_columns
                .into_iter()
                .map(|column| (column, String::new()))
                .collect()
        }
    }
    .into_iter()
    .map(|(column, _)| column)
    .collect();
    Ok((source_table, columns))
}

/// ON COMMIT DROP cannot invalidate catalog misses for rows that never
/// existed. Evict those keys locally after the last use of a scratch table.
fn forget_scratch_cache_entries(table: &str) {
    use pgrx::pg_sys;

    let Ok(relation) = pgrx::PgRelation::open_with_name_and_share_lock(table) else {
        return;
    };
    if !relation.is_table() {
        return;
    }

    // The planner looks up column statistics even for a fresh accumulator
    // or when analyze_before_delta is off. Scratch tables have no children.
    let cache = pg_sys::SysCacheIdentifier::STATRELATTINH as i32;
    for attnum in 1..=relation.tuple_desc().len() {
        // SAFETY: PG18 keys are (starelid oid, staattnum int2, stainherit bool).
        // The locked table descriptor bounds the one-based attribute number.
        unsafe {
            let hash = pg_sys::GetSysCacheHashValue(
                cache,
                pg_sys::Datum::from(relation.oid()),
                pg_sys::Datum::from(attnum as i16),
                pg_sys::Datum::from(false),
                pg_sys::Datum::from(0usize),
            );
            pg_sys::SysCacheInvalidate(cache, hash);
        }
    }

    // PostgreSQL checks the TOAST name for collisions but creates no row type.
    // SAFETY: The locked scratch relation owns rd_rel. Its TOAST table is
    // private to this backend. get_rel_name returns a palloc'd C string,
    // valid through hashing the PG18 (typname name, typnamespace oid) key.
    unsafe {
        let toast = (*relation.rd_rel).reltoastrelid;
        if toast == pg_sys::InvalidOid {
            return;
        }
        let namespace = pg_sys::get_rel_namespace(toast);
        if !pg_sys::isTempToastNamespace(namespace) {
            return;
        }
        let name = pg_sys::get_rel_name(toast);
        if name.is_null() {
            return;
        }
        let cache = pg_sys::SysCacheIdentifier::TYPENAMENSP as i32;
        let hash = pg_sys::GetSysCacheHashValue(
            cache,
            pg_sys::Datum::from(name),
            pg_sys::Datum::from(namespace),
            pg_sys::Datum::from(0usize),
            pg_sys::Datum::from(0usize),
        );
        pg_sys::pfree(name.cast());
        pg_sys::SysCacheInvalidate(cache, hash);
    }
}

/// Create a `pg_temp`-qualified scratch table and return its qualified name
/// for callers to use in later SQL.
///
/// `basename` is a raw, unquoted internal identifier (e.g.
/// `"__pgt_delta_42"`) — this function is the only place that qualifies it
/// with `pg_temp` and quotes it, so an unqualified bare name can never
/// resolve to a same-named permanent relation on the search path (e.g. one
/// planted in `public` ahead of a `SECURITY DEFINER` trigger call).
///
/// Runs under whichever identity the caller is currently running as. When
/// `select_sql` is definition-derived (may reference owner-schema
/// functions, operators, casts, or relations that only resolve correctly
/// under the owner's stored `search_path`), the caller must wrap this call
/// in [`with_stream_owner`] itself — Postgres performs full parse analysis
/// for `WITH NO DATA` even though it skips rewrite/execution, so name
/// resolution during the `CREATE` must match the identity that later reads
/// the same SQL text. When `select_sql` only references the stream table's
/// own fully-qualified storage relation (no ambiguous unqualified names),
/// callers that need the table readable by privileged bookkeeping code
/// afterward (e.g. downstream-diff capture) should call this un-wrapped, as
/// before — the unconditional `GRANT` below still lets owner-context code
/// read/write it too.
pub(crate) fn prepare_owner_temp_table(
    st: &StreamTableMeta,
    basename: &str,
    select_sql: &str,
) -> Result<String, PgTrickleError> {
    let table = format!("pg_temp.{}", crate::sql_builder::ident(basename));
    Spi::run(&format!("DROP TABLE IF EXISTS {table}")) // nosemgrep: rust.spi.run.dynamic-format — table is pg_temp-qualified and quoted by this function.
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    // nosemgrep: rust.spi.run.dynamic-format — table is pg_temp-qualified and quoted by this function; select_sql is generated internally.
    Spi::run(&format!(
        "CREATE TEMP TABLE {table} ON COMMIT DROP AS {select_sql} WITH NO DATA"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let owner = crate::sql_builder::ident(&stream_owner_name(st)?);
    // nosemgrep: rust.spi.run.dynamic-format — table and owner are quoted identifiers.
    Spi::run(&format!(
        "GRANT SELECT, INSERT, TRUNCATE, MAINTAIN ON TABLE {table} TO {owner}"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Ok(table)
}

/// Drop a scratch table previously created by [`prepare_owner_temp_table`].
/// `basename` must be the same raw basename passed to that call — this
/// function re-derives the identical `pg_temp`-qualified name and drops it
/// under the owner's identity, since the owner is what created (and thus
/// owns) it.
pub(crate) fn drop_owner_temp_table(st: &StreamTableMeta, basename: &str) {
    let table = format!("pg_temp.{}", crate::sql_builder::ident(basename));
    let _ = with_stream_owner(st, || {
        Spi::run(&format!("DROP TABLE IF EXISTS {table}")) // nosemgrep: rust.spi.run.dynamic-format — table is pg_temp-qualified and quoted by this function.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    });
}
// phd1: cross-cycle phantom cleanup (CORR-1, deferred — see merge.rs).

/// Stable machine-readable causes for refresh strategy selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshReasonCode {
    FirstRefresh,
    ConfiguredFull,
    AutoQueryFullOnly,
    DeltaRatioExceeded,
    CostModelPreferredFull,
    CorrelatedSubqueryDeltaQuadratic,
    CaseInListDvmDriftFullFallback,
    RegexComplexityClassifierUncertain,
    SourceTruncated,
    SchemaChanged,
    FunctionChanged,
    RowIdentityUpgrade,
    CdcStateRecovery,
    FrontierMissing,
    ForceFullRefresh,
    BufferRowLimitExceeded,
    JoinLimitExceeded,
    AggregateSaturation,
    DeltaEstimateExceeded,
    WorkMemCapExceeded,
    TempSpillThresholdExceeded,
    RecursiveCteRecompute,
    SccFixpointRecompute,
    TopKRecompute,
    ManualImmediateRebuild,
    StreamTableSourceManualRebuild,
    WindowMetadataUnresolved,
    WindowUnsupportedFunction,
    WindowUnsupportedFrame,
    WindowUnsupportedArgument,
    WindowUnsupportedType,
    WindowNoStableIdentity,
    WindowStateInitializationRequired,
    WindowStateMismatch,
    WindowStateBudgetExceeded,
    WindowOffsetExceedsBudget,
    WindowNthIndexExceedsBudget,
    WindowNonInvertibleDelete,
    WindowIncrementalUnimplemented,
    WindowRecomputeCheaper,
    WindowImmediateRecompute,
}

impl RefreshReasonCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FirstRefresh => "FIRST_REFRESH",
            Self::ConfiguredFull => "CONFIGURED_FULL",
            Self::AutoQueryFullOnly => "AUTO_QUERY_FULL_ONLY",
            Self::DeltaRatioExceeded => "DELTA_RATIO_EXCEEDED",
            Self::CostModelPreferredFull => "COST_MODEL_PREFERRED_FULL",
            Self::CorrelatedSubqueryDeltaQuadratic => "CORRELATED_SUBQUERY_DELTA_QUADRATIC",
            Self::CaseInListDvmDriftFullFallback => "CASE_IN_LIST_DVM_DRIFT_FULL_FALLBACK",
            Self::RegexComplexityClassifierUncertain => "REGEX_COMPLEXITY_CLASSIFIER_UNCERTAIN",
            Self::SourceTruncated => "SOURCE_TRUNCATED",
            Self::SchemaChanged => "SCHEMA_CHANGED",
            Self::FunctionChanged => "FUNCTION_CHANGED",
            Self::RowIdentityUpgrade => "ROW_IDENTITY_UPGRADE",
            Self::CdcStateRecovery => "CDC_STATE_RECOVERY",
            Self::FrontierMissing => "FRONTIER_MISSING",
            Self::ForceFullRefresh => "FORCE_FULL_REFRESH",
            Self::BufferRowLimitExceeded => "BUFFER_ROW_LIMIT_EXCEEDED",
            Self::JoinLimitExceeded => "JOIN_LIMIT_EXCEEDED",
            Self::AggregateSaturation => "AGGREGATE_SATURATION",
            Self::DeltaEstimateExceeded => "DELTA_ESTIMATE_EXCEEDED",
            Self::WorkMemCapExceeded => "WORK_MEM_CAP_EXCEEDED",
            Self::TempSpillThresholdExceeded => "TEMP_SPILL_THRESHOLD_EXCEEDED",
            Self::RecursiveCteRecompute => "RECURSIVE_CTE_RECOMPUTE",
            Self::SccFixpointRecompute => "SCC_FIXPOINT_RECOMPUTE",
            Self::TopKRecompute => "TOP_K_RECOMPUTE",
            Self::ManualImmediateRebuild => "MANUAL_IMMEDIATE_REBUILD",
            Self::StreamTableSourceManualRebuild => "STREAM_TABLE_SOURCE_MANUAL_REBUILD",
            Self::WindowMetadataUnresolved => "WINDOW_METADATA_UNRESOLVED",
            Self::WindowUnsupportedFunction => "WINDOW_UNSUPPORTED_FUNCTION",
            Self::WindowUnsupportedFrame => "WINDOW_UNSUPPORTED_FRAME",
            Self::WindowUnsupportedArgument => "WINDOW_UNSUPPORTED_ARGUMENT",
            Self::WindowUnsupportedType => "WINDOW_UNSUPPORTED_TYPE",
            Self::WindowNoStableIdentity => "WINDOW_NO_STABLE_IDENTITY",
            Self::WindowStateInitializationRequired => "WINDOW_STATE_INITIALIZATION_REQUIRED",
            Self::WindowStateMismatch => "WINDOW_STATE_MISMATCH",
            Self::WindowStateBudgetExceeded => "WINDOW_STATE_BUDGET_EXCEEDED",
            Self::WindowOffsetExceedsBudget => "WINDOW_OFFSET_EXCEEDS_BUDGET",
            Self::WindowNthIndexExceedsBudget => "WINDOW_NTH_INDEX_EXCEEDS_BUDGET",
            Self::WindowNonInvertibleDelete => "WINDOW_NON_INVERTIBLE_DELETE",
            Self::WindowIncrementalUnimplemented => "WINDOW_INCREMENTAL_UNIMPLEMENTED",
            Self::WindowRecomputeCheaper => "WINDOW_RECOMPUTE_CHEAPER",
            Self::WindowImmediateRecompute => "WINDOW_IMMEDIATE_RECOMPUTE",
        }
    }

    pub fn from_str(code: &str) -> Option<Self> {
        Some(match code {
            "FIRST_REFRESH" => Self::FirstRefresh,
            "CONFIGURED_FULL" => Self::ConfiguredFull,
            "AUTO_QUERY_FULL_ONLY" => Self::AutoQueryFullOnly,
            "DELTA_RATIO_EXCEEDED" => Self::DeltaRatioExceeded,
            "COST_MODEL_PREFERRED_FULL" => Self::CostModelPreferredFull,
            "CORRELATED_SUBQUERY_DELTA_QUADRATIC" => Self::CorrelatedSubqueryDeltaQuadratic,
            "CASE_IN_LIST_DVM_DRIFT_FULL_FALLBACK" => Self::CaseInListDvmDriftFullFallback,
            "REGEX_COMPLEXITY_CLASSIFIER_UNCERTAIN" => Self::RegexComplexityClassifierUncertain,
            "SOURCE_TRUNCATED" => Self::SourceTruncated,
            "SCHEMA_CHANGED" => Self::SchemaChanged,
            "FUNCTION_CHANGED" => Self::FunctionChanged,
            "ROW_IDENTITY_UPGRADE" => Self::RowIdentityUpgrade,
            "CDC_STATE_RECOVERY" => Self::CdcStateRecovery,
            "FRONTIER_MISSING" => Self::FrontierMissing,
            "FORCE_FULL_REFRESH" => Self::ForceFullRefresh,
            "BUFFER_ROW_LIMIT_EXCEEDED" => Self::BufferRowLimitExceeded,
            "JOIN_LIMIT_EXCEEDED" => Self::JoinLimitExceeded,
            "AGGREGATE_SATURATION" => Self::AggregateSaturation,
            "DELTA_ESTIMATE_EXCEEDED" => Self::DeltaEstimateExceeded,
            "WORK_MEM_CAP_EXCEEDED" => Self::WorkMemCapExceeded,
            "TEMP_SPILL_THRESHOLD_EXCEEDED" => Self::TempSpillThresholdExceeded,
            "RECURSIVE_CTE_RECOMPUTE" => Self::RecursiveCteRecompute,
            "SCC_FIXPOINT_RECOMPUTE" => Self::SccFixpointRecompute,
            "TOP_K_RECOMPUTE" => Self::TopKRecompute,
            "MANUAL_IMMEDIATE_REBUILD" => Self::ManualImmediateRebuild,
            "STREAM_TABLE_SOURCE_MANUAL_REBUILD" => Self::StreamTableSourceManualRebuild,
            "WINDOW_METADATA_UNRESOLVED" => Self::WindowMetadataUnresolved,
            "WINDOW_UNSUPPORTED_FUNCTION" => Self::WindowUnsupportedFunction,
            "WINDOW_UNSUPPORTED_FRAME" => Self::WindowUnsupportedFrame,
            "WINDOW_UNSUPPORTED_ARGUMENT" => Self::WindowUnsupportedArgument,
            "WINDOW_UNSUPPORTED_TYPE" => Self::WindowUnsupportedType,
            "WINDOW_NO_STABLE_IDENTITY" => Self::WindowNoStableIdentity,
            "WINDOW_STATE_INITIALIZATION_REQUIRED" => Self::WindowStateInitializationRequired,
            "WINDOW_STATE_MISMATCH" => Self::WindowStateMismatch,
            "WINDOW_STATE_BUDGET_EXCEEDED" => Self::WindowStateBudgetExceeded,
            "WINDOW_OFFSET_EXCEEDS_BUDGET" => Self::WindowOffsetExceedsBudget,
            "WINDOW_NTH_INDEX_EXCEEDS_BUDGET" => Self::WindowNthIndexExceedsBudget,
            "WINDOW_NON_INVERTIBLE_DELETE" => Self::WindowNonInvertibleDelete,
            "WINDOW_INCREMENTAL_UNIMPLEMENTED" => Self::WindowIncrementalUnimplemented,
            "WINDOW_RECOMPUTE_CHEAPER" => Self::WindowRecomputeCheaper,
            "WINDOW_IMMEDIATE_RECOMPUTE" => Self::WindowImmediateRecompute,
            _ => return None,
        })
    }

    /// Priority for competing window fallback reasons. Lower values win.
    pub const fn window_priority(self) -> Option<u8> {
        match self {
            Self::WindowStateMismatch | Self::WindowStateInitializationRequired => Some(0),
            Self::WindowMetadataUnresolved
            | Self::WindowUnsupportedFunction
            | Self::WindowUnsupportedFrame
            | Self::WindowUnsupportedArgument
            | Self::WindowUnsupportedType
            | Self::WindowNoStableIdentity => Some(1),
            Self::WindowStateBudgetExceeded
            | Self::WindowOffsetExceedsBudget
            | Self::WindowNthIndexExceedsBudget => Some(2),
            Self::WindowNonInvertibleDelete => Some(3),
            Self::WindowIncrementalUnimplemented | Self::WindowRecomputeCheaper => Some(4),
            Self::WindowImmediateRecompute => Some(5),
            _ => None,
        }
    }

    /// Select the deterministic primary code for a refresh with several
    /// window fallback reasons.
    pub fn highest_priority_window(codes: impl IntoIterator<Item = Self>) -> Option<Self> {
        codes
            .into_iter()
            .filter(|code| code.window_priority().is_some())
            .min_by(|left, right| {
                left.window_priority()
                    .cmp(&right.window_priority())
                    .then_with(|| left.as_str().cmp(right.as_str()))
            })
    }
}

impl serde::Serialize for RefreshReasonCode {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for RefreshReasonCode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let code = <String as serde::Deserialize>::deserialize(deserializer)?;
        Self::from_str(&code)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown refresh reason code {code}")))
    }
}

/// Backward-compatible name for callers that only produce FULL reasons.
pub type FullRefreshReasonCode = RefreshReasonCode;

/// Actual strategy used by a window refresh interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowExecutionStrategy {
    Incremental,
    PartitionRecompute,
    Mixed,
    ImmediateRecompute,
}

/// Aggregate occurrence of one window fallback reason. Partition keys are
/// deliberately omitted from durable history.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WindowRefreshReasonOccurrence {
    pub node_ordinal: u32,
    pub function_ordinal: Option<u32>,
    pub partition_count: u64,
    pub reason: RefreshReasonCode,
}

/// Deterministic JSON stored in `refresh_reason_detail` for window execution.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WindowRefreshReasonDetail {
    pub strategy: WindowExecutionStrategy,
    pub estimated_emitted_rows: Option<u64>,
    pub crossover_evidence: Option<serde_json::Value>,
    pub reasons: Vec<WindowRefreshReasonOccurrence>,
}

impl WindowRefreshReasonDetail {
    fn normalize(&mut self) {
        self.reasons.sort_by(|left, right| {
            (
                left.node_ordinal,
                left.function_ordinal,
                left.reason.as_str(),
                left.partition_count,
            )
                .cmp(&(
                    right.node_ordinal,
                    right.function_ordinal,
                    right.reason.as_str(),
                    right.partition_count,
                ))
        });
    }
}

/// A typed, durable refresh reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshReason {
    pub code: RefreshReasonCode,
    pub detail: String,
}

impl RefreshReason {
    pub fn new(code: RefreshReasonCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }

    pub fn from_catalog(code: Option<String>, detail: Option<String>) -> Option<Self> {
        Some(Self::new(
            RefreshReasonCode::from_str(code.as_deref()?)?,
            detail.unwrap_or_default(),
        ))
    }

    /// Build the primary window reason and deterministic detail document.
    /// An incremental interval with no fallback occurrences returns `None`.
    pub fn from_window_detail(
        mut detail: WindowRefreshReasonDetail,
    ) -> Result<Option<Self>, serde_json::Error> {
        detail.normalize();
        let Some(code) = RefreshReasonCode::highest_priority_window(
            detail.reasons.iter().map(|occurrence| occurrence.reason),
        ) else {
            return Ok(None);
        };
        Ok(Some(Self::new(code, serde_json::to_string(&detail)?)))
    }

    fn from_window_plan(
        plan: &crate::dvm::parser::WindowStrategyPlan,
    ) -> Result<Option<Self>, PgTrickleError> {
        Self::from_window_plan_for_mode(plan, false)
    }

    /// Describe the retained IMMEDIATE window recomputation path without
    /// claiming that any state-backed algorithm ran.
    pub(crate) fn from_immediate_window_plan(
        plan: &crate::dvm::parser::WindowStrategyPlan,
    ) -> Result<Option<Self>, PgTrickleError> {
        Self::from_window_plan_for_mode(plan, true)
    }

    fn from_window_plan_for_mode(
        plan: &crate::dvm::parser::WindowStrategyPlan,
        immediate: bool,
    ) -> Result<Option<Self>, PgTrickleError> {
        let mut has_incremental = false;
        let mut reasons = Vec::new();
        for node in &plan.nodes {
            for function in &node.functions {
                let Some(code) = planned_window_fallback_code(
                    function.runtime_enabled,
                    function.fallback_reason.as_deref(),
                    immediate,
                ) else {
                    has_incremental = true;
                    continue;
                };
                reasons.push(WindowRefreshReasonOccurrence {
                    node_ordinal: node.node_ordinal,
                    function_ordinal: Some(function.function_ordinal),
                    partition_count: 0,
                    reason: code,
                });
            }
        }
        let strategy = if immediate {
            WindowExecutionStrategy::ImmediateRecompute
        } else if has_incremental {
            WindowExecutionStrategy::Mixed
        } else {
            WindowExecutionStrategy::PartitionRecompute
        };
        Self::from_window_detail(WindowRefreshReasonDetail {
            strategy,
            estimated_emitted_rows: None,
            crossover_evidence: None,
            reasons,
        })
        .map_err(|error| PgTrickleError::InternalError(error.to_string()))
    }

    pub fn for_action(action: RefreshAction, first_refresh: bool) -> Option<Self> {
        match action {
            RefreshAction::Full | RefreshAction::Reinitialize if first_refresh => Some(Self::new(
                RefreshReasonCode::FirstRefresh,
                "The stream table has not been populated yet.",
            )),
            RefreshAction::Full => Some(Self::new(
                RefreshReasonCode::ConfiguredFull,
                "FULL refresh was selected by the configured refresh mode.",
            )),
            RefreshAction::Reinitialize => Some(Self::new(
                RefreshReasonCode::SchemaChanged,
                "A rebuild was requested because the stored stream-table definition changed.",
            )),
            _ => None,
        }
    }
}

fn planned_window_fallback_code(
    runtime_enabled: bool,
    fallback_reason: Option<&str>,
    immediate: bool,
) -> Option<RefreshReasonCode> {
    if runtime_enabled && fallback_reason.is_none() {
        return immediate.then_some(RefreshReasonCode::WindowImmediateRecompute);
    }
    let code = fallback_reason
        .and_then(RefreshReasonCode::from_str)
        .unwrap_or(RefreshReasonCode::WindowMetadataUnresolved);
    Some(
        if immediate && code == RefreshReasonCode::WindowRecomputeCheaper {
            RefreshReasonCode::WindowImmediateRecompute
        } else {
            code
        },
    )
}

/// Backward-compatible name retained for existing FULL-refresh callers and
/// catalog APIs. New code should use [`RefreshReason`].
pub type FullRefreshReason = RefreshReason;

/// The durable result of a refresh executor before catalog finalization.
///
/// Executors are allowed to mutate only the target and CDC buffers.  Callers
/// pass this record to [`finalize_success`] so frontier, metadata, history,
/// and notifications are committed as one unit.
#[derive(Debug, Clone)]
pub struct RefreshExecution {
    pub requested_action: RefreshAction,
    pub effective_mode: &'static str,
    pub merge_strategy: &'static str,
    pub cost_evidence: Option<String>,
    pub frontier: crate::version::Frontier,
    pub rows_inserted: i64,
    pub rows_updated: i64,
    pub rows_deleted: i64,
    /// Observed storage operations, or unknown when the executor cannot count them.
    pub ann_churn_operations: Option<i64>,
    pub data_changed: bool,
    pub full_reason: Option<FullRefreshReason>,
    pub downstream_capture_complete: bool,
}

/// Build the stable, output-sensitive part of differential refresh evidence.
pub(crate) fn build_differential_cost_evidence(
    input_delta_rows: i64,
    output_rows_changed: i64,
) -> serde_json::Value {
    serde_json::json!({
        "schema_version": 1,
        "input_delta_rows": input_delta_rows.max(0),
        "output_rows_changed": output_rows_changed.max(0),
        "output_amplification_ratio": crate::refresh::compute_amplification_ratio(
            input_delta_rows,
            output_rows_changed,
        ),
    })
}

pub(crate) fn effective_action_for_mode(
    requested_action: RefreshAction,
    effective_mode: &str,
) -> RefreshAction {
    if requested_action == RefreshAction::Reinitialize {
        return RefreshAction::Reinitialize;
    }

    match effective_mode {
        "FULL" => RefreshAction::Full,
        "NO_DATA" => RefreshAction::NoData,
        _ => requested_action,
    }
}

pub(crate) fn is_full_fallback(
    requested_action: RefreshAction,
    effective_action: RefreshAction,
) -> bool {
    requested_action == RefreshAction::Differential && effective_action == RefreshAction::Full
}

/// Pause or fail at a named atomicity checkpoint in TEST-MODE.
pub(crate) fn test_atomicity_barrier(
    st: &StreamTableMeta,
    phase: &str,
    observed_rows: i64,
) -> Option<String> {
    let chaos_table = crate::config::pg_trickle_test_chaos_for_table();
    if chaos_table.is_empty() {
        return None;
    }
    let chaos_phase = crate::config::pg_trickle_test_chaos_phase();
    let control_at_finalize = phase == "during_finalize"
        && matches!(
            chaos_phase.as_str(),
            "control_early_progress" | "control_partial_finalization"
        );
    let batch_input_boundary = phase == "input_boundary"
        && matches!(
            chaos_phase.as_str(),
            "bounded_stage_batch" | "bounded_stage_spill"
        );
    if chaos_table != st.pgt_name
        || (chaos_phase != phase && !control_at_finalize && !batch_input_boundary)
    {
        return None;
    }
    // A no-data refresh has no applied state whose finalization can fail.
    if observed_rows == 0
        && matches!(
            phase,
            "after_apply" | "during_finalize" | "before_downstream_capture"
        )
    {
        return None;
    }

    let lock_phase = match phase {
        "input_boundary" => 1,
        "after_apply" => 2,
        "during_finalize" => 3,
        "snapshot_after_metadata" => 4,
        "before_upstream_lock" => 5,
        "before_downstream_capture" => 6,
        "bounded_source_probed" => 7,
        "bounded_stage_batch" => 8,
        "bounded_stage_spill" => 9,
        "shadow_preparing" => 101,
        "shadow_after_pin" => 102,
        "shadow_building" => 103,
        "shadow_indexing" => 104,
        "shadow_before_catchup" => 105,
        "shadow_after_catchup" => 106,
        "shadow_in_cutover_lock" => 107,
        "shadow_retired_pending_drop" => 108,
        "shadow_staging_diff" => 109,
        _ => return None,
    };
    let Ok(lock_id) = i32::try_from(st.pgt_id) else {
        pgrx::error!("PGT_TEST_BARRIER_ID_OUT_OF_RANGE pgt_id={}", st.pgt_id);
    };
    let app_name = format!(
        "pgt_atomicity:{}:{}:rows={}",
        st.pgt_id, phase, observed_rows
    );
    if let Err(error) = Spi::get_one_with_args::<String>(
        "SELECT set_config('application_name', $1, true)",
        &[app_name.into()],
    ) {
        pgrx::error!(
            "PGT_TEST_BARRIER_SETUP_FAILED phase={} error={}",
            phase,
            error
        );
    }
    if let Err(error) = Spi::get_one_with_args::<bool>(
        "SELECT pg_advisory_xact_lock($1, $2) IS NULL",
        &[lock_id.into(), lock_phase.into()],
    ) {
        pgrx::error!("PGT_TEST_BARRIER_FAILED phase={} error={}", phase, error);
    }
    if !control_at_finalize
        && matches!(
            phase,
            "after_apply" | "during_finalize" | "before_downstream_capture"
        )
    {
        let backend_pid = Spi::get_one::<i32>("SELECT pg_backend_pid()")
            .ok()
            .flatten()
            .unwrap_or(-1);
        return Some(format!(
            "PGT_TEST_FAILPOINT_REACHED table={}.{} phase={} backend_pid={} observed_rows={}",
            st.pgt_schema, st.pgt_name, phase, backend_pid, observed_rows,
        ));
    }
    None
}

/// Finalize a successful refresh in the caller's existing transaction.
///
/// Required durable operations deliberately propagate errors.  A failed
/// history, frontier, or outbox write therefore aborts the transaction rather
/// than reporting a partially finalized refresh.
#[allow(clippy::too_many_arguments)]
pub fn finalize_success(
    st: &StreamTableMeta,
    execution: &RefreshExecution,
    refresh_id: i64,
    data_timestamp: TimestampWithTimeZone,
    schema: &str,
    table_name: &str,
) -> Result<(), PgTrickleError> {
    if !execution.downstream_capture_complete {
        return Err(PgTrickleError::RefreshFinalizationFailed {
            pgt_id: st.pgt_id,
            stage: "downstream CDC capture".to_string(),
            reason: "executor did not prove downstream capture completion".to_string(),
        });
    }

    let rows_changed = execution.rows_inserted + execution.rows_updated + execution.rows_deleted;
    if let Some(message) = test_atomicity_barrier(st, "after_apply", rows_changed) {
        return Err(PgTrickleError::TestAtomicityFailpoint(message));
    }

    StreamTableMeta::store_frontier(st.pgt_id, &execution.frontier)?;
    if execution.data_changed {
        StreamTableMeta::update_after_refresh(
            st.pgt_id,
            data_timestamp,
            // shortcut: partition work lacks leaf attribution, count it when per-leaf accounting exists.
            if st.st_partition_key.is_some() {
                None
            } else {
                execution.ann_churn_operations
            },
        )?;
    } else {
        let storage_rewritten = execution.effective_mode == "FULL"
            || matches!(
                execution.requested_action,
                RefreshAction::Full | RefreshAction::Reinitialize
            );
        StreamTableMeta::update_after_no_data_refresh(st.pgt_id, storage_rewritten)?;
    }

    if execution.effective_mode == "FULL"
        || matches!(
            execution.requested_action,
            RefreshAction::Full | RefreshAction::Reinitialize
        )
    {
        crate::api::centroid_stage::bind_materialized_frontier(st, &execution.frontier)?;
    } else if execution.effective_mode != "NO_DATA" {
        crate::api::centroid_stage::invalidate_baseline(st, !execution.data_changed)?;
    }

    let history_action =
        effective_action_for_mode(execution.requested_action, execution.effective_mode);
    if matches!(
        history_action,
        RefreshAction::Full | RefreshAction::Reinitialize
    ) {
        // This FULL already materialized the current function bodies, so use
        // them as EC-16's baseline before the next differential batch is read.
        crate::refresh::merge::check_proc_hashes_changed(st);
    }
    if history_action == RefreshAction::Reinitialize {
        // Both executors have established a protected FULL baseline, and
        // the catalog now reflects the populated storage and its frontier.
        // Arm here, before releasing the source locks or publishing success.
        crate::api::arm_automatic_trim_after_full_snapshot(st.pgt_id)?;
    }
    let window_reason =
        if execution.full_reason.is_none() && history_action == RefreshAction::Differential {
            crate::window_state::ensure_plan(st)?
                .as_ref()
                .map(RefreshReason::from_window_plan)
                .transpose()?
                .flatten()
        } else {
            None
        };
    let catalog_reason = if execution.full_reason.is_none()
        && matches!(
            history_action,
            RefreshAction::Full | RefreshAction::Reinitialize
        ) {
        Spi::get_one_with_args::<String>(
            "SELECT refresh_reason FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[st.pgt_id.into()],
        )
        .unwrap_or(None)
        .and_then(|code| {
            let detail = Spi::get_one_with_args::<String>(
                "SELECT refresh_reason_detail FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
                &[st.pgt_id.into()],
            )
            .unwrap_or(None);
            FullRefreshReason::from_catalog(Some(code), detail)
        })
    } else {
        None
    };
    let derived_reason = execution
        .full_reason
        .clone()
        .or(window_reason)
        .or(catalog_reason)
        .or_else(|| FullRefreshReason::for_action(history_action, !st.is_populated));
    let full_reason = derived_reason.as_ref();
    let cost_evidence = if history_action == RefreshAction::Differential {
        execution.cost_evidence.as_deref()
    } else {
        None
    };
    if matches!(
        history_action,
        RefreshAction::Full | RefreshAction::Reinitialize
    ) && full_reason.is_none()
    {
        return Err(PgTrickleError::RefreshFinalizationFailed {
            pgt_id: st.pgt_id,
            stage: "refresh reason".to_string(),
            reason: "FULL refresh completed without a typed reason".to_string(),
        });
    }
    // Keep the historical minimum work unit for differential applies.
    // Empty input cuts have no cost observation, even inside a graph.
    // Only the work metric gets this floor, never the public row counts.
    let delta_row_count = if execution.effective_mode == "DIFFERENTIAL" && cost_evidence.is_some() {
        rows_changed.max(1)
    } else {
        rows_changed
    };
    RefreshRecord::complete_with_rows_updated_and_reason(
        refresh_id,
        "COMPLETED",
        execution.rows_inserted,
        execution.rows_updated,
        execution.rows_deleted,
        None,
        delta_row_count,
        Some(if !execution.merge_strategy.is_empty() {
            execution.merge_strategy
        } else if !execution.effective_mode.is_empty() {
            execution.effective_mode
        } else {
            history_action.as_str()
        }),
        is_full_fallback(execution.requested_action, history_action),
        Some(history_action.as_str()),
        full_reason,
    )?;

    if let Some(reason) = full_reason {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables
                SET refresh_reason = $1, refresh_reason_detail = $2, updated_at = now()
              WHERE pgt_id = $3",
            &[
                reason.code.as_str().into(),
                reason.detail.as_str().into(),
                st.pgt_id.into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    if full_reason.is_none()
        && let Some(evidence) = cost_evidence
    {
        RefreshRecord::set_cost_evidence(refresh_id, evidence)?;
    }

    // A strict graph publishes its advisory summaries together before
    // returning, in this same transaction. Ordinary refreshes still update
    // their own summary here.
    if current_graph_refresh_id().is_none()
        && matches!(
            history_action,
            RefreshAction::Differential | RefreshAction::Full | RefreshAction::Reinitialize
        )
    {
        orchestrator::update_cost_model_summary_for_st(st.pgt_id)?;
    }

    if !execution.effective_mode.is_empty() {
        StreamTableMeta::update_effective_refresh_mode(st.pgt_id, execution.effective_mode)?;
    }

    crate::api::output_delta::finalize(
        st,
        refresh_id,
        rows_changed,
        execution.downstream_capture_complete && history_action == RefreshAction::Differential,
    )?;
    if let Some(message) = test_atomicity_barrier(st, "during_finalize", rows_changed) {
        return Err(PgTrickleError::TestAtomicityFailpoint(message));
    }
    if rows_changed > 0 {
        crate::api::outbox::write_outbox_row(
            st.pgt_id,
            None,
            execution.rows_inserted,
            execution.rows_updated,
            execution.rows_deleted,
            schema,
            table_name,
        )
        .map_err(|e| PgTrickleError::RefreshFinalizationFailed {
            pgt_id: st.pgt_id,
            stage: "outbox".to_string(),
            reason: e.to_string(),
        })?;
    }

    if matches!(
        history_action,
        RefreshAction::Full | RefreshAction::Reinitialize
    ) || (rows_changed > 0 && history_action != RefreshAction::NoData)
    {
        crate::api::fire_distance_subscriptions(st, refresh_id);
    }
    if rows_changed > 0 && history_action != RefreshAction::NoData {
        crate::scheduler::execute_post_refresh_action(st, rows_changed);
    }

    if matches!(
        history_action,
        RefreshAction::Full | RefreshAction::Reinitialize
    ) {
        post_full_refresh_cleanup(st);
    }

    Ok(())
}

use std::cell::Cell;

// ── B-4: Query complexity classification ────────────────────────────────

/// Classify a defining query's complexity from its SQL text using the OpTree
/// parser for accurate scan-count analysis.
///
/// P-2 (v0.78.0): This is the "deep" classifier that actually parses the
/// query AST.  It uses `dvm::query_total_scan_count()` and
/// `dvm::query_has_join()` to detect joins and aggregate structure.
/// On parse failure it falls back to the lightweight keyword classifier.
///
/// Returns a static string label suitable for storage in the catalog.
pub(crate) fn classify_query_complexity_optree(defining_query: &str) -> &'static str {
    // Try the OpTree path first (accurate, requires SPI).
    let has_join = crate::dvm::query_has_join(defining_query).unwrap_or(false);
    let has_group_by = defining_query.to_ascii_uppercase().contains("GROUP BY");

    match (has_join, has_group_by) {
        (true, true) => "JoinAggregate",
        (true, false) => "Join",
        (false, true) => "Aggregate",
        (false, false) => {
            if defining_query.to_ascii_uppercase().contains(" WHERE ") {
                "Filter"
            } else {
                "Scan"
            }
        }
    }
}

/// CASE and IN are required keywords. This cheap negative check avoids
/// parsing ordinary queries and never selects a fallback on its own.
pub(crate) fn classify_case_in_list_aggregate_drift(defining_query: &str) -> bool {
    let upper = defining_query.to_ascii_uppercase();
    upper.contains("CASE")
        && upper.contains("IN")
        && crate::dvm::parser::has_case_in_list_aggregate(defining_query)
}

/// O-1 (v0.80.0): Detect CASE aggregate with subquery predicate — classifier uncertain.
///
/// When a CASE expression inside an aggregate contains a scalar subquery or
/// EXISTS predicate (e.g. `SUM(CASE WHEN (SELECT ...) > 0 THEN 1 ELSE 0 END)`),
/// the algebraic delta safety cannot be confirmed by string analysis alone.
/// The pattern is outside the two definitive rejection rules (DVM-1, DVM-2) but
/// is complex enough that the regex-based classifier cannot guarantee correctness.
/// Force FULL refresh as a conservative safety measure.
pub(crate) fn classify_case_aggregate_subquery_uncertain(defining_query: &str) -> bool {
    let upper = defining_query.to_ascii_uppercase();
    // CASE inside any aggregate function
    let has_agg_case = upper.contains("SUM(CASE")
        || upper.contains("SUM( CASE")
        || upper.contains("COUNT(CASE")
        || upper.contains("COUNT( CASE")
        || upper.contains("AVG(CASE")
        || upper.contains("AVG( CASE")
        || upper.contains("MAX(CASE")
        || upper.contains("MAX( CASE")
        || upper.contains("MIN(CASE")
        || upper.contains("MIN( CASE");
    if !has_agg_case {
        return false;
    }
    // The CASE predicate itself contains a scalar subquery or EXISTS
    upper.contains("WHEN (SELECT")
        || upper.contains("WHEN(SELECT")
        || upper.contains("WHEN EXISTS")
        || upper.contains("WHEN NOT EXISTS")
}

/// DVM-2/P-1: Detect correlated aggregate scalar subquery in WHERE (q20-like).
///
/// Queries with this pattern produce O(delta × table) DVM delta SQL because
/// the inner aggregate subquery is re-evaluated for every changed row in the
/// CDC delta. Force FULL refresh until the pre-aggregation CTE rewrite is
/// implemented in v0.78.0.
///
/// Detection criteria: query has a comparison operator directly followed by
/// a scalar subquery that contains an aggregate function.
pub(crate) fn classify_correlated_aggregate_subquery_in_where(defining_query: &str) -> bool {
    // Normalize whitespace: collapse runs of whitespace (including newlines and
    // indentation) to single spaces, then remove any space immediately after '('
    // so that multi-line queries like ">\n  ( SELECT SUM…" and single-line
    // "> (SELECT SUM…" both match the same patterns.
    let normalized: String = defining_query
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace("( ", "(");
    let upper = normalized.to_ascii_uppercase();
    // Comparison operator directly followed by a scalar subquery
    let has_subquery_comparison = upper.contains("> (SELECT")
        || upper.contains(">(SELECT")
        || upper.contains(">= (SELECT")
        || upper.contains(">=(SELECT")
        || upper.contains("< (SELECT")
        || upper.contains("<(SELECT")
        || upper.contains("<= (SELECT")
        || upper.contains("<=(SELECT");
    if !has_subquery_comparison {
        return false;
    }
    // The subquery must contain an aggregate function (correlated aggregate)
    upper.contains("SUM(")
        || upper.contains(" AVG(")
        || upper.contains(" MIN(")
        || upper.contains(" MAX(")
}

// ── G12-ERM-1: Effective refresh mode tracking ──────────────────────────

// Thread-local that records the mode actually used for the current refresh.
//
// Set by each concrete execution path (`execute_full_refresh`,
// `execute_differential_refresh`, etc.) so the scheduler can write the
// actual mode to `pgt_stream_tables.effective_refresh_mode` after the
// refresh completes — even when an internal fallback changed the mode.
thread_local! {
    static LAST_EFFECTIVE_MODE: Cell<&'static str> = const { Cell::new("") };
    static LAST_MERGE_STRATEGY: Cell<&'static str> = const { Cell::new("") };
    static LAST_COST_EVIDENCE: RefCell<Option<String>> = const { RefCell::new(None) };
    static LAST_ANN_CHURN_OPERATIONS: Cell<Option<i64>> = const { Cell::new(None) };
}

pub(crate) fn set_last_ann_churn_operations(value: Option<i64>) {
    LAST_ANN_CHURN_OPERATIONS.with(|last| last.set(value));
}

pub(crate) fn take_last_ann_churn_operations() -> Option<i64> {
    LAST_ANN_CHURN_OPERATIONS.with(|last| last.replace(None))
}

pub(crate) fn clear_last_cost_evidence() {
    LAST_COST_EVIDENCE.with(|value| value.borrow_mut().take());
}

pub(crate) fn set_last_cost_evidence(evidence: String) {
    LAST_COST_EVIDENCE.with(|value| value.replace(Some(evidence)));
}

pub(crate) fn take_last_cost_evidence() -> Option<String> {
    LAST_COST_EVIDENCE.with(|value| value.borrow_mut().take())
}

/// Record the effective refresh mode for the currently-executing refresh.
///
/// Called at the concrete execution point so fallbacks (e.g. adaptive
/// threshold → FULL, CTE → FULL) overwrite the initial mode correctly.
pub(crate) fn set_effective_mode(mode: &'static str) {
    LAST_EFFECTIVE_MODE.with(|m| m.set(mode));
}

pub(crate) fn set_merge_strategy(strategy: &'static str) {
    LAST_MERGE_STRATEGY.with(|value| value.set(strategy));
}

pub(crate) fn take_merge_strategy() -> &'static str {
    LAST_MERGE_STRATEGY.with(|value| value.replace(""))
}

/// Take (read and reset) the effective mode recorded by the most recent
/// execution path.  Returns `""` if no refresh has been recorded yet
/// in this thread.
pub fn take_effective_mode() -> &'static str {
    LAST_EFFECTIVE_MODE.with(|m| m.replace(""))
}

/// Inspect the mode selected by an executor without consuming the value
/// needed by the outer refresh finalizer.
pub(crate) fn current_effective_mode() -> &'static str {
    LAST_EFFECTIVE_MODE.with(|m| m.get())
}

/// Clear per-thread execution output before starting a top-level refresh.
///
/// Failed refreshes do not reach the common finalizer, so their output must
/// not be observed by the next refresh handled by the same backend.
pub(crate) fn reset_execution_state() {
    let _ = take_effective_mode();
    let _ = take_merge_strategy();
    clear_last_cost_evidence();
    let _ = take_last_rows_updated();
    let _ = take_last_ann_churn_operations();
    let _ = take_last_temp_blks_written();
}

thread_local! {
    static LAST_ROWS_UPDATED: Cell<i64> = const { Cell::new(0) };
}

pub(crate) fn set_last_rows_updated(rows: i64) {
    LAST_ROWS_UPDATED.with(|value| value.set(rows));
}

pub fn take_last_rows_updated() -> i64 {
    LAST_ROWS_UPDATED.with(|value| value.replace(0))
}

// ── PH-E2: Last-refresh spill tracking ──────────────────────────────────

/// Sample only the executing backend. Reading the counter is independent of
/// query text, statistics resets and other sessions executing the same plan.
struct MergeSpill(Option<i64>);

impl MergeSpill {
    // A standalone unit-test binary cannot resolve backend data symbols,
    // even if no test calls the function. The extension and pg_test package
    // run inside PostgreSQL and always use the real counter.
    #[cfg(not(test))]
    fn counter() -> i64 {
        // SAFETY: PostgreSQL owns this backend-local counter. Copy the scalar
        // on the backend thread, without retaining a reference across SPI.
        unsafe { pgrx::pg_sys::pgBufferUsage.temp_blks_written }
    }

    #[cfg(test)]
    fn counter() -> i64 {
        // No backend is attached, so no valid reading is available.
        -1
    }

    fn start(enabled: bool) -> Self {
        Self(enabled.then(Self::counter))
    }

    fn finish(self) -> i64 {
        self.delta(Self::counter)
    }

    fn delta(self, read: impl FnOnce() -> i64) -> i64 {
        let Some(before) = self.0 else { return -1 };
        let after = read();
        if before < 0 || after < before {
            return -1;
        }
        after - before
    }
}

#[test]
fn test_merge_spill_counts_only_this_execution() {
    assert_eq!(MergeSpill(Some(0)).delta(|| 150), 150);
    assert_eq!(MergeSpill(Some(150)).delta(|| 150), 0);
    assert_eq!(MergeSpill(Some(150)).delta(|| 10), -1);
    assert_eq!(MergeSpill(Some(-1)).delta(|| i64::MAX), -1);
    assert_eq!(MergeSpill::start(true).finish(), -1);
    let disabled = MergeSpill::start(false);
    assert!(disabled.0.is_none());
    let mut sampled = false;
    let blocks = disabled.delta(|| {
        sampled = true;
        0
    });
    assert_eq!(blocks, -1);
    assert!(!sampled);
}

thread_local! {
    /// Temp blocks written during the most recent successful MERGE execution.
    /// Read by the scheduler to track per-ST spill history.
    static LAST_TEMP_BLKS_WRITTEN: Cell<i64> = const { Cell::new(-1) };
}

/// Record the temp blocks written for the currently-executing refresh.
pub(crate) fn set_last_temp_blks_written(blks: i64) {
    LAST_TEMP_BLKS_WRITTEN.with(|c| c.set(blks));
}

/// Pause or fail at a named shadow-build phase checkpoint in TEST-MODE.
pub(crate) fn shadow_test_barrier(pgt_id: i64, pgt_name: &str, phase: &str) {
    let chaos_table = crate::config::pg_trickle_test_chaos_for_table();
    if chaos_table.is_empty() || chaos_table != pgt_name {
        return;
    }
    let chaos_phase = crate::config::pg_trickle_test_chaos_phase();
    let fail_phase = format!("fail_{phase}");
    if chaos_phase == fail_phase {
        pgrx::error!(
            "PGT_TEST_FAILPOINT_REACHED table={} phase={}",
            pgt_name,
            fail_phase
        );
    }
    if chaos_phase != phase {
        return;
    }
    let lock_phase = match phase {
        "shadow_preparing" => 101,
        "shadow_after_pin" => 102,
        "shadow_building" => 103,
        "shadow_indexing" => 104,
        "shadow_before_catchup" => 105,
        "shadow_after_catchup" => 106,
        "shadow_in_cutover_lock" => 107,
        "shadow_retired_pending_drop" => 108,
        "shadow_staging_diff" => 109,
        _ => return,
    };
    let Ok(lock_id) = i32::try_from(pgt_id) else {
        return;
    };
    let _ = Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_advisory_xact_lock($1, $2) IS NULL",
        &[lock_id.into(), lock_phase.into()],
    );
}

thread_local! {
    static DEFER_FULL_FALLBACK_TO_SHADOW: Cell<bool> = const { Cell::new(false) };
    static SKIP_ELECTIVE_FULL_FALLBACK: Cell<bool> = const { Cell::new(false) };
    static PENDING_ELECTIVE_FULL_REASON: RefCell<Option<FullRefreshReason>> =
        const { RefCell::new(None) };
    static PENDING_SHADOW_REDIRECT: RefCell<Option<(&'static str, String, String)>> =
        const { RefCell::new(None) };
}

pub(crate) fn should_defer_full_fallback_to_shadow() -> bool {
    DEFER_FULL_FALLBACK_TO_SHADOW.with(Cell::get)
}

pub(crate) fn should_skip_elective_full_fallback() -> bool {
    SKIP_ELECTIVE_FULL_FALLBACK.with(Cell::get)
}

pub(crate) fn set_pending_elective_full_reason(reason: Option<FullRefreshReason>) {
    PENDING_ELECTIVE_FULL_REASON.with(|slot| *slot.borrow_mut() = reason);
}

pub(crate) fn take_pending_elective_full_reason() -> Option<FullRefreshReason> {
    PENDING_ELECTIVE_FULL_REASON.with(|slot| slot.borrow_mut().take())
}

pub(crate) fn set_pending_shadow_redirect(info: Option<(&'static str, String, String)>) {
    PENDING_SHADOW_REDIRECT.with(|slot| *slot.borrow_mut() = info);
}

pub(crate) fn has_pending_shadow_redirect() -> bool {
    PENDING_SHADOW_REDIRECT.with(|slot| slot.borrow().is_some())
}

pub(crate) fn take_pending_shadow_redirect() -> Option<(&'static str, String, String)> {
    PENDING_SHADOW_REDIRECT.with(|slot| slot.borrow_mut().take())
}

pub(crate) fn with_shadow_full_redirect<T>(f: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            DEFER_FULL_FALLBACK_TO_SHADOW.with(|c| c.set(false));
            PENDING_ELECTIVE_FULL_REASON.with(|slot| *slot.borrow_mut() = None);
        }
    }
    DEFER_FULL_FALLBACK_TO_SHADOW.with(|c| c.set(true));
    PENDING_SHADOW_REDIRECT.with(|slot| *slot.borrow_mut() = None);
    let _reset = Reset;
    f()
}

pub(crate) fn with_skip_elective_full_fallback<T>(f: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            SKIP_ELECTIVE_FULL_FALLBACK.with(|c| c.set(false));
        }
    }
    SKIP_ELECTIVE_FULL_FALLBACK.with(|c| c.set(true));
    let _reset = Reset;
    f()
}

/// Take the temp blocks written by the most recent differential refresh.
/// Returns -1 for disabled detection, unmeasured paths or an invalid sample.
pub fn take_last_temp_blks_written() -> i64 {
    LAST_TEMP_BLKS_WRITTEN.with(|c| {
        let v = c.get();
        c.set(-1);
        v
    })
}

#[cfg(feature = "pg_test")]
#[pgrx::pg_schema]
mod tests {
    use super::*;
    use crate::catalog::StreamTableMeta;
    use pgrx::prelude::*;

    #[pg_test]
    fn test_merge_spill_is_local_to_the_measured_work() {
        Spi::run("SET LOCAL work_mem = '64kB'").expect("set small sort budget");
        let sample = MergeSpill::start(true);
        let rows = Spi::get_one::<i64>(
            "SELECT count(*) FROM (SELECT i FROM generate_series(1, 50000) i ORDER BY i DESC) s",
        )
        .expect("sort rows");
        assert_eq!(rows, Some(50000));
        assert!(sample.finish() > 0);
        for _ in 0..2 {
            let clean = MergeSpill::start(true);
            Spi::run("SELECT 1").expect("clean statement");
            assert_eq!(clean.finish(), 0);
        }
        assert_eq!(MergeSpill::start(false).finish(), -1);
    }

    /// T-1a: Canonical q12-like patterns MUST be detected.
    #[pg_test]
    fn test_t1a_case_in_list_drift_detects_q12_canonical() {
        // q12: SUM(CASE WHEN ... THEN 1 ELSE 0 END) + IN ('MAIL', 'SHIP')
        let q12_like = "SELECT l_shipmode, \
            SUM(CASE WHEN o_orderpriority = '1-URGENT' THEN 1 ELSE 0 END) AS high_cnt \
            FROM orders JOIN lineitem ON o_orderkey = l_orderkey \
            WHERE l_shipmode IN ('MAIL', 'SHIP') \
            GROUP BY l_shipmode ORDER BY l_shipmode";
        assert!(
            classify_case_in_list_aggregate_drift(q12_like),
            "T-1a: q12-like CASE aggregate + IN-list must be detected as drift"
        );
    }

    /// T-1b: Lowercase variants are also detected (case-insensitive matching).
    #[pg_test]
    fn test_t1b_case_in_list_drift_case_insensitive() {
        let lower = "select sum(case when status = 'a' then 1 else 0 end) \
                     from t where mode in ('x', 'y')";
        assert!(
            classify_case_in_list_aggregate_drift(lower),
            "T-1b: lowercase SQL must also be detected"
        );
    }

    /// T-1c: COUNT(CASE...) + IN-list is also detected.
    #[pg_test]
    fn test_t1c_count_case_in_list_detected() {
        let q = "SELECT COUNT(CASE WHEN x > 0 THEN 1 END) FROM t WHERE mode IN ('A', 'B')";
        assert!(
            classify_case_in_list_aggregate_drift(q),
            "T-1c: COUNT(CASE...) + IN-list must be detected"
        );
    }

    /// T-1d: Benign queries (aggregate without IN-list) are NOT detected.
    #[pg_test]
    fn test_t1d_case_agg_no_in_list_not_detected() {
        let q = "SELECT SUM(CASE WHEN val > 0 THEN 1 ELSE 0 END) FROM t WHERE status = 'A'";
        assert!(
            !classify_case_in_list_aggregate_drift(q),
            "T-1d: CASE aggregate without IN-list must NOT be flagged as drift"
        );
    }

    /// T-1e: Plain IN-list without CASE aggregate is NOT detected.
    #[pg_test]
    fn test_t1e_in_list_no_case_agg_not_detected() {
        let q = "SELECT count(*) FROM orders WHERE status IN ('A', 'B', 'C')";
        assert!(
            !classify_case_in_list_aggregate_drift(q),
            "T-1e: plain IN-list without CASE aggregate must NOT be flagged"
        );
    }

    /// T-1f: Simple scan query is NOT detected.
    #[pg_test]
    fn test_t1f_scan_not_detected_by_case_in_list() {
        let q = "SELECT id, val FROM source_table WHERE id > 5";
        assert!(
            !classify_case_in_list_aggregate_drift(q),
            "T-1f: simple scan must not trigger CASE/IN-list detection"
        );
    }

    #[pg_test]
    fn test_case_in_list_query_boundaries() {
        for sql in [
            "SELECT sum(  case when paid then amount else 0 end) FROM t WHERE region IN('NO','SE')",
            "SELECT pg_catalog.count(/*x*/ CASE WHEN ok THEN 1 END) FROM t WHERE r IN ( 'x')",
            "SELECT sum((CASE WHEN r NOT IN('a','b') THEN x END)::int) FROM t",
            "WITH q AS (SELECT sum(CASE WHEN ok THEN x END) FROM t WHERE r IN ('a')) SELECT * FROM q",
            "SELECT sum(\nCASE WHEN ok THEN x END) FROM t WHERE r IN /*x*/ ('a'::text, 'b')",
        ] {
            assert!(classify_case_in_list_aggregate_drift(sql), "{sql}");
        }
        for sql in [
            "SELECT sum(CASE WHEN ok THEN x END) FROM t /* r IN ('a') */",
            "SELECT sum(CASE WHEN ok THEN x END), $IN ('a')$ FROM t",
            "SELECT sum(CASE WHEN ok THEN x END) AS \"IN ('a')\" FROM t",
            "SELECT sum(CASE WHEN ok THEN x END), bool_or(r IN ('a')) FROM t",
            "SELECT sum(x), CASE WHEN true THEN 1 END FROM t WHERE r IN ('a')",
            "SELECT sum(CASE WHEN ok THEN x END) FROM t WHERE r IN (1, 2)",
            "SELECT sum(CASE WHEN ok THEN x END) FROM (SELECT * FROM t WHERE r IN ('a')) s",
            "SELECT sum(CASE WHEN ok THEN x END) FROM t WHERE r IN (SELECT 'a')",
            "SELECT sum(CASE WHEN ok THEN x END) FROM t UNION ALL SELECT x FROM u WHERE r IN ('a')",
        ] {
            assert!(!classify_case_in_list_aggregate_drift(sql), "{sql}");
        }
    }

    #[pg_test]
    fn test_execute_differential_refresh_success() {
        Spi::run("CREATE SCHEMA IF NOT EXISTS public").expect("create public schema");
        Spi::run("CREATE TABLE public.test_refresh_src (id INT PRIMARY KEY, val TEXT)")
            .expect("create refresh source");
        Spi::run("INSERT INTO public.test_refresh_src VALUES (1, 'hello'), (2, 'world')")
            .expect("seed refresh source");

        Spi::run(
            "SELECT pgtrickle.create_stream_table(
            'public.test_refresh_st',
            'SELECT id, val FROM public.test_refresh_src',
            schedule => '1m',
            refresh_mode => 'DIFFERENTIAL'
        );",
        )
        .expect("create stream table");

        let st = StreamTableMeta::get_by_name("public", "test_refresh_st").expect("st must exist");
        assert!(st.is_populated, "ST should be populated after FULL");

        let prev_frontier = st.frontier.clone();
        assert!(
            prev_frontier.as_ref().is_some_and(|f| !f.is_empty()),
            "Frontier should not be empty after FULL refresh"
        );

        Spi::run("INSERT INTO public.test_refresh_src VALUES (3, 'foo')")
            .expect("insert source delta");
        Spi::run("UPDATE public.test_refresh_src SET val = 'bar' WHERE id = 1")
            .expect("update source delta");
        Spi::run("DELETE FROM public.test_refresh_src WHERE id = 2").expect("delete source delta");

        let prev_frontier_ref = prev_frontier.as_ref().expect("prev_frontier must be Some");
        let current_lsn = crate::cdc::get_current_wal_lsn().expect("current WAL LSN");
        let mut new_frontier = prev_frontier_ref.clone();
        for source_oid in prev_frontier_ref.source_oids() {
            new_frontier.set_base_source(
                source_oid,
                current_lsn.clone(),
                "pg_test upper bound".to_string(),
            );
        }

        let (affected, _) = execute_differential_refresh(&st, prev_frontier_ref, &new_frontier)
            .expect("differential refresh should succeed");

        assert!(affected > 0, "should have affected rows");

        let count = Spi::get_one::<i64>("SELECT COUNT(*) FROM public.test_refresh_st")
            .unwrap()
            .unwrap();
        assert_eq!(count, 2, "1,3 should be present");

        Spi::run("SELECT pgtrickle.drop_stream_table('public.test_refresh_st')")
            .expect("drop stream table");
        Spi::run("DROP TABLE public.test_refresh_src CASCADE").expect("drop refresh source");
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod unit_tests;
