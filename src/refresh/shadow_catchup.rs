//! Phase 3 (`CATCHING_UP`): baseline-seeded monotonic catch-up and
//! side-effect-free `ShadowCatchupExecutor` targeting `__pgt_shadow_*`
//! (#1519 Phase 2, §3.2 C2, §4.4 I-2).

use crate::api::helpers::quote_identifier;
use crate::catalog::{StDependency, StreamTableMeta};
use crate::cdc::{WriterFences, buffer_base_name_for_oid, compute_safe_upper_bound};
use crate::dvm;
use crate::error::PgTrickleError;
use crate::refresh::codegen::{
    build_keyless_image_delete_template, build_keyless_weight_agg_with_unique_fast_path,
    build_keyless_weight_agg_with_unique_id_split, build_merge_sql, build_trigger_delete_sql,
    build_trigger_insert_for_storage, build_trigger_update_sql, build_weight_agg_using,
    format_col_list, format_prefixed_col_list, get_st_user_columns, uses_signed_multiset_apply,
};
use crate::refresh::delta_stage::DeltaStage;
use crate::refresh::shadow_build::{
    ShadowBuildContext, build_uniform_frontier, data_ts_frontier_now, shadow_transaction,
};
use crate::refresh::shadow_lifecycle::{ShadowBuildState, transition_shadow_build_state};
use crate::version::{Frontier, lsn_to_u64};
use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

/// Result of comparing `proposed_bound` against the committed `shadow_frontier`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchupBoundDecision {
    Advance,
    HeldBack,
}

/// Result of a single Phase 3 catch-up round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchupResult {
    /// Active writer or 2PC prepared transaction prevents advancing past
    /// `shadow_frontier`. Never treated as convergence; never rewinds `pin_frontier`.
    HeldBack,
    /// Applied `(F_{k-1}, F_k]` and remaining pending CDC rows exceed threshold.
    Progressed { applied_rows: i64 },
    /// Not held back and remaining pending CDC rows <= `shadow_catchup_cutover_rows`.
    Converged { applied_rows: i64 },
}

/// Pure classifier enforcing §4.4 I-2: `proposed_bound <= shadow_frontier`
/// must return `HeldBack` (never converging, never rewinding `pin_frontier`).
pub fn classify_catchup_bound(proposed_u64: u64, shadow_u64: u64) -> CatchupBoundDecision {
    if proposed_u64 <= shadow_u64 {
        CatchupBoundDecision::HeldBack
    } else {
        CatchupBoundDecision::Advance
    }
}

/// Snapshot of elapsed/progress counters evaluated against §6.5 budgets.
#[derive(Debug, Clone, Copy)]
pub struct CatchupBudgetSnapshot {
    pub elapsed_secs: u64,
    pub max_build_duration_s: i32,
    pub pinned_buffer_bytes: u64,
    pub max_pin_buffer_bytes: u64,
    pub catchup_rounds: i32,
    pub max_catchup_rounds: i32,
    pub no_progress_rounds: i32,
    pub max_no_progress_rounds: i32,
    pub converged: bool,
}

/// Pure limit checker for Phase 3 catch-up termination/abort conditions.
pub fn check_catchup_limits(s: &CatchupBudgetSnapshot) -> Option<(&'static str, String)> {
    if let Some(reason) = check_catchup_resource_limits(s) {
        return Some(reason);
    }
    if !s.converged && s.catchup_rounds >= s.max_catchup_rounds {
        return Some((
            "SHADOW_CATCHUP_NONCONVERGENT",
            format!(
                "shadow catch-up exceeded shadow_max_catchup_rounds ({}) without converging",
                s.max_catchup_rounds
            ),
        ));
    }
    None
}

fn check_catchup_resource_limits(s: &CatchupBudgetSnapshot) -> Option<(&'static str, String)> {
    if s.max_build_duration_s > 0 && s.elapsed_secs > s.max_build_duration_s as u64 {
        return Some((
            "SHADOW_BUILD_TIMEOUT",
            format!(
                "shadow build elapsed {}s exceeded shadow_max_build_duration_s ({}s)",
                s.elapsed_secs, s.max_build_duration_s
            ),
        ));
    }
    if s.max_pin_buffer_bytes > 0 && s.pinned_buffer_bytes > s.max_pin_buffer_bytes {
        return Some((
            "SHADOW_PIN_BUFFER_EXCEEDED",
            format!(
                "pinned source change buffers ({} bytes) exceeded shadow_max_pin_buffer_bytes ({} bytes)",
                s.pinned_buffer_bytes, s.max_pin_buffer_bytes
            ),
        ));
    }
    if s.no_progress_rounds >= s.max_no_progress_rounds {
        return Some((
            "SHADOW_CATCHUP_HELDBACK",
            format!(
                "shadow catch-up held back for {} consecutive rounds (limit {})",
                s.no_progress_rounds, s.max_no_progress_rounds
            ),
        ));
    }
    None
}

#[derive(Default)]
struct CatchupApplyMetrics {
    cdc_input_rows_estimate: i64,
    cdc_stage_bytes: i64,
    cdc_stage_temp_read_bytes: i64,
    cdc_stage_temp_write_bytes: i64,
    cdc_stage_temp_extend_bytes: i64,
    cdc_stage_temp_hits: i64,
    delta_work_mem_mb: i32,
    cdc_staging_ms: u64,
    direct_append_classification_ms: u64,
    direct_append_insert_events: i64,
    direct_append_complex_events: i64,
    dvm_generation_ms: u64,
    bounded_source_ms: u64,
    delta_materialization_ms: u64,
    delta_materialized_bytes: i64,
    delta_temp_read_bytes: i64,
    delta_temp_write_bytes: i64,
    delta_temp_extend_bytes: i64,
    delta_temp_hits: i64,
    direct_class_temp_read_bytes: i64,
    direct_class_temp_write_bytes: i64,
    direct_class_temp_extend_bytes: i64,
    direct_class_temp_hits: i64,
    shadow_apply_temp_read_bytes: i64,
    shadow_apply_temp_write_bytes: i64,
    shadow_apply_temp_extend_bytes: i64,
    shadow_apply_temp_hits: i64,
    shadow_apply_ms: u64,
    apply_window_ms: u64,
    pinned_buffer_probe_ms: u64,
    writer_fence_ms: u64,
    frontier_persist_ms: u64,
    pending_probe_ms: u64,
    diagnostic_pending_probe_ms: u64,
    diagnostic_pending_rows: Option<i64>,
    diagnostic_pending_saturated: bool,
    delta_materialized_rows: i64,
    applied_delta_rows: i64,
    delta_apply_path: &'static str,
}

#[derive(Clone, Copy, Default)]
struct TempRelationIoStats {
    read_bytes: i64,
    write_bytes: i64,
    extend_bytes: i64,
    hits: i64,
}

impl TempRelationIoStats {
    fn since(self, earlier: Self) -> Self {
        Self {
            read_bytes: self.read_bytes.saturating_sub(earlier.read_bytes),
            write_bytes: self.write_bytes.saturating_sub(earlier.write_bytes),
            extend_bytes: self.extend_bytes.saturating_sub(earlier.extend_bytes),
            hits: self.hits.saturating_sub(earlier.hits),
        }
    }
}

fn elapsed_ms(start: Instant) -> u64 {
    start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

fn temp_relation_io_stats() -> Result<TempRelationIoStats, PgTrickleError> {
    Spi::run("SELECT pg_catalog.pg_stat_force_next_flush()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Spi::run("SELECT pg_catalog.pg_stat_clear_snapshot()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Spi::connect(|client| {
        let mut rows = client
            .select(
                "SELECT COALESCE(sum(io.read_bytes), 0)::bigint, \
                        COALESCE(sum(io.write_bytes), 0)::bigint, \
                        COALESCE(sum(io.extend_bytes), 0)::bigint, \
                        COALESCE(sum(io.hits), 0)::bigint \
                   FROM pg_catalog.pg_stat_get_backend_io(pg_catalog.pg_backend_pid()) AS io \
                  WHERE io.object = 'temp relation'",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let row = rows.next().ok_or_else(|| {
            PgTrickleError::InternalError("could not inspect backend temp relation I/O".into())
        })?;
        let value = |column| {
            row.get::<i64>(column)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))
                .map(|value| value.unwrap_or(0))
        };
        Ok(TempRelationIoStats {
            read_bytes: value(1)?,
            write_bytes: value(2)?,
            extend_bytes: value(3)?,
            hits: value(4)?,
        })
    })
}

fn temp_relation_bytes(table: &str) -> Result<i64, PgTrickleError> {
    Spi::get_one_with_args::<i64>(
        "SELECT COALESCE(pg_catalog.pg_total_relation_size(pg_catalog.to_regclass($1)), 0)::bigint",
        &[table.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|bytes| bytes.unwrap_or(0))
}

fn staged_source_bytes(delta_stage: &DeltaStage) -> Result<i64, PgTrickleError> {
    delta_stage
        .source_tables()
        .values()
        .try_fold(0_i64, |total, table| {
            temp_relation_bytes(table).map(|bytes| total.saturating_add(bytes))
        })
}

fn staged_window_is_insert_only(delta_stage: &DeltaStage) -> Result<bool, PgTrickleError> {
    for table in delta_stage.source_tables().values() {
        let has_non_insert = Spi::get_one::<bool>(&format!(
            "SELECT EXISTS (SELECT 1 FROM {table} WHERE action <> 'I')"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(true);
        if has_non_insert {
            return Ok(false);
        }
    }
    Ok(true)
}

fn staged_identity_histories(
    st: &StreamTableMeta,
    delta_stage: &DeltaStage,
) -> Result<(HashMap<u32, String>, i64, i64), PgTrickleError> {
    let owner = quote_identifier(&crate::refresh::stream_owner_name(st)?);
    let mut histories = HashMap::new();
    let mut append_events = 0_i64;
    let mut complex_events = 0_i64;
    for (source_oid, source_table) in delta_stage.source_tables() {
        let history_name = format!("__pgt_append_hist_{}_{}", st.pgt_id, source_oid);
        let history = format!("pg_temp.{}", quote_identifier(&history_name));
        // nosemgrep: rust.spi.run.dynamic-format — source_table and history are internal, quoted pg_temp relation names.
        Spi::run(&format!(
            "CREATE TEMP TABLE {history} ON COMMIT DROP AS \
             SELECT __pgt_row_id, count(*)::bigint AS event_count, \
                    bool_and(action = 'I') AS only_inserts \
               FROM {source_table} GROUP BY __pgt_row_id"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Spi::run(&format!("ANALYZE {history}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        // nosemgrep: rust.spi.run.dynamic-format -- both identifiers are quoted internal relations.
        Spi::run(&format!("GRANT SELECT ON TABLE {history} TO {owner}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let counts = Spi::connect(|client| {
            let mut rows = client.select(
                &format!(
                    "SELECT \
                        COALESCE(sum(event_count) FILTER (WHERE event_count = 1 AND only_inserts), 0)::bigint, \
                        COALESCE(sum(event_count) FILTER (WHERE event_count <> 1 OR NOT only_inserts), 0)::bigint \
                       FROM {history}"
                ),
                None,
                &[],
            )?;
            let row = rows.next().ok_or_else(|| {
                pgrx::spi::Error::from(pgrx::spi::SpiError::CursorNotFound(
                    "staged CDC identity classification returned no row".into(),
                ))
            })?;
            Ok::<(i64, i64), pgrx::spi::Error>((
                row.get::<i64>(1)?.unwrap_or_default(),
                row.get::<i64>(2)?.unwrap_or_default(),
            ))
        })
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        append_events = append_events.saturating_add(counts.0);
        complex_events = complex_events.saturating_add(counts.1);
        histories.insert(*source_oid, history);
    }
    Ok((histories, append_events, complex_events))
}

fn direct_append_sources(
    source_tables: &HashMap<u32, String>,
    histories: &HashMap<u32, String>,
) -> HashMap<u32, String> {
    source_tables
        .iter()
        .filter_map(|(source_oid, source_table)| {
            let history = histories.get(source_oid)?;
            Some((
                *source_oid,
                format!(
                    "(SELECT c.* FROM {source_table} AS c \
                       JOIN {history} AS h ON h.__pgt_row_id = c.__pgt_row_id \
                      WHERE h.event_count = 1 AND h.only_inserts)"
                ),
            ))
        })
        .collect()
}

fn partition_staged_sources(
    st: &StreamTableMeta,
    delta_stage: &DeltaStage,
    histories: &HashMap<u32, String>,
) -> Result<HashMap<u32, String>, PgTrickleError> {
    let owner = quote_identifier(&crate::refresh::stream_owner_name(st)?);
    let mut full_sources = HashMap::new();
    for (source_oid, source_table) in delta_stage.source_tables() {
        let full_name = format!("__pgt_cdc_full_{}_{}", st.pgt_id, source_oid);
        let full_source = format!("pg_temp.{}", quote_identifier(&full_name));
        let quoted_full_name = quote_identifier(&full_name);
        let history = histories.get(source_oid).ok_or_else(|| {
            PgTrickleError::InternalError(format!(
                "missing append identity history for source OID {source_oid}"
            ))
        })?;
        // nosemgrep: rust.spi.run.dynamic-format — source_table and generated relation names are quoted pg_temp identifiers.
        Spi::run(&format!(
            "ALTER TABLE {source_table} RENAME TO {quoted_full_name}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Spi::run(&format!(
            "CREATE TEMP TABLE {source_table} ON COMMIT DROP AS \
             SELECT c.* FROM {full_source} AS c \
               JOIN {history} AS h ON h.__pgt_row_id = c.__pgt_row_id \
              WHERE h.event_count <> 1 OR NOT h.only_inserts"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Spi::run(&format!("ANALYZE {source_table}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        // nosemgrep: rust.spi.run.dynamic-format -- source_table and owner are quoted internal identifiers.
        Spi::run(&format!("GRANT SELECT ON TABLE {source_table} TO {owner}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        full_sources.insert(*source_oid, full_source);
    }
    Ok(full_sources)
}

fn direct_append_conflict_free(
    st: &StreamTableMeta,
    shadow: &str,
    direct_delta_sql: &str,
) -> Result<bool, PgTrickleError> {
    // The AST gate proves uniqueness from source PKs and branch tags; probe only prior shadow IDs.
    let owner = crate::refresh::stream_owner_name(st)?;
    let current_user = Spi::get_one::<String>("SELECT current_user::text")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_default();
    let needs_grant = owner != current_user;
    let quoted_owner = quote_identifier(&owner);
    if needs_grant {
        // nosemgrep: rust.spi.run.dynamic-format — shadow and owner are quoted catalog identifiers.
        Spi::run(&format!("GRANT SELECT ON TABLE {shadow} TO {quoted_owner}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    let conflict_free = crate::refresh::with_stream_owner(st, || {
        // nosemgrep: rust.spi.get_one.dynamic-format — direct_delta_sql is generated from a strict keyed scan/project/UNION ALL tree; shadow is quoted extension-owned storage.
        Spi::get_one::<bool>(&format!(
            "SELECT NOT EXISTS ( \
                 SELECT 1 FROM ({direct_delta_sql}) AS d \
                 JOIN {shadow} AS s \
                   ON pgtrickle.row_probe_v1(s.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id) \
                  AND s.__pgt_row_id = d.__pgt_row_id \
                WHERE d.__pgt_action = 'I' \
             )"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        .map(|eligible| eligible.unwrap_or(false))
    });
    if needs_grant {
        Spi::run(&format!(
            "REVOKE SELECT ON TABLE {shadow} FROM {quoted_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    conflict_free
}

fn apply_direct_append_query(
    st: &StreamTableMeta,
    shadow: &str,
    direct_delta_sql: &str,
    user_cols: &[String],
) -> Result<i64, PgTrickleError> {
    let owner = crate::refresh::stream_owner_name(st)?;
    let current_user = Spi::get_one::<String>("SELECT current_user::text")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_default();
    let needs_grant = owner != current_user;
    let quoted_owner = quote_identifier(&owner);
    let target_cols = std::iter::once("__pgt_row_id".to_string())
        .chain(user_cols.iter().cloned())
        .map(|column| quote_identifier(&column).to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let projected_cols = std::iter::once("__pgt_delta.__pgt_row_id".to_string())
        .chain(
            user_cols
                .iter()
                .map(|column| format!("__pgt_delta.{}", quote_identifier(column))),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "INSERT INTO {shadow} ({target_cols}) \
         SELECT {projected_cols} FROM ({direct_delta_sql}) AS __pgt_delta \
          WHERE __pgt_delta.__pgt_action = 'I'"
    );
    if needs_grant {
        // nosemgrep: rust.spi.run.dynamic-format — shadow and owner are quoted catalog identifiers.
        Spi::run(&format!("GRANT INSERT ON TABLE {shadow} TO {quoted_owner}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    let applied = crate::refresh::with_stream_owner(st, || {
        Spi::connect_mut(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — shadow/column identifiers are quoted and the DVM SQL has strict keyed scan eligibility.
            let result = client
                .update(&sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<i64, PgTrickleError>(result.len() as i64)
        })
    });
    if needs_grant {
        Spi::run(&format!(
            "REVOKE INSERT ON TABLE {shadow} FROM {quoted_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    applied
}

fn capture_shadow_catchup_plan(st: &StreamTableMeta, query: &str) -> Result<(), PgTrickleError> {
    if crate::config::pg_trickle_log_delta_sql() {
        crate::refresh::with_stream_owner(st, || {
            crate::refresh::merge::capture_delta_explain(&st.pgt_schema, &st.pgt_name, query);
            Ok(())
        })?;
    }
    Ok(())
}

fn log_catchup_abort(
    ctx: &ShadowBuildContext,
    reason_code: &str,
    budget: &CatchupBudgetSnapshot,
    metrics: &CatchupApplyMetrics,
) {
    pgrx::log!(
        "[pg_trickle] SHADOW_CATCHUP_ABORT build_id={} generation={} reason_code={} elapsed_s={} duration_remaining_s={} pinned_buffer_bytes={} pin_budget_remaining_bytes={} rounds_remaining={} no_progress_rounds={} no_progress_rounds_remaining={} cdc_input_rows_estimate={} delta_materialized_rows={} applied_delta_rows={} delta_apply_path={} pinned_buffer_probe_ms={} writer_fence_ms={} apply_window_ms={} frontier_persist_ms={} pending_probe_ms={} diagnostic_pending_probe_ms={} diagnostic_pending_rows={} diagnostic_pending_saturated={} cdc_staging_ms={} dvm_generation_ms={} bounded_source_ms={} delta_materialization_ms={} shadow_apply_ms={}",
        ctx.build_id,
        ctx.generation,
        reason_code,
        budget.elapsed_secs,
        if budget.max_build_duration_s > 0 {
            i128::from(budget.max_build_duration_s) - i128::from(budget.elapsed_secs)
        } else {
            -1
        },
        budget.pinned_buffer_bytes,
        if budget.max_pin_buffer_bytes > 0 {
            i128::from(budget.max_pin_buffer_bytes) - i128::from(budget.pinned_buffer_bytes)
        } else {
            -1
        },
        budget.max_catchup_rounds - budget.catchup_rounds,
        budget.no_progress_rounds,
        budget.max_no_progress_rounds - budget.no_progress_rounds,
        metrics.cdc_input_rows_estimate,
        metrics.delta_materialized_rows,
        metrics.applied_delta_rows,
        metrics.delta_apply_path,
        metrics.pinned_buffer_probe_ms,
        metrics.writer_fence_ms,
        metrics.apply_window_ms,
        metrics.frontier_persist_ms,
        metrics.pending_probe_ms,
        metrics.diagnostic_pending_probe_ms,
        metrics.diagnostic_pending_rows.unwrap_or(-1),
        metrics.diagnostic_pending_saturated,
        metrics.cdc_staging_ms,
        metrics.dvm_generation_ms,
        metrics.bounded_source_ms,
        metrics.delta_materialization_ms,
        metrics.shadow_apply_ms,
    );
}

/// Execute Phase 3 (`CATCHING_UP`) across bounded `READ COMMITTED` rounds
/// until converged (`CUTOVER`) or aborted fail-closed.
pub(crate) fn execute_shadow_catchup(
    ctx: &mut ShadowBuildContext,
    st: &StreamTableMeta,
) -> Result<(), PgTrickleError> {
    let catchup_start = Instant::now();
    let baseline_lsn = ctx
        .frozen_sources
        .first()
        .map(|s| ctx.baseline_frontier.get_lsn(s.source_oid))
        .unwrap_or_else(|| "0/0".to_string());
    let mut fences =
        WriterFences::seeded_from_fence(&baseline_lsn, &ctx.fenced_relation_oids_u32())?;

    let mut catchup_rounds: i32 = 0;
    let mut no_progress_rounds: i32 = 0;
    let mut attempt_rounds: i32 = 0;
    let mut pinned_bytes = 0_u64;

    let max_rounds = crate::config::pg_trickle_shadow_max_catchup_rounds();
    let max_no_progress = crate::config::pg_trickle_shadow_max_no_progress_rounds();
    let cutover_rows_threshold = i64::from(crate::config::pg_trickle_shadow_catchup_cutover_rows());
    let max_duration_s = crate::config::pg_trickle_shadow_max_build_duration_s();
    let max_pin_bytes = crate::config::pg_trickle_shadow_max_pin_buffer_bytes();
    let baseline_frontier_ts = ctx
        .baseline_frontier
        .data_timestamp
        .as_deref()
        .unwrap_or("unknown");

    pgrx::log!(
        "[pg_trickle] SHADOW_CATCHUP_START build_id={} generation={} baseline_frontier_ts={} max_rounds={} max_no_progress_rounds={} max_build_duration_s={} max_pin_buffer_bytes={} cutover_rows_threshold={}",
        ctx.build_id,
        ctx.generation,
        baseline_frontier_ts,
        max_rounds,
        max_no_progress,
        max_duration_s,
        max_pin_bytes,
        cutover_rows_threshold,
    );

    if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name {
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            crate::refresh::shadow_test_barrier(st.pgt_id, &st.pgt_name, "shadow_before_catchup");
        }));
    }

    loop {
        attempt_rounds += 1;
        let round_number = attempt_rounds;
        let round_start = Instant::now();
        let frontier_before = ctx.shadow_frontier.to_json().map_err(|e| {
            PgTrickleError::InternalError(format!("serialize shadow frontier for telemetry: {e}"))
        })?;
        let mut frontier_after = frontier_before.clone();
        let mut fenced_bound = frontier_before.clone();
        let mut pending_cdc_rows = None;
        let mut apply_metrics = CatchupApplyMetrics::default();
        let elapsed_s = ctx.started_at.elapsed().as_secs();
        if max_duration_s > 0 && elapsed_s > max_duration_s as u64 {
            let budget = CatchupBudgetSnapshot {
                elapsed_secs: elapsed_s,
                max_build_duration_s: max_duration_s,
                pinned_buffer_bytes: pinned_bytes,
                max_pin_buffer_bytes: max_pin_bytes,
                catchup_rounds,
                max_catchup_rounds: max_rounds,
                no_progress_rounds,
                max_no_progress_rounds: max_no_progress,
                converged: false,
            };
            log_catchup_abort(ctx, "SHADOW_BUILD_TIMEOUT", &budget, &apply_metrics);
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_BUILD_TIMEOUT".to_string(),
                detail: format!(
                    "shadow build elapsed {elapsed_s}s exceeded shadow_max_build_duration_s ({max_duration_s}s)"
                ),
            });
        }

        let round_outcome = shadow_transaction(AssertUnwindSafe(
            || -> Result<CatchupResult, PgTrickleError> {
                crate::cdc::require_frontier_snapshot()?;

                // Verify build is still CATCHING_UP and live contract has not drifted.
                let build_state = Spi::get_one_with_args::<String>(
                    "SELECT (SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1 AND generation = $2)",
                    &[ctx.build_id.into(), ctx.generation.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                if build_state.as_deref() != Some("CATCHING_UP") {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_CANCELLED".to_string(),
                        detail: format!(
                            "shadow build state changed to {:?} during catch-up",
                            build_state
                        ),
                    });
                }

                let live_st = StreamTableMeta::get_by_id(ctx.pgt_id)?.ok_or_else(|| {
                    PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_ST_DROPPED".to_string(),
                        detail: format!("stream table pgt_id={} was dropped", ctx.pgt_id),
                    }
                })?;
                if live_st.contract_generation != ctx.start_contract_gen || live_st.needs_reinit {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_CONTRACT_DRIFT".to_string(),
                        detail: format!(
                            "stream table contract drifted (start={}, current={}, needs_reinit={})",
                            ctx.start_contract_gen,
                            live_st.contract_generation,
                            live_st.needs_reinit
                        ),
                    });
                }

                // Enforce immutable pg_inherits contract for frozen sources.
                let source_oids_i64: Vec<i64> = ctx
                    .frozen_sources
                    .iter()
                    .map(|s| i64::from(s.source_oid))
                    .collect();
                let has_inherits = Spi::get_one_with_args::<bool>(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_catalog.pg_inherits
                          WHERE inhparent::bigint = ANY($1)
                             OR inhrelid::bigint = ANY($1)
                     )",
                    &[source_oids_i64.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(true);
                if has_inherits {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_SOURCE_TOPOLOGY_CHANGED".to_string(),
                        detail: "concurrent inheritance/partition edge detected during catch-up"
                            .to_string(),
                    });
                }

                // Check pinned change-buffer disk budget.
                let buffer_oids_i64: Vec<i64> = ctx
                    .frozen_sources
                    .iter()
                    .filter_map(|s| s.buffer_oid.map(i64::from))
                    .collect();
                let pin_probe_start = Instant::now();
                let pinned_round_bytes: u64 = if buffer_oids_i64.is_empty() {
                    0
                } else {
                    Spi::get_one_with_args::<i64>(
                        "SELECT COALESCE(SUM(pg_catalog.pg_total_relation_size(o::oid)), 0)::bigint
                           FROM unnest($1::bigint[]) AS o",
                        &[buffer_oids_i64.clone().into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(0)
                    .max(0) as u64
                };
                apply_metrics.pinned_buffer_probe_ms = elapsed_ms(pin_probe_start);
                pinned_bytes = pinned_round_bytes;
                if max_pin_bytes > 0 && pinned_round_bytes > max_pin_bytes {
                    let budget = CatchupBudgetSnapshot {
                        elapsed_secs: ctx.started_at.elapsed().as_secs(),
                        max_build_duration_s: max_duration_s,
                        pinned_buffer_bytes: pinned_round_bytes,
                        max_pin_buffer_bytes: max_pin_bytes,
                        catchup_rounds,
                        max_catchup_rounds: max_rounds,
                        no_progress_rounds,
                        max_no_progress_rounds: max_no_progress,
                        converged: false,
                    };
                    log_catchup_abort(ctx, "SHADOW_PIN_BUFFER_EXCEEDED", &budget, &apply_metrics);
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_PIN_BUFFER_EXCEEDED".to_string(),
                        detail: format!(
                            "pinned change buffers ({pinned_round_bytes} bytes) exceeded limit ({max_pin_bytes} bytes)"
                        ),
                    });
                }

                // Compute writer-fenced safe upper bound using baseline-seeded WriterFences.
                let writer_fence_start = Instant::now();
                let cuts = compute_safe_upper_bound(&mut fences, Some(vec![ctx.pgt_id]), 1)?;
                apply_metrics.writer_fence_ms = elapsed_ms(writer_fence_start);
                let proposed_lsn = cuts
                    .bound(&[ctx.pgt_id])
                    .unwrap_or_else(|| "0/0".to_string());
                fenced_bound = proposed_lsn.clone();
                let proposed_u64 = lsn_to_u64(&proposed_lsn).map_err(|e| {
                    PgTrickleError::InternalError(format!(
                        "invalid proposed LSN {proposed_lsn:?}: {e}"
                    ))
                })?;

                let current_shadow_lsn = ctx
                    .frozen_sources
                    .first()
                    .map(|s| ctx.shadow_frontier.get_lsn(s.source_oid))
                    .unwrap_or_else(|| "0/0".to_string());
                let shadow_u64 = lsn_to_u64(&current_shadow_lsn).map_err(|e| {
                    PgTrickleError::InternalError(format!(
                        "invalid shadow frontier LSN {current_shadow_lsn:?}: {e}"
                    ))
                })?;

                if classify_catchup_bound(proposed_u64, shadow_u64)
                    == CatchupBoundDecision::HeldBack
                {
                    no_progress_rounds += 1;
                    Spi::run_with_args(
                        "UPDATE pgtrickle.pgt_shadow_builds
                            SET no_progress_rounds = $1,
                                updated_at = now()
                          WHERE build_id = $2 AND generation = $3 AND state = 'CATCHING_UP'",
                        &[
                            no_progress_rounds.into(),
                            ctx.build_id.into(),
                            ctx.generation.into(),
                        ],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                    return Ok(CatchupResult::HeldBack);
                }

                let new_frontier = build_uniform_frontier(
                    &ctx.frozen_sources,
                    &proposed_lsn,
                    &data_ts_frontier_now(),
                );
                let apply_window_start = Instant::now();
                let pin_probe_ms = apply_metrics.pinned_buffer_probe_ms;
                let writer_fence_ms = apply_metrics.writer_fence_ms;
                let mut window_metrics = apply_shadow_catchup_window(
                    ctx,
                    &live_st,
                    &ctx.shadow_frontier,
                    &new_frontier,
                )?;
                window_metrics.apply_window_ms = elapsed_ms(apply_window_start);
                window_metrics.pinned_buffer_probe_ms = pin_probe_ms;
                window_metrics.writer_fence_ms = writer_fence_ms;
                apply_metrics = window_metrics;
                let applied_rows = apply_metrics.applied_delta_rows;

                let frontier_persist_start = Instant::now();
                let new_frontier_json = new_frontier.to_json().map_err(|e| {
                    PgTrickleError::InternalError(format!("serialize shadow frontier: {e}"))
                })?;

                catchup_rounds += 1;
                no_progress_rounds = 0;
                ctx.last_catchup_rows = applied_rows;

                let updated = Spi::connect_mut(|client| {
                    let res = client.update(
                        "UPDATE pgtrickle.pgt_shadow_builds
                            SET shadow_frontier = $1::jsonb,
                                pin_frontier = $1::jsonb,
                                catchup_rounds = $2,
                                no_progress_rounds = 0,
                                last_catchup_rows = $3,
                                updated_at = now()
                          WHERE build_id = $4 AND generation = $5 AND state = 'CATCHING_UP'",
                        None,
                        &[
                            new_frontier_json.as_str().into(),
                            catchup_rounds.into(),
                            applied_rows.into(),
                            ctx.build_id.into(),
                            ctx.generation.into(),
                        ],
                    )?;
                    Ok::<usize, pgrx::spi::Error>(res.len())
                })
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

                if updated != 1 {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_CANCELLED".to_string(),
                        detail: "shadow build state changed concurrently during catch-up CAS"
                            .to_string(),
                    });
                }
                apply_metrics.frontier_persist_ms = elapsed_ms(frontier_persist_start);

                ctx.shadow_frontier = new_frontier;
                frontier_after = new_frontier_json;

                let pending_probe_start = Instant::now();
                let pending = count_pending_cdc_rows_capped(
                    &ctx.frozen_sources,
                    &proposed_lsn,
                    cutover_rows_threshold,
                )?;
                apply_metrics.pending_probe_ms = elapsed_ms(pending_probe_start);
                pending_cdc_rows = Some(pending);
                let pin_probe_start = Instant::now();
                let pinned_after_round: u64 = if buffer_oids_i64.is_empty() {
                    0
                } else {
                    Spi::get_one_with_args::<i64>(
                        "SELECT COALESCE(SUM(pg_catalog.pg_total_relation_size(o::oid)), 0)::bigint
                           FROM unnest($1::bigint[]) AS o",
                        &[buffer_oids_i64.into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(0)
                    .max(0) as u64
                };
                apply_metrics.pinned_buffer_probe_ms = apply_metrics
                    .pinned_buffer_probe_ms
                    .saturating_add(elapsed_ms(pin_probe_start));
                pinned_bytes = pinned_after_round;
                if let Some((code, detail)) =
                    check_catchup_resource_limits(&CatchupBudgetSnapshot {
                        elapsed_secs: ctx.started_at.elapsed().as_secs(),
                        max_build_duration_s: max_duration_s,
                        pinned_buffer_bytes: pinned_after_round,
                        max_pin_buffer_bytes: max_pin_bytes,
                        catchup_rounds,
                        max_catchup_rounds: max_rounds,
                        no_progress_rounds: 0,
                        max_no_progress_rounds: max_no_progress,
                        converged: pending <= cutover_rows_threshold,
                    })
                {
                    let budget = CatchupBudgetSnapshot {
                        elapsed_secs: ctx.started_at.elapsed().as_secs(),
                        max_build_duration_s: max_duration_s,
                        pinned_buffer_bytes: pinned_after_round,
                        max_pin_buffer_bytes: max_pin_bytes,
                        catchup_rounds,
                        max_catchup_rounds: max_rounds,
                        no_progress_rounds: 0,
                        max_no_progress_rounds: max_no_progress,
                        converged: pending <= cutover_rows_threshold,
                    };
                    log_catchup_abort(ctx, code, &budget, &apply_metrics);
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: code.to_string(),
                        detail,
                    });
                }
                if pending <= cutover_rows_threshold {
                    let total_ms = catchup_start.elapsed().as_millis() as i64;
                    ctx.catchup_total_ms = total_ms;
                    Spi::run_with_args(
                        "UPDATE pgtrickle.pgt_shadow_builds
                            SET catchup_total_ms = $1,
                                updated_at = now()
                          WHERE build_id = $2 AND generation = $3",
                        &[total_ms.into(), ctx.build_id.into(), ctx.generation.into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

                    if !transition_shadow_build_state(
                        ctx.build_id,
                        ctx.generation,
                        ShadowBuildState::CatchingUp,
                        ShadowBuildState::StagingDiff,
                        None,
                        None,
                    )? {
                        return Err(PgTrickleError::ShadowBuildAborted {
                            code: "SHADOW_CANCELLED".to_string(),
                            detail: "shadow build cancelled at catch-up completion".to_string(),
                        });
                    }
                    Ok(CatchupResult::Converged { applied_rows })
                } else {
                    Ok(CatchupResult::Progressed { applied_rows })
                }
            },
        ))?;

        if matches!(round_outcome, CatchupResult::Progressed { .. })
            && pending_cdc_rows.unwrap_or_default() > cutover_rows_threshold
            && catchup_rounds % 5 == 0
        {
            let diagnostic_start = Instant::now();
            let diagnostic = shadow_transaction(AssertUnwindSafe(|| {
                count_pending_cdc_rows_capped(&ctx.frozen_sources, &fenced_bound, 100_000)
            }));
            apply_metrics.diagnostic_pending_probe_ms = elapsed_ms(diagnostic_start);
            match diagnostic {
                Ok(rows) => {
                    apply_metrics.diagnostic_pending_saturated = rows > 100_000;
                    apply_metrics.diagnostic_pending_rows = Some(rows);
                }
                Err(error) => pgrx::warning!(
                    "[pg_trickle] SHADOW_CATCHUP_DIAGNOSTIC_PROBE_FAILED build_id={} generation={} round={} error={}",
                    ctx.build_id,
                    ctx.generation,
                    round_number,
                    error
                ),
            }
        }

        let outcome_name = match round_outcome {
            CatchupResult::HeldBack => "held_back",
            CatchupResult::Progressed { .. } => "progressed",
            CatchupResult::Converged { .. } => "converged",
        };
        let elapsed_s = ctx.started_at.elapsed().as_secs();
        let pending_rows = pending_cdc_rows.unwrap_or(-1);
        let round_ms = elapsed_ms(round_start);
        let apply_component_ms = apply_metrics
            .cdc_staging_ms
            .saturating_add(apply_metrics.direct_append_classification_ms)
            .saturating_add(apply_metrics.dvm_generation_ms)
            .saturating_add(apply_metrics.bounded_source_ms)
            .saturating_add(apply_metrics.delta_materialization_ms)
            .saturating_add(apply_metrics.shadow_apply_ms);
        let apply_unattributed_ms = apply_metrics
            .apply_window_ms
            .saturating_sub(apply_component_ms);
        let round_accounted_ms = apply_metrics
            .pinned_buffer_probe_ms
            .saturating_add(apply_metrics.writer_fence_ms)
            .saturating_add(apply_metrics.apply_window_ms)
            .saturating_add(apply_metrics.frontier_persist_ms)
            .saturating_add(apply_metrics.pending_probe_ms)
            .saturating_add(apply_metrics.diagnostic_pending_probe_ms);
        let round_unattributed_ms = round_ms.saturating_sub(round_accounted_ms);
        pgrx::log!(
            "[pg_trickle] SHADOW_CATCHUP_ROUND build_id={} generation={} round={} progress_rounds={} outcome={} round_ms={} round_accounted_ms={} round_unattributed_ms={} frontier_before={} frontier_after={} fenced_bound={} cdc_input_rows_estimate={} cdc_stage_bytes={} cdc_stage_temp_read_bytes={} cdc_stage_temp_write_bytes={} cdc_stage_temp_extend_bytes={} cdc_stage_temp_hits={} delta_work_mem_mb={} delta_materialized_rows={} delta_materialized_bytes={} delta_temp_read_bytes={} delta_temp_write_bytes={} delta_temp_extend_bytes={} delta_temp_hits={} applied_delta_rows={} delta_apply_path={} direct_append_insert_events={} direct_append_complex_events={} direct_class_temp_read_bytes={} direct_class_temp_write_bytes={} direct_class_temp_extend_bytes={} direct_class_temp_hits={} shadow_apply_temp_read_bytes={} shadow_apply_temp_write_bytes={} shadow_apply_temp_extend_bytes={} shadow_apply_temp_hits={} pending_probe_sampled={} pending_cdc_rows_capped={} pending_saturated={} diagnostic_pending_probe_sampled={} diagnostic_pending_rows_capped={} diagnostic_pending_saturated={} heldback_rounds={} pinned_buffer_bytes={} pin_budget_bytes={} duration_budget_s={} duration_remaining_s={} rounds_remaining={} pinned_buffer_probe_ms={} writer_fence_ms={} apply_window_ms={} apply_unattributed_ms={} frontier_persist_ms={} pending_probe_ms={} diagnostic_pending_probe_ms={} cdc_staging_ms={} direct_append_classification_ms={} dvm_generation_ms={} bounded_source_ms={} delta_materialization_ms={} shadow_apply_ms={}",
            ctx.build_id,
            ctx.generation,
            round_number,
            catchup_rounds,
            outcome_name,
            round_ms,
            round_accounted_ms,
            round_unattributed_ms,
            frontier_before,
            frontier_after,
            fenced_bound,
            apply_metrics.cdc_input_rows_estimate,
            apply_metrics.cdc_stage_bytes,
            apply_metrics.cdc_stage_temp_read_bytes,
            apply_metrics.cdc_stage_temp_write_bytes,
            apply_metrics.cdc_stage_temp_extend_bytes,
            apply_metrics.cdc_stage_temp_hits,
            apply_metrics.delta_work_mem_mb,
            apply_metrics.delta_materialized_rows,
            apply_metrics.delta_materialized_bytes,
            apply_metrics.delta_temp_read_bytes,
            apply_metrics.delta_temp_write_bytes,
            apply_metrics.delta_temp_extend_bytes,
            apply_metrics.delta_temp_hits,
            apply_metrics.applied_delta_rows,
            apply_metrics.delta_apply_path,
            apply_metrics.direct_append_insert_events,
            apply_metrics.direct_append_complex_events,
            apply_metrics.direct_class_temp_read_bytes,
            apply_metrics.direct_class_temp_write_bytes,
            apply_metrics.direct_class_temp_extend_bytes,
            apply_metrics.direct_class_temp_hits,
            apply_metrics.shadow_apply_temp_read_bytes,
            apply_metrics.shadow_apply_temp_write_bytes,
            apply_metrics.shadow_apply_temp_extend_bytes,
            apply_metrics.shadow_apply_temp_hits,
            pending_cdc_rows.is_some(),
            pending_rows,
            pending_rows > cutover_rows_threshold,
            apply_metrics.diagnostic_pending_rows.is_some(),
            apply_metrics.diagnostic_pending_rows.unwrap_or(-1),
            apply_metrics.diagnostic_pending_saturated,
            no_progress_rounds,
            pinned_bytes,
            max_pin_bytes,
            max_duration_s,
            if max_duration_s > 0 {
                i64::from(max_duration_s) - elapsed_s as i64
            } else {
                -1
            },
            max_rounds - catchup_rounds,
            apply_metrics.pinned_buffer_probe_ms,
            apply_metrics.writer_fence_ms,
            apply_metrics.apply_window_ms,
            apply_unattributed_ms,
            apply_metrics.frontier_persist_ms,
            apply_metrics.pending_probe_ms,
            apply_metrics.diagnostic_pending_probe_ms,
            apply_metrics.cdc_staging_ms,
            apply_metrics.direct_append_classification_ms,
            apply_metrics.dvm_generation_ms,
            apply_metrics.bounded_source_ms,
            apply_metrics.delta_materialization_ms,
            apply_metrics.shadow_apply_ms,
        );

        match round_outcome {
            CatchupResult::Converged { .. } => {
                if let Some((code, detail)) = check_catchup_limits(&CatchupBudgetSnapshot {
                    elapsed_secs: ctx.started_at.elapsed().as_secs(),
                    max_build_duration_s: max_duration_s,
                    pinned_buffer_bytes: pinned_bytes,
                    max_pin_buffer_bytes: max_pin_bytes,
                    catchup_rounds,
                    max_catchup_rounds: max_rounds,
                    no_progress_rounds,
                    max_no_progress_rounds: max_no_progress,
                    converged: true,
                }) {
                    log_catchup_abort(
                        ctx,
                        code,
                        &CatchupBudgetSnapshot {
                            elapsed_secs: ctx.started_at.elapsed().as_secs(),
                            max_build_duration_s: max_duration_s,
                            pinned_buffer_bytes: pinned_bytes,
                            max_pin_buffer_bytes: max_pin_bytes,
                            catchup_rounds,
                            max_catchup_rounds: max_rounds,
                            no_progress_rounds,
                            max_no_progress_rounds: max_no_progress,
                            converged: true,
                        },
                        &apply_metrics,
                    );
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: code.to_string(),
                        detail,
                    });
                }
                if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name {
                    BackgroundWorker::transaction(AssertUnwindSafe(|| {
                        crate::refresh::shadow_test_barrier(
                            st.pgt_id,
                            &st.pgt_name,
                            "shadow_after_catchup",
                        );
                    }));
                }
                return Ok(());
            }
            CatchupResult::HeldBack => {
                if let Some((code, detail)) = check_catchup_limits(&CatchupBudgetSnapshot {
                    elapsed_secs: ctx.started_at.elapsed().as_secs(),
                    max_build_duration_s: max_duration_s,
                    pinned_buffer_bytes: pinned_bytes,
                    max_pin_buffer_bytes: max_pin_bytes,
                    catchup_rounds,
                    max_catchup_rounds: max_rounds,
                    no_progress_rounds,
                    max_no_progress_rounds: max_no_progress,
                    converged: false,
                }) {
                    log_catchup_abort(
                        ctx,
                        code,
                        &CatchupBudgetSnapshot {
                            elapsed_secs: ctx.started_at.elapsed().as_secs(),
                            max_build_duration_s: max_duration_s,
                            pinned_buffer_bytes: pinned_bytes,
                            max_pin_buffer_bytes: max_pin_bytes,
                            catchup_rounds,
                            max_catchup_rounds: max_rounds,
                            no_progress_rounds,
                            max_no_progress_rounds: max_no_progress,
                            converged: false,
                        },
                        &apply_metrics,
                    );
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: code.to_string(),
                        detail,
                    });
                }
                if !BackgroundWorker::wait_latch(Some(Duration::from_millis(50))) {
                    log_catchup_abort(
                        ctx,
                        "SHADOW_INTERRUPTED",
                        &CatchupBudgetSnapshot {
                            elapsed_secs: ctx.started_at.elapsed().as_secs(),
                            max_build_duration_s: max_duration_s,
                            pinned_buffer_bytes: pinned_bytes,
                            max_pin_buffer_bytes: max_pin_bytes,
                            catchup_rounds,
                            max_catchup_rounds: max_rounds,
                            no_progress_rounds,
                            max_no_progress_rounds: max_no_progress,
                            converged: false,
                        },
                        &apply_metrics,
                    );
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_INTERRUPTED".to_string(),
                        detail: "shadow worker interrupted while waiting on writer holdback"
                            .to_string(),
                    });
                }
            }
            CatchupResult::Progressed { .. } => {
                if let Some((code, detail)) = check_catchup_limits(&CatchupBudgetSnapshot {
                    elapsed_secs: ctx.started_at.elapsed().as_secs(),
                    max_build_duration_s: max_duration_s,
                    pinned_buffer_bytes: pinned_bytes,
                    max_pin_buffer_bytes: max_pin_bytes,
                    catchup_rounds,
                    max_catchup_rounds: max_rounds,
                    no_progress_rounds,
                    max_no_progress_rounds: max_no_progress,
                    converged: false,
                }) {
                    log_catchup_abort(
                        ctx,
                        code,
                        &CatchupBudgetSnapshot {
                            elapsed_secs: ctx.started_at.elapsed().as_secs(),
                            max_build_duration_s: max_duration_s,
                            pinned_buffer_bytes: pinned_bytes,
                            max_pin_buffer_bytes: max_pin_bytes,
                            catchup_rounds,
                            max_catchup_rounds: max_rounds,
                            no_progress_rounds,
                            max_no_progress_rounds: max_no_progress,
                            converged: false,
                        },
                        &apply_metrics,
                    );
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: code.to_string(),
                        detail,
                    });
                }
            }
        }
    }
}

fn pending_probe_limit(cap: i64) -> i64 {
    cap.saturating_add(1).max(1)
}

fn pending_probe_remaining(total: i64, cap: i64) -> i64 {
    pending_probe_limit(cap).saturating_sub(total).max(0)
}

fn count_pending_cdc_rows_capped(
    frozen_sources: &[crate::refresh::shadow_lifecycle::FrozenSourceEntry],
    lsn: &str,
    cap: i64,
) -> Result<i64, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let limit = pending_probe_limit(cap);
    let mut total: i64 = 0;
    for entry in frozen_sources {
        let remaining = pending_probe_remaining(total, cap);
        if remaining == 0 {
            return Ok(total);
        }
        let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(entry.source_oid));
        let qualified = crate::sql_builder::qualified(&change_schema, &buf_name);
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format — qualified uses sql_builder::qualified on catalog-derived schema/buffer names.
        let cnt = Spi::get_one_with_args::<i64>(
            &format!(
                "SELECT count(*)::bigint FROM (SELECT 1 FROM {qualified} WHERE lsn > $1::pg_lsn LIMIT $2) sub"
            ),
            &[lsn.into(), remaining.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(0);
        total = total.saturating_add(cnt).min(limit);
        if total == limit {
            return Ok(total);
        }
    }
    Ok(total)
}

fn sparse_keyed_dispatch_enabled(
    requested: bool,
    has_keyless_source: bool,
    unique_row_id_index: bool,
    has_count_column: bool,
) -> bool {
    requested && !has_keyless_source && unique_row_id_index && !has_count_column
}

fn shadow_has_unique_row_id_index(ctx: &ShadowBuildContext) -> Result<bool, PgTrickleError> {
    let index_name = format!("{}_row_id_idx", ctx.shadow_table_name);
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
             SELECT 1
               FROM pg_catalog.pg_index i
               JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
               JOIN pg_catalog.pg_attribute a
                 ON a.attrelid = i.indrelid AND a.attname = '__pgt_row_id' AND a.attnum > 0
              WHERE i.indrelid = $1 AND idx.relname = $2
                AND i.indisunique AND i.indisvalid AND i.indisready
                AND i.indpred IS NULL AND i.indexprs IS NULL
                AND i.indnkeyatts = 1 AND i.indkey[0] = a.attnum
         )",
        &[ctx.shadow_relid.into(), index_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|unique| unique.unwrap_or(false))
}

fn shadow_direct_append_indexes_eligible(ctx: &ShadowBuildContext) -> Result<bool, PgTrickleError> {
    // Keep the engine identity index contract and allow the ordinary
    // nonunique B-tree reporting indexes used by #1612. Other index shapes
    // still fall back until their maintenance cost is measured.
    let row_id_index_name = format!("{}_row_id_idx", ctx.shadow_table_name);
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
             SELECT 1
               FROM pg_catalog.pg_index i
               JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
               JOIN pg_catalog.pg_am am ON am.oid = idx.relam
               JOIN pg_catalog.pg_attribute a
                 ON a.attrelid = i.indrelid AND a.attname = '__pgt_row_id' AND a.attnum > 0
              WHERE i.indrelid = $1 AND idx.relname = $2
                AND i.indisvalid AND i.indisready AND i.indpred IS NULL
                AND am.amname = 'btree'
                AND ((i.indisunique AND i.indexprs IS NULL
                      AND i.indnkeyatts = 1 AND i.indkey[0] = a.attnum)
                  OR (NOT i.indisunique AND i.indexprs IS NOT NULL
                      AND i.indnkeyatts = 1
                      AND pg_catalog.pg_get_expr(i.indexprs, i.indrelid)
                          = 'pgtrickle.row_probe_v1(__pgt_row_id)'))
         )
         AND NOT EXISTS (
             SELECT 1
               FROM pg_catalog.pg_index i
               JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
               JOIN pg_catalog.pg_am am ON am.oid = idx.relam
              WHERE i.indrelid = $1 AND i.indisvalid AND i.indisready
                AND idx.relname <> $2
                AND (i.indisunique OR am.amname <> 'btree'
                     OR i.indpred IS NOT NULL OR i.indexprs IS NOT NULL)
         )",
        &[ctx.shadow_relid.into(), row_id_index_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|eligible| eligible.unwrap_or(false))
}

fn raw_delta_is_insert_only_and_conflict_free(
    raw_delta: &str,
    shadow: &str,
    is_deduplicated: bool,
) -> Result<bool, PgTrickleError> {
    let unique_ids = if is_deduplicated {
        "TRUE".to_string()
    } else {
        format!("(SELECT count(*) = count(DISTINCT __pgt_row_id) FROM {raw_delta})")
    };
    let sql = format!(
        "SELECT {unique_ids}
             AND NOT EXISTS (
                 SELECT 1 FROM {raw_delta} d
                  WHERE d.__pgt_action IS DISTINCT FROM 'I'
             )
             AND NOT EXISTS (
                 SELECT 1 FROM {raw_delta} d
                 JOIN {shadow} st
                   ON pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id)
                  AND st.__pgt_row_id = d.__pgt_row_id
             )"
    );
    // nosemgrep: rust.spi.query.dynamic-format — raw_delta and shadow are internal, quoted relation names.
    Spi::get_one::<bool>(&sql)
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        .map(|eligible| eligible.unwrap_or(false))
}

/// Side-effect-free differential apply targeting `__pgt_shadow_*` only.
///
/// Forbids elective FULL fallback, GC, compaction, downstream capture, and
/// live catalog mutations. Fails closed on `action = 'T'` (`TRUNCATE`) barriers.
fn apply_shadow_catchup_window(
    ctx: &ShadowBuildContext,
    st: &StreamTableMeta,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
) -> Result<CatchupApplyMetrics, PgTrickleError> {
    let mut metrics = CatchupApplyMetrics::default();
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let dependencies = StDependency::get_for_st(st.pgt_id)?;

    // 1. Fail closed on TRUNCATE barrier ('T') and check whether any changes exist.
    let mut any_changes = false;
    for entry in &ctx.frozen_sources {
        let prev_lsn = prev_frontier.get_lsn(entry.source_oid);
        let new_lsn = new_frontier.get_lsn(entry.source_oid);
        let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(entry.source_oid));
        let qualified = crate::sql_builder::qualified(&change_schema, &buf_name);

        // nosemgrep: rust.spi.get_one_with_args.dynamic-format — qualified uses sql_builder::qualified on catalog-derived buffer names.
        let has_truncate = Spi::get_one_with_args::<bool>(
            &format!(
                "SELECT EXISTS (
                     SELECT 1 FROM {qualified}
                      WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn AND action = 'T'
                 )"
            ),
            &[prev_lsn.as_str().into(), new_lsn.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);
        if has_truncate {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_TRUNCATE_BARRIER".to_string(),
                detail: format!(
                    "source OID {} recorded TRUNCATE ('T') in ({prev_lsn}, {new_lsn}] during shadow catch-up",
                    entry.source_oid
                ),
            });
        }

        if !any_changes {
            // nosemgrep: rust.spi.get_one_with_args.dynamic-format — qualified uses sql_builder::qualified on catalog-derived buffer names.
            any_changes = Spi::get_one_with_args::<bool>(
                &format!(
                    "SELECT EXISTS (
                         SELECT 1 FROM {qualified}
                          WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn
                     )"
                ),
                &[prev_lsn.as_str().into(), new_lsn.as_str().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
        }
    }

    if !any_changes {
        return Ok(metrics);
    }

    // 2. Re-verify source RLS & function hashes fail-closed.
    let owner_oid = crate::api::security_context::stream_execution_context(st)?.owner_oid;
    let source_oids = ctx.frozen_source_oids_u32();
    if let Some(rls_source) = crate::cdc::first_rls_source_for_role(&source_oids, owner_oid)? {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_RLS_CHANGED".to_string(),
            detail: format!("source '{rls_source}' enabled RLS during shadow catch-up"),
        });
    }
    if crate::refresh::merge::check_proc_hashes_changed(st) {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_FUNCTION_DRIFT".to_string(),
            detail: "function body hash changed during shadow catch-up".to_string(),
        });
    }

    // 3. Stage bounded CDC window (lazy bounded-source views; skips full inverse copy unless needed).
    let cdc_io_before = temp_relation_io_stats()?;
    let cdc_staging_start = Instant::now();
    let mut delta_stage = DeltaStage::prepare(st, &dependencies, prev_frontier, new_frontier)?;
    // Fresh CDC temp tables lack statistics; catch-up DVM can otherwise choose quadratic joins.
    for table in delta_stage.source_tables().values() {
        // nosemgrep: rust.spi.run.dynamic-format — source_tables contains only quoted pg_temp relation names created above.
        Spi::run(&format!("ANALYZE {table}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let rows = Spi::get_one_with_args::<i64>(
            "SELECT COALESCE(reltuples, 0)::bigint FROM pg_catalog.pg_class WHERE oid = pg_catalog.to_regclass($1)",
            &[table.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(0);
        metrics.cdc_input_rows_estimate = metrics.cdc_input_rows_estimate.saturating_add(rows);
    }
    let runtime_tuning = st.runtime_tuning();
    crate::refresh::apply_delta_execution_settings(&runtime_tuning);
    metrics.delta_work_mem_mb = runtime_tuning.delta_work_mem_mb;
    metrics.cdc_stage_bytes = staged_source_bytes(&delta_stage)?;
    let cdc_io = temp_relation_io_stats()?.since(cdc_io_before);
    metrics.cdc_stage_temp_read_bytes = cdc_io.read_bytes;
    metrics.cdc_stage_temp_write_bytes = cdc_io.write_bytes;
    metrics.cdc_stage_temp_extend_bytes = cdc_io.extend_bytes;
    metrics.cdc_stage_temp_hits = cdc_io.hits;
    metrics.cdc_staging_ms = elapsed_ms(cdc_staging_start);

    let shadow_quoted = format!(
        "{}.{}",
        quote_identifier(&ctx.pgt_schema),
        quote_identifier(&ctx.shadow_table_name),
    );
    let direct_class_io_before = temp_relation_io_stats()?;
    let mut direct_append_delta = None;
    let mut direct_append_partitioned = false;
    let direct_indexes_start = Instant::now();
    let direct_requested = crate::config::pg_trickle_shadow_direct_append_experimental();
    let direct_indexes_eligible = direct_requested && shadow_direct_append_indexes_eligible(ctx)?;
    metrics.direct_append_classification_ms = elapsed_ms(direct_indexes_start);
    if direct_indexes_eligible {
        let insert_only_start = Instant::now();
        let insert_only = staged_window_is_insert_only(&delta_stage)?;
        let mixed_requested = crate::config::pg_trickle_shadow_direct_append_mixed_experimental()
            && !crate::config::pg_trickle_shadow_experimental_sparse_catchup();
        metrics.direct_append_classification_ms = metrics
            .direct_append_classification_ms
            .saturating_add(elapsed_ms(insert_only_start));
        if insert_only || mixed_requested {
            let direct_generation_start = Instant::now();
            let direct_candidate = crate::refresh::with_stream_owner(st, || {
                dvm::generate_direct_append_delta_query(
                    &st.defining_query,
                    delta_stage.source_tables(),
                )
            })?;
            metrics.dvm_generation_ms = elapsed_ms(direct_generation_start);
            if let Some((sql, columns)) = direct_candidate
                && !st.temporal_mode
                && !columns.iter().any(|column| column == "__pgt_count")
                && columns == get_st_user_columns(st)
            {
                if insert_only {
                    let conflict_check_start = Instant::now();
                    let conflict_free = direct_append_conflict_free(st, &shadow_quoted, &sql)?;
                    metrics.direct_append_classification_ms = metrics
                        .direct_append_classification_ms
                        .saturating_add(elapsed_ms(conflict_check_start));
                    if conflict_free {
                        direct_append_delta = Some((sql, columns));
                    }
                } else if mixed_requested {
                    let classification_start = Instant::now();
                    let (histories, append_events, complex_events) =
                        staged_identity_histories(st, &delta_stage)?;
                    metrics.direct_append_classification_ms = metrics
                        .direct_append_classification_ms
                        .saturating_add(elapsed_ms(classification_start));
                    if append_events > 0 && append_events >= complex_events {
                        let append_sources =
                            direct_append_sources(delta_stage.source_tables(), &histories);
                        let generation_start = Instant::now();
                        let append_candidate = crate::refresh::with_stream_owner(st, || {
                            dvm::generate_direct_append_delta_query(
                                &st.defining_query,
                                &append_sources,
                            )
                        })?;
                        metrics.dvm_generation_ms = metrics
                            .dvm_generation_ms
                            .saturating_add(elapsed_ms(generation_start));
                        if let Some((append_sql, append_columns)) = append_candidate
                            && append_columns == columns
                        {
                            let conflict_check_start = Instant::now();
                            let conflict_free =
                                direct_append_conflict_free(st, &shadow_quoted, &append_sql)?;
                            metrics.direct_append_classification_ms = metrics
                                .direct_append_classification_ms
                                .saturating_add(elapsed_ms(conflict_check_start));
                            if conflict_free {
                                let partition_start = Instant::now();
                                let full_sources =
                                    partition_staged_sources(st, &delta_stage, &histories)?;
                                metrics.direct_append_classification_ms = metrics
                                    .direct_append_classification_ms
                                    .saturating_add(elapsed_ms(partition_start));
                                let full_append_sources =
                                    direct_append_sources(&full_sources, &histories);
                                let generation_start = Instant::now();
                                let full_append_candidate =
                                    crate::refresh::with_stream_owner(st, || {
                                        dvm::generate_direct_append_delta_query(
                                            &st.defining_query,
                                            &full_append_sources,
                                        )
                                    })?;
                                metrics.dvm_generation_ms = metrics
                                    .dvm_generation_ms
                                    .saturating_add(elapsed_ms(generation_start));
                                let Some((full_append_sql, full_append_columns)) =
                                    full_append_candidate
                                else {
                                    return Err(PgTrickleError::InternalError(
                                        "append-eligible Shadow FULL plan changed after CDC partitioning"
                                            .into(),
                                    ));
                                };
                                if full_append_columns != columns {
                                    return Err(PgTrickleError::InternalError(
                                        "append-eligible Shadow FULL columns changed after CDC partitioning"
                                            .into(),
                                    ));
                                }
                                // The append identity set was checked against the shadow above.
                                // Partitioning only renames the immutable staged window and moves
                                // complex identities to another temp relation under the writer fence.
                                metrics.direct_append_insert_events = append_events;
                                metrics.direct_append_complex_events = complex_events;
                                direct_append_delta = Some((full_append_sql, columns));
                                direct_append_partitioned = true;
                            }
                        }
                    }
                }
            }
        }
    }
    let direct_class_io = temp_relation_io_stats()?.since(direct_class_io_before);
    metrics.direct_class_temp_read_bytes = direct_class_io.read_bytes;
    metrics.direct_class_temp_write_bytes = direct_class_io.write_bytes;
    metrics.direct_class_temp_extend_bytes = direct_class_io.extend_bytes;
    metrics.direct_class_temp_hits = direct_class_io.hits;

    if let Some((direct_sql, user_cols)) = direct_append_delta.as_ref()
        && !direct_append_partitioned
    {
        let user_col_list = format_col_list(user_cols);
        let plan_query = format!(
            "SELECT __pgt_delta.__pgt_row_id, {user_col_list} \
               FROM ({direct_sql}) AS __pgt_delta \
              WHERE __pgt_delta.__pgt_action = 'I'"
        );
        capture_shadow_catchup_plan(st, &plan_query)?;
        Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Spi::run("SET LOCAL row_security = off") // nosemgrep: sql.row-security.disabled — privileged shadow apply into extension-owned shadow table.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let apply_io_before = temp_relation_io_stats()?;
        let shadow_apply_start = Instant::now();
        let applied = apply_direct_append_query(st, &shadow_quoted, direct_sql, user_cols)?;
        metrics.shadow_apply_ms = elapsed_ms(shadow_apply_start);
        let apply_io = temp_relation_io_stats()?.since(apply_io_before);
        metrics.shadow_apply_temp_read_bytes = apply_io.read_bytes;
        metrics.shadow_apply_temp_write_bytes = apply_io.write_bytes;
        metrics.shadow_apply_temp_extend_bytes = apply_io.extend_bytes;
        metrics.shadow_apply_temp_hits = apply_io.hits;
        metrics.applied_delta_rows = applied;
        metrics.delta_apply_path = "direct_append";
        if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name {
            crate::refresh::shadow_test_barrier(
                st.pgt_id,
                &st.pgt_name,
                "shadow_after_direct_append",
            );
        }
        if let Err(e) = delta_stage.verify_and_cleanup_bounded_views() {
            return match e {
                PgTrickleError::UnsupportedOperator(msg) if msg.contains("TRUNCATE") => {
                    Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_TRUNCATE_BARRIER".to_string(),
                        detail: msg,
                    })
                }
                other => Err(other),
            };
        }
        return Ok(metrics);
    }

    // 4. Generate concrete DVM delta SQL without touching live MERGE_TEMPLATE_CACHE.
    let dvm_generation_start = Instant::now();
    let delta_result = dvm::generate_delta_query_staged(
        st.pgt_id,
        &st.defining_query,
        prev_frontier,
        new_frontier,
        &ctx.pgt_schema,
        &ctx.pgt_name,
        Some(st),
    )?;
    metrics.dvm_generation_ms = metrics
        .dvm_generation_ms
        .saturating_add(elapsed_ms(dvm_generation_start));

    let bounded_source_start = Instant::now();
    delta_stage.ensure_bounded_sources(st, &delta_result.required_bounded_sources)?;
    metrics.bounded_source_ms = elapsed_ms(bounded_source_start);

    let user_cols = if delta_result.output_columns.is_empty() {
        get_st_user_columns(st)
    } else {
        delta_result.output_columns.clone()
    };
    let user_col_list = format_col_list(&user_cols);
    let delta_io_before = temp_relation_io_stats()?;
    let delta_materialization_start = Instant::now();
    let sparse_requested = crate::config::pg_trickle_shadow_experimental_sparse_catchup();
    let sparse_index = if sparse_requested {
        shadow_has_unique_row_id_index(ctx)?
    } else {
        false
    };
    let has_count_column = user_cols.iter().any(|column| column == "__pgt_count");
    let sparse_enabled = sparse_keyed_dispatch_enabled(
        sparse_requested,
        st.has_keyless_source,
        sparse_index,
        has_count_column,
    );
    if sparse_requested {
        pgrx::log!(
            "[pg_trickle] SHADOW_SPARSE_CATCHUP_DISPATCH pgt_id={} enabled={} keyless_source={} key_changed={} unique_row_id_index={} count_column={}",
            st.pgt_id,
            sparse_enabled,
            st.has_keyless_source,
            delta_result.has_key_changed,
            sparse_index,
            has_count_column,
        );
    }
    let sparse_weight_split = sparse_requested
        && delta_result.supports_keyed_union_identity_split
        && st.has_keyless_source
        && !has_count_column
        && !delta_result.has_key_changed;
    let mut sparse_insert_only = false;
    let mut merge_using_clause: Option<String> = None;
    let mut delta_apply_path = if sparse_weight_split {
        "sparse_keyed_union_id_split"
    } else if st.has_keyless_source {
        "keyless"
    } else {
        "merge"
    };

    // 5. Materialize the DVM output; experimental keyed dispatch first proves
    // insert-only eligibility from this exact staged output before any mutation.
    let (delta_table, delta_rows, delta_bytes) = if sparse_enabled {
        let raw_basename = format!("__pgt_raw_delta_{}", st.pgt_id);
        let raw_select = format!("SELECT * FROM ({}) AS d", delta_result.delta_sql);
        capture_shadow_catchup_plan(st, &raw_select)?;
        let raw_table = crate::refresh::with_stream_owner(st, || {
            crate::refresh::prepare_owner_temp_table(st, &raw_basename, &raw_select)
        })?;
        let raw_rows = crate::refresh::with_stream_owner(st, || {
            Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — both names are internally generated and owner-qualified.
                let res = client
                    .update(&format!("INSERT INTO {raw_table} {raw_select}"), None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<i64, PgTrickleError>(res.len() as i64)
            })
        })?;
        if raw_delta_is_insert_only_and_conflict_free(
            &raw_table,
            &shadow_quoted,
            delta_result.is_deduplicated,
        )? {
            sparse_insert_only = true;
            delta_apply_path = "sparse_keyed_insert";
            let bytes = temp_relation_bytes(&raw_table)?;
            (raw_table, raw_rows, bytes)
        } else if delta_result.is_deduplicated {
            let raw_sql = format!("SELECT * FROM {raw_table}");
            let using_sql = if delta_result.has_key_changed {
                format!(
                    "(SELECT * FROM {raw_table} AS __d \
                     WHERE NOT (__d.__pgt_action = 'D' AND __d.__pgt_key_changed = FALSE))"
                )
            } else {
                format!("({raw_sql})")
            };
            let count_sql = format!("SELECT count(*) FROM {using_sql} AS d");
            // nosemgrep: rust.spi.query.dynamic-format — raw_table is an internally generated pg_temp relation.
            let delta_rows = Spi::get_one::<i64>(&count_sql)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0);
            merge_using_clause = Some(using_sql);
            delta_apply_path = "merge_fallback";
            let bytes = temp_relation_bytes(&raw_table)?;
            (raw_table, delta_rows, bytes)
        } else {
            let raw_sql = format!("SELECT * FROM {raw_table}");
            let using_sql = build_weight_agg_using(&raw_sql, &user_col_list);
            let delta_basename = format!("__pgt_delta_{}", st.pgt_id);
            let delta_select = format!("SELECT * FROM {using_sql} AS d");
            capture_shadow_catchup_plan(st, &delta_select)?;
            let delta_table = crate::refresh::with_stream_owner(st, || {
                crate::refresh::prepare_owner_temp_table(st, &delta_basename, &delta_select)
            })?;
            let delta_rows = crate::refresh::with_stream_owner(st, || {
                Spi::connect_mut(|client| {
                    // nosemgrep: rust.spi.connect_mut.dynamic-format — relation names are internal and delta_select is generated from staged DVM output.
                    let res = client
                        .update(
                            &format!("INSERT INTO {delta_table} {delta_select}"),
                            None,
                            &[],
                        )
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                    Ok::<i64, PgTrickleError>(res.len() as i64)
                })
            })?;
            delta_apply_path = "merge_fallback";
            let bytes =
                temp_relation_bytes(&raw_table)?.saturating_add(temp_relation_bytes(&delta_table)?);
            (delta_table, delta_rows, bytes)
        }
    } else {
        let using_sql = if delta_result.is_deduplicated && delta_result.has_key_changed {
            format!(
                "(SELECT * FROM ({}) __d WHERE NOT (__d.__pgt_action = 'D' AND __d.__pgt_key_changed = FALSE))",
                delta_result.delta_sql
            )
        } else if delta_result.is_deduplicated {
            format!("({})", delta_result.delta_sql)
        } else if sparse_weight_split {
            build_keyless_weight_agg_with_unique_id_split(&delta_result.delta_sql, &user_col_list)
        } else if st.has_keyless_source {
            build_keyless_weight_agg_with_unique_fast_path(&delta_result.delta_sql, &user_col_list)
        } else {
            build_weight_agg_using(&delta_result.delta_sql, &user_col_list)
        };
        let delta_basename = format!("__pgt_delta_{}", st.pgt_id);
        let delta_select = format!("SELECT * FROM {using_sql} AS d");
        capture_shadow_catchup_plan(st, &delta_select)?;
        let delta_table = crate::refresh::with_stream_owner(st, || {
            crate::refresh::prepare_owner_temp_table(st, &delta_basename, &delta_select)
        })?;
        let delta_rows = crate::refresh::with_stream_owner(st, || {
            Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — delta_table is quoted pg_temp relation and delta_select is DVM delta SQL.
                let res = client
                    .update(
                        &format!("INSERT INTO {delta_table} {delta_select}"),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<i64, PgTrickleError>(res.len() as i64)
            })
        })?;
        let bytes = temp_relation_bytes(&delta_table)?;
        (delta_table, delta_rows, bytes)
    };
    metrics.delta_materialization_ms = elapsed_ms(delta_materialization_start);
    metrics.delta_materialized_rows = delta_rows;
    metrics.delta_materialized_bytes = delta_bytes;
    let delta_io = temp_relation_io_stats()?.since(delta_io_before);
    metrics.delta_temp_read_bytes = delta_io.read_bytes;
    metrics.delta_temp_write_bytes = delta_io.write_bytes;
    metrics.delta_temp_extend_bytes = delta_io.extend_bytes;
    metrics.delta_temp_hits = delta_io.hits;
    metrics.delta_apply_path = if direct_append_partitioned {
        "direct_append_partitioned"
    } else {
        delta_apply_path
    };

    // 6. Apply materialized delta to extension-owned __pgt_shadow_* as extension role.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Spi::run("SET LOCAL row_security = off") // nosemgrep: sql.row-security.disabled — privileged shadow apply into extension-owned shadow table.
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let apply_io_before = temp_relation_io_stats()?;
    let shadow_apply_start = Instant::now();
    let mut applied = if delta_rows == 0 {
        0
    } else if sparse_insert_only {
        let insert_sql = format!(
            "INSERT INTO {shadow_quoted} (__pgt_row_id, {user_col_list}) \
             SELECT d.__pgt_row_id, {delta_user_cols} FROM {delta_table} d \
              WHERE d.__pgt_action = 'I'",
            delta_user_cols = format_prefixed_col_list("d", &user_cols),
        );
        Spi::connect_mut(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — relation/column names are quoted internal catalog values.
            let res = client
                .update(&insert_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<i64, PgTrickleError>(res.len() as i64)
        })?
    } else if !st.has_keyless_source {
        let merge_using = merge_using_clause.as_deref().unwrap_or(&delta_table);
        let merge_sql = build_merge_sql(&shadow_quoted, merge_using, &user_cols, false);
        Spi::connect_mut(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — shadow_quoted and delta_table are internally built quoted identifiers.
            let res = client
                .update(&merge_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<i64, PgTrickleError>(res.len() as i64)
        })?
    } else {
        let signed_multiset = uses_signed_multiset_apply(
            st.has_keyless_source,
            delta_result.is_deduplicated,
            &user_cols,
        );
        let del_sql = if signed_multiset {
            build_keyless_image_delete_template(&shadow_quoted, st.pgt_id, &user_cols)
        } else {
            build_trigger_delete_sql(&shadow_quoted, st.pgt_id, true)
        };
        let mut upd_sql = build_trigger_update_sql(&shadow_quoted, st.pgt_id, &user_cols);
        if signed_multiset {
            upd_sql.push_str(" AND FALSE");
        }
        let ins_sql = build_trigger_insert_for_storage(
            &shadow_quoted,
            st.pgt_id,
            &user_cols,
            st.has_keyless_source,
            delta_result.is_deduplicated,
            false,
        );
        let del_cnt = Spi::connect_mut(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — DML templates use quoted internal table names.
            let res = client
                .update(&del_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<i64, PgTrickleError>(res.len() as i64)
        })?;
        let upd_cnt = if signed_multiset {
            0
        } else {
            Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — DML templates use quoted internal table names.
                let res = client
                    .update(&upd_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<i64, PgTrickleError>(res.len() as i64)
            })?
        };
        let ins_cnt = Spi::connect_mut(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — DML templates use quoted internal table names.
            let res = client
                .update(&ins_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<i64, PgTrickleError>(res.len() as i64)
        })?;
        del_cnt + upd_cnt + ins_cnt
    };

    if let Some((direct_sql, direct_cols)) = direct_append_delta.as_ref() {
        let direct_applied =
            apply_direct_append_query(st, &shadow_quoted, direct_sql, direct_cols)?;
        applied = applied.saturating_add(direct_applied);
        if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name {
            crate::refresh::shadow_test_barrier(
                st.pgt_id,
                &st.pgt_name,
                "shadow_after_direct_append",
            );
        }
    }

    // 7. Verify no post-bound TRUNCATE occurred and drop bounded views.
    if let Err(e) = delta_stage.verify_and_cleanup_bounded_views() {
        return match e {
            PgTrickleError::UnsupportedOperator(msg) if msg.contains("TRUNCATE") => {
                Err(PgTrickleError::ShadowBuildAborted {
                    code: "SHADOW_TRUNCATE_BARRIER".to_string(),
                    detail: msg,
                })
            }
            other => Err(other),
        };
    }

    metrics.shadow_apply_ms = elapsed_ms(shadow_apply_start);
    metrics.applied_delta_rows = applied;
    let apply_io = temp_relation_io_stats()?.since(apply_io_before);
    metrics.shadow_apply_temp_read_bytes = apply_io.read_bytes;
    metrics.shadow_apply_temp_write_bytes = apply_io.write_bytes;
    metrics.shadow_apply_temp_extend_bytes = apply_io.extend_bytes;
    metrics.shadow_apply_temp_hits = apply_io.hits;
    Ok(metrics)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_catchup_bound_monotonic_and_heldback() {
        assert_eq!(
            classify_catchup_bound(0, 0x200),
            CatchupBoundDecision::HeldBack
        );
        assert_eq!(
            classify_catchup_bound(0x100, 0x200),
            CatchupBoundDecision::HeldBack
        );
        assert_eq!(
            classify_catchup_bound(0x200, 0x200),
            CatchupBoundDecision::HeldBack
        );
        assert_eq!(
            classify_catchup_bound(0x201, 0x200),
            CatchupBoundDecision::Advance
        );
    }

    #[test]
    fn test_sparse_keyed_dispatch_fails_closed_without_every_precondition() {
        assert!(sparse_keyed_dispatch_enabled(true, false, true, false));
        assert!(!sparse_keyed_dispatch_enabled(false, false, true, false));
        assert!(!sparse_keyed_dispatch_enabled(true, true, true, false));
        assert!(!sparse_keyed_dispatch_enabled(true, false, false, false));
        assert!(!sparse_keyed_dispatch_enabled(true, false, true, true));
    }

    #[test]
    fn test_pending_probe_limit_is_global_across_sources() {
        assert_eq!(pending_probe_limit(10_000), 10_001);
        assert_eq!(pending_probe_remaining(0, 10_000), 10_001);
        assert_eq!(pending_probe_remaining(9_000, 10_000), 1_001);
        assert_eq!(pending_probe_remaining(10_001, 10_000), 0);
        assert_eq!(pending_probe_limit(i64::MAX), i64::MAX);
    }

    #[test]
    fn test_check_catchup_limits_enforces_all_budgets() {
        assert!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 1800,
                pinned_buffer_bytes: 100,
                max_pin_buffer_bytes: 2_000_000,
                catchup_rounds: 1,
                max_catchup_rounds: 10,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .is_none()
        );
        assert_eq!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 1801,
                max_build_duration_s: 1800,
                pinned_buffer_bytes: 0,
                max_pin_buffer_bytes: 0,
                catchup_rounds: 0,
                max_catchup_rounds: 10,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .map(|(c, _)| c),
            Some("SHADOW_BUILD_TIMEOUT")
        );
        assert_eq!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 1800,
                pinned_buffer_bytes: 5000,
                max_pin_buffer_bytes: 4096,
                catchup_rounds: 0,
                max_catchup_rounds: 10,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .map(|(c, _)| c),
            Some("SHADOW_PIN_BUFFER_EXCEEDED")
        );
        assert_eq!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 1800,
                pinned_buffer_bytes: 0,
                max_pin_buffer_bytes: 0,
                catchup_rounds: 0,
                max_catchup_rounds: 10,
                no_progress_rounds: 3,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .map(|(c, _)| c),
            Some("SHADOW_CATCHUP_HELDBACK")
        );
        assert_eq!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 1800,
                pinned_buffer_bytes: 0,
                max_pin_buffer_bytes: 0,
                catchup_rounds: 10,
                max_catchup_rounds: 10,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .map(|(c, _)| c),
            Some("SHADOW_CATCHUP_NONCONVERGENT")
        );
        assert!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 7200,
                pinned_buffer_bytes: 100,
                max_pin_buffer_bytes: 16 * 1024 * 1024 * 1024,
                catchup_rounds: 19,
                max_catchup_rounds: 20,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .is_none()
        );
        assert_eq!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 7200,
                pinned_buffer_bytes: 100,
                max_pin_buffer_bytes: 16 * 1024 * 1024 * 1024,
                catchup_rounds: 20,
                max_catchup_rounds: 20,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: false,
            })
            .map(|(c, _)| c),
            Some("SHADOW_CATCHUP_NONCONVERGENT")
        );
        assert!(
            check_catchup_limits(&CatchupBudgetSnapshot {
                elapsed_secs: 10,
                max_build_duration_s: 7200,
                pinned_buffer_bytes: 100,
                max_pin_buffer_bytes: 16 * 1024 * 1024 * 1024,
                catchup_rounds: 20,
                max_catchup_rounds: 20,
                no_progress_rounds: 0,
                max_no_progress_rounds: 3,
                converged: true,
            })
            .is_none()
        );
    }
}
