//! Phase 3 (`CATCHING_UP`): baseline-seeded monotonic catch-up and
//! side-effect-free `ShadowCatchupExecutor` targeting `__pgt_shadow_*`
//! (#1519 Phase 2, §3.2 C2, §4.4 I-2).

use crate::api::helpers::quote_identifier;
use crate::catalog::{StDependency, StreamTableMeta};
use crate::cdc::{WriterFences, buffer_base_name_for_oid, compute_safe_upper_bound_for_relations};
use crate::dvm;
use crate::error::PgTrickleError;
use crate::refresh::codegen::{
    build_keyless_image_delete_template, build_keyless_weight_agg, build_merge_sql,
    build_trigger_delete_sql, build_trigger_insert_for_storage, build_trigger_update_sql,
    build_weight_agg_using, format_col_list, get_st_user_columns, uses_signed_multiset_apply,
};
use crate::refresh::delta_stage::DeltaStage;
use crate::refresh::shadow_build::{
    ShadowBuildContext, build_uniform_frontier, check_pin_buffer_budget,
    check_remaining_build_duration_ms, data_ts_frontier_now, set_shadow_build_statement_timeout,
    shadow_transaction,
};
use crate::refresh::shadow_lifecycle::{ShadowBuildState, transition_shadow_build_state};
use crate::version::{Frontier, lsn_to_u64};
use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;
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
}

/// Pure limit checker for Phase 3 catch-up termination/abort conditions.
pub fn check_catchup_limits(s: &CatchupBudgetSnapshot) -> Option<(&'static str, String)> {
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
    if s.catchup_rounds >= s.max_catchup_rounds {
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

    let max_rounds = crate::config::pg_trickle_shadow_max_catchup_rounds();
    let max_no_progress = crate::config::pg_trickle_shadow_max_no_progress_rounds();
    let cutover_rows_threshold = i64::from(crate::config::pg_trickle_shadow_catchup_cutover_rows());

    if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name {
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            crate::refresh::shadow_test_barrier(st.pgt_id, &st.pgt_name, "shadow_before_catchup");
        }));
    }

    loop {
        let _ = check_remaining_build_duration_ms(ctx, "Phase 3 catch-up")?;

        let round_outcome = shadow_transaction(AssertUnwindSafe(
            || -> Result<CatchupResult, PgTrickleError> {
                crate::cdc::require_frontier_snapshot()?;
                set_shadow_build_statement_timeout(ctx, "Phase 3 catch-up")?;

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
                let drifted = live_st.semantic_generation != ctx.start_semantic_gen
                    || live_st.storage_generation != ctx.start_storage_gen
                    || (!ctx.frozen_contract.is_reinit
                        && (live_st.contract_generation != ctx.start_contract_gen
                            || live_st.needs_reinit));
                if drifted {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_CONTRACT_DRIFT".to_string(),
                        detail: format!(
                            "stream table contract drifted (semantic={} vs {}, storage={} vs {}, contract={} vs {}, needs_reinit={}, frozen_reinit={})",
                            live_st.semantic_generation,
                            ctx.start_semantic_gen,
                            live_st.storage_generation,
                            ctx.start_storage_gen,
                            live_st.contract_generation,
                            ctx.start_contract_gen,
                            live_st.needs_reinit,
                            ctx.frozen_contract.is_reinit,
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
                let pinned_bytes =
                    check_pin_buffer_budget(&ctx.frozen_sources, "Phase 3 catch-up")?;

                // Compute writer-fenced safe upper bound using baseline-seeded WriterFences.
                let relation_oids = ctx.fenced_relation_oids_u32();
                let cuts = compute_safe_upper_bound_for_relations(
                    &mut fences,
                    ctx.pgt_id,
                    &relation_oids,
                    1,
                )?;
                let proposed_lsn = cuts
                    .bound(&[ctx.pgt_id])
                    .unwrap_or_else(|| "0/0".to_string());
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

                let _ = pinned_bytes;

                let new_frontier = build_uniform_frontier(
                    &ctx.frozen_sources,
                    &proposed_lsn,
                    &data_ts_frontier_now(),
                );
                let build_st = ctx.build_st(&live_st);
                let applied_rows = apply_shadow_catchup_window(
                    ctx,
                    &build_st,
                    &ctx.shadow_frontier,
                    &new_frontier,
                )?;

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

                ctx.shadow_frontier = new_frontier;

                let pending = count_pending_cdc_rows_above(
                    &ctx.frozen_sources,
                    &proposed_lsn,
                    cutover_rows_threshold,
                )?;
                if pending <= cutover_rows_threshold {
                    // Enforce remaining build duration & pin budget before admitting Phase 3.5/4.
                    let _ = check_remaining_build_duration_ms(ctx, "Phase 3 catch-up completion")?;
                    let _ = check_pin_buffer_budget(
                        &ctx.frozen_sources,
                        "Phase 3 catch-up completion",
                    )?;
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

        match round_outcome {
            CatchupResult::Converged { .. } => {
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
                crate::refresh::shadow_build::reload_pending_guc_config();
                let pinned_bytes = shadow_transaction(AssertUnwindSafe(|| {
                    crate::refresh::shadow_build::measure_pinned_buffer_bytes(&ctx.frozen_sources)
                }))?;
                if let Some((code, detail)) = check_catchup_limits(&CatchupBudgetSnapshot {
                    elapsed_secs: ctx.started_at.elapsed().as_secs(),
                    max_build_duration_s: crate::config::pg_trickle_shadow_max_build_duration_s(),
                    pinned_buffer_bytes: pinned_bytes,
                    max_pin_buffer_bytes: crate::config::pg_trickle_shadow_max_pin_buffer_bytes(),
                    catchup_rounds,
                    max_catchup_rounds: max_rounds,
                    no_progress_rounds,
                    max_no_progress_rounds: max_no_progress,
                }) {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: code.to_string(),
                        detail,
                    });
                }
                if !BackgroundWorker::wait_latch(Some(Duration::from_millis(50))) {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_INTERRUPTED".to_string(),
                        detail: "shadow worker interrupted while waiting on writer holdback"
                            .to_string(),
                    });
                }
            }
            CatchupResult::Progressed { .. } => {
                crate::refresh::shadow_build::reload_pending_guc_config();
                let pinned_bytes = shadow_transaction(AssertUnwindSafe(|| {
                    crate::refresh::shadow_build::measure_pinned_buffer_bytes(&ctx.frozen_sources)
                }))?;
                if let Some((code, detail)) = check_catchup_limits(&CatchupBudgetSnapshot {
                    elapsed_secs: ctx.started_at.elapsed().as_secs(),
                    max_build_duration_s: crate::config::pg_trickle_shadow_max_build_duration_s(),
                    pinned_buffer_bytes: pinned_bytes,
                    max_pin_buffer_bytes: crate::config::pg_trickle_shadow_max_pin_buffer_bytes(),
                    catchup_rounds,
                    max_catchup_rounds: max_rounds,
                    no_progress_rounds,
                    max_no_progress_rounds: max_no_progress,
                }) {
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: code.to_string(),
                        detail,
                    });
                }
            }
        }
    }
}

fn count_pending_cdc_rows_above(
    frozen_sources: &[crate::refresh::shadow_lifecycle::FrozenSourceEntry],
    lsn: &str,
    threshold: i64,
) -> Result<i64, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let limit = threshold.saturating_add(1);
    let mut total: i64 = 0;
    for entry in frozen_sources {
        let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(entry.source_oid));
        let qualified = crate::sql_builder::qualified(&change_schema, &buf_name);
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format — qualified uses sql_builder::qualified on catalog-derived schema/buffer names.
        let cnt = Spi::get_one_with_args::<i64>(
            &format!(
                "SELECT count(*)::bigint FROM (SELECT 1 FROM {qualified} WHERE lsn > $1::pg_lsn LIMIT $2) sub"
            ),
            &[lsn.into(), limit.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(0);
        total = total.saturating_add(cnt);
        if total > threshold {
            return Ok(total);
        }
    }
    Ok(total)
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
) -> Result<i64, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let mut dependencies = StDependency::get_for_st(st.pgt_id)?;
    if ctx.frozen_contract.is_reinit {
        for dep in &mut dependencies {
            dep.columns_used = None;
        }
    }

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
        return Ok(0);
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
    if crate::refresh::merge::check_proc_hashes_changed_readonly(
        &ctx.frozen_contract.functions_used,
        ctx.frozen_contract.function_hashes.as_deref(),
    ) {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_FUNCTION_DRIFT".to_string(),
            detail: "function body hash changed during shadow catch-up".to_string(),
        });
    }

    // 3. Stage bounded CDC window (lazy bounded-source views; skips full inverse copy unless needed).
    let mut delta_stage = DeltaStage::prepare(st, &dependencies, prev_frontier, new_frontier)?;

    // 4. Generate concrete DVM delta SQL referencing __pgt_shadow_* as target ST table
    //    so aggregates / DISTINCT / HAVING read current shadow state instead of stale live.
    let delta_result = dvm::generate_delta_query_staged(
        st.pgt_id,
        &st.defining_query,
        prev_frontier,
        new_frontier,
        &ctx.pgt_schema,
        &ctx.shadow_table_name,
        Some(st),
    )?;

    delta_stage.ensure_bounded_sources(st, &delta_result.required_bounded_sources)?;

    let user_cols = if delta_result.output_columns.is_empty() {
        get_st_user_columns(st)
    } else {
        delta_result.output_columns.clone()
    };
    let user_col_list = format_col_list(&user_cols);
    let using_sql = if delta_result.is_deduplicated && delta_result.has_key_changed {
        format!(
            "(SELECT * FROM ({}) __d WHERE NOT (__d.__pgt_action = 'D' AND __d.__pgt_key_changed = FALSE))",
            delta_result.delta_sql
        )
    } else if delta_result.is_deduplicated {
        format!("({})", delta_result.delta_sql)
    } else if st.has_keyless_source {
        build_keyless_weight_agg(&delta_result.delta_sql, &user_col_list)
    } else {
        build_weight_agg_using(&delta_result.delta_sql, &user_col_list)
    };

    // 5. Materialize delta into pg_temp.__pgt_delta_{pgt_id} under stream owner.
    // Aggregate / DISTINCT / HAVING queries may read __pgt_shadow_*, so grant
    // transaction-scoped SELECT only if stream owner differs from current_user and
    // REVOKE immediately afterwards (and on rollback nothing is committed).
    let shadow_quoted = format!(
        "{}.{}",
        quote_identifier(&ctx.pgt_schema),
        quote_identifier(&ctx.shadow_table_name),
    );
    let owner_name = crate::refresh::stream_owner_name(st)?;
    let current_user = Spi::get_one::<String>("SELECT current_user::text")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_default();
    let needs_temp_select = owner_name != current_user;
    if needs_temp_select {
        let q_owner = quote_identifier(&owner_name);
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "GRANT SELECT ON TABLE {shadow_quoted} TO {q_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    let delta_basename = format!("__pgt_delta_{}", st.pgt_id);
    let delta_select = format!("SELECT * FROM {using_sql} AS d");
    let delta_table_res = crate::refresh::with_stream_owner(st, || {
        crate::refresh::prepare_owner_temp_table(st, &delta_basename, &delta_select)
    });
    let delta_rows_res = delta_table_res.and_then(|delta_table| {
        let rows = crate::refresh::with_stream_owner(st, || {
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
        Ok((delta_table, rows))
    });
    if needs_temp_select {
        let q_owner = quote_identifier(&owner_name);
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "REVOKE ALL ON TABLE {shadow_quoted} FROM {q_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    let (delta_table, delta_rows) = delta_rows_res?;

    // 6. Apply materialized delta to extension-owned __pgt_shadow_* as extension role.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Spi::run("SET LOCAL row_security = off") // nosemgrep: sql.row-security.disabled — privileged shadow apply into extension-owned shadow table.
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let applied = if delta_rows == 0 {
        0
    } else if !st.has_keyless_source {
        let merge_sql = build_merge_sql(&shadow_quoted, &delta_table, &user_cols, false);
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

    Ok(applied)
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
            })
            .map(|(c, _)| c),
            Some("SHADOW_CATCHUP_NONCONVERGENT")
        );
    }
}
