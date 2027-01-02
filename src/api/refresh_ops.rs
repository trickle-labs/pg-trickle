//! Refresh stream table API (v0.55.0 decomposition).
// Extracted from src/api/mod.rs in v0.55.0 module decomposition.
// All shared helpers, types, and utilities are in api/mod.rs (use super::*).

use super::*;
use crate::refresh::RefreshAction;
/// Run one refresh with the immutable source bound selected by a strict graph.
pub(crate) fn with_graph_safe_bound<T>(
    bound: &str,
    refresh: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    refresh::with_refresh_context(
        refresh::RefreshContext::graph(bound, refresh::current_full_policy()),
        refresh,
    )
}

fn refresh_safe_bound() -> Result<String, PgTrickleError> {
    refresh::current_safe_bound()
        .map(Ok)
        .unwrap_or_else(crate::cdc::get_current_wal_lsn)
}

#[derive(Debug, Clone)]
pub(crate) struct ManualRefreshResult {
    pub(crate) action: String,
    pub(crate) history_action: RefreshAction,
    pub(crate) rows_inserted: i64,
    pub(crate) rows_updated: i64,
    pub(crate) rows_deleted: i64,
}

/// Whether the requested manual operation needs a whole-query FULL refresh.
/// TopK is scoped recomputation and is allowed by `full_policy = 'ERROR'`.
pub(crate) fn manual_requires_whole_query_full(st: &StreamTableMeta) -> bool {
    st.topk_limit.is_none()
        && (st.needs_reinit
            || !st.is_populated
            || st.frontier.as_ref().is_none_or(version::Frontier::is_empty)
            || matches!(st.refresh_mode, RefreshMode::Full | RefreshMode::Immediate))
}

/// Manually trigger a synchronous refresh of a stream table.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
fn refresh_stream_table(name: &str) {
    let result = refresh_stream_table_impl(name, security_context::EntryContext::SecurityDefiner);
    if let Err(e) = result {
        // RefreshSkipped is a transient, non-fatal condition: another refresh
        // is already in progress on this ST. Log it at DEBUG level and emit
        // a NOTICE (UX-8) so callers know the refresh was a no-op.
        if let PgTrickleError::RefreshSkipped(ref msg) = e {
            pgrx::notice!("refresh skipped: {}", msg);
            pgrx::debug1!("{}", e);
        } else {
            raise_error_with_context(e);
        }
    }
}

/// Catch the expected failure inside the instrumented backend, before this
/// SECURITY DEFINER frame restores its own role and search_path.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
fn e2e_catch_security_context_error(context: &str, name: &str) -> Vec<String> {
    use std::panic::AssertUnwindSafe;

    let expected_message = match context {
        "owner" => "division by zero",
        "caller" => "unsafe caller context probe",
        _ => pgrx::error!("unknown security-context test target: {context}"),
    };
    let before = e2e_security_context_state();
    pgrx::PgTryBuilder::new(AssertUnwindSafe(|| match context {
        "owner" => refresh_stream_table(name),
        "caller" => super::outbox::attach_outbox(name, 24, 10000),
        _ => pgrx::error!("unknown security-context test target: {context}"),
    }))
    .catch_others(|cause| {
        let message = e2e_caught_error_message(&cause);
        let after = e2e_security_context_state();
        let evidence = serde_json::json!({
            "backend_pid": before[0],
            "context": context,
            "before": before,
            "after": after,
            "error": message,
        });
        pgrx::warning!("PGTRICKLE_E2E_SECURITY_CONTEXT_STATE:{}", evidence);
        cause.rethrow()
    })
    .execute();
    pgrx::error!(
        "security-context test target {context} returned without expected ERROR containing {expected_message}"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
fn e2e_security_context_state() -> Vec<String> {
    [
        "SELECT pg_backend_pid()::text",
        "SELECT current_user::text",
        "SELECT current_setting('role')",
        "SELECT current_setting('search_path')",
        "SELECT current_setting('row_security')",
    ]
    .into_iter()
    .map(|query| match Spi::get_one::<String>(query) {
        Ok(Some(value)) => value,
        Ok(None) => pgrx::error!("security-context test state query returned NULL: {query}"),
        Err(error) => pgrx::error!("security-context test state query failed: {error}"),
    })
    .collect()
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
fn e2e_caught_error_message(cause: &pgrx::pg_sys::panic::CaughtError) -> String {
    use pgrx::pg_sys::panic::CaughtError;

    match cause {
        CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => {
            report.message().to_owned()
        }
        CaughtError::RustPanic { ereport, .. } => ereport.message().to_owned(),
    }
}

/// Exercise repeated PostgreSQL errors through the worker recovery boundary.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pg_extern(schema = "pgtrickle")]
fn e2e_worker_error_recovery() -> bool {
    use pgrx::pg_sys::panic::CaughtError;

    for _ in 0..8 {
        let subtxn = crate::scheduler::SubTransaction::begin();
        let result = crate::scheduler::catch_worker_error(|| Spi::run("SELECT 1 / 0"));
        subtxn.rollback();
        if !matches!(result, Err(ref payload) if matches!(payload.downcast_ref::<CaughtError>(), Some(CaughtError::PostgresError(_))))
        {
            return false;
        }
        let result = crate::scheduler::catch_worker_error(|| {
            let _subtxn = crate::scheduler::SubTransaction::begin();
            let _ = Spi::run("SELECT 1 / 0");
        });
        if !matches!(result, Err(ref payload) if matches!(payload.downcast_ref::<CaughtError>(), Some(CaughtError::PostgresError(_))))
        {
            return false;
        }
    }
    matches!(Spi::get_one::<i32>("SELECT 1"), Ok(Some(1)))
}

/// Exercise rethrowing a PostgreSQL error after its handler has returned.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pg_extern(schema = "pgtrickle")]
fn e2e_rethrow_handled_error() {
    let caught = pgrx::PgTryBuilder::new(|| {
        let _ = Spi::run("INSERT INTO public.issue1761_rethrow VALUES (1)");
        None
    })
    .catch_others(Some)
    .execute();
    match caught {
        Some(error) => error.rethrow(),
        None => pgrx::error!("expected a PostgreSQL error in the rethrow test"),
    }
}

fn execute_caller_sql(sql: &str) -> Result<(), PgTrickleError> {
    Spi::run(sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

/// UX-5: Execute an arbitrary SQL statement (typically DML against a source
/// table) and then immediately refresh the named stream table, all within the
/// caller's transaction context.
///
/// This is a convenience wrapper for the common pattern:
/// ```sql
/// INSERT INTO orders VALUES (...);
/// SELECT pgtrickle.refresh_stream_table('order_totals');
/// ```
///
/// Calling `pgtrickle.write_and_refresh(sql, name)` guarantees that the
/// refresh completes after seeing the writes from `sql`. A concurrent refresh
/// causes the call to fail, so the caller's write is not committed as a false
/// success.
#[pg_extern(schema = "pgtrickle", security_definer)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
fn write_and_refresh(sql: &str, stream_table_name: &str) {
    if let Err(e) = crate::cdc::window::require_complete() {
        raise_error_with_context(e);
    }
    let caller = match security_context::capture_caller_context(
        security_context::EntryContext::SecurityDefiner,
    ) {
        Ok(caller) => caller,
        Err(error) => raise_error_with_context(error),
    };
    // Run caller-controlled SQL with the captured role, search_path, and RLS
    // state; the definer context is used only for private refresh catalogs.
    let write = security_context::with_caller_context(&caller, || execute_caller_sql(sql));
    if let Err(error) = write {
        pgrx::error!("write_and_refresh: user SQL failed: {}", error);
    }
    // Preserve write_and_refresh's hard failure on skipped refreshes so its
    // transaction rolls back caller SQL when a concurrent refresh owns the lock.
    if let Err(error) = refresh_stream_table_impl(
        stream_table_name,
        security_context::EntryContext::SecurityDefiner,
    ) {
        raise_error_with_context(error);
    }
}

fn refresh_stream_table_impl(
    name: &str,
    entry_context: security_context::EntryContext,
) -> Result<(), PgTrickleError> {
    crate::cdc::window::require_complete()?;
    // F16 (G8.2): Block manual refresh on read replicas — writes are not possible.
    let is_replica = Spi::get_one::<bool>("SELECT pg_is_in_recovery()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);
    if is_replica {
        return Err(PgTrickleError::InvalidArgument(
            "Cannot refresh stream tables on a read replica. \
             The server is in recovery mode (pg_is_in_recovery() = true). \
             Run refresh on the primary server instead."
                .into(),
        ));
    }

    if crate::config::pg_trickle_cdc_paused()
        && crate::config::pg_trickle_cdc_capture_mode() == crate::config::CdcCaptureMode::Hold
    {
        return Err(PgTrickleError::RefreshSkipped(
            "CDC is paused in hold mode; refresh consumption is paused".to_string(),
        ));
    }

    let (schema, table_name, st) = resolve_refreshable_stream_table(name, entry_context)?;

    if st.orchestration_mode.eq_ignore_ascii_case("EXTERNAL") {
        return Err(PgTrickleError::IntegrationError {
            code: "PGT_EXT_ORCHESTRATION_MODE",
            detail: format!(
                "stream table {}.{} is EXTERNAL; refreshes must be submitted by its coordinator",
                schema, table_name
            ),
        });
    }

    // Phase 10: Check if ST is suspended or in error — refuse manual refresh
    if st.status == StStatus::Suspended || st.status == StStatus::Error {
        return Err(PgTrickleError::InvalidArgument(format!(
            "stream table {}.{} is {} ; use pgtrickle.resume_stream_table('{}') first",
            schema,
            table_name,
            if st.status == StStatus::Suspended {
                "suspended"
            } else {
                "in error state"
            },
            if schema == "public" {
                table_name.clone()
            } else {
                format!("{}.{}", schema, table_name)
            },
        )));
    }

    // Validate before catalog locks or refresh-history writes can mask this
    // isolation error with a serialization failure.
    if st.refresh_mode == RefreshMode::Differential
        && st.topk_limit.is_none()
        && !manual_requires_whole_query_full(&st)
        && refresh::current_safe_bound().is_none()
    {
        cdc::require_frontier_snapshot()?;
    }

    // ── Fast no-op exit for DIFFERENTIAL mode ────────────────────────
    // Before acquiring the advisory lock, check if any source table has
    // pending changes. If not, skip the entire refresh pipeline (lock,
    // frontier computation, DVM, cleanup) — just update the timestamp.
    //
    // G-N3 optimization: source OIDs are fetched once and reused.
    let source_oids = get_source_oids_for_manual_refresh(st.pgt_id)?;

    // Phase 10: Advisory lock to prevent concurrent manual refresh.
    // Use the transaction-scoped variant so the lock is automatically
    // released when the transaction commits or rolls back — including on
    // error-triggered rollbacks where a subsequent session-level
    // pg_advisory_unlock() SPI call would silently no-op.
    let got_lock =
        Spi::get_one_with_args::<bool>("SELECT pg_try_advisory_xact_lock($1)", &[st.pgt_id.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);

    if !got_lock {
        return Err(PgTrickleError::RefreshSkipped(format!(
            "{}.{} — another refresh is already in progress",
            schema, table_name,
        )));
    }

    // Check the global capture gate only after acquiring the stream-table
    // lock. The gate refreshes a shared catalog row; doing it first lets a
    // competing caller block there before it can report RefreshSkipped.
    crate::api::recovery::assert_capture_ready()?;

    // PB1 row-lock: acquire FOR UPDATE SKIP LOCKED on the catalog row so
    // the background scheduler's check_skip_needed() sees this manual
    // refresh as "in progress" and skips the ST for this tick.  Without
    // this, the advisory lock (above) and the scheduler's FOR UPDATE are
    // invisible to each other, allowing both to proceed simultaneously and
    // deadlock when the scheduler's TRUNCATE and the manual refresh's
    // catalog UPDATE race for conflicting locks.
    //
    // If the scheduler already holds the row lock (currently refreshing
    // this ST), we get zero rows back — report "already in progress".
    let row_available = Spi::get_one_with_args::<i64>(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1 FOR UPDATE SKIP LOCKED",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None)
    .is_some();

    if !row_available {
        return Err(PgTrickleError::RefreshSkipped(format!(
            "{}.{} — another refresh is already in progress",
            schema, table_name,
        )));
    }

    // Reload the ST metadata now that we hold both the advisory lock and
    // the row lock.  Between the initial get_by_name() and acquiring these
    // locks, the background scheduler may have refreshed this ST and
    // advanced its frontier.  Using the stale frontier would cause the
    // differential refresh to re-process already-consumed change buffer
    // rows, producing incorrect aggregate deltas.
    let st = StreamTableMeta::get_by_name(&schema, &table_name)?;

    let in_shadow = Spi::get_one_with_args::<bool>(
        "SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[st.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if in_shadow {
        return Err(PgTrickleError::RefreshSkipped(format!(
            "{}.{} — a shadow FULL build is already in progress",
            schema, table_name,
        )));
    }

    // Transaction-level advisory lock is released automatically at
    // transaction end (commit or rollback); no explicit unlock needed.
    refresh::with_refresh_context(refresh::RefreshContext::manual(), || {
        execute_manual_refresh(&st, &schema, &table_name, &source_oids)
    })
    .map(|_| ())
}

/// Inner function for manual refresh, called while advisory lock is held.
///
/// Dispatches to FULL or DIFFERENTIAL depending on the ST's refresh mode.
/// `source_oids` are pre-fetched to avoid redundant SPI calls (G-N3).
///
/// ERG-D: Records the refresh in `pgt_refresh_history` with
/// `initiated_by = 'MANUAL'`.
pub(crate) fn execute_manual_refresh(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    source_oids: &[pg_sys::Oid],
) -> Result<ManualRefreshResult, PgTrickleError> {
    crate::cdc::window::require_complete()?;
    // Level-triggered recovery closes the gap when DDL notification was
    // missed. A retention catch-up runs inside the prepared detach protocol:
    // the snapshot is intentionally updated only after that cut completes.
    let mut checked = st.clone();
    if !refresh::is_retention_catchup() && refresh::current_graph_refresh_id().is_none() {
        match crate::catalog::reconcile_source_descendants(st.pgt_id)? {
            crate::catalog::DescendantReconcileOutcome::NoActionNeeded => {}
            crate::catalog::DescendantReconcileOutcome::RequiresReinitialize => {
                StreamTableMeta::mark_for_reinitialize(st.pgt_id)?;
                checked.needs_reinit = true;
            }
            crate::catalog::DescendantReconcileOutcome::Suspended(reason) => {
                return Err(PgTrickleError::InvalidArgument(reason));
            }
        }
    }
    let st = &checked;
    crate::dvm::retention::ensure_retention_capture(st.pgt_id)?;
    if matches!(st.status, StStatus::Suspended | StStatus::Error) {
        return Err(PgTrickleError::InvalidArgument(format!(
            "stream table {}.{} is {}; resume it before refreshing",
            schema,
            table_name,
            st.status.as_str(),
        )));
    }
    refresh::reset_execution_state();

    // EC-25/EC-26: Set the internal_refresh flag so DML guard triggers
    // allow the refresh executor to modify the storage table.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    // Keep privileged prepare/finalize work independent of the caller's RLS
    // state. Definition-derived SQL runs later through with_stream_owner(),
    // which restores row_security = on for the stored owner.
    Spi::run("SET LOCAL row_security = off") // nosemgrep: sql.row-security.disabled — privileged refresh bookkeeping only; owner execution reenables RLS.
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    if st.refresh_mode != RefreshMode::Full && !st.needs_reinit {
        // Validation performs PostgreSQL parse analysis, so resolve the
        // stored user query under the same owner identity and search_path as
        // the refresh executor.
        refresh::with_stream_owner(st, || {
            crate::api::validate_incremental_mode_for_query(
                &st.defining_query,
                st.refresh_mode,
                crate::api::security_context::stream_execution_context(st)?.owner_oid,
                false,
            )
        })?;
    }

    if manual_requires_whole_query_full(st) {
        refresh::ensure_scoped_full_policy(st, "manual refresh")?;
        let dependencies = StDependency::get_for_st(st.pgt_id)?;
        crate::cdc::lock_stream_table_source_catalogs(st.pgt_id, &dependencies)?;
    }

    // ERG-D: Determine the action label for history recording.
    let requested_action = if st.topk_limit.is_some() {
        RefreshAction::Full
    } else if st.needs_reinit {
        RefreshAction::Reinitialize
    } else {
        match st.refresh_mode {
            RefreshMode::Full | RefreshMode::Immediate => RefreshAction::Full,
            RefreshMode::Differential => {
                if st.frontier.is_none() {
                    RefreshAction::Full
                } else {
                    RefreshAction::Differential
                }
            }
        }
    };
    let action = requested_action.as_str();

    // Acquire the ordinary destination DML lock before choosing a manual
    // differential cut or fencing any live source. Otherwise a refresh
    // waiting behind destination DDL can hold SHARE locks on its producers,
    // blocking writers that must finish before the destination is released.
    // The destination is already protected by the refresh/lifecycle lock.
    // Graph execution has its own established lock ordering and fixed cut.
    if requested_action == RefreshAction::Differential && refresh::current_safe_bound().is_none() {
        let target = crate::sql_builder::qualified(schema, table_name);
        // nosemgrep: rust.spi.run.dynamic-format -- catalog-derived, quoted destination identifiers.
        Spi::run(&format!("LOCK TABLE ONLY {target} IN ROW EXCLUSIVE MODE")).map_err(|e| {
            PgTrickleError::LockTimeout(format!("could not lock target {target}: {e}"))
        })?;
    }

    // ERG-D: Record refresh start in pgt_refresh_history.
    let now = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("now() returned NULL".into()))?;
    // TopK reads live sources. Use the graph cut or a writer-aware lower
    // bound on what that query will see, never a WAL sample taken afterwards.
    let track_topk = st.topk_limit.is_some() && st.refresh_mode == RefreshMode::Differential;
    let manual_tick_watermark = if track_topk && refresh::current_safe_bound().is_none() {
        cdc::manual_safe_bound(st.pgt_id)?
    } else {
        refresh_safe_bound()?
    };

    let refresh_id = RefreshRecord::insert(
        st.pgt_id,
        now,
        action,
        "RUNNING",
        0,
        0,
        None,
        Some(crate::refresh::current_initiated_by().unwrap_or("MANUAL")),
        None, // no freshness_deadline for manual refreshes
        0,
        None,
        false,
        Some(&manual_tick_watermark),
    )?;
    crate::api::output_delta::begin_capture(st.pgt_id)?;

    // TopK tables use the scoped-recomputation refresh path regardless of
    // refresh_mode (they always do ORDER BY … LIMIT N via MERGE).
    let mut topk_cut = None;
    let result = if st.topk_limit.is_some() {
        if track_topk {
            let positions =
                cdc::get_slot_positions_at_bound(source_oids, &manual_tick_watermark, false)?;
            let data_ts = get_data_timestamp_str();
            let mut cut = version::compute_new_frontier(&positions, &data_ts);
            for (id, lsn) in upstream_st_source_positions(st, &manual_tick_watermark)? {
                cut.set_stream_source(id, lsn, data_ts.clone());
            }
            topk_cut = Some(cut);
        }
        let topk_res = refresh::execute_topk_refresh(st)?;
        if st.needs_reinit {
            crate::catalog::promote_descendant_snapshots_after_reinit(st.pgt_id)?;
            let sql = format!(
                "UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = FALSE WHERE pgt_id = {}",
                st.pgt_id,
            );
            Spi::run(&sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        pgrx::info!(
            "Stream table {}.{} refreshed (TopK MERGE: +{} -{})",
            schema,
            table_name,
            topk_res.0,
            topk_res.1,
        );
        Ok(topk_res)
    } else if st.needs_reinit {
        // When needs_reinit is set (e.g. by DDL hooks for ATTACH/DETACH
        // PARTITION, or EC-16 function body change detection), force a
        // FULL refresh regardless of the ST's refresh_mode.  This mirrors
        // the scheduler's RefreshAction::Reinitialize path.
        pgrx::info!(
            "Stream table {}.{}: needs_reinit is set, performing FULL reinitialization",
            schema,
            table_name,
        );

        // Validate the rewritten source and capture inventory before touching
        // the target; scheduler subtransactions can commit handled failures.
        let updated = reinit_rewrite_if_needed(st)?;
        let full_result = execute_manual_full_refresh_target(
            &updated,
            schema,
            table_name,
            source_oids,
            true,
            false,
        )?;

        // Manual reinitialization must reconcile partition ancestry just like
        // the scheduled protected FULL path. Otherwise a missed partition DDL
        // notification keeps forcing reinitialization on later refreshes.
        crate::catalog::promote_descendant_snapshots_after_reinit(st.pgt_id)?;
        let _window_plan = crate::window_state::prepare_for_protected_refresh(&updated)?;

        // Clear the reinit flag after successful refresh.
        let sql = format!(
            "UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = FALSE WHERE pgt_id = {}",
            updated.pgt_id,
        );
        Spi::run(&sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        // Rewriting can refresh another stream and overwrite the backend-local mode.
        refresh::set_effective_mode("FULL");
        Ok(full_result)
    } else {
        match st.refresh_mode {
            RefreshMode::Full => execute_manual_full_refresh(st, schema, table_name, source_oids),
            RefreshMode::Differential => {
                execute_manual_differential_refresh(st, schema, table_name, source_oids)
            }
            RefreshMode::Immediate => {
                // For IMMEDIATE mode, manual refresh does a FULL refresh
                // (re-populate from the defining query), same as pg_ivm's
                // refresh_immv(name, true).
                execute_manual_full_refresh(st, schema, table_name, source_oids)
            }
        }
    };

    // ERG-D: Complete the refresh history record.
    let mut rows_updated_for_result = 0;
    let effective_mode = refresh::take_effective_mode();
    let effective_action = refresh::effective_action_for_mode(requested_action, effective_mode);
    let merge_strategy = refresh::take_merge_strategy();
    let cost_evidence = refresh::take_last_cost_evidence();
    match &result {
        Ok((rows_inserted, rows_deleted)) => {
            let rows_updated = refresh::take_last_rows_updated();
            rows_updated_for_result = rows_updated;
            let frontier = match refresh::completion_frontier(st, topk_cut)? {
                Some(frontier) => frontier,
                None => {
                    let positions = cdc::get_slot_positions_at_bound(
                        source_oids,
                        &manual_tick_watermark,
                        false,
                    )?;
                    version::compute_initial_frontier(&positions, &get_data_timestamp_str())
                }
            };
            let execution = refresh::RefreshExecution {
                requested_action,
                effective_mode,
                merge_strategy,
                cost_evidence,
                frontier,
                rows_inserted: *rows_inserted,
                rows_updated,
                rows_deleted: *rows_deleted,
                ann_churn_operations: refresh::take_last_ann_churn_operations(),
                data_changed: effective_action != RefreshAction::NoData
                    && (*rows_inserted > 0 || rows_updated > 0 || *rows_deleted > 0),
                full_reason: if refresh::is_full_fallback(requested_action, effective_action) {
                    // Differential fallback paths persist their typed reason
                    // before entering the shared FULL executor.
                    None
                } else {
                    refresh::FullRefreshReason::for_action(effective_action, !st.is_populated)
                },
                downstream_capture_complete: true,
            };
            refresh::finalize_success(st, &execution, refresh_id, now, schema, table_name)?;
        }
        Err(e) => {
            RefreshRecord::complete_with_rows_updated(
                refresh_id,
                "FAILED",
                0,
                0,
                0,
                Some(&e.to_string()),
                0,
                None,
                false,
            )?;
        }
    }

    result.map(|(rows_inserted, rows_deleted)| ManualRefreshResult {
        history_action: effective_action,
        action: if effective_mode.is_empty() {
            action.to_string()
        } else {
            effective_mode.to_string()
        },
        rows_inserted,
        rows_updated: rows_updated_for_result,
        rows_deleted,
    })
}

/// Execute a FULL manual refresh: truncate + repopulate from the defining query.
///
/// Re-run the query rewrite pipeline when `needs_reinit` is set and
/// the ST has an `original_query` (indicating the defining query was
/// rewritten, e.g. by view inlining). Updates the catalog's
/// `defining_query` so the full refresh uses the current view/function
/// definitions.
pub fn reinit_rewrite_if_needed(st: &StreamTableMeta) -> Result<StreamTableMeta, PgTrickleError> {
    let original = st
        .original_query
        .as_deref()
        .unwrap_or(&st.defining_query)
        .to_string();

    let (new_defining, candidate_oids, query_source_oids) = refresh::with_stream_owner(st, || {
        let new_defining = if st.original_query.is_some() {
            let rw = run_query_rewrite_pipeline(&original)?;
            if st.topk_limit.is_some() {
                crate::dvm::detect_topk_pattern(&rw.query)?
                    .map(|topk| topk.base_query)
                    .unwrap_or(rw.query)
            } else {
                rw.query
            }
        } else {
            st.defining_query.clone()
        };
        // Resolve query relation OIDs under the stream owner's search_path and
        // permissions without executing pgtrickle catalog SPI lookups inside
        // the owner context or C query-tree walker.
        let mut candidate_oids = Vec::new();
        for query in [original.as_str(), new_defining.as_str()] {
            if let Ok(oids) = extract_source_relation_oids(query) {
                candidate_oids.extend(oids);
            }
        }
        let query_source_oids = extract_source_relation_oids(&new_defining)?;
        Ok((new_defining, candidate_oids, query_source_oids))
    })?;
    let dependencies = StDependency::get_for_st(st.pgt_id)?;
    let query_sources = query_source_oids
        .into_iter()
        .map(|oid| (oid, super::helpers::classify_source_relation(oid)))
        .collect::<Vec<_>>();
    let used_columns = if st.refresh_mode == RefreshMode::Differential {
        Some(refresh::with_stream_owner(st, || {
            Ok(crate::dvm::parse_defining_query_full(&new_defining)?.source_columns_used())
        })?)
    } else {
        None
    };
    if !reinit_dependencies_match(&query_sources, used_columns.as_ref(), &dependencies) {
        return Err(PgTrickleError::InvalidArgument(format!(
            "cannot safely reinitialize {}.{}: the rewritten query changed its registered sources or captured columns; use ALTER STREAM TABLE to reconcile its dependencies",
            st.pgt_schema, st.pgt_name
        )));
    }
    let view_oids = collect_transitive_view_oids_from_oids(&[], &candidate_oids)?;
    let query_hash = crate::catalog::compute_defining_query_hash(&new_defining);
    let plan_is_current = st
        .window_strategy
        .as_ref()
        .is_none_or(|plan| plan.query_hash == query_hash);
    if new_defining == st.defining_query && st.defining_query_hash == query_hash && plan_is_current
    {
        sync_view_dependencies(st.pgt_id, &view_oids)?;
        return Ok(st.clone());
    }

    pgrx::info!(
        "Stream table {}.{}: re-inlined view/function definitions for reinit",
        st.pgt_schema,
        st.pgt_name,
    );

    // Old state belongs to the old semantic query. Replace query, hash, and
    // plan in the same transaction before the protected FULL rebuild. The
    // protected-refresh finalizer regenerates the plan after the target has
    // been materialized from this exact query.
    crate::window_state::drop_for_stream(st.pgt_id)?;
    crate::setop_state::drop_for_stream(st.pgt_id)?;
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_stream_tables \
         SET defining_query = $1, defining_query_hash = $2, \
             window_strategy = NULL, updated_at = now() \
         WHERE pgt_id = $3",
        &[
            new_defining.clone().into(),
            query_hash.into(),
            st.pgt_id.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    sync_view_dependencies(st.pgt_id, &view_oids)?;

    let mut updated = st.clone();
    updated.defining_query = new_defining;
    updated.defining_query_hash = query_hash;
    updated.window_strategy = None;
    Ok(updated)
}

fn reinit_dependencies_match(
    query_sources: &[(pg_sys::Oid, String)],
    used_columns: Option<&std::collections::HashMap<u32, Vec<String>>>,
    dependencies: &[StDependency],
) -> bool {
    let query_sources = query_sources
        .iter()
        .filter(|(_, source_type)| source_type != "VIEW")
        .map(|(oid, source_type)| (oid.to_u32(), source_type.as_str()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let registered_sources = dependencies
        .iter()
        .filter(|dep| dep.source_type != "VIEW")
        .map(|dep| (dep.source_relid.to_u32(), dep.source_type.as_str()))
        .collect::<std::collections::BTreeMap<_, _>>();
    if query_sources != registered_sources {
        return false;
    }

    used_columns.is_none_or(|used_columns| {
        used_columns.iter().all(|(source_oid, needed)| {
            dependencies
                .iter()
                .find(|dep| dep.source_type != "VIEW" && dep.source_relid.to_u32() == *source_oid)
                .is_some_and(|dep| {
                    dep.columns_used.as_ref().is_none_or(|captured| {
                        needed.iter().all(|column| captured.contains(column))
                    })
                })
        })
    })
}

/// When user triggers are detected (and the GUC is not `"off"`), they are
/// suppressed during the TRUNCATE + INSERT while pg_trickle maintenance
/// triggers remain active. A `NOTIFY pg_trickle_refresh` is emitted so
/// listeners know a FULL refresh occurred.
pub(crate) fn execute_manual_full_refresh(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    source_oids: &[pg_sys::Oid],
) -> Result<(i64, i64), PgTrickleError> {
    let result =
        execute_manual_full_refresh_target(st, schema, table_name, source_oids, true, false)?;
    finalize_manual_full_refresh(st, result)
}

pub(crate) fn execute_manual_full_refresh_with_distance_snapshot(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    source_oids: &[pg_sys::Oid],
) -> Result<(i64, i64), PgTrickleError> {
    let result =
        execute_manual_full_refresh_target(st, schema, table_name, source_oids, true, true)?;
    finalize_manual_full_refresh(st, result)
}

pub(crate) fn execute_manual_full_refresh_without_source_locks(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    source_oids: &[pg_sys::Oid],
) -> Result<(i64, i64), PgTrickleError> {
    let result =
        execute_manual_full_refresh_target(st, schema, table_name, source_oids, false, false)?;
    finalize_manual_full_refresh(st, result)
}

fn finalize_manual_full_refresh(
    st: &StreamTableMeta,
    result: (i64, i64),
) -> Result<(i64, i64), PgTrickleError> {
    let _window_plan = crate::window_state::prepare_for_protected_refresh(st)?;
    // REL-101-1: (re)build durable, private INTERSECT/EXCEPT branch-multiplicity
    // state on the manual/create FULL refresh path, matching the scheduler path.
    if refresh::with_stream_owner(st, || {
        Ok(crate::dvm::query_needs_dual_count(&st.defining_query))
    })? {
        crate::setop_state::rebuild_for_full_refresh(st)?;
    }
    Ok(result)
}

fn execute_manual_full_refresh_target(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    source_oids: &[pg_sys::Oid],
    lock_sources: bool,
    distance_snapshot_prepared: bool,
) -> Result<(i64, i64), PgTrickleError> {
    // Only the legacy IMMEDIATE transition trigger executes inside its
    // source statement. It consumes no deferred CDC window.
    if lock_sources || !st.refresh_mode.is_immediate() {
        crate::cdc::window::require_complete()?;
    }
    if schema == st.pgt_schema && table_name == st.pgt_name && st.is_populated && !st.needs_reinit {
        if crate::config::shadow_full_execution_contained() {
            crate::refresh::shadow_eligibility::check_shadow_containment_for_full_refresh(
                st, schema, table_name, true,
            )?;
        } else {
            let strategy = crate::config::pg_trickle_full_refresh_strategy();
            let fallback = crate::config::pg_trickle_shadow_full_fallback();
            let blocks_manual_full = strategy == crate::config::FullRefreshStrategy::ShadowRequired
                || (matches!(
                    strategy,
                    crate::config::FullRefreshStrategy::ShadowPreferred
                        | crate::config::FullRefreshStrategy::Auto
                ) && fallback == crate::config::ShadowFullFallback::Defer);
            if blocks_manual_full {
                let code = if strategy == crate::config::FullRefreshStrategy::ShadowRequired {
                    "SHADOW_REQUIRED_INELIGIBLE_TX_BLOCK"
                } else {
                    "SHADOW_INELIGIBLE_TX_BLOCK"
                };
                return Err(PgTrickleError::ShadowBuildAborted {
                    code: code.to_string(),
                    detail: format!(
                        "cannot execute blocking manual FULL refresh on {schema}.{table_name} inside a transaction block with full_refresh_strategy='{}'",
                        strategy.as_str()
                    ),
                });
            }
        }
    }
    refresh::ensure_scoped_full_policy(st, "manual refresh")?;
    refresh::set_effective_mode("FULL");
    crate::cdc::validate_stream_table_row_identity(st)?;
    let dependencies = StDependency::get_for_st(st.pgt_id)?;
    if !st.refresh_mode.is_immediate() {
        crate::cdc::validate_required_change_buffers_for_full(st, &dependencies)?;
    }
    if lock_sources {
        crate::cdc::lock_source_relations(source_oids)?;
        crate::cdc::lock_stream_table_sources(st.pgt_id, &dependencies)?;
    }
    // Replacing a shadow/other target is still a whole-table operation and
    // must never be allowed to discard retained history. Only the actual
    // materialization can use the sealed-safe live-group replacement.
    let retained_live = if schema == st.pgt_schema && table_name == st.pgt_name {
        crate::api::retention::retained_live_rebuild(st)?
    } else {
        crate::dvm::retention::ensure_history_reconstructible(st.pgt_id)?;
        None
    };
    // An extension upgrade may introduce private aggregate columns absent from
    // the existing relation. Reconcile them before TRUNCATE/INSERT, but only
    // when a protected FULL reinitialization will populate their state.
    if st.refresh_mode == RefreshMode::Differential && st.needs_reinit {
        refresh::with_stream_owner(st, || {
            super::helpers::ensure_differential_storage_auxiliary_columns(
                schema,
                table_name,
                &st.defining_query,
            )
        })?;
    }
    if !distance_snapshot_prepared && schema == st.pgt_schema && table_name == st.pgt_name {
        crate::api::prepare_distance_snapshot(st);
    }
    // Persist polling deltas before this FULL reads the foreign source. The
    // baseline frontier can then skip those rows while other ST frontiers keep them.
    refresh::poll_foreign_table_sources_for_st(st)?;
    let safe_bound = refresh_safe_bound()?;

    let needs_diff_capture = refresh::has_downstream_st_consumers_checked(st.pgt_id)?;
    let prepared_user_cols = if needs_diff_capture {
        refresh::get_st_user_columns(st)
    } else {
        Vec::new()
    };
    if needs_diff_capture && !prepared_user_cols.is_empty() {
        let col_list = prepared_user_cols
            .iter()
            .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        let quoted_table = format!(
            "{}.{}",
            quote_identifier(schema),
            quote_identifier(table_name),
        );
        let pre_select = format!("SELECT __pgt_row_id, {col_list} FROM {quoted_table}");
        refresh::prepare_owner_temp_table(st, &format!("__pgt_pre_{}", st.pgt_id), &pre_select)?;
        refresh::with_stream_owner(st, || {
            Spi::run(&format!(
                "INSERT INTO pg_temp.{} SELECT __pgt_row_id, {col_list} FROM {quoted_table}",
                quote_identifier(&format!("__pgt_pre_{}", st.pgt_id)),
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        })?;
    }

    // EC-25/EC-26: Ensure the internal_refresh flag is set so DML guard
    // triggers allow the refresh executor to modify the storage table.
    // This is needed when called directly (e.g., from alter_stream_table)
    // without going through execute_manual_refresh.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let quoted_table = format!(
        "{}.{}",
        quote_identifier(schema),
        quote_identifier(table_name),
    );

    // Incremental INTERSECT/EXCEPT admission is intentionally guarded.  A
    // FULL refresh therefore materializes only defining-query columns and
    // cleans up dual-count state from legacy storage.
    let needs_dual_count = refresh::with_stream_owner(st, || {
        super::helpers::validate_stored_aggregate_admission(st)?;
        Ok(crate::dvm::query_needs_dual_count(&st.defining_query))
    })?;
    if needs_dual_count {
        refresh::with_stream_owner(st, || {
            crate::api::helpers::normalize_full_set_operation_storage(
                schema,
                table_name,
                st.pgt_relid,
                st.pgt_id,
            )
        })?;
    }

    // Check for user triggers to suppress during FULL refresh.
    let user_triggers_mode = crate::config::pg_trickle_user_triggers_mode();
    let has_triggers = match user_triggers_mode {
        crate::config::UserTriggersMode::Off => false,
        crate::config::UserTriggersMode::Auto => crate::cdc::has_user_triggers(st.pgt_relid)?,
    };

    // Suppress only application triggers. IVM maintenance triggers must run
    // during the replacement so IMMEDIATE descendants stay in sync.
    let suppressed_triggers = if has_triggers {
        refresh::disable_user_triggers(st)?
    } else {
        Vec::new()
    };

    // ── Snapshot ST change buffer LSNs BEFORE TRUNCATE+INSERT ──────────
    //
    // Under READ COMMITTED, each SPI statement sees the latest committed
    // data at statement start time.  If the frontier's ST-source LSNs are
    // computed AFTER the INSERT, a concurrent upstream refresh might commit
    // new change buffer rows between the INSERT and the MAX(lsn) query.
    // The frontier would then advance past changes the INSERT never saw,
    // causing subsequent manual refreshes to believe the data is current
    // when it is actually stale.
    //
    // Capturing the LSNs before the INSERT ensures the frontier reflects
    // at most the data that was visible to the INSERT.
    let change_schema_for_snapshot =
        crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
    let mut st_source_lsn_snapshot = Vec::new();
    for dep in dependencies
        .iter()
        .filter(|dep| dep.source_type == "STREAM_TABLE" && !st.refresh_mode.is_immediate())
    {
        let upstream_pgt_id =
            StreamTableMeta::pgt_id_for_relid(dep.source_relid).ok_or_else(|| {
                PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {}", dep.source_relid.to_u32()),
                    buffer: "stream-table dependency".to_string(),
                    reason: "upstream stream table metadata is missing".to_string(),
                }
            })?;
        if !crate::cdc::has_st_change_buffer(upstream_pgt_id, &change_schema_for_snapshot) {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("pgt_id {upstream_pgt_id}"),
                buffer: format!("{change_schema_for_snapshot}.changes_pgt_{upstream_pgt_id}"),
                reason: "required stream-table change buffer is missing".to_string(),
            });
        }
        let lsn = Spi::get_one_with_args::<String>(
            &format!(
                "SELECT LEAST(COALESCE(MAX(lsn), '0/0'::pg_lsn), $1::pg_lsn)::text \
                 FROM \"{schema}\".changes_pgt_{id}",
                schema = change_schema_for_snapshot,
                id = upstream_pgt_id,
            ),
            &[safe_bound.as_str().into()],
        )
        .map_err(|e| PgTrickleError::CdcStateInvalid {
            pgt_id: st.pgt_id,
            source_name: format!("pgt_id {upstream_pgt_id}"),
            buffer: format!("{change_schema_for_snapshot}.changes_pgt_{upstream_pgt_id}"),
            reason: format!("could not read bounded upstream position: {e}"),
        })?
        .ok_or_else(|| PgTrickleError::CdcStateInvalid {
            pgt_id: st.pgt_id,
            source_name: format!("pgt_id {upstream_pgt_id}"),
            buffer: format!("{change_schema_for_snapshot}.changes_pgt_{upstream_pgt_id}"),
            reason: "bounded upstream position was NULL".to_string(),
        })?;
        st_source_lsn_snapshot.push((upstream_pgt_id, lsn));
    }

    let centroid_insert = if schema == st.pgt_schema && table_name == st.pgt_name {
        crate::api::centroid_stage::prepare_for_full_refresh(st)?
            .map(|staged| crate::api::centroid_stage::staged_insert_sql(st, &staged))
            .transpose()?
    } else {
        None
    };
    let replacement_sql = if let Some(spec) = &retained_live {
        format!(
            "DELETE FROM {quoted_table} AS pgt_old WHERE {}",
            spec.live_predicate("pgt_old")
        )
    } else {
        format!("TRUNCATE {quoted_table}")
    };
    refresh::with_stream_owner(st, || {
        Spi::run(&replacement_sql) // nosemgrep: rust.spi.run.dynamic-format — buffer name is catalog-derived.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    })?;

    // For aggregate/distinct STs in DIFFERENTIAL mode, inject COUNT(*)
    // into the defining query so __pgt_count is populated for subsequent
    // differential refreshes.
    let effective_query = refresh::with_stream_owner(st, || {
        if st.refresh_mode == RefreshMode::Differential
            && crate::dvm::query_needs_pgt_count(&st.defining_query)
        {
            let mut eq = inject_pgt_count(st.materialization_query());
            // Also inject AVG auxiliary columns for algebraic AVG maintenance.
            let (avg_aux, nonnull_aux) =
                crate::dvm::query_aggregate_aux_columns(&st.defining_query)?;
            if !avg_aux.is_empty() {
                eq = inject_avg_aux(&eq, &avg_aux);
            }
            // Also inject sum-of-squares columns for STDDEV/VAR maintenance.
            let sum2_aux = crate::dvm::query_sum2_aux_columns(&st.defining_query);
            if !sum2_aux.is_empty() {
                let types = crate::dvm::query_statistical_aux_types(&st.defining_query);
                let typed = crate::api::typed_statistical_aux_columns(&sum2_aux, &types);
                eq = inject_sum2_aux_typed(&eq, &typed);
            }
            // Also inject cross-product columns for CORR/COVAR/REGR maintenance (P3-2).
            let covar_aux = crate::dvm::query_covar_aux_columns(&st.defining_query);
            if !covar_aux.is_empty() {
                let types = crate::dvm::query_statistical_aux_types(&st.defining_query);
                let typed = crate::api::typed_statistical_aux_columns(&covar_aux, &types);
                eq = inject_covar_aux_typed(&eq, &typed);
            }
            // Also inject nonnull-count columns for SUM NULL-transition correction (P2-2).
            if !nonnull_aux.is_empty() {
                eq = inject_nonnull_aux(&eq, &nonnull_aux);
            }
            Ok(eq)
        } else {
            Ok(st.materialization_query().to_owned())
        }
    })?;

    // Compute row_id using the same hash formula as the delta query so
    // the MERGE ON clause matches during subsequent differential refreshes.
    // Guarded INTERSECT/EXCEPT uses the direct defining-query shape. For
    // UNION (dedup), convert to UNION ALL and count.
    // For UNION ALL, decompose into per-branch subqueries with
    // child-prefixed row IDs matching diff_union_all's formula.
    let insert_body = refresh::with_stream_owner(st, || {
        if let Some(insert) = &centroid_insert {
            Ok(insert.clone())
        } else if needs_dual_count {
            Ok(crate::dvm::direct_full_refresh_insert_body(
                &st.defining_query,
                &effective_query,
            ))
        } else if crate::dvm::query_needs_union_dedup_count(&st.defining_query) {
            let col_names = crate::dvm::get_defining_query_columns(&st.defining_query)?;
            if let Some(union_sql) =
                crate::dvm::try_union_dedup_refresh_sql(&st.defining_query, &col_names)
            {
                Ok(union_sql)
            } else {
                let row_id_expr = crate::dvm::row_id_expr_for_query(&st.defining_query);
                Ok(format!(
                    "SELECT {row_id_expr} AS __pgt_row_id, sub.* FROM ({effective_query}) sub",
                ))
            }
        } else if let Some(ua_sql) = crate::dvm::try_union_all_refresh_sql(&st.defining_query) {
            Ok(ua_sql)
        } else {
            let row_id_expr = crate::dvm::row_id_expr_for_query(&st.defining_query);
            Ok(format!(
                "SELECT {row_id_expr} AS __pgt_row_id, sub.* FROM ({effective_query}) sub",
            ))
        }
    })?;

    let insert_body = if let Some(spec) = &retained_live {
        format!(
            "SELECT * FROM ({insert_body}) AS pgt_new WHERE {}",
            spec.live_predicate("pgt_new")
        )
    } else {
        insert_body
    };
    let insert_sql = if st.refresh_mode.is_immediate() || centroid_insert.is_some() {
        format!("INSERT INTO {quoted_table} {insert_body}")
    } else {
        let mut target_columns = vec!["__pgt_row_id".to_string()];
        target_columns.extend(
            crate::cdc::resolve_st_output_columns(st.pgt_relid)?
                .into_iter()
                .map(|(name, _)| name),
        );
        if st.refresh_mode == RefreshMode::Differential && !needs_dual_count {
            target_columns.extend(
                refresh::with_stream_owner(st, || {
                    crate::api::helpers::differential_storage_auxiliary_columns(&st.defining_query)
                })?
                .into_iter()
                .map(|(name, _)| name),
            );
        }
        let target_columns = target_columns
            .iter()
            .map(|name| quote_identifier(name))
            .collect::<Vec<_>>()
            .join(", ");
        format!("INSERT INTO {quoted_table} ({target_columns}) {insert_body}")
    };
    let rows_inserted = refresh::with_stream_owner(st, || {
        Spi::connect_mut(|client| {
            let result = client
                .update(&insert_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<usize, PgTrickleError>(result.len())
        })
    })?;

    // Re-enable user triggers and emit NOTIFY so listeners know a FULL
    // refresh occurred.
    if has_triggers {
        refresh::restore_user_triggers(st, &suppressed_triggers)?;

        // PB2: Skip NOTIFY when pooler compatibility mode is enabled.
        if !st.pooler_compatibility_mode {
            let escaped_name = table_name.replace('\'', "''");
            let escaped_schema = schema.replace('\'', "''");
            // NOTIFY does not support parameterized payloads; single quotes are escaped above.
            let notify_sql = format!(
                "NOTIFY pg_trickle_refresh, '{{\"stream_table\": \"{escaped_name}\", \
                 \"schema\": \"{escaped_schema}\", \"mode\": \"FULL\"}}'"
            );
            Spi::run(&notify_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }

        pgrx::info!(
            "pg_trickle: FULL refresh of {}.{} with user triggers suppressed.",
            schema,
            table_name,
        );
    }

    if needs_diff_capture && !prepared_user_cols.is_empty() {
        refresh::capture_full_refresh_diff_to_st_buffer(st, &prepared_user_cols).map_err(|e| {
            PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "manual full-refresh downstream CDC capture".to_string(),
                reason: e.to_string(),
            }
        })?;
    }

    // Compute and store frontier so differential can start from here.
    // S3 optimization: single SPI call combines frontier storage,
    // timestamp update, and marking the ST as populated.
    let slot_positions = cdc::get_slot_positions_at_bound(source_oids, &safe_bound, true)?;
    let data_ts = get_data_timestamp_str();
    let mut frontier = version::compute_initial_frontier(&slot_positions, &data_ts);

    // Include ST (stream table) sources in the frontier so that the
    // scheduler's `prev_frontier.is_empty()` check doesn't trigger a
    // spurious FULL fallback on the first differential refresh.
    //
    // Uses the pre-INSERT LSN snapshot captured above to avoid the TOCTOU
    // race where concurrent upstream refreshes commit new change buffer
    // rows between the INSERT and this point, advancing the frontier past
    // data the INSERT never saw.
    for (upstream_pgt_id, lsn) in &st_source_lsn_snapshot {
        frontier.set_stream_source(*upstream_pgt_id, lsn.clone(), data_ts.clone());
    }

    // Detect no-op FULL refresh: check if any upstream ST source has a
    // data_timestamp newer than ours.  If not, the TRUNCATE+INSERT above
    // reproduced identical data, so we must NOT bump data_timestamp —
    // otherwise downstream CALCULATED stream tables see a false "upstream
    // changed" signal and their own data_timestamp drifts on every no-op
    // cycle.
    //
    // This uses catalog data_timestamps (stable, not affected by change
    // buffer cleanup) rather than frontier LSN comparisons (which become
    // unreliable when buffer rows are consumed and MAX(lsn) falls back to
    // pg_current_wal_lsn()).
    let has_upstream_st_change = Spi::get_one::<bool>(&format!(
        "SELECT EXISTS( \
           SELECT 1 \
           FROM pgtrickle.pgt_dependencies dep \
           JOIN pgtrickle.pgt_stream_tables upstream \
                ON upstream.pgt_relid = dep.source_relid \
           WHERE dep.pgt_id = {pgt_id} \
             AND dep.source_type = 'STREAM_TABLE' \
             AND upstream.data_timestamp > COALESCE( \
                   (SELECT data_timestamp \
                    FROM pgtrickle.pgt_stream_tables \
                    WHERE pgt_id = {pgt_id}), \
                   '-infinity'::timestamptz) \
         )",
        pgt_id = st.pgt_id,
    ))
    .unwrap_or(Some(false))
    .unwrap_or(false);

    // Also check WAL-based sources: if any slot position advanced
    // beyond the previous frontier, data changed.
    let prev_frontier = st.frontier.clone().unwrap_or_default();
    let has_wal_change = slot_positions
        .iter()
        .any(|(oid, lsn)| prev_frontier.get_base_lsn(*oid) != *lsn);

    if has_upstream_st_change || has_wal_change || prev_frontier.is_empty() {
        StreamTableMeta::store_frontier_and_complete_refresh(st.pgt_id, &frontier, 0, false)?;
        pgrx::info!("Stream table {}.{} refreshed (FULL)", schema, table_name);
    } else {
        // No upstream changes — store frontier but preserve data_timestamp.
        StreamTableMeta::store_frontier(st.pgt_id, &frontier)?;
        StreamTableMeta::update_after_no_data_refresh(st.pgt_id, true)?;
        crate::refresh::set_effective_mode("NO_DATA");
        pgrx::info!(
            "Stream table {}.{} refreshed (FULL, no-op — data_timestamp preserved)",
            schema,
            table_name
        );
    }

    if st.row_identity_version != Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION)
        || st.row_probe_version != Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16)
    {
        crate::catalog::StreamTableMeta::mark_row_identity_reinitialized(st.pgt_id)?;
    }

    if centroid_insert.is_some() && lock_sources {
        crate::api::centroid_stage::mark_materialized(st.pgt_id)?;
        crate::api::centroid_stage::bind_materialized_frontier(st, &frontier)?;
    }

    Ok((rows_inserted as i64, 0i64))
}

/// Recreate the frontier for a manual differential-to-FULL fallback.
///
/// The differential frontier was captured before the fallback took source
/// SHARE locks.  A writer can commit in between, and the FULL recompute will
/// then contain changes beyond that stale frontier.  After FULL succeeds the
/// source and upstream-ST locks are still held until transaction commit, so
/// the current WAL bound and change buffers describe its protected baseline.
/// Never replace the frontier before the FULL executor actually holds locks.
fn locked_manual_full_frontier(
    st: &StreamTableMeta,
    source_oids: &[pg_sys::Oid],
    data_ts: &str,
) -> Result<version::Frontier, PgTrickleError> {
    let bound = cdc::get_current_wal_lsn()?;
    let positions = cdc::get_slot_positions_at_bound(source_oids, &bound, true)?;
    let mut frontier = version::compute_initial_frontier(&positions, data_ts);
    for (upstream_pgt_id, lsn) in upstream_st_source_positions(st, &bound)? {
        frontier.set_stream_source(upstream_pgt_id, lsn, data_ts.to_string());
    }
    Ok(frontier)
}

/// Execute a DIFFERENTIAL manual refresh using the DVM engine.
///
/// If no previous frontier exists (first refresh), falls back to FULL.
fn execute_manual_differential_refresh(
    st: &StreamTableMeta,
    schema: &str,
    table_name: &str,
    source_oids: &[pg_sys::Oid],
) -> Result<(i64, i64), PgTrickleError> {
    // If the ST has never been refreshed (frontier is None), fall back to
    // a FULL refresh to establish the baseline frontier.
    if st.frontier.is_none() {
        pgrx::info!(
            "Stream table {}.{}: no previous frontier, performing FULL refresh first",
            schema,
            table_name
        );
        return execute_manual_full_refresh(st, schema, table_name, source_oids);
    }

    let prev_frontier = st.frontier.clone().unwrap_or_default();

    // If the frontier exists but tracks zero sources, the ST was populated
    // via FULL but never differentially refreshed. Fall back to FULL to
    // establish proper source tracking.
    if prev_frontier.is_empty() {
        return execute_manual_full_refresh(st, schema, table_name, source_oids);
    }

    // IMMEDIATE upstreams capture their IVM row deltas into the same durable
    // stream-table buffer consumed by this path. If that buffer is missing,
    // create it and establish a fresh baseline with one FULL refresh.
    if let Some(reason) = upstream_st_source_requires_full(st)? {
        refresh::ensure_full_policy(st, reason)?;
        pgrx::info!(
            "Stream table {}.{}: {} — using FULL refresh",
            schema,
            table_name,
            reason,
        );
        return execute_manual_full_refresh(st, schema, table_name, source_oids);
    }

    refresh::poll_foreign_table_sources_for_st(st)?;
    let endpoint_fenced = if refresh::current_safe_bound().is_none()
        && refresh::with_stream_owner(st, || {
            crate::dvm::query_needs_endpoint_join_fence(&st.defining_query)
        })? {
        let dependencies = StDependency::get_for_st(st.pgt_id)?;
        if !dependencies.is_empty()
            && dependencies.iter().all(|dep| {
                dep.source_type == "TABLE"
                    && matches!(dep.cdc_mode, crate::catalog::CdcMode::Trigger)
            })
        {
            cdc::lock_consumer_sources(&[st.pgt_id])?;
            true
        } else {
            false
        }
    } else {
        false
    };
    // Get current WAL positions for non-ST sources (reuses source_oids — G-N3).
    // The immutable bound limits the delta read; source writes after it remain
    // available to the next refresh.
    let safe_bound = if let Some(bound) = refresh::current_safe_bound() {
        bound
    } else if endpoint_fenced {
        cdc::get_current_wal_lsn()?
    } else {
        cdc::manual_safe_bound(st.pgt_id)?
    };
    let slot_positions = cdc::get_slot_positions_at_bound(source_oids, &safe_bound, false)?;
    let data_ts = get_data_timestamp_str();
    let mut new_frontier = version::compute_new_frontier(&slot_positions, &data_ts);
    for (upstream_pgt_id, lsn) in upstream_st_source_positions(st, &safe_bound)? {
        new_frontier.set_stream_source(upstream_pgt_id, lsn, data_ts.clone());
    }
    let _ = refresh::test_atomicity_barrier(st, "input_boundary", 0);
    // A bounded buffer position can trail the stored frontier. Never replay
    // deltas by letting a differential frontier move backward.
    new_frontier.merge_from(&prev_frontier).map_err(|e| {
        PgTrickleError::InvalidArgument(format!(
            "stored frontier for {}.{} contains an invalid LSN: {e}",
            schema, table_name
        ))
    })?;
    // Execute the differential refresh via the DVM engine.
    // DI-7: When QueryTooComplex is returned (e.g. join count exceeds
    // max_differential_joins, or CORRELATED_SUBQUERY_DELTA_QUADRATIC / DVM-2
    // cannot safely rewrite the query), fall back to FULL refresh immediately —
    // mirrors the scheduler path in scheduler_loop.rs.
    let (rows_inserted, rows_deleted) =
        match refresh::execute_differential_refresh(st, &prev_frontier, &new_frontier) {
            Ok(counts) => counts,
            Err(crate::error::PgTrickleError::QueryTooComplex(ref msg)) => {
                pgrx::log!(
                    "[pg_trickle] DI-7 manual fallback for {}.{}: {}; using FULL refresh",
                    schema,
                    table_name,
                    msg
                );
                let (ins, del) = refresh::execute_full_refresh(st)?;
                let full_frontier = locked_manual_full_frontier(st, source_oids, &data_ts)?;
                StreamTableMeta::store_frontier(st.pgt_id, &full_frontier)?;
                pgrx::info!(
                    "Stream table {}.{} refreshed (FULL fallback: +{} -{})",
                    schema,
                    table_name,
                    ins,
                    del,
                );
                return Ok((ins, del));
            }
            Err(e) => return Err(e),
        };

    if let Some(message) =
        refresh::test_atomicity_barrier(st, "after_apply", rows_inserted + rows_deleted)
    {
        pgrx::error!("{}", message);
    }

    // The differential executor may internally fall back to FULL (adaptive
    // strategy, RLS, set-operation state, etc.).  Such a rebuild reads the
    // source after acquiring SHARE locks, not at the differential's earlier
    // cut.  Persist the protected FULL frontier instead (#1417).
    let action = if refresh::current_effective_mode() == "FULL" {
        new_frontier = locked_manual_full_frontier(st, source_oids, &data_ts)?;
        "FULL fallback"
    } else {
        "DIFFERENTIAL"
    };

    // Store the new frontier and mark refresh complete in a single SPI call (S3).
    // Matches scheduler behavior: only update data_timestamp when rows were
    // actually written — a no-op differential must not advance data_timestamp
    // or downstream CALCULATED stream tables would see a false "upstream changed"
    // signal and trigger unnecessary refreshes.
    if rows_inserted > 0 || rows_deleted > 0 {
        StreamTableMeta::store_frontier_and_complete_refresh(
            st.pgt_id,
            &new_frontier,
            rows_inserted,
            true,
        )?;
    } else {
        // No rows changed — store frontier to advance past processed WAL range,
        // but preserve data_timestamp to avoid spurious downstream wakeups.
        StreamTableMeta::store_frontier(st.pgt_id, &new_frontier)?;
        StreamTableMeta::update_after_no_data_refresh(st.pgt_id, false)?;
    }

    pgrx::info!(
        "Stream table {}.{} refreshed ({}: +{} -{})",
        schema,
        table_name,
        action,
        rows_inserted,
        rows_deleted,
    );
    Ok((rows_inserted, rows_deleted))
}

fn upstream_st_source_positions(
    st: &StreamTableMeta,
    safe_bound: &str,
) -> Result<Vec<(i64, String)>, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
    StDependency::get_for_st(st.pgt_id)?
        .into_iter()
        .filter(|dependency| dependency.source_type == "STREAM_TABLE")
        .map(|dependency| {
            let upstream_pgt_id = StreamTableMeta::pgt_id_for_relid(dependency.source_relid)
                .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {}", dependency.source_relid.to_u32()),
                    buffer: "stream-table dependency".to_string(),
                    reason: "upstream stream table metadata is missing".to_string(),
                })?;
            if !crate::cdc::has_st_change_buffer(upstream_pgt_id, &change_schema) {
                return Err(PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("pgt_id {upstream_pgt_id}"),
                    buffer: format!("{change_schema}.changes_pgt_{upstream_pgt_id}"),
                    reason: "required stream-table change buffer is missing".to_string(),
                });
            }
            // nosemgrep: rust.spi.get_one_with_args.dynamic-format — change_schema is escaped and the table suffix is a catalog-derived integer.
            let lsn = Spi::get_one_with_args::<String>(
                &format!(
                    "SELECT LEAST(COALESCE(MAX(lsn), '0/0'::pg_lsn), $1::pg_lsn)::text \
                     FROM \"{change_schema}\".changes_pgt_{upstream_pgt_id}"
                ),
                &[safe_bound.into()],
            )
            .map_err(|e| PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("pgt_id {upstream_pgt_id}"),
                buffer: format!("{change_schema}.changes_pgt_{upstream_pgt_id}"),
                reason: format!("could not read bounded upstream position: {e}"),
            })?
            .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("pgt_id {upstream_pgt_id}"),
                buffer: format!("{change_schema}.changes_pgt_{upstream_pgt_id}"),
                reason: "bounded upstream position was NULL".to_string(),
            })?;
            Ok((upstream_pgt_id, lsn))
        })
        .collect()
}

fn upstream_st_source_requires_full(
    st: &StreamTableMeta,
) -> Result<Option<&'static str>, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let mut upstreams = Vec::new();
    for dependency in StDependency::get_for_st(st.pgt_id)? {
        if dependency.source_type != "STREAM_TABLE" {
            continue;
        }
        let upstream = StreamTableMeta::get_by_relid(dependency.source_relid)?;
        if upstream.refresh_mode.is_immediate()
            && !crate::cdc::has_st_change_buffer(upstream.pgt_id, &change_schema)
        {
            crate::cdc::ensure_st_change_buffer(
                upstream.pgt_id,
                dependency.source_relid,
                &change_schema,
            )?;
            return Ok(Some("IMMEDIATE upstream change buffer is missing"));
        }
        upstreams.push(upstream);
    }
    for upstream in upstreams {
        if upstream.topk_limit.is_some()
            || upstream
                .window_strategy
                .as_ref()
                .is_some_and(|plan| !plan.nodes.is_empty())
        {
            return Ok(Some("windowed or scoped upstream requires FULL refresh"));
        }
    }
    // Dependency count is not a fallback criterion. DVM admission and its
    // snapshot planner validate the actual query shape and support nested
    // joins with three or more stream-table sources.
    Ok(None)
}

/// Get source table OIDs for a stream table (used by manual refresh path).
pub(crate) fn get_source_oids_for_manual_refresh(
    pgt_id: i64,
) -> Result<Vec<pg_sys::Oid>, PgTrickleError> {
    let deps = StDependency::get_for_st(pgt_id)?;
    Ok(source_oids_from_dependencies(&deps))
}

pub(crate) fn source_oids_from_dependencies(deps: &[StDependency]) -> Vec<pg_sys::Oid> {
    deps.iter()
        .filter(|dep| {
            matches!(
                dep.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            )
        })
        .map(|dep| dep.source_relid)
        .collect()
}

#[cfg(test)]
mod reinit_dependency_tests {
    use super::*;

    fn dependency(oid: u32, source_type: &str, columns_used: Option<&[&str]>) -> StDependency {
        StDependency {
            pgt_id: 1,
            source_relid: pg_sys::Oid::from(oid),
            source_type: source_type.to_string(),
            columns_used: columns_used
                .map(|columns| columns.iter().map(|column| (*column).to_string()).collect()),
            column_snapshot: None,
            schema_fingerprint: None,
            cdc_mode: crate::catalog::CdcMode::Trigger,
            slot_name: None,
            decoder_confirmed_lsn: None,
            transition_started_at: None,
            cutover_target: None,
            cutover_lsn: None,
            source_stable_name: None,
            source_placement: "local".to_string(),
        }
    }

    #[test]
    fn reinit_dependencies_require_registered_sources_and_captured_columns() {
        let dependencies = vec![
            dependency(10, "TABLE", Some(&["id", "value"])),
            dependency(11, "TABLE", Some(&["label"])),
            dependency(12, "VIEW", None),
        ];
        let used = std::collections::HashMap::from([
            (10, vec!["id".to_string()]),
            (11, vec!["label".to_string()]),
        ]);

        assert!(reinit_dependencies_match(
            &[
                (pg_sys::Oid::from(10), "TABLE".to_string()),
                (pg_sys::Oid::from(11), "TABLE".to_string()),
            ],
            Some(&used),
            &dependencies,
        ));
        assert!(!reinit_dependencies_match(
            &[
                (pg_sys::Oid::from(10), "TABLE".to_string()),
                (pg_sys::Oid::from(13), "TABLE".to_string()),
            ],
            Some(&used),
            &dependencies,
        ));

        let uncaptured = std::collections::HashMap::from([(10, vec!["new_column".to_string()])]);
        assert!(!reinit_dependencies_match(
            &[
                (pg_sys::Oid::from(10), "TABLE".to_string()),
                (pg_sys::Oid::from(11), "TABLE".to_string()),
            ],
            Some(&uncaptured),
            &dependencies,
        ));
        assert!(!reinit_dependencies_match(
            &[(pg_sys::Oid::from(10), "STREAM_TABLE".to_string())],
            None,
            &dependencies,
        ));
    }
}
