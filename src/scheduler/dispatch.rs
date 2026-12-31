//! CQ-10-01 (v0.49.0): Dynamic refresh worker spawn, parallel dispatch state.
//!
//! Extracted from `scheduler/mod.rs` as part of the scheduler decomposition.
//! Contains:
//!   - `spawn_refresh_worker` — spawn a dynamic per-job BGW
//!   - `pg_trickle_refresh_worker_main` — BGW entry point
//!   - `extract_panic_details`, `parse_worker_extra` — pure helpers
//!   - Parallel dispatch state structs and `parallel_dispatch_tick`
//!   - `reap_dead_worker_jobs`, `reconcile_parallel_state`

use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::AssertUnwindSafe;

use pgrx::bgworkers::*;
use pgrx::prelude::*;

use crate::catalog::{JobStatus, SchedulerJob, StreamTableEligibility, StreamTableMeta};
use crate::config;
use crate::dag::{ExecutionUnit, ExecutionUnitDag, ExecutionUnitId, StDag, StStatus};
use crate::error::{RetryPolicy, RetryState};
use crate::shmem;

// Private items from the parent module (scheduler/mod.rs) are accessible
// here because dispatch is a child module of scheduler.
use super::cost::compute_per_db_quota;
use super::tier::RefreshTier;
use super::{
    EligibilityDecision, RefreshOutcome, check_schedule_with_jitter, emit_stale_alert_if_needed,
    evaluate_eligibility, execute_worker_atomic_group, execute_worker_cyclic_scc,
    execute_worker_fused_chain, execute_worker_immediate_closure, execute_worker_singleton,
    is_eligibility_load_shed_exempt, is_load_shed_exempt, load_st_by_id,
    load_st_eligibilities_by_ids,
};

// Register PostgreSQL's native handler rather than pg_sys::die: pgrx
// exposes the latter as a Rust-ABI guarded wrapper, which is not a C signal
// callback. The native function only sets PostgreSQL's interrupt flags and
// wakes its latch; it is safe for the signal-delivery context.
unsafe extern "C-unwind" {
    #[link_name = "die"]
    fn postgres_die(signal: i32);
}

/// Install PostgreSQL's native `die()` SIGTERM handler while signals are blocked.
pub(crate) fn install_postgres_sigterm_handler() {
    // SAFETY: Called in a registered background worker before SIGHUP unblocking.
    // `postgres_die` is PostgreSQL's native SIGTERM handler.
    unsafe {
        pg_sys::pqsignal_be(pg_sys::SIGTERM as i32, Some(postgres_die));
    }
}

// ── Dynamic Refresh Worker (Phase 3) ──────────────────────────────────────

/// Spawn a dynamic refresh worker for a specific job.
///
/// The coordinator calls this after enqueuing a job and acquiring a worker
/// token from shared memory. The database name and job_id are packed into
/// `bgw_extra` as `"<db_name>|<job_id>"`.
///
/// **Why `|` and not `\0`?** pgrx's `BackgroundWorker::get_extra()` uses
/// `CStr::from_ptr` internally, which treats the first null byte as the
/// string terminator. A null-byte separator would therefore cause the
/// job_id portion to be silently dropped when the worker reads the extra.
/// The pipe character `|` is not a valid PostgreSQL identifier character
/// (without quoting) and is safe to use as a delimiter here.
///
/// Returns `Ok(())` on successful spawn, `Err(...)` if the dynamic worker
/// could not be registered.
pub fn spawn_refresh_worker(
    db_name: &str,
    job_id: i64,
    generation: u64,
) -> Result<(), crate::error::PgTrickleError> {
    // Pack db_name + job_id into bgw_extra (max 128 bytes).
    // Use '|' as separator — see doc comment above for why not '\0'.
    let extra = format!("{db_name}|{job_id}|{generation}");
    if extra.len() > 128 {
        return Err(crate::error::PgTrickleError::InternalError(format!(
            "bgw_extra too long ({} bytes) for db='{}' job_id={}",
            extra.len(),
            db_name,
            job_id
        )));
    }

    BackgroundWorkerBuilder::new("pg_trickle refresh worker")
        .set_function("pg_trickle_refresh_worker_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_extra(&extra)
        .set_restart_time(None) // no auto-restart — coordinator handles retries
        .load_dynamic()
        .map_err(|_| {
            crate::error::PgTrickleError::InternalError(
                "Failed to register dynamic refresh worker".into(),
            )
        })?;

    Ok(())
}

/// Spawn a user-requested shadow FULL build outside the scheduler's policy path.
pub(crate) fn spawn_manual_shadow_worker(
    db_name: &str,
    pgt_id: i64,
    build_id: i64,
) -> Result<(), crate::error::PgTrickleError> {
    if crate::config::shadow_full_execution_contained() {
        return Err(crate::error::PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_FULL_CONTAINED".to_string(),
            detail: "shadow FULL worker spawning is disabled in v0.109.0 release packages (#1519)"
                .to_string(),
        });
    }
    let extra = format!("{db_name}|{pgt_id}|{build_id}");
    if extra.len() > 128 {
        return Err(crate::error::PgTrickleError::InternalError(
            "manual shadow worker extra exceeds PostgreSQL's 128 byte limit".into(),
        ));
    }
    BackgroundWorkerBuilder::new("pg_trickle manual shadow FULL worker")
        .set_function("pg_trickle_manual_shadow_worker_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_extra(&extra)
        .set_restart_time(None)
        .load_dynamic()
        .map_err(|_| {
            crate::error::PgTrickleError::InternalError(
                "failed to register manual shadow FULL worker".into(),
            )
        })?;
    Ok(())
}

/// Run one explicitly requested shadow FULL build to completion.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_manual_shadow_worker_main(_arg: pg_sys::Datum) {
    install_postgres_sigterm_handler();
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);
    if crate::config::shadow_full_execution_contained() {
        warning!(
            "pg_trickle manual shadow worker: Shadow FULL execution is contained in v0.109.0 (#1519); exiting"
        );
        return;
    }
    let extra = BackgroundWorker::get_extra();
    let mut fields = extra.split('|');
    let (Some(db_name), Some(pgt_id), Some(build_id), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        warning!(
            "pg_trickle manual shadow worker: malformed extra '{}'; exiting",
            extra
        );
        return;
    };
    let (Ok(pgt_id), Ok(build_id)) = (pgt_id.parse::<i64>(), build_id.parse::<i64>()) else {
        warning!(
            "pg_trickle manual shadow worker: invalid IDs in extra '{}'; exiting",
            extra
        );
        return;
    };

    BackgroundWorker::connect_worker_to_spi(Some(db_name), None);
    log!(
        "manual shadow FULL worker started (db='{}', pgt_id={}, build_id={})",
        db_name,
        pgt_id,
        build_id
    );
    let _ = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::run("SET application_name = 'pg_trickle_manual_shadow'")
    }));

    let reason = crate::refresh::FullRefreshReason::new(
        crate::refresh::FullRefreshReasonCode::ConfiguredFull,
        "operator requested concurrent shadow FULL refresh",
    );
    let prepared = crate::refresh::shadow_build::prepare_shadow_build(
        pgt_id,
        crate::refresh::shadow_lifecycle::ShadowTriggerKind::ManualFull,
        reason,
        false,
        Some(build_id),
    );
    let mut ctx = match prepared {
        Ok(Ok(ctx)) => ctx,
        Ok(Err(crate::refresh::shadow_eligibility::ShadowEligibility::Ineligible {
            code,
            detail,
        })) => {
            warning!(
                "manual shadow FULL build {} for pgt_id={} became ineligible ({}): {}",
                build_id,
                pgt_id,
                code,
                detail
            );
            return;
        }
        Ok(Err(crate::refresh::shadow_eligibility::ShadowEligibility::Eligible(_))) => {
            warning!(
                "manual shadow FULL build {} for pgt_id={} returned invalid eligibility state",
                build_id,
                pgt_id
            );
            return;
        }
        Err(error) => {
            warning!(
                "manual shadow FULL build {} for pgt_id={} failed during preparation: {}",
                build_id,
                pgt_id,
                error
            );
            return;
        }
    };
    let st = BackgroundWorker::transaction(AssertUnwindSafe(|| load_st_by_id(pgt_id)));
    let Some(st) = st else {
        let _ = crate::refresh::shadow_build::abort_shadow_build_cleanly(
            &ctx,
            "SHADOW_ST_DROPPED",
            "stream table disappeared after manual build preparation",
            true,
        );
        return;
    };
    let pipeline = crate::scheduler::catch_worker_error(AssertUnwindSafe(|| {
        crate::refresh::shadow_build::execute_snapshot_fencing_and_bulk_build(&mut ctx, &st)?;
        crate::refresh::shadow_build::execute_shadow_indexing(&mut ctx, &st)?;
        crate::refresh::shadow_catchup::execute_shadow_catchup(&mut ctx, &st)?;
        crate::refresh::shadow_cutover::execute_shadow_diff_staging(&mut ctx)?;
        crate::refresh::shadow_cutover::execute_shadow_cutover_and_retire(&mut ctx, None)?;
        Ok::<(), crate::error::PgTrickleError>(())
    }));
    match pipeline {
        Ok(Ok(())) => info!("manual shadow FULL build {} completed", build_id),
        Ok(Err(error)) => {
            let (code, detail) = match &error {
                crate::error::PgTrickleError::ShadowBuildAborted { code, detail } => {
                    (code.clone(), detail.clone())
                }
                other => ("SHADOW_BUILD_FAILED".into(), other.to_string()),
            };
            crate::refresh::shadow_build::abort_shadow_build_cleanly(&ctx, &code, &detail, true);
            warning!("manual shadow FULL build {} failed: {}", build_id, detail);
        }
        Err(payload) => {
            crate::refresh::shadow_build::abort_current_transaction_cleanly();
            let (detail, _) = extract_panic_details(&payload);
            crate::refresh::shadow_build::abort_shadow_build_cleanly(
                &ctx,
                "SHADOW_BUILD_PANIC",
                &detail,
                true,
            );
            warning!("manual shadow FULL build {} panicked: {}", build_id, detail);
        }
    }
}

/// Main entry point for a dynamic refresh worker (Phase 3).
///
/// Each refresh worker:
/// 1. Parses `db_name` and `job_id` from `bgw_extra`.
/// 2. Connects to the target database.
/// 3. Claims the job (QUEUED → RUNNING).
/// 4. Executes the execution unit (singleton for now, composite later).
/// 5. Persists the outcome to the job table.
/// 6. Releases the worker token from shared memory.
///
/// # Safety
/// Called directly by PostgreSQL as a background worker entry point.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_refresh_worker_main(_arg: pg_sys::Datum) {
    // A refresh can spend minutes inside a single SPI statement. pgrx's
    // SIGTERM handler only sets a flag and wakes the latch, which cannot
    // interrupt that statement. PostgreSQL's die() handler instead sets
    // ProcDiePending, so CHECK_FOR_INTERRUPTS() aborts the current statement
    // and rolls back the transaction.
    //
    // Install it while signals are still blocked, before pgrx's SIGHUP
    // registration unblocks them. Do not rely on PostgreSQL 18's default
    // bgworker SIGTERM handler: it raises FATAL inside the signal handler.
    install_postgres_sigterm_handler();
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);

    // Parse bgw_extra: "db_name\0job_id"
    let extra = BackgroundWorker::get_extra();
    let (db_name, job_id, generation) = match parse_worker_extra(extra) {
        Some(pair) => pair,
        None => {
            warning!(
                "pg_trickle refresh worker: malformed bgw_extra '{}', exiting",
                extra
            );
            return;
        }
    };

    BackgroundWorker::connect_worker_to_spi(Some(&db_name), None);

    // Get our own PID for logging and job claiming.
    let my_pid = BackgroundWorker::transaction(AssertUnwindSafe(|| -> i32 {
        // OBS-5: Tag this connection so it is identifiable in pg_stat_activity.
        // Must be inside a transaction context in a background worker.
        let _ = Spi::run("SET application_name = 'pg_trickle_dispatcher'");
        match Spi::get_one::<i32>("SELECT pg_backend_pid()") {
            Ok(Some(pid)) => pid,
            Ok(None) => {
                pgrx::warning!(
                    "pg_trickle scheduler: pg_backend_pid() returned NULL (db='{}')",
                    db_name
                );
                0
            }
            Err(e) => {
                pgrx::warning!(
                    "pg_trickle scheduler: could not fetch backend pid (db='{}'): {}",
                    db_name,
                    e
                );
                0
            }
        }
    }));

    let database_oid = unsafe { pg_sys::MyDatabaseId.to_u32() };
    if !shmem::promote_worker_slot(database_oid, job_id, generation, my_pid) {
        warning!(
            "pg_trickle refresh worker: reservation missing (db='{}', job_id={}, generation={}), exiting",
            db_name,
            job_id,
            generation
        );
        return;
    }

    info!(
        "pg_trickle refresh worker: started (db='{}', job_id={}, pid={})",
        db_name, job_id, my_pid,
    );

    // Claim the job: QUEUED → RUNNING
    let claimed = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
        match SchedulerJob::claim(job_id, my_pid) {
            Ok(v) => v,
            Err(e) => {
                pgrx::warning!(
                    "pg_trickle scheduler: failed to claim job {} (db='{}', pid={}): {}",
                    job_id,
                    db_name,
                    my_pid,
                    e
                );
                false
            }
        }
    }));

    if !claimed {
        info!(
            "pg_trickle refresh worker: job {} already claimed or cancelled, exiting",
            job_id
        );
        shmem::release_worker_slot(database_oid, job_id, generation);
        return;
    }

    // Load the job details
    let job = BackgroundWorker::transaction(AssertUnwindSafe(|| -> Option<SchedulerJob> {
        SchedulerJob::get_by_id(job_id).ok().flatten()
    }));

    let job = match job {
        Some(j) => j,
        None => {
            warning!(
                "pg_trickle refresh worker: job {} not found after claim, exiting",
                job_id
            );
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                let _ = SchedulerJob::cancel(job_id, "Job row disappeared after claim");
            }));
            shmem::release_worker_slot(database_oid, job_id, generation);
            return;
        }
    };

    if job.worker_slot_generation != Some(generation as i64) {
        warning!(
            "pg_trickle refresh worker: job {} generation mismatch (worker={}, catalog={}), cancelling",
            job_id,
            generation,
            job.worker_slot_generation.unwrap_or_default()
        );
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let _ = SchedulerJob::cancel(job_id, "Worker slot generation mismatch");
        }));
        shmem::release_worker_slot(database_oid, job_id, generation);
        return;
    }

    if job.dispatch_tick_id.is_none() || job.tick_watermark_lsn.is_none() {
        warning!(
            "pg_trickle refresh worker: cancelling legacy job {} without immutable tick bound",
            job_id
        );
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let _ = SchedulerJob::cancel(job_id, "Missing immutable dispatch tick bound");
        }));
        shmem::release_worker_slot(database_oid, job_id, generation);
        return;
    }

    // Validate: DAG version hasn't become obsolete
    let current_dag_version = shmem::current_dag_version();
    if (current_dag_version as i64) > job.dag_version + 1 {
        info!(
            "pg_trickle refresh worker: job {} dag_version={} is stale (current={}), cancelling",
            job_id, job.dag_version, current_dag_version,
        );
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let _ = SchedulerJob::cancel(job_id, "DAG version obsolete");
        }));
        shmem::release_worker_slot(database_oid, job_id, generation);
        return;
    }

    // Execute the unit.
    //
    // ERR-1d: Wrap in catch_unwind so that PostgreSQL ERRORs (which pgrx
    // converts to Rust panics via longjmp) don't kill the worker before we
    // can record the failure. When the refresh triggers a PG ERROR (e.g.
    // "column X does not exist"), the BackgroundWorker::transaction's
    // PgTryBuilder rethrows the caught panic, aborting the transaction.
    // Without catch_unwind, the panic propagates to #[pg_guard] and the
    // worker exits — leaving the job stuck in RUNNING and the ST never
    // transitioning to ERROR.
    let mut shadow_defer_detail: Option<(String, String)> = None;
    let _ = super::take_last_attempted_refresh();
    let outcome = crate::scheduler::catch_worker_error(AssertUnwindSafe(|| {
        if job.unit_kind == "singleton"
            && !config::shadow_full_execution_contained()
            && config::pg_trickle_full_refresh_strategy() != config::FullRefreshStrategy::Locked
        {
            let (out, detail) = execute_worker_singleton_with_shadow_support(&job);
            shadow_defer_detail = detail;
            return out;
        }
        if job.unit_kind == "repeatable_read_group" {
            // pgrx takes a snapshot before entering each transaction closure.
            let configured = BackgroundWorker::transaction(AssertUnwindSafe(|| {
                Spi::run(
                    "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                )
            }));
            if let Err(error) = configured {
                log!("pg_trickle refresh worker: failed to set REPEATABLE READ isolation: {error}");
                return RefreshOutcome::PermanentFailure;
            }
        }
        BackgroundWorker::transaction(AssertUnwindSafe(|| -> RefreshOutcome {
            if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids) {
                return RefreshOutcome::RetryableFailure;
            }
            match job.unit_kind.as_str() {
                "singleton" => execute_worker_singleton(&job),
                "atomic_group" => execute_worker_atomic_group(&job, false),
                "repeatable_read_group" => execute_worker_atomic_group(&job, true),
                "immediate_closure" => execute_worker_immediate_closure(&job),
                "cyclic_scc" => execute_worker_cyclic_scc(&job),
                "fused_chain" => execute_worker_fused_chain(&job),
                _ => {
                    warning!(
                        "pg_trickle refresh worker: unknown unit_kind '{}' for job {}",
                        job.unit_kind,
                        job_id,
                    );
                    RefreshOutcome::PermanentFailure
                }
            }
        }))
    }));

    let outcome = match outcome {
        Ok(RefreshOutcome::AtomicityTestFailure(message)) => (
            RefreshOutcome::RetryableFailure,
            Some(message),
            Some("40001".to_owned()),
        ),
        Ok(o) => (
            o,
            shadow_defer_detail
                .as_ref()
                .map(|(code, detail)| format!("{code}: {detail}")),
            None,
        ),
        Err(panic_payload) => {
            // ERR-1d: The refresh transaction panicked (PG ERROR). Extract
            // the error message from the panic payload and treat this as a
            // permanent failure. The original transaction was rolled back by
            // PostgreSQL, so we record the failure in a fresh transaction.
            let (error_msg, sqlstate) = extract_panic_details(&panic_payload);

            warning!(
                "pg_trickle refresh worker: job {} panicked (PG ERROR): {}",
                job_id,
                error_msg,
            );

            // ERR-1d fix: After a PG ERROR inside BackgroundWorker::transaction,
            // the PostgreSQL transaction state is left in STARTED/ABORT state
            // because CommitTransactionCommand was never called.  We must abort
            // the orphaned transaction before starting a new one, otherwise
            // StartTransactionCommand raises "unexpected state STARTED".
            // SAFETY: AbortCurrentTransaction properly cleans up the aborted
            // transaction and returns PostgreSQL to idle state.
            unsafe {
                pg_sys::AbortCurrentTransaction();
            }

            let failure = crate::error::classify_refresh_failure(sqlstate.as_deref(), &error_msg);

            let status = if failure.retryable {
                JobStatus::RetryableFailed
            } else {
                JobStatus::PermanentFailed
            };
            // Publish the error and terminal job together, so a resume cannot
            // be overwritten by later reconciliation of the same failure.
            let attempted_refresh = super::take_last_attempted_refresh();
            let recorded = BackgroundWorker::transaction(AssertUnwindSafe(|| {
                let subtxn = super::SubTransaction::begin();
                let result =
                    record_worker_panic_failure(&job, job_id, status, &failure, attempted_refresh);
                match result {
                    Ok(()) => {
                        subtxn.commit();
                        true
                    }
                    Err(error) => {
                        subtxn.rollback();
                        warning!(
                            "pg_trickle refresh worker: could not record job {} failure: {}",
                            job_id,
                            error
                        );
                        false
                    }
                }
            }));
            if !recorded {
                warning!(
                    "pg_trickle refresh worker: job {} remains RUNNING for orphan recovery",
                    job_id
                );
            }
            shmem::release_worker_slot(database_oid, job_id, generation);
            return;
        }
    };

    let (outcome, panic_error_msg, panic_sqlstate) = outcome;

    // Persist outcome to the job table
    let (status, retryable) = match &outcome {
        RefreshOutcome::Success => (JobStatus::Succeeded, None),
        RefreshOutcome::RetryableFailure => (JobStatus::RetryableFailed, Some(true)),
        RefreshOutcome::PermanentFailure => (JobStatus::PermanentFailed, Some(false)),
        RefreshOutcome::AtomicityTestFailure(_) => (JobStatus::RetryableFailed, Some(true)),
    };

    let failure = panic_error_msg
        .as_deref()
        .map(|message| crate::error::classify_refresh_failure(panic_sqlstate.as_deref(), message));
    let outcome_code = failure
        .as_ref()
        .map(|f| f.kind.code())
        .or_else(|| match &outcome {
            RefreshOutcome::RetryableFailure => {
                Some(crate::error::RefreshFailureKind::UnknownRetryable.code())
            }
            RefreshOutcome::PermanentFailure => {
                Some(crate::error::RefreshFailureKind::Permanent.code())
            }
            RefreshOutcome::AtomicityTestFailure(_) => {
                Some(crate::error::RefreshFailureKind::Serialization.code())
            }
            RefreshOutcome::Success => None,
        });
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let _ = SchedulerJob::complete_typed(
            job_id,
            status,
            panic_error_msg.as_deref(),
            retryable,
            outcome_code,
            failure.as_ref().and_then(|f| f.sqlstate.as_deref()),
        );
    }));

    info!(
        "pg_trickle refresh worker: job {} finished with {} (db='{}')",
        job_id, status, db_name,
    );

    // Release the cluster-wide worker token
    shmem::release_worker_slot(database_oid, job_id, generation);
}

/// Derive the refresh action to log in `pgt_refresh_history` when a worker panics.
fn resolve_panic_refresh_action(
    job: &SchedulerJob,
    pgt_id: i64,
    st_opt: Option<&StreamTableMeta>,
    attempted: Option<(i64, super::RefreshAction)>,
) -> &'static str {
    if let Some((attempted_id, action)) = attempted
        && attempted_id == pgt_id
    {
        return action.as_str();
    }
    if job.unit_kind == "cyclic_scc" {
        return "FULL";
    }
    match st_opt {
        Some(st) if st.needs_reinit => "REINITIALIZE",
        Some(st) if st.refresh_mode == crate::dag::RefreshMode::Full => "FULL",
        _ => "DIFFERENTIAL",
    }
}

/// Record a worker panic failure across `pgt_refresh_history`, `pgt_stream_tables`,
/// monitoring alerts, and `pgt_scheduler_jobs`.
fn record_worker_panic_failure(
    job: &SchedulerJob,
    job_id: i64,
    status: JobStatus,
    failure: &crate::error::RefreshFailure,
    attempted_refresh: Option<(i64, super::RefreshAction)>,
) -> Result<(), crate::error::PgTrickleError> {
    let now = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
        .ok()
        .flatten();
    for &pgt_id in &job.member_pgt_ids {
        let Some(member_generation) = job.generation_for_member(pgt_id) else {
            warning!(
                "pg_trickle: job {} has no recovery fence for member {}, skipping stale failure",
                job_id,
                pgt_id,
            );
            continue;
        };
        match StreamTableMeta::lock_for_scheduled_failure(pgt_id, member_generation) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => return Err(error),
        }
        let st_opt = load_st_by_id(pgt_id);
        let action_str =
            resolve_panic_refresh_action(job, pgt_id, st_opt.as_ref(), attempted_refresh);
        if let Some(now) = now
            && let Ok(refresh_id) = crate::catalog::RefreshRecord::insert(
                pgt_id,
                now,
                action_str,
                "RUNNING",
                0,
                0,
                None,
                Some("SCHEDULER"),
                None,
                0,
                None,
                false,
                job.tick_watermark_lsn.as_deref(),
            )
        {
            let _ = crate::catalog::RefreshRecord::complete_with_failure(
                refresh_id,
                "FAILED",
                &failure.message,
                failure.kind.code(),
                failure.sqlstate.as_deref(),
                failure.retryable,
            );
        }
        if let Some(ref st) = st_opt {
            crate::monitor::alert_refresh_failed(
                &st.pgt_schema,
                &st.pgt_name,
                action_str,
                &failure.message,
                st.pooler_compatibility_mode,
            );
        }
        if failure.retryable && failure.counts_toward_suspension {
            let tuning = st_opt
                .as_ref()
                .map(|st| st.runtime_tuning())
                .unwrap_or_else(|| crate::catalog::RefreshRuntimeTuning {
                    merge_work_mem_mb: 0,
                    delta_work_mem_mb: 0,
                    delta_work_mem_cap_mb: 0,
                    lock_backoff_exponent: 0,
                });
            let count = StreamTableMeta::record_scheduled_failure(
                pgt_id,
                failure.kind.code(),
                &failure.message,
                true,
                failure.kind == crate::error::RefreshFailureKind::OutOfMemory
                    && config::pg_trickle_self_heal_oom()
                    && tuning.merge_work_mem_mb > 0,
                false,
            )?;
            if count >= config::pg_trickle_max_consecutive_errors() {
                StreamTableMeta::update_status(pgt_id, StStatus::Suspended)?;
                if let Some(ref st) = st_opt {
                    crate::monitor::alert_auto_suspended(
                        &st.pgt_schema,
                        &st.pgt_name,
                        count,
                        st.pooler_compatibility_mode,
                    );
                    log!(
                        "pg_trickle: suspended {}.{} after {} consecutive errors",
                        st.pgt_schema,
                        st.pgt_name,
                        count,
                    );
                }
            }
        } else {
            StreamTableMeta::set_typed_error(
                pgt_id,
                &failure.message,
                failure.kind.code(),
                failure.retryable,
            )?;
        }
    }
    SchedulerJob::complete_typed(
        job_id,
        status,
        Some(&failure.message),
        Some(failure.retryable),
        Some(failure.kind.code()),
        failure.sqlstate.as_deref(),
    )?;
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_scheduler_jobs SET member_failure_recorded = true WHERE job_id = $1",
        &[job_id.into()],
    )
    .map_err(|e| crate::error::PgTrickleError::SpiError(e.to_string()))
}

/// Try running differential refresh with elective FULL fallbacks suppressed.
/// Returns `Ok(outcome)` if execution finished without needing a non-elective FULL,
/// or `Err(())` if it redirected to FULL anyway.
fn try_differential_without_elective_fallback(job: &SchedulerJob) -> Result<RefreshOutcome, ()> {
    let mut blocked_on_full = false;
    let out = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids) {
            return RefreshOutcome::RetryableFailure;
        }
        let subtxn = super::SubTransaction::begin();
        let out = crate::refresh::with_shadow_full_redirect(|| {
            crate::refresh::with_skip_elective_full_fallback(|| execute_worker_singleton(job))
        });
        if crate::refresh::has_pending_shadow_redirect() {
            let _ = crate::refresh::take_pending_shadow_redirect();
            blocked_on_full = true;
            subtxn.rollback();
            return RefreshOutcome::RetryableFailure;
        }
        subtxn.commit();
        out
    }));
    if blocked_on_full { Err(()) } else { Ok(out) }
}

/// Run normal locked singleton execution (without shadow FULL redirect).
fn run_locked_singleton_fallback(job: &SchedulerJob) -> RefreshOutcome {
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids) {
            return RefreshOutcome::RetryableFailure;
        }
        execute_worker_singleton(job)
    }))
}

/// Resolve shadow policy / abort fallback into a concrete worker outcome.
fn resolve_shadow_defer_or_elective(
    job: &SchedulerJob,
    trigger_kind: crate::refresh::shadow_lifecycle::ShadowTriggerKind,
    code: String,
    detail: String,
) -> (RefreshOutcome, Option<(String, String)>) {
    if trigger_kind == crate::refresh::shadow_lifecycle::ShadowTriggerKind::ElectiveAuto
        && let Ok(out) = try_differential_without_elective_fallback(job)
    {
        return (out, None);
    }
    (RefreshOutcome::RetryableFailure, Some((code, detail)))
}

/// Execute a singleton worker job with transparent Phase 2 shadow FULL redirection
/// when `pg_trickle.full_refresh_strategy` is not `locked`.
fn execute_worker_singleton_with_shadow_support(
    job: &SchedulerJob,
) -> (RefreshOutcome, Option<(String, String)>) {
    if config::shadow_full_execution_contained() {
        let out = BackgroundWorker::transaction(AssertUnwindSafe(|| -> RefreshOutcome {
            if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids) {
                return RefreshOutcome::RetryableFailure;
            }
            execute_worker_singleton(job)
        }));
        return (out, None);
    }
    use crate::refresh::shadow_build::{
        abort_current_transaction_cleanly, abort_shadow_build_cleanly, execute_shadow_indexing,
        execute_snapshot_fencing_and_bulk_build, prepare_shadow_build,
    };
    use crate::refresh::shadow_catchup::execute_shadow_catchup;
    use crate::refresh::shadow_cutover::execute_shadow_cutover_and_retire;
    use crate::refresh::shadow_eligibility::{
        ShadowAbortFallbackDecision, ShadowEligibility, ShadowExecutionDecision,
        check_shadow_eligibility, decide_full_refresh_execution, decide_runtime_abort_fallback,
    };
    use crate::refresh::shadow_lifecycle::ShadowTriggerKind;
    use crate::refresh::{FullRefreshReason, FullRefreshReasonCode};

    let strategy = config::pg_trickle_full_refresh_strategy();
    let fallback = config::pg_trickle_shadow_full_fallback();
    let min_bytes = config::pg_trickle_shadow_full_min_bytes();

    // First pass: run normally inside a subtransaction while intercepting any
    // FULL refresh entrypoint cleanly via ShadowFullRedirect.
    let mut redirected: Option<(&'static str, String, String)> = None;
    let first_outcome = BackgroundWorker::transaction(AssertUnwindSafe(|| -> RefreshOutcome {
        if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids) {
            return RefreshOutcome::RetryableFailure;
        }
        let subtxn = super::SubTransaction::begin();
        let out = crate::refresh::with_shadow_full_redirect(|| execute_worker_singleton(job));
        if crate::refresh::has_pending_shadow_redirect() {
            redirected = crate::refresh::take_pending_shadow_redirect();
            subtxn.rollback();
            return RefreshOutcome::RetryableFailure;
        }
        subtxn.commit();
        out
    }));

    let Some((trigger_kind_str, reason_code, reason_detail)) = redirected else {
        return (first_outcome, None);
    };

    let trigger_kind =
        ShadowTriggerKind::parse(trigger_kind_str).unwrap_or(ShadowTriggerKind::ScheduledFull);
    let full_reason = FullRefreshReason::new(
        FullRefreshReasonCode::from_str(&reason_code)
            .unwrap_or(FullRefreshReasonCode::ConfiguredFull),
        reason_detail.clone(),
    );

    // Preflight eligibility & §5.2 strategy resolution before creating any shadow state.
    let preflight_step = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let Some(st) = load_st_by_id(job.root_pgt_id) else {
            return Ok(None);
        };
        let elig = check_shadow_eligibility(&st, false)?;
        let decision = match &elig {
            ShadowEligibility::Eligible(info) => decide_full_refresh_execution(
                strategy,
                fallback,
                false,
                info.live_bytes,
                min_bytes,
                None,
            ),
            ShadowEligibility::Ineligible { code, detail } => decide_full_refresh_execution(
                strategy,
                fallback,
                false,
                0,
                min_bytes,
                Some((code, detail.as_str())),
            ),
        };
        Ok::<_, crate::error::PgTrickleError>(Some((st, decision)))
    }));

    let (st, preflight_decision) = match preflight_step {
        Ok(Some(pair)) => pair,
        Ok(None) => return (RefreshOutcome::PermanentFailure, None),
        Err(e) => {
            return resolve_shadow_defer_or_elective(
                job,
                trigger_kind,
                "SHADOW_PREFLIGHT_ERROR".to_string(),
                e.to_string(),
            );
        }
    };

    match preflight_decision {
        ShadowExecutionDecision::LockedFull => {
            return (run_locked_singleton_fallback(job), None);
        }
        ShadowExecutionDecision::Defer { code, detail } => {
            return resolve_shadow_defer_or_elective(job, trigger_kind, code, detail);
        }
        ShadowExecutionDecision::Error { code, detail } => {
            return (RefreshOutcome::PermanentFailure, Some((code, detail)));
        }
        ShadowExecutionDecision::ShadowFull => {}
    }

    // Phase 0: Create build row, acquire worker-lifetime owner lock, and create
    // private unindexed shadow table with DML guard + stripped grants.
    let mut ctx =
        match prepare_shadow_build(job.root_pgt_id, trigger_kind, full_reason, false, None) {
            Ok(Ok(ctx)) => ctx,
            Ok(Err(ShadowEligibility::Ineligible { code, detail })) => {
                return match decide_full_refresh_execution(
                    strategy,
                    fallback,
                    false,
                    0,
                    min_bytes,
                    Some((code, detail.as_str())),
                ) {
                    ShadowExecutionDecision::LockedFull => {
                        (run_locked_singleton_fallback(job), None)
                    }
                    ShadowExecutionDecision::Error { code, detail } => {
                        (RefreshOutcome::PermanentFailure, Some((code, detail)))
                    }
                    ShadowExecutionDecision::Defer { code, detail } => {
                        resolve_shadow_defer_or_elective(job, trigger_kind, code, detail)
                    }
                    ShadowExecutionDecision::ShadowFull => (
                        RefreshOutcome::RetryableFailure,
                        Some((code.to_string(), detail)),
                    ),
                };
            }
            Ok(Err(ShadowEligibility::Eligible(_))) => {
                return (
                    RefreshOutcome::RetryableFailure,
                    Some((
                        "SHADOW_PREPARE_FAILED".to_string(),
                        "unexpected prepare result".to_string(),
                    )),
                );
            }
            Err(crate::error::PgTrickleError::RefreshSkipped(msg)) => {
                return (
                    RefreshOutcome::RetryableFailure,
                    Some(("SHADOW_SKIPPED".to_string(), msg)),
                );
            }
            Err(e) => {
                return match decide_runtime_abort_fallback(
                    strategy,
                    fallback,
                    trigger_kind == ShadowTriggerKind::ElectiveAuto,
                    false,
                    "SHADOW_PREPARE_ERROR",
                    &e.to_string(),
                ) {
                    ShadowAbortFallbackDecision::LockedFull => {
                        (run_locked_singleton_fallback(job), None)
                    }
                    ShadowAbortFallbackDecision::ReturnToDifferentialOrDefer => {
                        resolve_shadow_defer_or_elective(
                            job,
                            trigger_kind,
                            "SHADOW_PREPARE_ERROR".to_string(),
                            e.to_string(),
                        )
                    }
                    ShadowAbortFallbackDecision::Defer { code, detail } => {
                        (RefreshOutcome::RetryableFailure, Some((code, detail)))
                    }
                    ShadowAbortFallbackDecision::Error { code, detail } => {
                        (RefreshOutcome::PermanentFailure, Some((code, detail)))
                    }
                };
            }
        };

    // Phases 1–4 + Phase 6: Run with panic safety so any unexpected PG ERROR
    // rolls back cleanly and cleans up the shadow build + owner lock before returning.
    let pipeline_res = crate::scheduler::catch_worker_error(AssertUnwindSafe(|| {
        execute_snapshot_fencing_and_bulk_build(&mut ctx, &st)?;
        execute_shadow_indexing(&mut ctx, &st)?;
        execute_shadow_catchup(&mut ctx, &st)?;
        crate::refresh::shadow_cutover::execute_shadow_diff_staging(&mut ctx)?;
        execute_shadow_cutover_and_retire(&mut ctx, job.tick_watermark_lsn.as_deref())?;
        Ok::<(), crate::error::PgTrickleError>(())
    }));

    match pipeline_res {
        Ok(Ok(())) => (RefreshOutcome::Success, None),
        Ok(Err(err)) => {
            let (code, detail) = match &err {
                crate::error::PgTrickleError::ShadowBuildAborted { code, detail } => {
                    (code.clone(), detail.clone())
                }
                other => ("SHADOW_BUILD_FAILED".to_string(), other.to_string()),
            };
            let code = abort_shadow_build_cleanly(&ctx, &code, &detail, true);
            match decide_runtime_abort_fallback(
                strategy,
                fallback,
                trigger_kind == ShadowTriggerKind::ElectiveAuto,
                false,
                &code,
                &detail,
            ) {
                ShadowAbortFallbackDecision::LockedFull => {
                    (run_locked_singleton_fallback(job), None)
                }
                ShadowAbortFallbackDecision::ReturnToDifferentialOrDefer => {
                    resolve_shadow_defer_or_elective(job, trigger_kind, code, detail)
                }
                ShadowAbortFallbackDecision::Defer { code, detail } => {
                    (RefreshOutcome::RetryableFailure, Some((code, detail)))
                }
                ShadowAbortFallbackDecision::Error { code, detail } => {
                    (RefreshOutcome::PermanentFailure, Some((code, detail)))
                }
            }
        }
        Err(payload) => {
            abort_current_transaction_cleanly();
            let (msg, _) = extract_panic_details(&payload);
            let fallback_code = if msg.contains("canceling statement") {
                "SHADOW_CANCELLED"
            } else {
                "SHADOW_BUILD_PANIC"
            };
            let code = abort_shadow_build_cleanly(&ctx, fallback_code, &msg, true);
            match decide_runtime_abort_fallback(
                strategy,
                fallback,
                trigger_kind == ShadowTriggerKind::ElectiveAuto,
                false,
                &code,
                &msg,
            ) {
                ShadowAbortFallbackDecision::LockedFull => {
                    (run_locked_singleton_fallback(job), None)
                }
                ShadowAbortFallbackDecision::ReturnToDifferentialOrDefer => {
                    resolve_shadow_defer_or_elective(job, trigger_kind, code, msg)
                }
                ShadowAbortFallbackDecision::Defer { code, detail } => {
                    (RefreshOutcome::RetryableFailure, Some((code, detail)))
                }
                ShadowAbortFallbackDecision::Error { code, detail } => {
                    (RefreshOutcome::PermanentFailure, Some((code, detail)))
                }
            }
        }
    }
}

/// ERR-1d: Extract a human-readable error message from a caught panic payload.
///
/// Panics from PostgreSQL ERRORs are represented as `CaughtError` in pgrx.
/// We try to downcast to known types; if that fails, we produce a generic message.
pub(crate) fn extract_panic_details(
    payload: &Box<dyn std::any::Any + Send>,
) -> (String, Option<String>) {
    use pgrx::pg_sys::panic::CaughtError;

    if let Some(caught) = payload.downcast_ref::<CaughtError>() {
        return match caught {
            CaughtError::PostgresError(ereport)
            | CaughtError::ErrorReport(ereport)
            | CaughtError::RustPanic { ereport, .. } => {
                let msg = ereport.message();
                let message = if msg.is_empty() {
                    format!("{:?}", ereport)
                } else {
                    msg.to_owned()
                };
                let code = ereport.sql_error_code() as isize as u32;
                let sqlstate = (code != 0).then(|| crate::error::sqlstate_to_string(code));
                (message, sqlstate)
            }
        };
    }
    if let Some(msg) = payload.downcast_ref::<&str>() {
        return (msg.to_string(), None);
    }
    if let Some(msg) = payload.downcast_ref::<String>() {
        return (msg.clone(), None);
    }
    (
        "unknown error (panic payload could not be decoded)".to_string(),
        None,
    )
}

/// Parse the worker's bgw_extra string: "db_name\0job_id".
pub(super) fn parse_worker_extra(extra: &str) -> Option<(String, i64, u64)> {
    // Format is "<db_name>|<job_id>" — see spawn_refresh_worker for why '|'
    // is used instead of '\0' (pgrx's get_extra() truncates at null bytes).
    let parts: Vec<&str> = extra.split('|').collect();
    if parts.len() != 3 {
        return None;
    }
    let db_name = parts[0].to_string();
    let job_id = parts[1].parse::<i64>().ok()?;
    let generation = parts[2].parse::<u64>().ok()?;
    if db_name.is_empty() || job_id <= 0 || generation == 0 {
        return None;
    }
    Some((db_name, job_id, generation))
}

// ── Parallel Dispatch State (Phase 4) ─────────────────────────────────────

/// DAG-2: Minimum adaptive poll interval (ms) when workers are in-flight.
pub(super) const ADAPTIVE_POLL_MIN_MS: u64 = 20;
/// DAG-2: Maximum adaptive poll interval (ms) — the old fixed cap.
const ADAPTIVE_POLL_MAX_MS: u64 = 200;

/// DAG-2: Compute the next adaptive poll interval.
///
/// Uses exponential backoff: starts at `ADAPTIVE_POLL_MIN_MS` after a worker
/// completion, doubles each tick with no completion, and caps at
/// `ADAPTIVE_POLL_MAX_MS`. When no workers are in-flight, returns the full
/// `base_interval_ms` (the scheduler GUC value).
///
/// This is a pure function for unit-testability.
pub(super) fn compute_adaptive_poll_ms(
    current_poll_ms: u64,
    had_completion: bool,
    has_inflight: bool,
    base_interval_ms: u64,
) -> u64 {
    if !has_inflight {
        return base_interval_ms;
    }
    if had_completion {
        return ADAPTIVE_POLL_MIN_MS;
    }
    // Exponential backoff: double the current interval, capped.
    let next = current_poll_ms.saturating_mul(2);
    std::cmp::min(next, ADAPTIVE_POLL_MAX_MS)
}

/// Per-unit coordinator state for the parallel dispatch loop.
#[derive(Debug, Default)]
pub(super) struct UnitDispatchState {
    /// Number of upstream units that must succeed before this unit is ready.
    pub(super) remaining_upstreams: usize,
    /// In-flight job ID, if a worker is currently executing this unit.
    pub(super) inflight_job_id: Option<i64>,
    /// Whether this unit completed successfully in the current cycle.
    pub(super) succeeded: bool,
}

/// Coordinator-side state for the parallel dispatch loop.
///
/// Lives outside the SPI transaction and persists across scheduler ticks.
/// Rebuilt when the DAG version changes.
pub(super) struct ParallelDispatchState {
    /// Per-unit tracking, keyed by ExecutionUnitId.
    pub(super) unit_states: HashMap<ExecutionUnitId, UnitDispatchState>,
    /// Number of refresh workers in-flight for this database coordinator.
    pub(super) per_db_inflight: u32,
    /// DAG version this dispatch state was built from.
    pub(super) dag_version: u64,
    /// The execution unit DAG (rebuilt on DAG version change).
    pub(super) eu_dag: Option<ExecutionUnitDag>,
    /// DAG-2: Current adaptive poll interval (ms). Doubles each tick without
    /// worker completions; resets to `ADAPTIVE_POLL_MIN_MS` on completion.
    pub(super) adaptive_poll_ms: u64,
    /// DAG-2: Number of worker completions observed in the last dispatch tick.
    pub(super) completions_this_tick: u32,
    /// Number of ready execution units blocked by cluster worker capacity in
    /// the last dispatch tick.
    pub(super) capacity_blocked_units: u32,
}

impl ParallelDispatchState {
    pub(super) fn new() -> Self {
        Self {
            unit_states: HashMap::new(),
            per_db_inflight: 0,
            dag_version: 0,
            eu_dag: None,
            adaptive_poll_ms: ADAPTIVE_POLL_MIN_MS,
            completions_this_tick: 0,
            capacity_blocked_units: 0,
        }
    }

    /// Whether there are in-flight jobs (for shorter poll interval).
    pub(super) fn has_inflight(&self) -> bool {
        self.per_db_inflight > 0
    }

    /// Rebuild dispatch state from a fresh EU DAG.
    pub(super) fn rebuild(&mut self, eu_dag: ExecutionUnitDag, dag_version: u64) {
        // Count how many old units had in-flight jobs that will be orphaned
        // by clearing unit_states.  Subtract these from per_db_inflight
        // because the orphaned jobs will be reaped by the dead-worker scan
        // (Step 0) or will complete and be found via catalog poll. Without
        // this correction, per_db_inflight permanently drifts upward on
        // each rebuild, eventually blocking all new dispatches.
        let orphaned_inflight = self
            .unit_states
            .values()
            .filter(|us| us.inflight_job_id.is_some())
            .count() as u32;
        self.per_db_inflight = self.per_db_inflight.saturating_sub(orphaned_inflight);

        self.unit_states.clear();
        self.dag_version = dag_version;
        self.capacity_blocked_units = 0;

        for unit in eu_dag.units() {
            let upstream_count = eu_dag.get_upstream_units(unit.id).len();
            self.unit_states.insert(
                unit.id,
                UnitDispatchState {
                    remaining_upstreams: upstream_count,
                    inflight_job_id: None,
                    succeeded: false,
                },
            );
        }
        self.eu_dag = Some(eu_dag);
    }
}

/// Check if an execution unit is due for refresh.
///
/// Uses a two-stage decision path (#1681):
/// 1. When a per-tick `elig_map` snapshot is present, evaluate the narrow
///    eligibility projection first and skip clearly `NotDue` (or non-active)
///    members without loading full `StreamTableMeta`.
/// 2. Whenever a member is `PotentiallyDue` or `NeedsFullCheck` (or when
///    `elig_map` is unavailable), reload authoritative `StreamTableMeta` via
///    `load_st_by_id()` and run the full `check_schedule_with_jitter` check.
///
/// A unit is due if any member ST is due (schedule or upstream changes).
fn is_unit_due(
    unit: &ExecutionUnit,
    dag: &StDag,
    elig_map: Option<&HashMap<i64, StreamTableEligibility>>,
    database_oid: u32,
) -> bool {
    let jitter_pgt_id =
        (unit.kind == crate::dag::ExecutionUnitKind::FusedChain).then_some(unit.root_pgt_id);
    unit.member_pgt_ids.iter().any(|&pgt_id| {
        if let Some(map) = elig_map {
            let Some(elig) = map.get(&pgt_id) else {
                return false;
            };
            if evaluate_eligibility(elig, database_oid, jitter_pgt_id)
                == EligibilityDecision::NotDue
            {
                return false;
            }
        }
        load_st_by_id(pgt_id)
            .map(|st| {
                (st.status == StStatus::Active || st.status == StStatus::Initializing)
                    && (check_schedule_with_jitter(&st, dag, jitter_pgt_id) || st.needs_reinit)
            })
            .unwrap_or(false)
    })
}

// ── C3-1: Per-database worker quota helpers ───────────────────────────────

/// C3-1: Sort an execution unit ready queue by dispatch priority.
///
/// Priority ordering (lowest number = dispatched first):
/// 1. `ImmediateClosure` — transactional consistency, must not be delayed.
/// 2. `AtomicGroup` / `RepeatableReadGroup` — consistency group members.
/// 3. `Singleton` — normal scheduled stream tables.
/// 4. `CyclicScc` — fixpoint groups, lowest urgency.
///
/// Topological order is preserved within each priority tier because the
/// input queue was built by iterating `topo_order`.
///
/// The secondary sort key is `tier_priority`: tier values should be
/// `0 = Hot` (highest urgency), `1 = Warm`, `2 = Cold`.  Pass an empty map
/// when tier information is unavailable (all units treated as Hot).
#[doc(hidden)]
pub fn sort_ready_queue_by_priority(
    queue: VecDeque<ExecutionUnitId>,
    eu_dag: &ExecutionUnitDag,
    tier_priorities: &HashMap<ExecutionUnitId, u8>,
) -> VecDeque<ExecutionUnitId> {
    use crate::dag::ExecutionUnitKind;
    fn unit_priority(kind: ExecutionUnitKind) -> u8 {
        match kind {
            ExecutionUnitKind::ImmediateClosure => 0,
            ExecutionUnitKind::AtomicGroup | ExecutionUnitKind::RepeatableReadGroup => 1,
            ExecutionUnitKind::FusedChain => 1, // same priority as atomic groups
            ExecutionUnitKind::Singleton => 2,
            ExecutionUnitKind::CyclicScc => 3,
        }
    }
    // C3-1: Tier priority: Hot(0) > Warm(1) > Cold(2).  ImmediateClosure EUs
    // are already priority 0 by kind and do not need a tier secondary key.
    let default_tier: u8 = 0; // default to Hot when not in map
    let mut items: Vec<ExecutionUnitId> = queue.into_iter().collect();
    // stable sort preserves topological order within each priority tier.
    items.sort_by_key(|&uid| {
        let (kind_prio, tier_prio) = eu_dag
            .unit_by_id(uid)
            .map(|u| {
                let kp = unit_priority(u.kind);
                // ImmediateClosure ignores tier — it always wins.
                let tp = if kp == 0 {
                    0u8
                } else {
                    *tier_priorities.get(&uid).unwrap_or(&default_tier)
                };
                (kp, tp)
            })
            .unwrap_or((u8::MAX, default_tier));
        (kind_prio, tier_prio)
    });
    items.into_iter().collect()
}

/// C3-1: Compute the "best" (most-urgent) tier priority for an execution unit.
///
/// Iterates the unit's member STs, reads `refresh_tier` from the per-tick
/// eligibility projection when available (falling back to `load_st_by_id`),
/// and returns the minimum tier priority value (Hot=0, Warm=1, Cold=2).
/// Returns `0` (Hot) for any unit whose members cannot be loaded so they are
/// never accidentally deprioritised.
fn compute_unit_tier_priority(
    member_pgt_ids: &[i64],
    elig_map: Option<&HashMap<i64, StreamTableEligibility>>,
) -> u8 {
    let mut best: u8 = 2; // Cold — start at lowest urgency
    for &pgt_id in member_pgt_ids {
        let tier_prio = match elig_map {
            Some(map) => match map.get(&pgt_id) {
                Some(elig) => match RefreshTier::from_sql_str(&elig.refresh_tier) {
                    RefreshTier::Hot => 0,
                    RefreshTier::Warm => 1,
                    RefreshTier::Cold | RefreshTier::Frozen => 2,
                },
                None => 0,
            },
            None => match load_st_by_id(pgt_id) {
                Some(st) => match RefreshTier::from_sql_str(&st.refresh_tier) {
                    RefreshTier::Hot => 0,
                    RefreshTier::Warm => 1,
                    RefreshTier::Cold | RefreshTier::Frozen => 2,
                },
                None => 0, // default to Hot urgency when ST cannot be loaded
            },
        };
        if tier_prio < best {
            best = tier_prio;
        }
        if best == 0 {
            break; // Hot is the highest urgency; short-circuit
        }
    }
    best
}

/// Run one tick of the parallel dispatch loop.
///
/// Called from the main scheduler loop when `parallel_refresh_mode == On`.
/// Polls completed jobs, updates readiness, and enqueues new jobs.
/// Workers to spawn are appended to `pending_spawns`.
#[allow(clippy::too_many_arguments)]
pub(super) fn parallel_dispatch_tick(
    state: &mut ParallelDispatchState,
    dag: &StDag,
    now_ms: u64,
    retry_states: &mut HashMap<i64, RetryState>,
    retry_policy: &RetryPolicy,
    db_name: &str,
    pending_spawns: &mut Vec<(String, i64, u64)>,
    dispatch_tick_id: i64,
    cuts: Option<&crate::cdc::SourceFrontiers>,
    load_deferred: bool,
    under_application_pressure: bool,
    load_shed_buffer_guards: Option<&HashSet<i64>>,
) {
    let eu_dag = match &state.eu_dag {
        Some(d) => d,
        None => {
            state.capacity_blocked_units = 0;
            return;
        }
    };
    state.capacity_blocked_units = 0;

    let max_cluster = config::pg_trickle_max_dynamic_refresh_workers().max(1) as u32;
    let par_workers = config::pg_trickle_max_parallel_workers();
    let postgres_parallel_workers = match Spi::get_one::<i32>(
        "SELECT setting::int FROM pg_settings WHERE name = 'max_parallel_workers'",
    ) {
        Ok(Some(value)) => value.max(0) as u32,
        Ok(None) => {
            warning!("pg_trickle: max_parallel_workers is not available");
            return;
        }
        Err(e) => {
            warning!("pg_trickle: could not read max_parallel_workers: {}", e);
            return;
        }
    };
    let capacity = shmem::WorkerCapacity::new(
        max_cluster,
        (par_workers > 0).then_some(par_workers as u32),
        postgres_parallel_workers,
    )
    .with_adaptive_target(shmem::adaptive_worker_target(
        config::pg_trickle_adaptive_workers(),
        max_cluster,
        config::pg_trickle_adaptive_workers_min().max(1) as u32,
        config::pg_trickle_adaptive_workers_max().max(1) as u32,
    ));
    let effective_max_cluster = capacity.effective_limit;
    // C3-1: Per-database quota with burst capacity.
    let max_per_db = compute_per_db_quota(
        config::pg_trickle_per_database_worker_quota(),
        config::pg_trickle_max_concurrent_refreshes(),
        effective_max_cluster,
        shmem::active_worker_count(),
    );
    // Preserve OLTP headroom when deferred work is admitted at the capped poll cadence.
    let max_per_db = pressure_aware_worker_limit(max_per_db, under_application_pressure);
    let dag_version_i64 = state.dag_version as i64;
    // SAFETY: MyProcPid is always valid inside a background worker.
    let scheduler_pid: i32 = unsafe { pg_sys::MyProcPid };
    // SAFETY: MyDatabaseId is valid in a connected scheduler backend.
    let database_oid = unsafe { pg_sys::MyDatabaseId.to_u32() };

    // ── Step 0: Reap orphaned RUNNING jobs whose worker died ─────────────
    // A background worker can die (OOM, crash, etc.) while its job is still
    // RUNNING in the catalog. The in-memory inflight tracking may have been
    // lost during a DAG rebuild, so we do a DB-level scan: cancel any
    // RUNNING job whose worker_pid is no longer in pg_stat_activity.
    let reaped = reap_dead_worker_jobs();
    if reaped > 0 {
        info!(
            "pg_trickle: parallel dispatch — reaped {} orphaned job(s) with dead workers",
            reaped,
        );

        let reclaimed = match (
            live_refresh_worker_pids(),
            live_scheduler_pids(),
            queued_job_ids(),
        ) {
            (Some(live_pids), Some(scheduler_pids), Some(queued_ids)) => {
                shmem::reap_stale_worker_slots(
                    unsafe { pg_sys::MyDatabaseId.to_u32() },
                    &live_pids,
                    &scheduler_pids,
                    &queued_ids,
                )
            }
            _ => 0,
        };
        if reclaimed > 0 {
            info!(
                "pg_trickle: parallel dispatch — reclaimed {} stale worker slot(s)",
                reclaimed
            );
        }
    }

    // ── Step 1: Poll completed jobs and process outcomes ──────────────────
    let inflight_ids: Vec<(ExecutionUnitId, i64)> = state
        .unit_states
        .iter()
        .filter_map(|(&uid, us)| us.inflight_job_id.map(|jid| (uid, jid)))
        .collect();

    // Decode the entire poll before changing any unit. A failed batch must
    // never look like vanished jobs or release capacity for a partial result.
    let ids = inflight_ids.iter().map(|&(_, id)| id).collect();
    let jobs = match SchedulerJob::poll_by_ids(ids) {
        Ok(jobs) => jobs,
        Err(e) => {
            warning!("pg_trickle: parallel dispatch — job poll failed: {}", e);
            return;
        }
    };
    // Preserve the original unit order independently of the database row order.
    for (unit_id, job_id) in inflight_ids {
        let Some(job) = jobs.get(&job_id) else {
            warning!(
                "pg_trickle: parallel dispatch — job {} vanished, treating as failure",
                job_id,
            );
            if let Some(us) = state.unit_states.get_mut(&unit_id) {
                us.inflight_job_id = None;
            }
            state.per_db_inflight = state.per_db_inflight.saturating_sub(1);
            continue;
        };

        if !job.status.is_terminal() {
            continue; // Still running
        }

        // Job completed — process outcome.
        if let Some(us) = state.unit_states.get_mut(&unit_id) {
            us.inflight_job_id = None;
        }
        state.per_db_inflight = state.per_db_inflight.saturating_sub(1);
        // DAG-2: Track completion for adaptive poll reset.
        state.completions_this_tick += 1;

        let root_pgt_id = eu_dag.unit_by_id(unit_id).map(|u| u.root_pgt_id);

        match job.status {
            JobStatus::Succeeded => {
                if let Some(us) = state.unit_states.get_mut(&unit_id) {
                    us.succeeded = true;
                }
                if let Some(rpid) = root_pgt_id {
                    retry_states.entry(rpid).or_default().reset();
                }

                // Advance downstream readiness.
                for ds_id in eu_dag.get_downstream_units(unit_id) {
                    if let Some(ds_state) = state.unit_states.get_mut(&ds_id) {
                        ds_state.remaining_upstreams =
                            ds_state.remaining_upstreams.saturating_sub(1);
                    }
                }

                info!(
                    "pg_trickle: parallel dispatch — unit completed (job {})",
                    job_id,
                );
            }
            JobStatus::RetryableFailed => {
                if let Some(rpid) = root_pgt_id {
                    let retry = retry_states.entry(rpid).or_default();
                    let will_retry = retry.record_failure(retry_policy, now_ms);
                    let unit_suspended = eu_dag.unit_by_id(unit_id).is_some_and(|u| {
                        u.member_pgt_ids.iter().all(|&pgt_id| {
                            load_st_by_id(pgt_id).is_none_or(|st| {
                                st.status != StStatus::Active && st.status != StStatus::Initializing
                            })
                        })
                    });
                    if will_retry && !unit_suspended {
                        warning!(
                            "pg_trickle: parallel dispatch — job {} failed (retryable), backoff {}ms",
                            job_id,
                            retry_policy.backoff_ms(retry.attempts - 1),
                        );
                    } else {
                        if unit_suspended {
                            retry.reset();
                        }
                        // Retry budget exhausted or unit suspended — unblock downstream units
                        // so the wave can complete. Without this, downstreams
                        // remain permanently blocked because the failed unit
                        // never sets succeeded=true and remaining_upstreams
                        // is never decremented.
                        warning!(
                            "pg_trickle: parallel dispatch — job {} {}, unblocking downstreams",
                            job_id,
                            if unit_suspended {
                                "suspended member(s)"
                            } else {
                                "retries exhausted"
                            },
                        );
                        if let Some(us) = state.unit_states.get_mut(&unit_id) {
                            us.succeeded = true;
                        }
                        for ds_id in eu_dag.get_downstream_units(unit_id) {
                            if let Some(ds_state) = state.unit_states.get_mut(&ds_id) {
                                ds_state.remaining_upstreams =
                                    ds_state.remaining_upstreams.saturating_sub(1);
                            }
                        }
                    }
                }
            }
            JobStatus::PermanentFailed | JobStatus::Cancelled => {
                if let Some(rpid) = root_pgt_id {
                    retry_states.entry(rpid).or_default().reset();
                }
                warning!(
                    "pg_trickle: parallel dispatch — job {} failed permanently",
                    job_id,
                );

                // Older jobs and other failure paths still need this safety net.
                // An atomically recorded failure may already have been resumed.
                if let Some(failure) = &job.failure {
                    // PERF-5: O(1) lookup via unit_by_id.
                    let unit = eu_dag.unit_by_id(unit_id);
                    if let Some(unit) = unit {
                        let error_detail = failure
                            .outcome_detail
                            .as_deref()
                            .unwrap_or("Refresh failed permanently");
                        for &pgt_id in &unit.member_pgt_ids {
                            let Some(generation) = failure.generation_for_member(pgt_id) else {
                                warning!(
                                    "pg_trickle: failed job {} lacks recovery fence for member {}",
                                    job_id,
                                    pgt_id,
                                );
                                continue;
                            };
                            if let Err(e) = StreamTableMeta::set_error_state_if_generation(
                                pgt_id,
                                error_detail,
                                generation,
                            ) {
                                warning!(
                                    "pg_trickle: failed job {} could not mark member {} ERROR: {}",
                                    job_id,
                                    pgt_id,
                                    e,
                                );
                            }
                        }
                    }
                }

                // Mark this unit as "succeeded" so the wave can complete.
                // The refresh itself already recorded the failure in
                // pgt_refresh_history, but we must unblock downstream
                // units — otherwise a single permanent failure silently
                // stalls every transitive downstream for the remainder of
                // the scheduler's lifetime.
                if let Some(us) = state.unit_states.get_mut(&unit_id) {
                    us.succeeded = true;
                }
                for ds_id in eu_dag.get_downstream_units(unit_id) {
                    if let Some(ds_state) = state.unit_states.get_mut(&ds_id) {
                        ds_state.remaining_upstreams =
                            ds_state.remaining_upstreams.saturating_sub(1);
                    }
                }
            }
            _ => {}
        }
    }

    // ── Step 2: Build ready queue ────────────────────────────────────────
    let mut ready_queue: VecDeque<ExecutionUnitId> = VecDeque::new();

    // Use topological order for deterministic upstream-first priority.
    let topo_order = match eu_dag.topological_order() {
        Ok(order) => order,
        Err(e) => {
            warning!("pg_trickle: parallel dispatch — topo order failed: {}", e);
            return;
        }
    };

    // #1681: Batch-load narrow eligibility projections once for this dispatch
    // sweep so idle stream tables never trigger per-ID full metadata loads.
    let mut candidate_pgt_ids: Vec<i64> = Vec::new();
    for &uid in &topo_order {
        let Some(us) = state.unit_states.get(&uid) else {
            continue;
        };
        // Dependency-blocked units are included: an upstream found not due
        // below releases them within this same sweep.
        if us.succeeded || us.inflight_job_id.is_some() {
            continue;
        }
        let Some(unit) = eu_dag.unit_by_id(uid) else {
            continue;
        };
        if unit
            .member_pgt_ids
            .iter()
            .any(|&pgt_id| shmem::is_node_paused_for_database(database_oid, pgt_id))
        {
            continue;
        }
        candidate_pgt_ids.extend_from_slice(&unit.member_pgt_ids);
    }
    candidate_pgt_ids.sort_unstable();
    candidate_pgt_ids.dedup();
    let elig_map = load_st_eligibilities_by_ids(&candidate_pgt_ids);

    // Units with nothing to do in this sweep. They do not hold back their
    // downstreams: otherwise sibling upstreams that fall due on different ticks
    // are never both complete in one wave, starving the unit below them.
    let mut not_due: HashSet<ExecutionUnitId> = HashSet::new();
    // An upstream must not start underneath a refresh that is reading it.
    let above_inflight = units_above_inflight(&topo_order, &state.unit_states, eu_dag);
    for &uid in &topo_order {
        let us = match state.unit_states.get(&uid) {
            Some(s) => s,
            None => continue,
        };

        // Skip completed, in-flight, or dependency-blocked units.
        if us.succeeded
            || us.inflight_job_id.is_some()
            || above_inflight.contains(&uid)
            || is_dependency_blocked(
                us.remaining_upstreams,
                &eu_dag.get_upstream_units(uid),
                &not_due,
            )
        {
            continue;
        }

        // PERF-5: O(1) lookup via unit_by_id.
        let unit = match eu_dag.unit_by_id(uid) {
            Some(u) => u,
            None => continue,
        };

        // API-1/2: A paused member must not enter a parallel refresh job.
        if unit
            .member_pgt_ids
            .iter()
            .any(|&pgt_id| shmem::is_node_paused_for_database(database_oid, pgt_id))
        {
            continue;
        }

        // Check retry backoff.
        let retry = retry_states.entry(unit.root_pgt_id).or_default();
        if retry.is_in_backoff(now_ms) {
            // Emit stale alerts for members in backoff.
            for &pgt_id in &unit.member_pgt_ids {
                if let Some(st) = load_st_by_id(pgt_id) {
                    emit_stale_alert_if_needed(&st);
                }
            }
            continue;
        }

        // Load shedding applies equally to parallel and sequential paths.
        // Committed source changes remain buffered and drain after pressure falls.
        if load_deferred
            && !unit.member_pgt_ids.iter().any(|&pgt_id| match &elig_map {
                Some(map) => map
                    .get(&pgt_id)
                    .is_none_or(|e| is_eligibility_load_shed_exempt(e, load_shed_buffer_guards)),
                None => load_st_by_id(pgt_id)
                    .is_none_or(|st| is_load_shed_exempt(&st, load_shed_buffer_guards)),
            })
        {
            continue;
        }

        // Check if unit is due for refresh only after admission. Schedule
        // discovery performs SPI reads that deferred work does not need.
        if !is_unit_due(unit, dag, elig_map.as_ref(), database_oid) {
            // Only ACTIVE members are in the map. A suspended, errored or
            // initializing upstream keeps blocking: its contents are not current.
            if elig_map
                .as_ref()
                .is_some_and(|map| unit.member_pgt_ids.iter().all(|id| map.contains_key(id)))
            {
                not_due.insert(uid);
            }
            continue;
        }

        // Skip units with an active in-progress shadow build. Fast-skip via
        // the sweep projection when already known; confirm live for due units
        // so a shadow build started mid-tick is never missed.
        if elig_map.as_ref().is_some_and(|map| {
            unit.member_pgt_ids
                .iter()
                .any(|pgt_id| map.get(pgt_id).is_some_and(|e| e.in_shadow_build))
        }) {
            continue;
        }
        let member_in_shadow = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_stream_tables
                  WHERE pgt_id = ANY($1) AND in_shadow_build
             )",
            &[unit.member_pgt_ids.clone().into()],
        )
        .unwrap_or(Some(false))
        .unwrap_or(false);
        if member_in_shadow {
            continue;
        }

        // Guard against duplicate in-flight jobs.
        match SchedulerJob::has_inflight_job(&unit.stable_key()) {
            Ok(true) => continue,
            Ok(false) => {}
            Err(e) => {
                warning!(
                    "pg_trickle: parallel dispatch — inflight check error for {}: {}",
                    unit.label,
                    e,
                );
                continue;
            }
        }

        ready_queue.push_back(uid);
    }

    // C3-1: Build tier priority map for the ready queue.
    // For each EU in the ready queue, compute the "best" (most urgent) tier
    // among its member STs.  This is the secondary sort key used below.
    // We only compute for units that are actually ready so the map stays small.
    // PERF-5: O(1) lookup via unit_by_id.
    let tier_map: HashMap<ExecutionUnitId, u8> = ready_queue
        .iter()
        .filter_map(|&uid| {
            eu_dag.unit_by_id(uid).map(|u| {
                (
                    uid,
                    compute_unit_tier_priority(&u.member_pgt_ids, elig_map.as_ref()),
                )
            })
        })
        .collect();

    // C3-1: Priority sort — IMMEDIATE closures first for transactional safety,
    // then atomic groups, singletons (Hot > Warm > Cold), cyclic SCCs.
    // Topological order within each priority tier is preserved.
    let ready_queue = sort_ready_queue_by_priority(ready_queue, eu_dag, &tier_map);

    // ── Step 3: Dispatch ready units within budget ───────────────────────
    let mut ready_queue = ready_queue;
    let mut capacity_deferred_units: HashSet<ExecutionUnitId> = HashSet::new();
    while let Some(uid) = ready_queue.pop_front() {
        if state.per_db_inflight >= max_per_db {
            capacity_deferred_units.insert(uid);
            capacity_deferred_units.extend(ready_queue.iter().copied());
            break;
        }

        // PERF-5: O(1) lookup via unit_by_id.
        let unit = match eu_dag.unit_by_id(uid) {
            Some(u) => u,
            None => continue,
        };

        let tick_watermark_lsn = match cuts.and_then(|cuts| cuts.bound(&unit.member_pgt_ids)) {
            Some(lsn) => lsn,
            None => continue,
        };
        // Reserve capacity before creating a durable job row. A queued row
        // without a permit would be indistinguishable from dispatchable work.
        let Some(slot) =
            shmem::reserve_worker_slot(capacity, database_oid, 0, scheduler_pid, now_ms)
        else {
            capacity_deferred_units.insert(uid);
            state.capacity_blocked_units = state.capacity_blocked_units.saturating_add(1);
            info!(
                "pg_trickle: parallel dispatch — worker capacity exhausted ({}/{})",
                shmem::worker_slot_counts().0 + shmem::worker_slot_counts().1,
                capacity.effective_limit,
            );
            continue;
        };
        let job_id = match SchedulerJob::enqueue(
            dag_version_i64,
            &unit.stable_key(),
            unit.kind.as_str(),
            &unit.member_pgt_ids,
            unit.root_pgt_id,
            scheduler_pid,
            1,
            dispatch_tick_id,
            &tick_watermark_lsn,
        ) {
            Ok(id) => id,
            Err(e) => {
                shmem::release_worker_slot(database_oid, 0, slot.generation);
                warning!(
                    "pg_trickle: parallel dispatch — failed to enqueue job for {}: {}",
                    unit.label,
                    e,
                );
                continue;
            }
        };
        // OBS-2: A new job has been added to the parallel queue.
        crate::shmem::increment_parallel_queue_depth_for_database(database_oid);
        if !shmem::bind_worker_slot(database_oid, scheduler_pid, slot.generation, job_id) {
            shmem::release_worker_slot(database_oid, 0, slot.generation);
            let _ = SchedulerJob::cancel(job_id, "worker permit binding failed");
            crate::shmem::decrement_parallel_queue_depth_for_database(database_oid);
            warning!(
                "pg_trickle: parallel dispatch — failed to bind permit to job {}",
                job_id
            );
            continue;
        }
        if let Err(e) = SchedulerJob::set_worker_slot_generation(job_id, slot.generation) {
            shmem::release_worker_slot(database_oid, job_id, slot.generation);
            let _ = SchedulerJob::cancel(job_id, "failed to persist worker slot generation");
            crate::shmem::decrement_parallel_queue_depth_for_database(unsafe {
                pg_sys::MyDatabaseId.to_u32()
            });
            warning!(
                "pg_trickle: parallel dispatch — failed to persist slot generation for job {}: {}",
                job_id,
                e
            );
            continue;
        }

        if let Some(us) = state.unit_states.get_mut(&uid) {
            us.inflight_job_id = Some(job_id);
        }
        state.per_db_inflight += 1;
        pending_spawns.push((db_name.to_string(), job_id, slot.generation));

        info!(
            "pg_trickle: parallel dispatch — enqueued {} (job_id={}, kind={})",
            unit.label, job_id, unit.kind,
        );
    }

    // ── Step 4: Reset wave state for completed components ────────────────
    // A component wave completes when every unit in that weakly connected
    // component of the execution-unit DAG has finished (none in-flight and
    // none deferred for worker capacity in Step 3), and at least one unit
    // succeeded.  Resetting per component instead of waiting for the whole
    // database to go idle prevents a single long-running refresh from
    // stalling unrelated stream tables on shorter schedules.
    //
    // Placing the reset HERE (after dispatch) rather than before Step 2 is
    // critical for cascade correctness.  With a two-unit cascade A → B:
    //   • A completes in Step 1 → B.remaining=0.
    //   • Step 2 sees B ready; Step 3 dispatches B → B.inflight=Some(..).
    //   • Reset check: component {A, B} has an in-flight unit → no reset.
    // If the reset were placed before Step 2, {A, B} would appear idle at
    // that point (B not yet dispatched), causing B.remaining_upstreams to be
    // restored to 1 — blocking B forever in a cascade.
    let reset_units =
        reset_completed_components(&mut state.unit_states, eu_dag, &capacity_deferred_units);
    if reset_units > 0 {
        info!(
            "pg_trickle: parallel dispatch — wave complete, reset {} unit(s)",
            reset_units
        );
    }
}

/// Whether an upstream still has to finish before this unit may be dispatched.
/// `remaining` counts upstreams that have not completed in this wave.
fn is_dependency_blocked(
    remaining: usize,
    upstreams: &[ExecutionUnitId],
    not_due: &HashSet<ExecutionUnitId>,
) -> bool {
    remaining > upstreams.iter().filter(|id| not_due.contains(id)).count()
}

/// Units with a job in flight somewhere below them.
fn units_above_inflight(
    topo_order: &[ExecutionUnitId],
    unit_states: &HashMap<ExecutionUnitId, UnitDispatchState>,
    eu_dag: &ExecutionUnitDag,
) -> HashSet<ExecutionUnitId> {
    let mut above = HashSet::new();
    for &uid in topo_order.iter().rev() {
        if eu_dag.get_downstream_units(uid).iter().any(|id| {
            above.contains(id)
                || unit_states
                    .get(id)
                    .is_some_and(|us| us.inflight_job_id.is_some())
        }) {
            above.insert(uid);
        }
    }
    above
}

/// Reset wave state (`succeeded = false`, `remaining_upstreams = indegree`) for
/// every weakly connected component of `eu_dag` that has no in-flight unit,
/// no unit deferred due to worker capacity, and at least one unit marked
/// `succeeded`.
pub(super) fn reset_completed_components(
    unit_states: &mut HashMap<ExecutionUnitId, UnitDispatchState>,
    eu_dag: &ExecutionUnitDag,
    capacity_deferred_units: &HashSet<ExecutionUnitId>,
) -> usize {
    let mut visited: HashSet<ExecutionUnitId> = HashSet::with_capacity(unit_states.len());
    let mut stack: Vec<ExecutionUnitId> = Vec::new();
    let mut component: Vec<ExecutionUnitId> = Vec::new();
    let mut reset_count = 0usize;

    let all_unit_ids: Vec<ExecutionUnitId> = unit_states.keys().copied().collect();
    for start_uid in all_unit_ids {
        if !visited.insert(start_uid) {
            continue;
        }

        component.clear();
        stack.push(start_uid);

        let mut has_inflight = false;
        let mut has_capacity_deferred = false;
        let mut any_done = false;

        while let Some(uid) = stack.pop() {
            component.push(uid);
            if let Some(us) = unit_states.get(&uid) {
                if us.inflight_job_id.is_some() {
                    has_inflight = true;
                }
                if us.succeeded {
                    any_done = true;
                }
            }
            if capacity_deferred_units.contains(&uid) {
                has_capacity_deferred = true;
            }

            for neighbor in eu_dag
                .get_upstream_units(uid)
                .into_iter()
                .chain(eu_dag.get_downstream_units(uid))
            {
                if unit_states.contains_key(&neighbor) && visited.insert(neighbor) {
                    stack.push(neighbor);
                }
            }
        }

        if !has_inflight && !has_capacity_deferred && any_done {
            for &uid in &component {
                if let Some(us) = unit_states.get_mut(&uid) {
                    us.succeeded = false;
                    us.remaining_upstreams = eu_dag.get_upstream_units(uid).len();
                    reset_count += 1;
                }
            }
        }
    }

    reset_count
}

fn pressure_aware_worker_limit(max_per_db: u32, under_application_pressure: bool) -> u32 {
    if under_application_pressure {
        max_per_db.min(1)
    } else {
        max_per_db
    }
}

/// Reap RUNNING jobs whose background worker process has died.
///
/// Called at the start of each parallel dispatch tick to detect orphaned
/// RUNNING jobs whose worker_pid is no longer in pg_stat_activity.
/// This handles the case where a worker crashes (OOM, segfault, etc.)
/// while its job status remains RUNNING in the catalog — which would
/// otherwise permanently block scheduling for that execution unit.
///
/// Returns the number of jobs reaped.
fn reap_dead_worker_jobs() -> i64 {
    Spi::get_one::<i64>(
        "WITH reaped AS ( \
             UPDATE pgtrickle.pgt_scheduler_jobs \
             SET status = 'RETRYABLE_FAILED', \
                 finished_at = now(), \
                 outcome_detail = 'Worker process died (reaped by scheduler)', \
                 retryable = true \
             WHERE status = 'RUNNING' \
               AND worker_pid IS NOT NULL \
               AND NOT EXISTS ( \
                   SELECT 1 FROM pg_stat_activity \
                   WHERE pid = pgt_scheduler_jobs.worker_pid \
               ) \
             RETURNING job_id \
         ) SELECT count(*)::bigint FROM reaped",
    )
    .unwrap_or(Some(0))
    .unwrap_or(0)
}

fn live_refresh_worker_pids() -> Option<Vec<i32>> {
    Spi::get_one::<Vec<i32>>(
        "SELECT COALESCE(array_agg(pid), ARRAY[]::int[]) \
         FROM pg_stat_activity \
         WHERE backend_type = 'pg_trickle refresh worker'",
    )
    .unwrap_or_else(|e| {
        warning!("pg_trickle: could not enumerate refresh worker PIDs: {}", e);
        None
    })
}

fn live_scheduler_pids() -> Option<Vec<i32>> {
    Spi::get_one::<Vec<i32>>(
        "SELECT COALESCE(array_agg(pid), ARRAY[]::int[]) \
         FROM pg_stat_activity \
         WHERE application_name = 'pg_trickle_scheduler'",
    )
    .unwrap_or_else(|e| {
        warning!("pg_trickle: could not enumerate scheduler PIDs: {}", e);
        None
    })
}

fn queued_job_ids() -> Option<Vec<i64>> {
    Spi::get_one::<Vec<i64>>(
        "SELECT COALESCE(array_agg(job_id), ARRAY[]::bigint[]) \
         FROM pgtrickle.pgt_scheduler_jobs \
         WHERE status = 'QUEUED'",
    )
    .unwrap_or_else(|e| {
        warning!("pg_trickle: could not enumerate queued jobs: {}", e);
        None
    })
}

/// Reconcile orphaned jobs and worker tokens at scheduler startup.
///
/// Called once during per-database scheduler initialization:
/// 1. Cancels orphaned QUEUED/RUNNING jobs whose PID is no longer alive.
/// 2. Computes the true active worker count from `pg_stat_activity`.
/// 3. Corrects the shared-memory token counter if it diverged.
pub fn reconcile_parallel_state() {
    // Step 1: Cancel orphaned jobs
    match SchedulerJob::cancel_orphaned_jobs() {
        Ok(count) if count > 0 => {
            info!(
                "pg_trickle: parallel reconciliation — cancelled {} orphaned job(s)",
                count
            );
        }
        Ok(_) => {}
        Err(e) => {
            warning!(
                "pg_trickle: parallel reconciliation — orphan cleanup error: {}",
                e
            );
        }
    }

    // Step 2: Reclaim slots for workers that disappeared during a crash.
    let reclaimed = match (
        live_refresh_worker_pids(),
        live_scheduler_pids(),
        queued_job_ids(),
    ) {
        (Some(live_pids), Some(scheduler_pids), Some(queued_ids)) => {
            shmem::reap_stale_worker_slots(
                unsafe { pg_sys::MyDatabaseId.to_u32() },
                &live_pids,
                &scheduler_pids,
                &queued_ids,
            )
        }
        _ => 0,
    };
    if reclaimed > 0 {
        info!(
            "pg_trickle: parallel reconciliation — reclaimed {} stale worker slot(s)",
            reclaimed
        );
        shmem::bump_reconcile_epoch();
    }
}

// ── Unit tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pressure_limits_parallel_refreshes_to_one() {
        assert_eq!(pressure_aware_worker_limit(4, true), 1);
        assert_eq!(pressure_aware_worker_limit(1, true), 1);
        assert_eq!(pressure_aware_worker_limit(4, false), 4);
    }

    // ── parse_worker_extra ────────────────────────────────────────────────

    #[test]
    fn test_parse_worker_extra_valid() {
        let (db, job_id, generation) = parse_worker_extra("mydb|42|7").unwrap();
        assert_eq!(db, "mydb");
        assert_eq!(job_id, 42);
        assert_eq!(generation, 7);
    }

    #[test]
    fn test_parse_worker_extra_valid_large_job_id() {
        let (db, job_id, generation) = parse_worker_extra("production_db|9999999|8").unwrap();
        assert_eq!(db, "production_db");
        assert_eq!(job_id, 9999999);
        assert_eq!(generation, 8);
    }

    #[test]
    fn test_parse_worker_extra_db_with_hyphens() {
        let (db, job_id, generation) = parse_worker_extra("my-app-db|100|9").unwrap();
        assert_eq!(db, "my-app-db");
        assert_eq!(job_id, 100);
        assert_eq!(generation, 9);
    }

    #[test]
    fn test_parse_worker_extra_missing_separator() {
        assert!(parse_worker_extra("mydb42").is_none());
    }

    #[test]
    fn test_parse_worker_extra_empty_string() {
        assert!(parse_worker_extra("").is_none());
    }

    #[test]
    fn test_parse_worker_extra_empty_db_name() {
        // Empty db_name is rejected.
        assert!(parse_worker_extra("|42|1").is_none());
    }

    #[test]
    fn test_parse_worker_extra_negative_job_id() {
        // Negative job_id is rejected (job_id <= 0 check).
        assert!(parse_worker_extra("mydb|-1|1").is_none());
    }

    #[test]
    fn test_parse_worker_extra_zero_job_id() {
        // Zero job_id is rejected.
        assert!(parse_worker_extra("mydb|0|1").is_none());
    }

    #[test]
    fn test_parse_worker_extra_non_numeric_job_id() {
        assert!(parse_worker_extra("mydb|abc|1").is_none());
    }

    #[test]
    fn test_parse_worker_extra_extra_separators_in_db_name() {
        // splitn(2, '|') means anything after the first '|' is the job_id field.
        // A db name containing '|' is not valid but the second '|' becomes part
        // of the job_id string which fails to parse as i64.
        assert!(parse_worker_extra("my|db|42").is_none());
    }

    // ── compute_adaptive_poll_ms ──────────────────────────────────────────

    #[test]
    fn test_compute_adaptive_poll_no_inflight_returns_base() {
        // When no workers are in-flight, return the full base interval.
        assert_eq!(compute_adaptive_poll_ms(100, false, false, 5000), 5000);
        assert_eq!(compute_adaptive_poll_ms(20, true, false, 1000), 1000);
    }

    #[test]
    fn test_compute_adaptive_poll_completion_resets_to_min() {
        // After a worker completes, reset to ADAPTIVE_POLL_MIN_MS.
        assert_eq!(
            compute_adaptive_poll_ms(200, true, true, 5000),
            ADAPTIVE_POLL_MIN_MS
        );
    }

    #[test]
    fn test_compute_adaptive_poll_doubles_each_tick() {
        // With in-flight workers and no completion: double, capped at 200.
        assert_eq!(compute_adaptive_poll_ms(20, false, true, 5000), 40);
        assert_eq!(compute_adaptive_poll_ms(40, false, true, 5000), 80);
        assert_eq!(compute_adaptive_poll_ms(80, false, true, 5000), 160);
        assert_eq!(compute_adaptive_poll_ms(160, false, true, 5000), 200);
        // Already at max — stays capped.
        assert_eq!(compute_adaptive_poll_ms(200, false, true, 5000), 200);
    }

    #[test]
    fn test_compute_adaptive_poll_min_boundary() {
        assert_eq!(
            ADAPTIVE_POLL_MIN_MS, 20,
            "min poll interval should be 20 ms"
        );
        assert_eq!(
            compute_adaptive_poll_ms(0, false, true, 5000),
            0,
            "saturating_mul(2) of 0 stays 0"
        );
    }

    // ── ParallelDispatchState ─────────────────────────────────────────────

    #[test]
    fn test_parallel_dispatch_state_new_no_inflight() {
        let state = ParallelDispatchState::new();
        assert!(
            !state.has_inflight(),
            "new state should have no in-flight workers"
        );
        assert_eq!(state.per_db_inflight, 0);
        assert_eq!(state.dag_version, 0);
        assert_eq!(state.adaptive_poll_ms, ADAPTIVE_POLL_MIN_MS);
        assert_eq!(state.completions_this_tick, 0);
        assert_eq!(state.capacity_blocked_units, 0);
    }

    // ── Per-component partial wave reset tests ────────────────────────────

    fn make_test_unit(id: u64, pgt_id: i64) -> ExecutionUnit {
        ExecutionUnit {
            id: ExecutionUnitId(id),
            kind: crate::dag::ExecutionUnitKind::Singleton,
            member_pgt_ids: vec![pgt_id],
            root_pgt_id: pgt_id,
            label: format!("u{id}"),
        }
    }

    #[test]
    fn test_parallel_rebuild_replaces_members_and_edges_even_at_same_version() {
        use crate::dag::ExecutionUnitKind::{AtomicGroup, FusedChain};
        let mut state = ParallelDispatchState::new();
        let a = ExecutionUnitId(1);
        let b = ExecutionUnitId(2);
        for (units, edges, expected) in [
            (vec![], vec![], vec![]),
            (vec![make_test_unit(1, 1)], vec![], vec![a]),
            (
                vec![make_test_unit(1, 1), make_test_unit(2, 2)],
                vec![(a, b)],
                vec![a, b],
            ),
            (
                vec![make_test_unit(1, 1), make_test_unit(2, 2)],
                vec![(b, a)],
                vec![b, a],
            ),
            (vec![make_test_unit(2, 2)], vec![], vec![b]),
        ] {
            state.rebuild(
                ExecutionUnitDag::from_units_and_edges_for_test(units, edges),
                1,
            );
            let dag = state.eu_dag.as_ref().unwrap();
            assert_eq!(state.unit_states.len(), expected.len());
            for _ in 0..2 {
                assert_eq!(dag.topological_order().unwrap(), expected);
            }
            for (index, id) in expected.iter().enumerate() {
                assert_eq!(state.unit_states[id].remaining_upstreams, index);
            }
        }
        for (kind, member, absent) in [(AtomicGroup, 3, 2), (FusedChain, 4, 3)] {
            let mut unit = make_test_unit(1, 1);
            unit.kind = kind;
            unit.member_pgt_ids.push(member);
            state.rebuild(ExecutionUnitDag::from_units_for_test(vec![unit]), 2);
            let dag = state.eu_dag.as_ref().unwrap();
            assert_eq!(dag.unit_for_pgt(member).unwrap().kind, kind);
            assert!(dag.unit_for_pgt(absent).is_none());
            assert_eq!(dag.topological_order().unwrap(), [a]);
        }
        state.rebuild(
            ExecutionUnitDag::from_units_and_edges_for_test(
                vec![make_test_unit(1, 1), make_test_unit(2, 2)],
                vec![(a, b), (b, a)],
            ),
            3,
        );
        assert!(matches!(
            state.eu_dag.as_ref().unwrap().topological_order(),
            Err(crate::error::PgTrickleError::CycleDetected(_))
        ));
    }

    #[test]
    fn test_reset_completed_components_resets_idle_component_while_other_inflight() {
        // Component 1: sa(1) -> ga(2), sa is in-flight.
        // Component 2: st(3), st succeeded this wave and is idle.
        // Expected: only st resets; sa and ga keep their wave state.
        let u1 = ExecutionUnitId(1);
        let u2 = ExecutionUnitId(2);
        let u3 = ExecutionUnitId(3);
        let eu_dag = ExecutionUnitDag::from_units_and_edges_for_test(
            vec![
                make_test_unit(1, 1),
                make_test_unit(2, 2),
                make_test_unit(3, 3),
            ],
            vec![(u1, u2)],
        );

        let mut state = ParallelDispatchState::new();
        state.rebuild(eu_dag, 1);
        state.unit_states.get_mut(&u1).unwrap().inflight_job_id = Some(100);
        state.per_db_inflight = 1;
        state.unit_states.get_mut(&u3).unwrap().succeeded = true;

        let reset = reset_completed_components(
            &mut state.unit_states,
            state.eu_dag.as_ref().unwrap(),
            &HashSet::new(),
        );
        assert_eq!(reset, 1);
        assert!(!state.unit_states[&u3].succeeded);
        assert_eq!(state.unit_states[&u3].remaining_upstreams, 0);
        assert_eq!(state.unit_states[&u1].inflight_job_id, Some(100));
        assert_eq!(state.unit_states[&u2].remaining_upstreams, 1);
    }

    #[test]
    fn test_reset_completed_components_preserves_active_cascade_component() {
        // Component 1: slow(1) is in-flight.
        // Component 2: fast_up(2) -> fast_down(3); fast_up succeeded and
        // fast_down is in-flight. Neither component may reset.
        let u1 = ExecutionUnitId(1);
        let u2 = ExecutionUnitId(2);
        let u3 = ExecutionUnitId(3);
        let eu_dag = ExecutionUnitDag::from_units_and_edges_for_test(
            vec![
                make_test_unit(1, 1),
                make_test_unit(2, 2),
                make_test_unit(3, 3),
            ],
            vec![(u2, u3)],
        );

        let mut state = ParallelDispatchState::new();
        state.rebuild(eu_dag, 1);
        state.unit_states.get_mut(&u1).unwrap().inflight_job_id = Some(101);
        state.unit_states.get_mut(&u2).unwrap().succeeded = true;
        state.unit_states.get_mut(&u3).unwrap().remaining_upstreams = 0;
        state.unit_states.get_mut(&u3).unwrap().inflight_job_id = Some(102);
        state.per_db_inflight = 2;

        let reset = reset_completed_components(
            &mut state.unit_states,
            state.eu_dag.as_ref().unwrap(),
            &HashSet::new(),
        );
        assert_eq!(reset, 0);
        assert!(state.unit_states[&u2].succeeded);
        assert_eq!(state.unit_states[&u3].remaining_upstreams, 0);

        // Once fast_down completes, Component 2 resets while Component 1 stays in-flight.
        state.unit_states.get_mut(&u3).unwrap().inflight_job_id = None;
        state.unit_states.get_mut(&u3).unwrap().succeeded = true;
        state.per_db_inflight = 1;

        let reset = reset_completed_components(
            &mut state.unit_states,
            state.eu_dag.as_ref().unwrap(),
            &HashSet::new(),
        );
        assert_eq!(reset, 2);
        assert!(!state.unit_states[&u2].succeeded);
        assert!(!state.unit_states[&u3].succeeded);
        assert_eq!(state.unit_states[&u2].remaining_upstreams, 0);
        assert_eq!(state.unit_states[&u3].remaining_upstreams, 1);
        assert_eq!(state.unit_states[&u1].inflight_job_id, Some(101));
    }

    #[test]
    fn test_units_above_inflight_includes_every_ancestor_of_a_running_unit() {
        // 1 -> 2 -> 3 (running), and 4 on its own.
        let ids = [1, 2, 3, 4].map(ExecutionUnitId);
        let eu_dag = ExecutionUnitDag::from_units_and_edges_for_test(
            (1..=4).map(|id| make_test_unit(id, id as i64)).collect(),
            vec![(ids[0], ids[1]), (ids[1], ids[2])],
        );
        let order = eu_dag.topological_order().unwrap();
        let mut state = ParallelDispatchState::new();
        state.rebuild(eu_dag, 1);
        state.unit_states.get_mut(&ids[2]).unwrap().inflight_job_id = Some(7);

        let above =
            units_above_inflight(&order, &state.unit_states, state.eu_dag.as_ref().unwrap());
        assert_eq!(above, HashSet::from([ids[0], ids[1]]));
    }

    #[test]
    fn test_is_dependency_blocked_not_due_upstream_releases_downstream() {
        let (due, idle) = (ExecutionUnitId(1), ExecutionUnitId(2));
        let none = HashSet::new();
        let idle_only = HashSet::from([idle]);
        // One branch completed, the other has nothing to do.
        assert!(!is_dependency_blocked(1, &[due, idle], &idle_only));
        // The other branch is still running or waiting for a worker.
        assert!(is_dependency_blocked(1, &[due, idle], &none));
        assert!(is_dependency_blocked(2, &[due, idle], &idle_only));
    }

    #[test]
    fn test_reset_completed_components_preserves_diamond_with_one_branch_inflight() {
        // Diamond: A(1) -> B(2), A(1) -> C(3), B(2) -> D(4), C(3) -> D(4).
        // A and B succeeded, C is still in-flight, D waiting on C (remaining=1).
        // Unrelated E(5) succeeded and is idle.
        let u_a = ExecutionUnitId(1);
        let u_b = ExecutionUnitId(2);
        let u_c = ExecutionUnitId(3);
        let u_d = ExecutionUnitId(4);
        let u_e = ExecutionUnitId(5);
        let eu_dag = ExecutionUnitDag::from_units_and_edges_for_test(
            vec![
                make_test_unit(1, 1),
                make_test_unit(2, 2),
                make_test_unit(3, 3),
                make_test_unit(4, 4),
                make_test_unit(5, 5),
            ],
            vec![(u_a, u_b), (u_a, u_c), (u_b, u_d), (u_c, u_d)],
        );

        let mut state = ParallelDispatchState::new();
        state.rebuild(eu_dag, 1);
        state.unit_states.get_mut(&u_a).unwrap().succeeded = true;
        state.unit_states.get_mut(&u_b).unwrap().remaining_upstreams = 0;
        state.unit_states.get_mut(&u_b).unwrap().succeeded = true;
        state.unit_states.get_mut(&u_c).unwrap().remaining_upstreams = 0;
        state.unit_states.get_mut(&u_c).unwrap().inflight_job_id = Some(200);
        state.unit_states.get_mut(&u_d).unwrap().remaining_upstreams = 1;
        state.unit_states.get_mut(&u_e).unwrap().succeeded = true;
        state.per_db_inflight = 1;

        let reset = reset_completed_components(
            &mut state.unit_states,
            state.eu_dag.as_ref().unwrap(),
            &HashSet::new(),
        );
        assert_eq!(reset, 1);
        assert!(!state.unit_states[&u_e].succeeded);
        assert!(state.unit_states[&u_a].succeeded);
        assert!(state.unit_states[&u_b].succeeded);
        assert_eq!(state.unit_states[&u_d].remaining_upstreams, 1);
    }

    #[test]
    fn test_reset_completed_components_skips_component_with_capacity_deferred_unit() {
        // A(1) -> B(2): A succeeded, B became ready (remaining=0) and due,
        // but was deferred because worker slots were full. Do not reset A/B
        // so B dispatches immediately once a worker slot opens.
        let u1 = ExecutionUnitId(1);
        let u2 = ExecutionUnitId(2);
        let eu_dag = ExecutionUnitDag::from_units_and_edges_for_test(
            vec![make_test_unit(1, 1), make_test_unit(2, 2)],
            vec![(u1, u2)],
        );

        let mut state = ParallelDispatchState::new();
        state.rebuild(eu_dag, 1);
        state.unit_states.get_mut(&u1).unwrap().succeeded = true;
        state.unit_states.get_mut(&u2).unwrap().remaining_upstreams = 0;

        let deferred = HashSet::from([u2]);
        let reset = reset_completed_components(
            &mut state.unit_states,
            state.eu_dag.as_ref().unwrap(),
            &deferred,
        );
        assert_eq!(reset, 0);
        assert!(state.unit_states[&u1].succeeded);
        assert_eq!(state.unit_states[&u2].remaining_upstreams, 0);
    }

    #[test]
    fn test_resolve_panic_refresh_action_prefers_attempted_and_falls_back() {
        let now = TimestampWithTimeZone::try_from(0i64).unwrap();
        let singleton_job = SchedulerJob {
            job_id: 1,
            dag_version: 1,
            unit_key: "u1".to_string(),
            unit_kind: "singleton".to_string(),
            member_pgt_ids: vec![10],
            member_recovery_generations: vec![0],
            root_pgt_id: 10,
            status: JobStatus::Running,
            scheduler_pid: 1,
            worker_pid: Some(2),
            attempt_no: 1,
            enqueued_at: now,
            started_at: Some(now),
            finished_at: None,
            outcome_detail: None,
            retryable: None,
            dispatch_tick_id: Some(1),
            tick_watermark_lsn: Some("0/10".to_string()),
            outcome_code: None,
            outcome_sqlstate: None,
            worker_slot_generation: Some(1),
            member_failure_recorded: false,
        };
        assert_eq!(
            resolve_panic_refresh_action(
                &singleton_job,
                10,
                None,
                Some((10, super::super::RefreshAction::Reinitialize)),
            ),
            "REINITIALIZE"
        );
        assert_eq!(
            resolve_panic_refresh_action(
                &singleton_job,
                10,
                None,
                Some((99, super::super::RefreshAction::Full)),
            ),
            "DIFFERENTIAL"
        );
        let scc_job = SchedulerJob {
            unit_kind: "cyclic_scc".to_string(),
            ..singleton_job
        };
        assert_eq!(
            resolve_panic_refresh_action(&scc_job, 10, None, None),
            "FULL"
        );
    }
}
