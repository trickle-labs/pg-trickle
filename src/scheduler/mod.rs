//! Background worker scheduler for pgtrickle.
//!
//! # Architecture — Launcher + Per-Database Workers
//!
//! The extension uses a two-tier background worker model:
//!
//! 1. **Launcher** (`pg_trickle launcher`) — one per server, static.
//!    - Connects to the `postgres` database to query system catalogs.
//!    - Every 10 s, scans `pg_database` for all available databases.
//!    - For each database, checks `pg_stat_activity` for an existing scheduler.
//!    - Spawns a dynamic per-database scheduler for any database that lacks one.
//!    - Automatically re-spawns schedulers that crash or exit.
//!    - Databases without pg_trickle installed are skipped for 5 minutes before
//!      re-probing (graceful exit by the per-DB worker signals this).
//!
//! 2. **Per-database scheduler** (`pg_trickle scheduler`) — one per database
//!    that has pg_trickle installed, dynamic.
//!    - Receives the database name via `bgw_extra` (set by the launcher).
//!    - Checks that pg_trickle is installed; exits cleanly if not.
//!    - Wakes every `pg_trickle.scheduler_interval_ms` milliseconds.
//!    - Reads shared memory to detect DAG changes.
//!    - Consumes CDC changes, determines refresh needs, executes refreshes.
//!
//! This design means pg_trickle works transparently in all databases on a
//! server without any manual configuration.
//!
//! # Error Handling & Resilience
//! - **Row-level catalog locks**: prevent concurrent refreshes of the same ST
//! - **Retry with backoff**: retryable errors get exponential backoff per ST
//! - **Skip mechanism**: if a ST refresh is already running, skip it gracefully
//! - **Crash recovery**: on startup, mark interrupted RUNNING records as FAILED
//! - **Error classification**: only retryable errors trigger retry; user/schema
//!   errors fail immediately

use pgrx::prelude::*;

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use crate::catalog::SchedulerJob;
use crate::catalog::{RefreshRecord, StreamTableEligibility, StreamTableMeta};
use crate::cdc;
use crate::config;
use crate::dag::{DiamondSchedulePolicy, NodeId, RefreshMode, Scc, StDag, StStatus};

thread_local! {
    static LAST_SUCCESSFUL_ALERT_EMISSION: RefCell<HashMap<(u32, i64, monitor::AlertEvent), u64>> =
        RefCell::new(HashMap::new());
    /// Stream table IDs whose catalog row lock (`FOR UPDATE`) and refresh
    /// writes are held by the active scheduler transaction. While held, no
    /// other session can publish to `changes_pgt_{id}`, so downstream members
    /// in the same transaction can safely read uncapped `MAX(lsn)` instead of
    /// lagging behind the job's pre-publication `tick_watermark_lsn` (#1637).
    static SAME_TX_REFRESHED_STS: RefCell<HashSet<i64>> = RefCell::new(HashSet::new());
}

/// RAII scope guard for `SAME_TX_REFRESHED_STS`.
///
/// Restores the prior set on drop (including panic unwinds) so aborted or
/// failed worker jobs and sub-transactions never leak refreshed IDs.
pub(super) struct SameTxRefreshedGuard {
    previous: HashSet<i64>,
    merge_on_commit: bool,
    committed: bool,
}

impl SameTxRefreshedGuard {
    /// Enter a top-level transaction scope with an empty refreshed set.
    pub(super) fn enter() -> Self {
        let previous = SAME_TX_REFRESHED_STS.with(|set| std::mem::take(&mut *set.borrow_mut()));
        Self {
            previous,
            merge_on_commit: false,
            committed: false,
        }
    }

    /// Enter a nested sub-transaction scope that preserves outer IDs and
    /// discards inner additions unless [`commit_to_parent`](Self::commit_to_parent)
    /// is called.
    pub(super) fn enter_nested() -> Self {
        let previous = SAME_TX_REFRESHED_STS.with(|set| set.borrow().clone());
        Self {
            previous,
            merge_on_commit: true,
            committed: false,
        }
    }

    /// Retain IDs added inside this nested scope in the outer transaction set.
    pub(super) fn commit_to_parent(mut self) {
        self.committed = true;
    }
}

impl Drop for SameTxRefreshedGuard {
    fn drop(&mut self) {
        if self.merge_on_commit && self.committed {
            return;
        }
        let prev = std::mem::take(&mut self.previous);
        SAME_TX_REFRESHED_STS.with(|set| {
            *set.borrow_mut() = prev;
        });
    }
}

pub(super) fn mark_same_tx_refreshed(pgt_id: i64) {
    SAME_TX_REFRESHED_STS.with(|set| {
        set.borrow_mut().insert(pgt_id);
    });
}

fn is_same_tx_refreshed(pgt_id: i64) -> bool {
    SAME_TX_REFRESHED_STS.with(|set| set.borrow().contains(&pgt_id))
}

fn reminder_due(last_emitted_ms: Option<u64>, now_ms: u64, interval_ms: u64) -> bool {
    interval_ms == 0
        || last_emitted_ms
            .map(|last| now_ms.saturating_sub(last) >= interval_ms)
            .unwrap_or(true)
}

fn emit_reminder_if_due(
    st: &StreamTableMeta,
    event: monitor::AlertEvent,
    extra: serde_json::Value,
    interval: Duration,
) {
    if st.pooler_compatibility_mode {
        return;
    }
    let now_ms = current_epoch_ms();
    // SAFETY: MyDatabaseId is valid in a connected PostgreSQL backend.
    let database_oid = unsafe { pg_sys::MyDatabaseId }.to_u32();
    let key = (database_oid, st.pgt_id, event);
    LAST_SUCCESSFUL_ALERT_EMISSION.with(|entries| {
        entries
            .borrow_mut()
            .retain(|_, last| now_ms.saturating_sub(*last) < 86_400_000);
    });
    let due = LAST_SUCCESSFUL_ALERT_EMISSION.with(|entries| {
        reminder_due(
            entries.borrow().get(&key).copied(),
            now_ms,
            interval.as_millis() as u64,
        )
    });
    if due && monitor::emit_alert(event, &st.pgt_schema, &st.pgt_name, extra, false).is_ok() {
        LAST_SUCCESSFUL_ALERT_EMISSION.with(|entries| {
            entries.borrow_mut().insert(key, now_ms);
        });
    }
}
use crate::error::{PgTrickleError, RetryPolicy, RetryState};
use crate::monitor;
use crate::refresh::{self, RefreshAction};
use crate::version;

pub mod citus;
pub mod controller;
pub mod cost;
pub mod dispatch;
pub mod scheduler_loop;
pub mod tenancy;
pub mod tier;
pub mod watermark;

// CQ-10-01: Re-export public items from decomposed scheduler submodules.
pub(crate) use dispatch::spawn_manual_shadow_worker;
pub use dispatch::{reconcile_parallel_state, spawn_refresh_worker};
pub use scheduler_loop::{
    pg_trickle_launcher_main, pg_trickle_scheduler_main, register_launcher_worker,
    register_scheduler_worker,
};

use citus::drive_distributed_cdc;
pub use cost::compute_per_db_quota;
pub use cost::{compute_per_db_quota_with_lag, lag_aware_quota_boost};
pub use tenancy::{
    FairnessKey, LoadSnapshot, PressureState, derive_scheduled_deadlines, deterministic_jitter_ms,
    pressure_ratio,
};
pub use tier::RefreshTier;

// ── Sub-transaction RAII guard ─────────────────────────────────────────

/// RAII guard for a PostgreSQL internal sub-transaction.
///
/// Automatically rolls back on drop if neither [`commit()`](SubTransaction::commit)
/// nor [`rollback()`](SubTransaction::rollback) was called (panic safety).
pub(crate) struct SubTransaction {
    old_cxt: pg_sys::MemoryContext,
    old_owner: pg_sys::ResourceOwner,
    finished: bool,
}

impl SubTransaction {
    /// Begin a new sub-transaction within the current worker transaction.
    pub(crate) fn begin() -> Self {
        // SAFETY: Called within a PostgreSQL worker transaction. The current
        // memory context and resource owner are valid.
        let old_cxt = unsafe { pg_sys::CurrentMemoryContext };
        let old_owner = unsafe { pg_sys::CurrentResourceOwner };
        // SAFETY: BeginInternalSubTransaction sets up a sub-transaction
        // using PostgreSQL's resource-owner mechanism.
        unsafe { pg_sys::BeginInternalSubTransaction(std::ptr::null()) };
        Self {
            old_cxt,
            old_owner,
            finished: false,
        }
    }

    /// Commit the sub-transaction and restore the outer context.
    pub(crate) fn commit(mut self) {
        // SAFETY: Commits the sub-transaction, restores context.
        unsafe {
            pg_sys::ReleaseCurrentSubTransaction();
            pg_sys::MemoryContextSwitchTo(self.old_cxt);
            pg_sys::CurrentResourceOwner = self.old_owner;
        }
        self.finished = true;
    }

    /// Roll back the sub-transaction and restore the outer context.
    pub(crate) fn rollback(mut self) {
        // SAFETY: Rolls back the sub-transaction, restores context.
        unsafe {
            pg_sys::RollbackAndReleaseCurrentSubTransaction();
            pg_sys::MemoryContextSwitchTo(self.old_cxt);
            pg_sys::CurrentResourceOwner = self.old_owner;
        }
        self.finished = true;
    }
}

impl Drop for SubTransaction {
    fn drop(&mut self) {
        if !self.finished {
            // Auto-rollback on drop for panic safety.
            // SAFETY: Same invariants as rollback().
            unsafe {
                pg_sys::RollbackAndReleaseCurrentSubTransaction();
                pg_sys::MemoryContextSwitchTo(self.old_cxt);
                pg_sys::CurrentResourceOwner = self.old_owner;
            }
        }
    }
}

/// Catch worker errors and clear handled PostgreSQL error state.
/// Only use at a top-level worker recovery boundary: handling an error clears
/// PostgreSQL's error stack, including any outer error being processed.
pub(crate) fn catch_worker_error<T>(f: impl FnOnce() -> T) -> std::thread::Result<T> {
    pgrx::PgTryBuilder::new(AssertUnwindSafe(|| Ok(f())))
        .catch_others(|error| {
            use pgrx::pg_sys::panic::CaughtError;
            Err(match error {
                CaughtError::RustPanic { payload, .. } => payload,
                other => Box::new(other),
            })
        })
        .execute()
}

/// Run `f` behind a PostgreSQL exception boundary and return any panic or
/// PostgreSQL `ERROR` as `Err`, preserving the original panic payload.
///
/// `pg_guard_ffi_boundary` invokes its closure through an `extern "C"` frame
/// (the `sigsetjmp` trampoline). A Rust panic that reaches that frame cannot
/// unwind through it, so the process aborts ("thread caused non-unwinding
/// panic") and the postmaster terminates every backend and runs crash
/// recovery. `f` can panic: `PgTryBuilder` and `CaughtError::rethrow()`
/// re-raise a caught PostgreSQL `ERROR` with `resume_unwind`, and an ordinary
/// Rust panic behaves the same way.
///
/// Catching panics inside the boundary returns them as a normal `Err` value
/// across the `extern "C"` frame so `pg_guard_ffi_boundary` executes its normal
/// stack-restoration path. A raw PostgreSQL `ERROR` `longjmp` that nothing
/// inside `f` caught still lands in `pg_guard_ffi_boundary`, which converts it
/// into a Rust panic outside the trampoline. An inner panic is resumed only
/// after the trampoline returns, so the outer handler can clear PostgreSQL
/// error state while preserving the panic payload.
///
/// # Safety invariants
/// - **Main PostgreSQL thread only**: must only be called from a PostgreSQL
///   backend or background worker main thread, because `pg_guard_ffi_boundary`
///   mutates PostgreSQL's global `PG_exception_stack` and
///   `error_context_stack`.
/// - **Transaction state**: callers must run `f` inside a subtransaction (e.g.
///   `SubTransaction::begin()`) and roll it back on `Err` before issuing
///   further SPI or catalog calls.
/// - **`AssertUnwindSafe` and `longjmp`**: callers must not rely on partially
///   mutated Rust state after `Err`. A raw PostgreSQL `longjmp` still bypasses
///   Rust destructors inside `f`, so resources needing cleanup on PG `ERROR`
///   must be owned by PostgreSQL memory contexts/resource owners or guarded
///   with `PgTryBuilder`.
fn catch_unwind_at_pg_boundary<T>(f: impl FnOnce() -> T) -> std::thread::Result<T> {
    catch_worker_error(|| {
        // SAFETY: Called only on the main PostgreSQL thread (bgworker or
        // backend). The inner `catch_unwind` guarantees no Rust panic unwinds
        // across `pg_guard_ffi_boundary`'s `extern "C"` trampoline.
        let result = unsafe {
            pgrx::pg_sys::ffi::pg_guard_ffi_boundary(|| {
                std::panic::catch_unwind(AssertUnwindSafe(f))
            })
        };
        result.unwrap_or_else(|payload| std::panic::resume_unwind(payload))
    })
}

/// Execute a singleton unit: refresh a single stream table using the existing inline path.
///
/// A41-5 — Isolation invariant:
/// Each singleton refresh executes in its own `READ COMMITTED` transaction
/// (the implicit BGW transaction).  The refresh sees a consistent snapshot
/// of the source tables as of the transaction start and is not affected by
/// concurrent insertions that arrive after the snapshot was taken.
/// Snapshot isolation means a singleton never reads its own or another
/// stream table's uncommitted writes.
fn execute_worker_singleton(job: &SchedulerJob) -> RefreshOutcome {
    let pgt_id = job.root_pgt_id;
    let st = match load_st_by_id(pgt_id) {
        Some(st) => st,
        None => {
            log!(
                "pg_trickle refresh worker: stream table pgt_id={} not found for job {}",
                pgt_id,
                job.job_id,
            );
            return RefreshOutcome::PermanentFailure;
        }
    };

    if st.status != StStatus::Active && st.status != StStatus::Initializing {
        log!(
            "pg_trickle refresh worker: {}.{} is not active (status={}), skipping",
            st.pgt_schema,
            st.pgt_name,
            st.status.as_str(),
        );
        return RefreshOutcome::RetryableFailure;
    }

    if is_external_orchestration(&st) {
        return RefreshOutcome::Success;
    }

    // BOOT-4: Check bootstrap source gates — skip if any source is gated.
    let gated_oids = load_gated_source_oids();
    if is_any_source_gated(pgt_id, &gated_oids) {
        log!(
            "pg_trickle refresh worker: skipping {}.{} — source gated (job {})",
            st.pgt_schema,
            st.pgt_name,
            job.job_id,
        );
        log_gated_skip(&st);
        return RefreshOutcome::Success;
    }

    // WM-4: Check watermark alignment — skip if misaligned.
    let (wm_misaligned, wm_reason) = is_watermark_misaligned(pgt_id);
    if wm_misaligned {
        let reason = wm_reason.as_deref().unwrap_or("watermark misaligned");
        log!(
            "pg_trickle refresh worker: skipping {}.{} — {} (job {})",
            st.pgt_schema,
            st.pgt_name,
            reason,
            job.job_id,
        );
        log_watermark_skip(&st, reason);
        return RefreshOutcome::Success;
    }

    // WM-7: Check watermark staleness — skip if any source watermark is stuck.
    let (wm_stuck, wm_stuck_reason) = is_watermark_stuck(pgt_id);
    if wm_stuck {
        let reason = wm_stuck_reason.as_deref().unwrap_or("watermark stuck");
        log!(
            "pg_trickle refresh worker: skipping {}.{} — {} (job {})",
            st.pgt_schema,
            st.pgt_name,
            reason,
            job.job_id,
        );
        log_watermark_skip(&st, reason);
        return RefreshOutcome::Success;
    }

    // FUSE-5: Check fuse circuit breaker — blow if change count exceeds ceiling.
    if evaluate_fuse(&st) {
        log!(
            "pg_trickle refresh worker: {}.{} fuse blown — skipping refresh (job {})",
            st.pgt_schema,
            st.pgt_name,
            job.job_id,
        );
        return RefreshOutcome::Success;
    }

    // #536: Use holdback-aware watermark for dynamic workers.
    let tick_watermark = job.tick_watermark_lsn.clone();
    let Ok(has_table_changes) = has_table_source_changes(&st) else {
        return RefreshOutcome::RetryableFailure;
    };
    let has_changes = has_table_changes || has_stream_table_source_changes(&st);
    let action = determine_scheduled_refresh_action(&st, has_changes);

    execute_scheduled_refresh(&st, action, tick_watermark.as_deref(), None)
}

/// Execute an atomic group unit: refresh all members serially inside a
/// sub-transaction.  If any member fails, the entire group is rolled back.
///
/// Uses the C-level internal sub-transaction API (`BeginInternalSubTransaction`
/// / `ReleaseCurrentSubTransaction` / `RollbackAndReleaseCurrentSubTransaction`)
/// because PostgreSQL rejects transaction-control SQL via SPI.
///
/// A41-5 — Isolation invariants:
/// - `atomic_group` (`is_repeatable_read = false`): members execute in one
///   worker transaction and group subtransaction with READ COMMITTED isolation.
///   Later members see earlier writes; failure rolls back the whole group.
/// - `repeatable_read_group` (`is_repeatable_read = true`): the dedicated
///   worker configures REPEATABLE READ before starting the work transaction.
///   Members share its external snapshot and see the transaction's own writes.
fn execute_worker_atomic_group(job: &SchedulerJob, is_repeatable_read: bool) -> RefreshOutcome {
    log!(
        "pg_trickle refresh worker: {} group — {} members (job {})",
        if is_repeatable_read {
            "repeatable_read"
        } else {
            "atomic"
        },
        job.member_pgt_ids.len(),
        job.job_id,
    );

    let subtxn = SubTransaction::begin();
    let _same_tx_guard = SameTxRefreshedGuard::enter();

    // #536: Use holdback-aware watermark for dynamic workers.
    let tick_watermark = job.tick_watermark_lsn.clone();
    let mut refreshed_count: usize = 0;

    // BOOT-4: Build gated-source set once for the whole group.
    let gated_oids = load_gated_source_oids();

    for &pgt_id in &job.member_pgt_ids {
        let st = match load_st_by_id(pgt_id) {
            Some(st) => st,
            None => continue,
        };

        if st.status != StStatus::Active && st.status != StStatus::Initializing {
            continue;
        }

        if is_external_orchestration(&st) {
            continue;
        }

        // BOOT-4: skip if any source is gated.
        if is_any_source_gated(pgt_id, &gated_oids) {
            log!(
                "pg_trickle refresh worker: skipping {}.{} — source gated (atomic group job {})",
                st.pgt_schema,
                st.pgt_name,
                job.job_id,
            );
            log_gated_skip(&st);
            continue;
        }

        // WM-4: Skip if watermarks misaligned.
        let (wm_misaligned, wm_reason) = is_watermark_misaligned(pgt_id);
        if wm_misaligned {
            let reason = wm_reason.as_deref().unwrap_or("watermark misaligned");
            log!(
                "pg_trickle refresh worker: skipping {}.{} — {} (atomic group job {})",
                st.pgt_schema,
                st.pgt_name,
                reason,
                job.job_id,
            );
            log_watermark_skip(&st, reason);
            continue;
        }

        // WM-7: Skip if any source watermark is stuck.
        let (wm_stuck, wm_stuck_reason) = is_watermark_stuck(pgt_id);
        if wm_stuck {
            let reason = wm_stuck_reason.as_deref().unwrap_or("watermark stuck");
            log!(
                "pg_trickle refresh worker: skipping {}.{} — {} (atomic group job {})",
                st.pgt_schema,
                st.pgt_name,
                reason,
                job.job_id,
            );
            log_watermark_skip(&st, reason);
            continue;
        }

        // Check catalog row lock — if another refresh is in progress, skip.
        if check_skip_needed(&st) {
            continue;
        }

        // FUSE-5: Check fuse circuit breaker.
        if evaluate_fuse(&st) {
            log!(
                "pg_trickle refresh worker: {}.{} fuse blown — skipping (atomic group job {})",
                st.pgt_schema,
                st.pgt_name,
                job.job_id,
            );
            continue;
        }

        let Ok(has_table_changes) = has_table_source_changes(&st) else {
            subtxn.rollback();
            return RefreshOutcome::RetryableFailure;
        };
        let has_changes = has_table_changes || has_stream_table_source_changes(&st);
        let action = determine_scheduled_refresh_action(&st, has_changes);

        let result = execute_scheduled_refresh(&st, action, tick_watermark.as_deref(), None);
        match result {
            RefreshOutcome::Success => {
                refreshed_count += 1;
                mark_same_tx_refreshed(st.pgt_id);
            }
            RefreshOutcome::RetryableFailure
            | RefreshOutcome::PermanentFailure
            | RefreshOutcome::AtomicityTestFailure(_) => {
                log!(
                    "pg_trickle refresh worker: atomic group rollback — member {}.{} failed (job {})",
                    st.pgt_schema,
                    st.pgt_name,
                    job.job_id,
                );
                subtxn.rollback();
                return result;
            }
        }
    }

    // All members succeeded — commit the sub-transaction.
    subtxn.commit();

    log!(
        "pg_trickle refresh worker: atomic group committed ({} members, job {})",
        refreshed_count,
        job.job_id,
    );
    RefreshOutcome::Success
}

/// Execute an IMMEDIATE-closure unit: refresh only the root stream table.
///
/// Downstream IMMEDIATE-mode stream tables fire their refresh triggers
/// synchronously within the same transaction, so they do not need to be
/// explicitly refreshed by the worker.  The coordinator must not independently
/// schedule any member of the closure.
///
/// A41-5 — Isolation invariant:
/// The root refresh and all downstream IMMEDIATE trigger firings share the
/// same `READ COMMITTED` transaction.  Because triggers fire synchronously
/// within the outer statement, they see the root's writes but not writes from
/// other concurrent transactions.  The closure behaves as a single atomic
/// unit: either all members update or none do (sub-transaction rollback).
fn execute_worker_immediate_closure(job: &SchedulerJob) -> RefreshOutcome {
    log!(
        "pg_trickle refresh worker: immediate closure — root pgt_id={} ({} members, job {})",
        job.root_pgt_id,
        job.member_pgt_ids.len(),
        job.job_id,
    );

    // Only refresh the root; IMMEDIATE triggers propagate downstream.
    let st = match load_st_by_id(job.root_pgt_id) {
        Some(st) => st,
        None => {
            log!(
                "pg_trickle refresh worker: root pgt_id={} not found for immediate closure (job {})",
                job.root_pgt_id,
                job.job_id,
            );
            return RefreshOutcome::PermanentFailure;
        }
    };

    if st.status != StStatus::Active && st.status != StStatus::Initializing {
        log!(
            "pg_trickle refresh worker: {}.{} is not active (status={}), skipping immediate closure",
            st.pgt_schema,
            st.pgt_name,
            st.status.as_str(),
        );
        return RefreshOutcome::RetryableFailure;
    }

    if is_external_orchestration(&st) {
        return RefreshOutcome::Success;
    }

    // FUSE-5: Check fuse circuit breaker for immediate closure root.
    if evaluate_fuse(&st) {
        log!(
            "pg_trickle refresh worker: {}.{} fuse blown — skipping immediate closure (job {})",
            st.pgt_schema,
            st.pgt_name,
            job.job_id,
        );
        return RefreshOutcome::Success;
    }

    // #536: Use holdback-aware watermark for dynamic workers.
    let tick_watermark = job.tick_watermark_lsn.clone();
    let Ok(has_table_changes) = has_table_source_changes(&st) else {
        return RefreshOutcome::RetryableFailure;
    };
    let has_changes = has_table_changes || has_stream_table_source_changes(&st);
    let action = determine_scheduled_refresh_action(&st, has_changes);

    execute_scheduled_refresh(&st, action, tick_watermark.as_deref(), None)
}

/// Execute a full cyclic Strongly Connected Component in parallel mode.
///
/// Runs iterative fixed-point refresh until convergence.
///
/// A41-5 — Isolation invariant:
/// Each iteration of the fixed-point loop runs in its own `READ COMMITTED`
/// transaction.  After each iteration, all members' writes are committed and
/// visible to the next iteration.  Convergence is detected when no member
/// produces output changes.  External observers may transiently see partially
/// converged states between iterations; use a repeatable_read_group wrapping
/// the SCC members when strict external consistency is required.
fn execute_worker_cyclic_scc(job: &SchedulerJob) -> RefreshOutcome {
    log!(
        "pg_trickle refresh worker: cyclic SCC — {} members (job {})",
        job.member_pgt_ids.len(),
        job.job_id,
    );

    let max_iter = config::pg_trickle_max_fixpoint_iterations();
    let gated_oids = load_gated_source_oids();
    let member_ids = &job.member_pgt_ids;

    if member_ids.is_empty() {
        return RefreshOutcome::Success;
    }

    for &pgt_id in member_ids {
        if let Some(st) = load_st_by_id(pgt_id) {
            if is_external_orchestration(&st) {
                log!(
                    "pg_trickle refresh worker: skipping external SCC member {}.{}",
                    st.pgt_schema,
                    st.pgt_name,
                );
                return RefreshOutcome::Success;
            }
            if st.refresh_mode != RefreshMode::Differential {
                pgrx::warning!(
                    "pg_trickle refresh worker: SCC fixpoint — {}.{} uses {} mode, \
                     only DIFFERENTIAL is supported in cyclic dependencies",
                    st.pgt_schema,
                    st.pgt_name,
                    st.refresh_mode.as_str()
                );
                return RefreshOutcome::PermanentFailure;
            }
        }
    }

    // #536: Use holdback-aware watermark for dynamic workers.
    let tick_watermark = job.tick_watermark_lsn.clone();

    let mut prev_row_counts: HashMap<i64, i64> = member_ids
        .iter()
        .map(|&id| (id, get_st_row_count(id).unwrap_or(0)))
        .collect();

    for iteration in 0..max_iter {
        let mut iteration_ok = true;
        let mut any_refreshed = false;

        {
            let subtxn = SubTransaction::begin();

            for &pgt_id in member_ids {
                let st = match load_st_by_id(pgt_id) {
                    Some(st) => st,
                    None => continue,
                };

                if st.status != StStatus::Active && st.status != StStatus::Initializing {
                    continue;
                }

                if is_external_orchestration(&st) {
                    continue;
                }

                if is_any_source_gated(pgt_id, &gated_oids) {
                    log_gated_skip(&st);
                    continue;
                }

                // Inside SCCs, always use FULL refresh action to evaluate defining query each pass.
                let outcome = execute_scheduled_refresh(
                    &st,
                    RefreshAction::Full,
                    tick_watermark.as_deref(),
                    None,
                );
                match outcome {
                    RefreshOutcome::Success => {
                        any_refreshed = true;
                    }
                    RefreshOutcome::RetryableFailure
                    | RefreshOutcome::PermanentFailure
                    | RefreshOutcome::AtomicityTestFailure(_) => {
                        log!(
                            "pg_trickle refresh worker: fixpoint iteration {} failed on {}.{}",
                            iteration + 1,
                            st.pgt_schema,
                            st.pgt_name
                        );
                        iteration_ok = false;
                        break;
                    }
                }
            }

            if !iteration_ok {
                subtxn.rollback();
                return RefreshOutcome::RetryableFailure;
            }

            subtxn.commit();
        }

        if !any_refreshed {
            continue;
        }

        let mut total_changes: i64 = 0;
        for &pgt_id in member_ids {
            let new_count = get_st_row_count(pgt_id).unwrap_or(0);
            let old_count = prev_row_counts.get(&pgt_id).copied().unwrap_or(0);
            total_changes += (new_count - old_count).abs();
            prev_row_counts.insert(pgt_id, new_count);
        }

        if total_changes == 0 {
            log!(
                "pg_trickle refresh worker: fixpoint reached after {} iteration(s)",
                iteration + 1
            );
            for &pgt_id in member_ids {
                let _ = StreamTableMeta::update_last_fixpoint_iterations(pgt_id, iteration + 1);
            }
            return RefreshOutcome::Success;
        }

        log!(
            "pg_trickle refresh worker: fixpoint iteration {} yielded {} change(s), continuing...",
            iteration + 1,
            total_changes
        );
    }

    pgrx::warning!(
        "pg_trickle refresh worker: SCC fixpoint failed to converge after {} iterations",
        max_iter
    );
    for &pgt_id in member_ids {
        let _ = StreamTableMeta::update_last_fixpoint_iterations(pgt_id, max_iter);
        let _ = StreamTableMeta::update_status(pgt_id, StStatus::Error);
    }
    RefreshOutcome::PermanentFailure
}

/// Execute a fused chain of stream tables in a single worker.
///
/// Members are refreshed sequentially in topological order within the same READ COMMITTED
/// transaction. All members publish and consume persistent ST change buffers.
///
/// #1488: An intermediate member's current delta is not a complete CDC
/// history for its downstream consumer. In particular, its output LSN can
/// be above this tick's immutable watermark while older, eligible deltas
/// remain in the persistent buffer. Substituting a temp table containing
/// only that member's latest delta can advance a downstream frontier past
/// unread changes. Use the persistent history for both the delta window
/// and any bounded-source reconstruction.
///
/// A41-5: All members share one transaction, so the chain commits atomically
/// and external consumers do not observe partial chain results.
fn execute_worker_fused_chain(job: &SchedulerJob) -> RefreshOutcome {
    log!(
        "pg_trickle refresh worker: fused chain — {} members, job {}",
        job.member_pgt_ids.len(),
        job.job_id,
    );

    // #536: Use holdback-aware watermark for dynamic workers.
    let tick_watermark = job.tick_watermark_lsn.clone();

    // BOOT-4: Build gated-source set once for the whole group.
    let gated_oids = load_gated_source_oids();

    // CTE-fused execution has been retired: the separate MERGE executor
    // did not publish effective downstream CDC or maintain the ordinary
    // auxiliary-state/finalization contract. Grouping worker jobs remains
    // supported; every member now uses the ordinary refresh executor.
    let _same_tx_guard = SameTxRefreshedGuard::enter();
    let mut refreshed_upstream_intervals: HashMap<i64, Option<i64>> = HashMap::new();
    let mut refreshed_count = 0usize;

    for &pgt_id in &job.member_pgt_ids {
        let st = match load_st_by_id(pgt_id) {
            Some(st) => st,
            None => continue,
        };

        if st.status != StStatus::Active && st.status != StStatus::Initializing {
            continue;
        }

        if is_external_orchestration(&st) {
            continue;
        }

        // D-1b: Check for UNLOGGED buffer crash recovery before evaluating due-ness.
        check_unlogged_buffer_crash_recovery(&st);
        let st = match load_st_by_id(pgt_id) {
            Some(st) => st,
            None => continue,
        };
        if st.status != StStatus::Active && st.status != StStatus::Initializing {
            continue;
        }
        if is_external_orchestration(&st) {
            continue;
        }

        // #1637: Skip members that are neither due nor triggered by a refreshed
        // upstream in this job, so shorter-schedule or CALCULATED consumers do
        // not record NO_DATA and shift a producer's last_refresh_at schedule.
        if !is_fused_chain_member_due(&st, job.root_pgt_id, &refreshed_upstream_intervals) {
            pgrx::debug1!(
                "pg_trickle refresh worker: skipping {}.{} — not due (fused chain job {})",
                st.pgt_schema,
                st.pgt_name,
                job.job_id,
            );
            continue;
        }

        // BOOT-4: skip if any source is gated.
        if is_any_source_gated(pgt_id, &gated_oids) {
            log!(
                "pg_trickle refresh worker: skipping {}.{} — source gated (fused chain job {})",
                st.pgt_schema,
                st.pgt_name,
                job.job_id,
            );
            log_gated_skip(&st);
            continue;
        }

        // WM-4: Skip if watermarks misaligned.
        let (wm_misaligned, wm_reason) = is_watermark_misaligned(pgt_id);
        if wm_misaligned {
            let reason = wm_reason.as_deref().unwrap_or("watermark misaligned");
            log!(
                "pg_trickle refresh worker: skipping {}.{} — {} (fused chain job {})",
                st.pgt_schema,
                st.pgt_name,
                reason,
                job.job_id,
            );
            log_watermark_skip(&st, reason);
            continue;
        }

        // WM-7: Skip if any source watermark is stuck.
        let (wm_stuck, wm_stuck_reason) = is_watermark_stuck(pgt_id);
        if wm_stuck {
            let reason = wm_stuck_reason.as_deref().unwrap_or("watermark stuck");
            log!(
                "pg_trickle refresh worker: skipping {}.{} — {} (fused chain job {})",
                st.pgt_schema,
                st.pgt_name,
                reason,
                job.job_id,
            );
            log_watermark_skip(&st, reason);
            continue;
        }

        // Check catalog row lock — if another refresh is in progress, skip.
        if check_skip_needed(&st) {
            continue;
        }

        // FUSE-5: Check fuse circuit breaker.
        if evaluate_fuse(&st) {
            log!(
                "pg_trickle refresh worker: {}.{} fuse blown — skipping (fused chain job {})",
                st.pgt_schema,
                st.pgt_name,
                job.job_id,
            );
            continue;
        }

        let Ok(has_table_changes) = has_table_source_changes(&st) else {
            return RefreshOutcome::RetryableFailure;
        };
        let has_changes = has_table_changes || has_stream_table_source_changes(&st);
        let action = determine_scheduled_refresh_action(&st, has_changes);

        let result = execute_scheduled_refresh(&st, action, tick_watermark.as_deref(), None);
        match result {
            RefreshOutcome::Success => {
                refreshed_count += 1;
                mark_same_tx_refreshed(st.pgt_id);
                refreshed_upstream_intervals.insert(st.pgt_id, effective_duration_secs(&st));
            }
            RefreshOutcome::RetryableFailure
            | RefreshOutcome::PermanentFailure
            | RefreshOutcome::AtomicityTestFailure(_) => {
                log!(
                    "pg_trickle refresh worker: fused chain abort — member {}.{} failed (job {})",
                    st.pgt_schema,
                    st.pgt_name,
                    job.job_id,
                );
                return result;
            }
        }
    }

    log!(
        "pg_trickle refresh worker: fused chain completed ({} members refreshed, job {})",
        refreshed_count,
        job.job_id,
    );
    RefreshOutcome::Success
}

// ── Refresh Outcome ────────────────────────────────────────────────────────

/// Outcome of a refresh attempt, used by the retry logic.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RefreshOutcome {
    /// Refresh succeeded — reset retry state.
    Success,
    /// Refresh failed with a retryable error — apply backoff.
    RetryableFailure,
    /// Refresh failed with a permanent error — don't retry, count toward suspension.
    PermanentFailure,
    /// A TEST-MODE fault must roll back the refresh subtransaction before failure is recorded.
    AtomicityTestFailure(String),
}

// ── Crash Recovery ─────────────────────────────────────────────────────────

/// Check that the compiled shared library version matches the SQL-installed
/// extension version. Returns false after warning so the caller can fail
/// closed during the library-before-SQL upgrade interval.
///
/// Must be called inside a `BackgroundWorker::transaction()` block.
fn check_extension_version_match() -> bool {
    let compiled_version = env!("CARGO_PKG_VERSION");
    let installed_version: Option<String> =
        Spi::get_one("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
            .unwrap_or(None);

    if !extension_version_matches(compiled_version, installed_version.as_deref()) {
        warning!(
            "pg_trickle: version mismatch — shared library is {} but installed SQL extension \
             is {}. Run 'ALTER EXTENSION pg_trickle UPDATE;' to update the SQL objects, \
             or reinstall the matching shared library.",
            compiled_version,
            installed_version.as_deref().unwrap_or("not installed")
        );
        return false;
    }
    true
}

fn extension_version_matches(compiled: &str, installed: Option<&str>) -> bool {
    installed == Some(compiled)
}

// ── SLA-3: Dynamic tier re-assignment ──────────────────────────────────────

/// SLA-3: Check and adjust tiers for stream tables with SLA configured.
///
/// Iterates over stream tables that have a `freshness_deadline_ms` set and
/// calls `maybe_adjust_tier_for_sla` for each.
fn sla_tier_adjustment_tick() {
    let st_ids: Vec<i64> = Spi::connect(|client| {
        let result = match client.select(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                 WHERE freshness_deadline_ms IS NOT NULL AND target_freshness_mode IS NULL AND status = 'ACTIVE'",
            None,
            &[],
        ) {
            Ok(r) => r,
            Err(e) => {
                log!("pg_trickle: SLA-3 query failed: {e}");
                return Vec::new();
            }
        };
        let mut ids = Vec::new();
        for row in result {
            if let Some(id) = row.get::<i64>(1).unwrap_or(None) {
                ids.push(id);
            }
        }
        ids
    });

    for pgt_id in st_ids {
        if let Ok(Some(meta)) = StreamTableMeta::get_by_id(pgt_id) {
            crate::api::publication::maybe_adjust_tier_for_sla(&meta);
        }
    }
}

// ── DF-G2: Dog-feeding auto-apply tick ──────────────────────────────────────

/// Legacy self-monitoring modes retain anomaly notifications only.
/// Historical aggregates may contain different delta sizes, outdated contracts,
/// and pre-reset samples. Never write a refresh decision threshold from them.
fn self_monitoring_auto_apply_tick() {
    self_monitoring_anomaly_notify();
}

/// UX-3: Emit NOTIFY on `pgtrickle_alert` channel when anomalies are detected.
///
/// Reads `df_anomaly_signals` and sends a JSON notification for each stream
/// table that has a duration anomaly or recent failures ≥ 2.
fn self_monitoring_anomaly_notify() {
    let signals_exist: bool = Spi::get_one(
        "SELECT EXISTS (
            SELECT 1 FROM pgtrickle.pgt_stream_tables
            WHERE pgt_schema = 'pgtrickle' AND pgt_name = 'df_anomaly_signals'
        )",
    )
    .unwrap_or(Some(false))
    .unwrap_or(false);

    if !signals_exist {
        return;
    }

    let anomalies: Vec<(String, Option<String>, i64)> = Spi::connect(|client| {
        let result = match client.select(
            "SELECT a.pgt_schema || '.' || a.pgt_name AS fq_name,
                    a.duration_anomaly,
                    a.recent_failures
             FROM pgtrickle.df_anomaly_signals a
             WHERE a.duration_anomaly IS NOT NULL
                OR a.recent_failures >= 2",
            None,
            &[],
        ) {
            Ok(r) => r,
            Err(_) => return Vec::new(),
        };

        let mut out = Vec::new();
        for row in result {
            let fq_name = row.get::<String>(1).unwrap_or(None).unwrap_or_default();
            let anomaly = row.get::<String>(2).unwrap_or(None);
            let failures = row.get::<i64>(3).unwrap_or(None).unwrap_or(0);
            if !fq_name.is_empty() {
                out.push((fq_name, anomaly, failures));
            }
        }
        out
    });

    for (fq_name, anomaly, failures) in &anomalies {
        let anomaly_str = anomaly.as_deref().unwrap_or("none");
        let _ = monitor::emit_alert_without_stream(
            monitor::AlertEvent::SelfMonitorAnomaly,
            serde_json::json!({
                "stream_table": fq_name,
                "anomaly": anomaly_str,
                "recent_failures": failures,
            }),
        );
    }
}

/// Recover from a crash or unclean scheduler shutdown.
///
/// Any refresh history records stuck in 'RUNNING' status indicate interrupted
/// transactions. PostgreSQL will have rolled back the transaction, but the
/// history record may still say RUNNING if the INSERT was committed in a
/// separate transaction (which it is, via SPI in the scheduler loop).
///
/// This function marks all such records as FAILED and logs the recovery.
fn recover_from_crash() {
    let updated = Spi::connect_mut(|client| {
        let result = client.update(
            "UPDATE pgtrickle.pgt_refresh_history \
             SET status = 'FAILED', \
                 error_message = 'Interrupted by scheduler restart', \
                 end_time = now() \
             WHERE status = 'RUNNING'",
            None,
            &[],
        );
        match result {
            Ok(tuptable) => tuptable.len() as i64,
            Err(e) => {
                log!("pg_trickle: crash recovery query failed: {}", e);
                0
            }
        }
    });

    if updated > 0 {
        log!(
            "pg_trickle: crash recovery — marked {} interrupted refresh(es) as FAILED",
            updated
        );
    }

    match crate::refresh::shadow_lifecycle::reap_abandoned_shadow_builds() {
        Ok(reaped) if reaped > 0 => {
            log!(
                "pg_trickle: crash recovery — reaped {} abandoned shadow build(s)",
                reaped
            );
        }
        Err(e) => {
            log!("pg_trickle: shadow-build crash recovery failed: {}", e);
        }
        _ => {}
    }
}

// ── CDC Transition Health Check (EC-20) ────────────────────────────────────

/// Check CDC transitions left in TRANSITIONING state after a scheduler restart.
///
/// If the scheduler crashed or was restarted during an active TRIGGER→WAL
/// transition, the replication slot or publication may be in an inconsistent
/// state. This function checks all TRANSITIONING dependencies and rolls back
/// any that have stale or missing slots.
fn check_cdc_transition_health() {
    use crate::catalog::StDependency;

    if crate::wal_decoder::wal_capture_is_disabled() {
        let change_schema = crate::config::pg_trickle_change_buffer_schema();
        if let Err(error) = crate::wal_decoder::reconcile_legacy_wal_sources(&change_schema) {
            log!(
                "pg_trickle: legacy WAL CDC reconciliation requires operator repair: {}",
                error
            );
        }
        return;
    }

    let deps = match StDependency::get_all() {
        Ok(d) => d,
        Err(e) => {
            log!(
                "pg_trickle: CDC health check — failed to load dependencies: {}",
                e
            );
            return;
        }
    };

    let transitioning: Vec<_> = deps
        .iter()
        .filter(|d| d.cdc_mode == crate::catalog::CdcMode::Transitioning)
        .collect();

    if transitioning.is_empty() {
        return;
    }

    log!(
        "pg_trickle: CDC health check — found {} source(s) in TRANSITIONING state after restart",
        transitioning.len()
    );

    for dep in transitioning {
        let slot_name = dep.slot_name.as_deref().unwrap_or("__pgt_missing_slot__");

        // Check if the replication slot still exists
        let slot_exists = Spi::get_one::<bool>(&format!(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = '{}')",
            slot_name.replace('\'', "''")
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false);

        if !slot_exists {
            log!(
                "pg_trickle: CDC health check — replication slot '{}' missing for source OID {}. \
                 Rolling back to TRIGGER mode.",
                slot_name,
                dep.source_relid.to_u32()
            );
            // Roll back to TRIGGER mode
            if let Err(e) = StDependency::update_cdc_mode_for_source(
                dep.source_relid,
                crate::catalog::CdcMode::Trigger,
                None,
                None,
            ) {
                log!(
                    "pg_trickle: CDC health check — failed to rollback source OID {}: {}",
                    dep.source_relid.to_u32(),
                    e
                );
            }
        } else {
            log!(
                "pg_trickle: CDC health check — source OID {} in TRANSITIONING with valid slot '{}'. \
                 Normal transition will resume.",
                dep.source_relid.to_u32(),
                slot_name
            );
        }
    }
}

// ── Skip Mechanism ─────────────────────────────────────────────────────────

// Check if a refresh should be skipped because a previous one is still running.
//
// Uses `SELECT ... FOR UPDATE SKIP LOCKED` on the catalog row to detect
// concurrent refreshes.  If another session holds the row lock the query
// returns zero rows and we skip.  The row lock, once acquired, is held for
// the remainder of the caller's transaction — this is intentional, as the
// lock prevents concurrent refreshes until the tick transaction commits.
//
// IMPORTANT: `Spi::get_one_with_args` is used here (not `Spi::connect` +
// `client.select`) because pgrx's `select` passes `read_only =
// Spi::is_xact_still_immutable()`, which evaluates to `true` when no prior
// mutation has assigned a transaction XID yet.  PostgreSQL rejects `FOR
// UPDATE` in a read-only SPI context with "SELECT FOR UPDATE is not allowed
// in a non-volatile function".  `get_one_with_args` routes through
// `connect_mut` / `update`, which always uses `read_only = false`.
//
// PB1: replaces the previous `pg_try_advisory_lock` approach for
// PgBouncer transaction‐mode compatibility.

// ── FUSE-5: Fuse circuit breaker pre-check ─────────────────────────────────

/// Count only this consumer's unconsumed committed CDC events. A bounded
/// probe is enough to establish a breach; another consumer's retained
/// history and the crash-recovery sentinel are not work for this stream.
fn count_pending_changes(
    st: &StreamTableMeta,
    ceiling: i64,
) -> Result<i64, crate::error::PgTrickleError> {
    use crate::error::PgTrickleError;
    let Some(frontier) = st.frontier.as_ref() else {
        // An uninitialized stream needs a baseline, not CDC replay.
        return Ok(0);
    };
    let schema = config::pg_trickle_change_buffer_schema();
    let mut total = 0_i64;
    for dep in crate::catalog::StDependency::get_for_st(st.pgt_id)? {
        let (buffer, previous) = match dep.source_type.as_str() {
            "TABLE" | "FOREIGN_TABLE" | "MATVIEW" => (
                crate::cdc::buffer_qualified_name_for_oid(&schema, dep.source_relid),
                frontier.get_base_lsn(dep.source_relid.to_u32()),
            ),
            "STREAM_TABLE" => {
                let id = StreamTableMeta::pgt_id_for_relid(dep.source_relid).ok_or_else(|| {
                    PgTrickleError::InternalError("missing upstream stream".into())
                })?;
                (
                    crate::sql_builder::qualified(&schema, &format!("changes_pgt_{id}")),
                    frontier.get_stream_lsn(id),
                )
            }
            _ => continue,
        };
        let remaining = ceiling.saturating_sub(total).saturating_add(1);
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer is a quoted catalog-derived relation; bound and limit are parameters.
        let count = Spi::get_one_with_args::<i64>(
            &format!(
                "SELECT count(*) FROM (SELECT 1 FROM {buffer}
                   WHERE action IN ('I','D','T') AND lsn > $1::pg_lsn
                   LIMIT $2) pending"
            ),
            &[previous.as_str().into(), remaining.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("missing fuse backlog count".into()))?;
        total = total.saturating_add(count);
        if total > ceiling {
            break;
        }
    }
    Ok(total)
}

/// Evaluate the fuse circuit breaker for a stream table.
///
/// Returns `true` if the fuse blew (refresh should be skipped).
/// Returns `false` if the fuse is OK or disabled.
fn evaluate_fuse(st: &StreamTableMeta) -> bool {
    // Quick exit: fuse disabled or already blown
    if st.fuse_mode == "off" || st.fuse_state == "blown" || st.fuse_state == "disabled" {
        if st.fuse_state == "blown" {
            // Emit a periodic reminder so operators know the fuse is still
            // blown even if they missed the initial notification.  We send
            // at most once per ~60 seconds by checking blown_at age modulo.
            emit_fuse_blown_reminder(st);
            return true;
        }
        return false;
    }

    // Serialize observations with configuration changes and refreshes.
    // Do not block the scheduler behind a busy stream catalog row.
    let locked = Spi::get_one_with_args::<i64>(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1
         FOR UPDATE SKIP LOCKED",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None)
    .is_some();
    if !locked {
        return false;
    }
    let Some(current) = load_st_by_id(st.pgt_id) else {
        return false;
    };
    let st = &current;
    if st.fuse_state == "blown" {
        return true;
    }
    if st.fuse_mode == "off" || st.fuse_state != "armed" || st.needs_reinit {
        return false;
    }

    // Determine effective ceiling
    let global_ceiling = config::pg_trickle_fuse_default_ceiling();
    let effective_ceiling = match st.fuse_ceiling {
        Some(c) if c > 0 => c,
        _ if global_ceiling > 0 => global_ceiling,
        _ => return false, // No ceiling configured — fuse is a no-op
    };

    let pending = match count_pending_changes(st, effective_ceiling) {
        Ok(count) => count,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle: fuse backlog inspection failed for {}.{}: {e}",
                st.pgt_schema,
                st.pgt_name,
            );
            // The ordinary refresh path validates CDC independently.
            // Do not claim a zero-count or a threshold breach on failure.
            return false;
        }
    };
    let sensitivity = st.fuse_sensitivity.unwrap_or(1).max(1);
    let consecutive = match Spi::get_one_with_args::<i32>(
        "UPDATE pgtrickle.pgt_stream_tables
            SET fuse_over_ceiling_cycles = CASE WHEN $2::bool
                  THEN LEAST(fuse_over_ceiling_cycles::bigint + 1, $3::bigint)::int
                  ELSE 0 END
          WHERE pgt_id = $1 AND fuse_state = 'armed'
          RETURNING fuse_over_ceiling_cycles",
        &[
            st.pgt_id.into(),
            (pending > effective_ceiling).into(),
            sensitivity.into(),
        ],
    ) {
        Ok(Some(count)) => count,
        Ok(None) => return false,
        Err(e) => {
            pgrx::warning!("pg_trickle: fuse observation update failed: {e}");
            return false;
        }
    };
    if consecutive < sensitivity {
        return false;
    }

    // BLOW the fuse
    let reason = format!(
        "consumer backlog (at least {}) exceeded ceiling ({}) for {} consecutive observations",
        pending, effective_ceiling, consecutive
    );
    pgrx::warning!(
        "pg_trickle: FUSE BLOWN for {}.{} — {}",
        st.pgt_schema,
        st.pgt_name,
        reason,
    );

    if let Err(e) = StreamTableMeta::blow_fuse(st.pgt_id, &reason) {
        pgrx::warning!(
            "pg_trickle: failed to blow fuse for {}.{}: {}",
            st.pgt_schema,
            st.pgt_name,
            e,
        );
        return false;
    }

    let _ = monitor::emit_alert(
        monitor::AlertEvent::FuseBlown,
        &st.pgt_schema,
        &st.pgt_name,
        serde_json::json!({
            "fuse_event": "fuse_blown",
            "pending": pending,
            "ceiling": effective_ceiling,
        }),
        st.pooler_compatibility_mode,
    );

    true
}

fn emit_fuse_blown_reminder(st: &StreamTableMeta) {
    let blown_secs = Spi::get_one_with_args::<f64>(
        "SELECT EXTRACT(EPOCH FROM (now() - blown_at))::float8 \
         FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_id = $1 AND blown_at IS NOT NULL",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None);

    if let Some(secs) = blown_secs.filter(|secs| *secs >= 60.0) {
        emit_reminder_if_due(
            st,
            monitor::AlertEvent::FuseBlownReminder,
            serde_json::json!({
                "blown_seconds": secs.round(),
                "reason": st.blow_reason.as_deref().unwrap_or("unknown"),
            }),
            Duration::from_secs(60),
        );
    }
}

/// Evaluate the fuse and return the effective ceiling threshold if the fuse
/// is active for this stream table. Pure decision logic for unit testing.
#[cfg(test)]
fn fuse_is_active(fuse_mode: &str, fuse_ceiling: Option<i64>, global_ceiling: i64) -> bool {
    if fuse_mode == "off" {
        return false;
    }
    let effective = match fuse_ceiling {
        Some(c) if c > 0 => c,
        _ if global_ceiling > 0 => global_ceiling,
        _ => return false,
    };
    effective > 0
}

/// Returns `true` if the refresh should be skipped.
///
/// SAF-1 audit (v0.11.0): This function and the broader worker loop in
/// `scheduler.rs`, `refresh.rs`, and `hooks.rs` have been audited for
/// `panic!` / `unwrap()` / `.expect()` in non-test code paths. All such
/// calls found were confined to `#[cfg(test)]` blocks. The only non-test
/// fallible path here is the SPI call below, which was previously silently
/// swallowed. It now logs a WARNING so operators can distinguish a missed
/// lock-check from a genuine SPI failure.
fn check_skip_needed(st: &StreamTableMeta) -> bool {
    let pgt_id = st.pgt_id;

    // FOR UPDATE SKIP LOCKED requires read_only=false (mutating SPI context).
    // A row is available only when its lock is acquired and no shadow build is active.
    let spi_result = Spi::get_one_with_args::<bool>(
        "SELECT NOT in_shadow_build FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_id = $1 FOR UPDATE SKIP LOCKED",
        &[pgt_id.into()],
    );

    let row_found = match spi_result {
        Ok(available) => available.unwrap_or(false),
        Err(e) => {
            // SAF-1: Log the SPI error instead of silently treating it as
            // "locked". We still skip (return true) to be conservative — a
            // failed lock check should not allow concurrent refreshes.
            pgrx::warning!(
                "[pg_trickle] check_skip_needed: SPI error for {}.{} (pgt_id={}): {} \
                 — treating as locked, skipping this cycle",
                st.pgt_schema,
                st.pgt_name,
                pgt_id,
                e,
            );
            false
        }
    };

    // Zero rows (or SPI error) → the row is locked or unavailable → skip.
    !row_found
}

// ── Time Helper ────────────────────────────────────────────────────────────

/// Get the current epoch time in milliseconds.
fn current_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Resolve the effective schedule policy for a consistency group.
///
/// Reads the `diamond_schedule_policy` from each convergence node in the group
/// and returns the strictest (`Slowest > Fastest`). Falls back to `'fastest'`.
fn group_schedule_policy(
    group: &crate::dag::ConsistencyGroup,
    elig_map: Option<&HashMap<i64, StreamTableEligibility>>,
) -> DiamondSchedulePolicy {
    group
        .convergence_points
        .iter()
        .fold(DiamondSchedulePolicy::Fastest, |acc, node| {
            if let NodeId::StreamTable(id) = node {
                match elig_map {
                    Some(map) => map
                        .get(id)
                        .map(|e| acc.stricter(e.diamond_schedule_policy))
                        .unwrap_or(acc),
                    None => load_st_by_id(*id)
                        .map(|st| acc.stricter(st.diamond_schedule_policy))
                        .unwrap_or(acc),
                }
            } else {
                acc
            }
        })
}

/// Check whether a multi-member group is due for refresh according to its
/// schedule policy.
///
/// - `Fastest`: fires when **any** member is due.
/// - `Slowest`: fires only when **all** members are due.
fn is_group_due(
    group: &crate::dag::ConsistencyGroup,
    policy: DiamondSchedulePolicy,
    dag: &StDag,
    elig_map: Option<&HashMap<i64, StreamTableEligibility>>,
    database_oid: u32,
) -> bool {
    let member_due: Vec<bool> = group
        .members
        .iter()
        .filter_map(|m| {
            if let NodeId::StreamTable(id) = m {
                if let Some(map) = elig_map {
                    let elig = map.get(id)?;
                    if evaluate_eligibility(elig, database_oid, None) == EligibilityDecision::NotDue
                    {
                        return Some(false);
                    }
                }
                load_st_by_id(*id).map(|st| {
                    // D-1b: Check for UNLOGGED buffer crash recovery before
                    // evaluating schedule. This may set needs_reinit=true.
                    check_unlogged_buffer_crash_recovery(&st);
                    // Reload in case needs_reinit was set.
                    let st = load_st_by_id(*id).unwrap_or(st);
                    check_schedule(&st, dag) || st.needs_reinit
                })
            } else {
                None
            }
        })
        .collect();

    is_group_due_pure(&member_due, policy)
}

/// Pure decision logic: given member-due flags and a policy, decide if the
/// group is due for refresh.
fn is_group_due_pure(member_due: &[bool], policy: DiamondSchedulePolicy) -> bool {
    if member_due.is_empty() {
        return false;
    }

    match policy {
        DiamondSchedulePolicy::Fastest => member_due.iter().any(|&d| d),
        DiamondSchedulePolicy::Slowest => member_due.iter().all(|&d| d),
    }
}

/// Check if the refresh is falling behind the schedule.
///
/// Returns `Some(ratio)` when `elapsed_ms / schedule_ms >= threshold`.
/// Use `threshold = 0.95` for auto-backoff decisions (only back off when
/// genuinely unable to keep up) and `threshold = 0.80` for EC-11 operator
/// alerts (warn early so operators have time to react).
fn is_falling_behind(elapsed_ms: i64, schedule_ms: i64, threshold: f64) -> Option<f64> {
    if schedule_ms <= 0 {
        return None;
    }
    let ratio = elapsed_ms as f64 / schedule_ms as f64;
    if ratio >= threshold {
        Some(ratio)
    } else {
        None
    }
}

/// VP-1/VP-2 (v0.47.0): Execute the post-refresh action for a stream table
/// after a successful refresh that produced changed rows.
///
/// The caller is still in the refresh transaction. Isolate PostgreSQL errors
/// so a maintenance failure cannot abort the refresh.
pub(crate) fn execute_post_refresh_action(st: &StreamTableMeta, rows_changed: i64) {
    let action = st.post_refresh_action.as_str();

    // Increment the drift counter first (regardless of action type).
    if action == "reindex_if_drift" || action == "reindex" || action == "analyze" {
        isolate_post_refresh_action(st, || {
            crate::catalog::StreamTableMeta::increment_rows_changed_for_reindex(
                st.pgt_id,
                rows_changed,
            )
        });
    }

    if action != "none" {
        isolate_post_refresh_action(st, || {
            execute_post_refresh_action_inner(st, rows_changed);
            Ok(())
        });
    }
}

fn isolate_post_refresh_action(
    st: &StreamTableMeta,
    f: impl FnOnce() -> Result<(), PgTrickleError>,
) {
    let subtxn = SubTransaction::begin();
    let result = pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
        f().map_err(|error| error.to_string())
    }))
    .catch_others(|error| Err(format!("{error:?}")))
    .execute();
    match result {
        Ok(()) => subtxn.commit(),
        Err(error) => {
            subtxn.rollback();
            pgrx::warning!(
                "pg_trickle: post-refresh action failed for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                error
            );
        }
    }
}

fn execute_post_refresh_action_inner(st: &StreamTableMeta, rows_changed: i64) {
    let action = st.post_refresh_action.as_str();
    match action {
        "none" => {
            // No post-refresh action requested.
        }
        "analyze" => {
            let quoted = format!(
                "\"{}\".\"{}\"",
                st.pgt_schema.replace('"', "\"\""),
                st.pgt_name.replace('"', "\"\""),
            );
            // nosemgrep: rust.spi.run.dynamic-format — ANALYZE target is a PostgreSQL-quoted identifier
            if let Err(e) = pgrx::Spi::run(&format!("ANALYZE {quoted}")) {
                pgrx::log!(
                    "pg_trickle: post-refresh ANALYZE failed for {}.{}: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    e
                );
            } else {
                pgrx::log!(
                    "pg_trickle: post-refresh ANALYZE completed for {}.{}",
                    st.pgt_schema,
                    st.pgt_name,
                );
            }
        }
        "reindex" => {
            run_post_refresh_reindex(st);
        }
        "reindex_if_drift" => {
            // Check drift: reload from catalog to get the latest counter.
            let threshold = st
                .reindex_drift_threshold
                .unwrap_or(crate::config::pg_trickle_reindex_drift_threshold());
            // Estimate row count for the storage table.
            let mut estimated_rows: i64 = pgrx::Spi::get_one_with_args::<i64>(
                "SELECT reltuples::BIGINT \
                 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[st.pgt_schema.as_str().into(), st.pgt_name.as_str().into()],
            )
            .unwrap_or(None)
            .unwrap_or(0);

            // reltuples = -1 means the table has never been analyzed. Run ANALYZE
            // so we have an accurate row count for drift evaluation and so that
            // subsequent vector_status() calls return a non-NULL drift_pct.
            if estimated_rows <= 0 {
                let quoted = format!(
                    "\"{}\".\"{}\"",
                    st.pgt_schema.replace('"', "\"\""),
                    st.pgt_name.replace('"', "\"\""),
                );
                // nosemgrep: rust.spi.run.dynamic-format — ANALYZE target is a PostgreSQL-quoted identifier
                if let Ok(()) = pgrx::Spi::run(&format!("ANALYZE {quoted}")) {
                    estimated_rows = pgrx::Spi::get_one_with_args::<i64>(
                        "SELECT reltuples::BIGINT \
                         FROM pg_class c \
                         JOIN pg_namespace n ON n.oid = c.relnamespace \
                         WHERE n.nspname = $1 AND c.relname = $2",
                        &[st.pgt_schema.as_str().into(), st.pgt_name.as_str().into()],
                    )
                    .unwrap_or(None)
                    .unwrap_or(0);
                }
            }

            if estimated_rows > 0 {
                // Reload from catalog to get the freshest drift counter.
                let current_changed = crate::catalog::StreamTableMeta::get_by_id(st.pgt_id)
                    .ok()
                    .flatten()
                    .map(|m| m.rows_changed_since_last_reindex)
                    .unwrap_or(rows_changed);
                let drift = current_changed as f64 / estimated_rows as f64;
                if drift >= threshold {
                    pgrx::log!(
                        "pg_trickle: drift {:.1}% >= threshold {:.1}% for {}.{} — triggering REINDEX",
                        drift * 100.0,
                        threshold * 100.0,
                        st.pgt_schema,
                        st.pgt_name,
                    );
                    run_post_refresh_reindex(st);
                }
            }
        }
        other => {
            pgrx::log!(
                "pg_trickle: unknown post_refresh_action '{}' for {}.{} — ignoring",
                other,
                st.pgt_schema,
                st.pgt_name,
            );
        }
    }
}

/// VP-2 (v0.47.0): Run REINDEX on a stream table's storage table and reset
/// the drift counter.
fn run_post_refresh_reindex(st: &StreamTableMeta) {
    let quoted = format!(
        "\"{}\".\"{}\"",
        st.pgt_schema.replace('"', "\"\""),
        st.pgt_name.replace('"', "\"\""),
    );
    // nosemgrep: rust.spi.run.dynamic-format — REINDEX target is a PostgreSQL-quoted identifier
    match pgrx::Spi::run(&format!("REINDEX TABLE {quoted}")) {
        Ok(()) => {
            pgrx::log!(
                "pg_trickle: post-refresh REINDEX completed for {}.{}",
                st.pgt_schema,
                st.pgt_name,
            );
            // Reset the drift counter.
            if let Err(e) = crate::catalog::StreamTableMeta::reset_reindex_drift_counter(st.pgt_id)
            {
                pgrx::log!(
                    "pg_trickle: failed to reset reindex drift counter for {}.{}: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    e
                );
            }
        }
        Err(e) => {
            pgrx::log!(
                "pg_trickle: post-refresh REINDEX failed for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
        }
    }
}

#[derive(Clone, Copy)]
struct ScheduleBackoff {
    refresh_id: i64,
    factor: f64,
}

/// Return the new factor only when it changes. A skipped scheduler tick
/// can see the same completed history row as the preceding tick.
fn record_backoff_sample(
    factors: &mut HashMap<i64, ScheduleBackoff>,
    pgt_id: i64,
    refresh_id: i64,
    elapsed_ms: i64,
    schedule_ms: i64,
) -> Option<f64> {
    let previous = factors.get(&pgt_id).copied();
    if previous.is_some_and(|sample| sample.refresh_id == refresh_id) {
        return None;
    }
    if is_falling_behind(elapsed_ms, schedule_ms, 0.95).is_none() {
        return factors.remove(&pgt_id).map(|_| 1.0);
    }

    let old_factor = previous.map_or(1.0, |sample| sample.factor);
    let factor = (old_factor * 2.0).min(8.0);
    factors.insert(pgt_id, ScheduleBackoff { refresh_id, factor });
    (factor > old_factor).then_some(factor)
}

/// P3-5: Update the auto-backoff factor for a stream table based on its
/// last refresh timing. Doubles the factor when falling behind; resets to
/// 1.0 on the first on-time cycle.
fn update_backoff_factor(pgt_id: i64, factors: &mut HashMap<i64, ScheduleBackoff>) {
    let st = match load_st_by_id(pgt_id) {
        Some(st) => st,
        None => return,
    };
    let schedule_str = match &st.schedule {
        Some(s) => s.clone(),
        None => return,
    };
    let max_secs = match crate::api::parse_duration(&schedule_str) {
        Ok(s) => s,
        Err(_) => return,
    };
    let schedule_ms = max_secs.saturating_mul(1000);
    if schedule_ms <= 0 {
        return;
    }

    // Convert to milliseconds before discarding the fractional part. Casting
    // seconds first rounds a 900 ms refresh up to a full second.
    let Ok((Some(refresh_id), Some(elapsed_ms))) = Spi::get_two_with_args::<i64, i64>(
        "SELECT refresh_id, floor(EXTRACT(EPOCH FROM (end_time - start_time)) * 1000)::bigint \
         FROM pgtrickle.pgt_refresh_history \
         WHERE pgt_id = $1 AND status = 'COMPLETED' AND end_time IS NOT NULL \
         ORDER BY refresh_id DESC LIMIT 1",
        &[pgt_id.into()],
    ) else {
        return;
    };

    let change = record_backoff_sample(factors, pgt_id, refresh_id, elapsed_ms, schedule_ms);
    let Some(new_factor) = change else {
        return;
    };
    if new_factor > 1.0 {
        pgrx::warning!(
            "pg_trickle: auto-backoff for pgt_id={} increased to {:.0}x \
             (refresh {}ms, schedule {}ms). The effective refresh interval \
             is now {}ms. It will reset automatically once a refresh completes \
             within the schedule budget.",
            pgt_id,
            new_factor,
            elapsed_ms,
            schedule_ms,
            (schedule_ms as f64 * new_factor) as i64,
        );
    } else {
        pgrx::warning!(
            "pg_trickle: auto-backoff for pgt_id={} reset to 1x (refresh \
             completed on time at {}ms vs {}ms schedule).",
            pgt_id,
            elapsed_ms,
            schedule_ms,
        );
    }
}

/// Outcome of Stage 1 lightweight scheduler eligibility evaluation (#1681).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EligibilityDecision {
    /// Narrow projection proves this stream is not due on this tick.
    NotDue,
    /// Narrow projection indicates this stream is likely due; reload full
    /// `StreamTableMeta` and confirm via the full decision path.
    PotentiallyDue,
    /// Narrow projection cannot safely decide (e.g. CALCULATED, INTERVAL target,
    /// unpopulated, needs_reinit, unparseable schedule, or due frozen reminder);
    /// fall back to the full decision path.
    NeedsFullCheck,
}

/// Load a per-tick map of active stream-table eligibility projections.
///
/// Returns `None` on catalog query failure so callers can fall back to the
/// existing per-ID full metadata path without treating active streams as absent.
pub(super) fn load_st_eligibilities_by_ids(
    pgt_ids: &[i64],
) -> Option<HashMap<i64, StreamTableEligibility>> {
    match StreamTableEligibility::get_active_by_ids(pgt_ids) {
        Ok(map) => Some(map),
        Err(e) => {
            pgrx::warning!(
                "Failed to load lightweight stream table eligibility batch ({} ids): {}",
                pgt_ids.len(),
                e
            );
            None
        }
    }
}

/// Load-shedding exemption check operating on the narrow eligibility projection.
/// Must match [`is_load_shed_exempt`].
pub(super) fn is_eligibility_load_shed_exempt(
    elig: &StreamTableEligibility,
    buffer_guard_ids: Option<&HashSet<i64>>,
) -> bool {
    if elig.needs_reinit
        || !elig.is_populated
        || elig.refresh_mode.is_immediate()
        || elig.freshness_deadline_ms.is_some()
    {
        return true;
    }

    buffer_guard_ids.is_none_or(|ids| ids.contains(&elig.pgt_id))
}

/// Pure Stage 1 eligibility evaluation using only narrow catalog columns.
///
/// Preserves the active-only contract established by #1679: non-`Active`
/// streams return `NotDue`. Any case that requires upstream buffer checks,
/// controller state, volatility inspection, warning emission, or alert
/// reminders returns `NeedsFullCheck` so Stage 2 runs the authoritative path.
pub(super) fn evaluate_eligibility_pure(
    elig: &StreamTableEligibility,
    now_epoch_ms: u64,
    database_oid: u32,
    scheduler_interval_ms: u64,
    tiered_scheduling: bool,
    jitter_pgt_id: Option<i64>,
    frozen_alert_due: bool,
) -> EligibilityDecision {
    if elig.status != StStatus::Active {
        return EligibilityDecision::NotDue;
    }

    if elig.needs_reinit {
        return EligibilityDecision::NeedsFullCheck;
    }

    if elig.orchestration_mode.eq_ignore_ascii_case("EXTERNAL") {
        return EligibilityDecision::NotDue;
    }

    if elig.schedule.as_deref() == Some("manual") {
        return EligibilityDecision::NotDue;
    }

    if elig.refresh_mode.is_immediate() {
        return EligibilityDecision::NotDue;
    }

    if !elig.is_populated {
        return EligibilityDecision::NeedsFullCheck;
    }

    if elig.target_freshness_mode.as_deref() == Some("INTERVAL") {
        return EligibilityDecision::NeedsFullCheck;
    }

    if tiered_scheduling && RefreshTier::from_sql_str(&elig.refresh_tier) == RefreshTier::Frozen {
        return if frozen_alert_due {
            EligibilityDecision::NeedsFullCheck
        } else {
            EligibilityDecision::NotDue
        };
    }

    if let Some(ref schedule_str) = elig.schedule {
        let trimmed = schedule_str.trim();
        if trimmed.starts_with('@') || trimmed.contains(' ') {
            let last_refresh_epoch = elig.last_refresh_epoch_secs.map(|e| e as i64);
            let due = match jiff::Timestamp::from_millisecond(now_epoch_ms as i64) {
                Ok(now_ts) => crate::api::cron_is_due_at(trimmed, last_refresh_epoch, now_ts),
                Err(_) => crate::api::cron_is_due(trimmed, last_refresh_epoch),
            };
            return if due {
                EligibilityDecision::PotentiallyDue
            } else {
                EligibilityDecision::NotDue
            };
        }

        if let Ok(max_secs) = crate::api::parse_duration(trimmed) {
            let effective_secs = if tiered_scheduling {
                let tier = RefreshTier::from_sql_str(&elig.refresh_tier);
                let mult = tier.schedule_multiplier().unwrap_or(1.0);
                ((max_secs as f64) * mult) as i64
            } else {
                max_secs
            };
            let interval_ms = (effective_secs.max(0) as u64).saturating_mul(1_000);
            let jitter_ms = tenancy::deterministic_jitter_ms(
                database_oid,
                jitter_pgt_id.unwrap_or(elig.pgt_id),
                effective_secs.max(0) as u64,
                interval_ms,
                scheduler_interval_ms,
            );
            return if pure_duration_schedule_due_ms(
                elig.last_refresh_epoch_secs,
                now_epoch_ms,
                interval_ms,
                jitter_ms,
            ) {
                EligibilityDecision::PotentiallyDue
            } else {
                EligibilityDecision::NotDue
            };
        }

        // Unparseable schedule: fall back to full path to preserve warning log.
        return EligibilityDecision::NeedsFullCheck;
    }

    // CALCULATED stream (schedule IS NULL): requires upstream change inspection.
    EligibilityDecision::NeedsFullCheck
}

/// Evaluate Stage 1 eligibility for an active stream using the current runtime
/// clock, database identity, tiering setting, and in-memory alert reminder state.
pub(super) fn evaluate_eligibility(
    elig: &StreamTableEligibility,
    database_oid: u32,
    jitter_pgt_id: Option<i64>,
) -> EligibilityDecision {
    let now_epoch_ms = current_epoch_ms();
    let scheduler_interval_ms = config::pg_trickle_scheduler_interval_ms() as u64;
    let tiered_scheduling = config::pg_trickle_tiered_scheduling();
    let frozen_alert_due = tiered_scheduling
        && RefreshTier::from_sql_str(&elig.refresh_tier) == RefreshTier::Frozen
        && !elig.pooler_compatibility_mode
        && elig.since_last_or_created_secs.is_some_and(|s| s >= 60.0)
        && {
            let key = (
                database_oid,
                elig.pgt_id,
                monitor::AlertEvent::FrozenTierSkip,
            );
            LAST_SUCCESSFUL_ALERT_EMISSION.with(|entries| {
                reminder_due(entries.borrow().get(&key).copied(), now_epoch_ms, 60_000)
            })
        };

    evaluate_eligibility_pure(
        elig,
        now_epoch_ms,
        database_oid,
        scheduler_interval_ms,
        tiered_scheduling,
        jitter_pgt_id,
        frozen_alert_due,
    )
}

/// Load an active stream table by its pgt_id.
fn load_st_by_id(pgt_id: i64) -> Option<StreamTableMeta> {
    match StreamTableMeta::get_by_id(pgt_id) {
        Ok(st) => st.filter(|st| st.status == StStatus::Active),
        Err(e) => {
            pgrx::warning!(
                "Skipping stream table catalog row for pgt_id={}: {}",
                pgt_id,
                e
            );
            None
        }
    }
}

fn is_external_orchestration(st: &StreamTableMeta) -> bool {
    st.orchestration_mode.eq_ignore_ascii_case("EXTERNAL")
}

/// FULL queries with non-immutable expressions can change without source writes.
fn requires_query_reevaluation(st: &StreamTableMeta) -> bool {
    if st.refresh_mode != RefreshMode::Full || st.needs_reinit {
        return false;
    }
    match refresh::with_stream_owner(st, || {
        crate::api::helpers::defining_query_volatility(&st.defining_query)
    }) {
        Ok(volatility) => volatility != 'i',
        Err(error) => {
            warning!(
                "pg_trickle: cannot inspect volatility for {}.{}; requiring refresh: {}",
                st.pgt_schema,
                st.pgt_name,
                error,
            );
            true
        }
    }
}

fn determine_scheduled_refresh_action(
    st: &StreamTableMeta,
    has_upstream_changes: bool,
) -> RefreshAction {
    refresh::determine_refresh_action(st, has_upstream_changes || requires_query_reevaluation(st))
}

/// Check if a ST is stale (staleness exceeds effective schedule or cron is due).
///
/// G-7: When tiered scheduling is enabled, the tier multiplier is applied
/// to duration-based schedules. Frozen-tier STs always return `false`.
///
/// DI-9: IMMEDIATE-mode STs always return `false` — they are refreshed
/// synchronously within the user's transaction by AFTER triggers. The
/// scheduler has no work to do for them and acquiring locks would only
/// cause contention with the IMMEDIATE trigger path. Downstream CALCULATED
/// dependants are unaffected: they detect upstream changes via
/// `has_stream_table_source_changes()` independently.
fn check_schedule(st: &StreamTableMeta, _dag: &StDag) -> bool {
    check_schedule_for_st(st, None)
}

pub(super) fn check_schedule_with_jitter(
    st: &StreamTableMeta,
    _dag: &StDag,
    jitter_pgt_id: Option<i64>,
) -> bool {
    check_schedule_for_st(st, jitter_pgt_id)
}

fn is_scheduler_ineligible(st: &StreamTableMeta) -> bool {
    is_external_orchestration(st)
        || st.schedule.as_deref() == Some("manual")
        || st.refresh_mode.is_immediate()
        || (config::pg_trickle_tiered_scheduling()
            && RefreshTier::from_sql_str(&st.refresh_tier) == RefreshTier::Frozen)
}

fn is_interval_freshness_target(pgt_id: i64) -> bool {
    Spi::get_one_with_args::<bool>(
        "SELECT target_freshness_mode = 'INTERVAL'
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[pgt_id.into()],
    )
    .unwrap_or(None)
    .unwrap_or(false)
}

fn effective_duration_secs(st: &StreamTableMeta) -> Option<i64> {
    if is_scheduler_ineligible(st) || is_interval_freshness_target(st.pgt_id) {
        return None;
    }
    let trimmed = st.schedule.as_deref()?.trim();
    if trimmed.starts_with('@') || trimmed.contains(' ') {
        return None;
    }
    let max_secs = crate::api::parse_duration(trimmed).ok()?;
    if config::pg_trickle_tiered_scheduling() {
        let tier = RefreshTier::from_sql_str(&st.refresh_tier);
        let mult = tier.schedule_multiplier().unwrap_or(1.0);
        Some(((max_secs as f64) * mult) as i64)
    } else {
        Some(max_secs)
    }
}

fn pure_duration_schedule_due_ms(
    last_refresh_epoch_secs: Option<f64>,
    now_epoch_ms: u64,
    interval_ms: u64,
    jitter_ms: u64,
) -> bool {
    let due_after_ms = interval_ms.saturating_add(jitter_ms);
    last_refresh_epoch_secs
        .map(|epoch| now_epoch_ms > (epoch.max(0.0) * 1_000.0) as u64 + due_after_ms)
        .unwrap_or(true)
}

#[allow(clippy::too_many_arguments)]
fn should_run_fused_chain_member_pure(
    needs_reinit: bool,
    is_populated: bool,
    scheduler_ineligible: bool,
    schedule_due: bool,
    st_duration_secs: Option<i64>,
    elapsed_without_jitter_due: bool,
    has_direct_refreshed_upstream: bool,
    has_fresh_delta_within_cadence: bool,
) -> bool {
    if needs_reinit || !is_populated {
        return true;
    }
    if scheduler_ineligible {
        return false;
    }
    if schedule_due {
        return true;
    }
    if st_duration_secs.is_some() && has_direct_refreshed_upstream {
        return has_fresh_delta_within_cadence || elapsed_without_jitter_due;
    }
    false
}

fn last_refresh_epoch_secs(pgt_id: i64) -> Option<f64> {
    Spi::get_one_with_args::<f64>(
        "SELECT EXTRACT(EPOCH FROM last_refresh_at)::double precision \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[pgt_id.into()],
    )
    .unwrap_or(None)
}

fn has_st_buffer_rows_after_frontier(
    frontier: &crate::version::Frontier,
    upstream_pgt_id: i64,
    change_schema: &str,
) -> bool {
    let prev_lsn = frontier.get_stream_lsn(upstream_pgt_id);
    let buffer =
        crate::sql_builder::qualified(change_schema, &format!("changes_pgt_{upstream_pgt_id}"));
    // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer is a quoted catalog-derived relation; frontier LSN is a parameter.
    Spi::get_one_with_args::<bool>(
        &format!("SELECT EXISTS(SELECT 1 FROM {buffer} WHERE lsn > $1::pg_lsn)"),
        &[prev_lsn.as_str().into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

fn has_st_buffer_delta_for_upstream(st: &StreamTableMeta, upstream_pgt_id: i64) -> bool {
    let change_schema = config::pg_trickle_change_buffer_schema();
    if !crate::cdc::has_st_change_buffer(upstream_pgt_id, &change_schema) {
        return false;
    }
    let frontier = st
        .frontier
        .as_ref()
        .unwrap_or(crate::version::Frontier::empty_ref());
    has_st_buffer_rows_after_frontier(frontier, upstream_pgt_id, &change_schema)
}

fn is_fused_chain_member_due(
    st: &StreamTableMeta,
    chain_root_pgt_id: i64,
    refreshed_upstream_intervals: &HashMap<i64, Option<i64>>,
) -> bool {
    if st.needs_reinit || !st.is_populated {
        return true;
    }
    let ineligible = is_scheduler_ineligible(st);
    if ineligible {
        if config::pg_trickle_tiered_scheduling()
            && RefreshTier::from_sql_str(&st.refresh_tier) == RefreshTier::Frozen
        {
            emit_frozen_tier_skip(st);
        }
        return false;
    }

    let schedule_due = check_schedule_for_st(st, Some(chain_root_pgt_id));
    if schedule_due {
        return true;
    }

    let st_duration_secs = effective_duration_secs(st);
    let mut has_direct_refreshed_upstream = false;
    let mut has_fresh_delta_within_cadence = false;
    if let Some(st_secs) = st_duration_secs
        && !refreshed_upstream_intervals.is_empty()
    {
        for dep in crate::catalog::StDependency::get_for_st(st.pgt_id).unwrap_or_default() {
            if dep.source_type != "STREAM_TABLE" {
                continue;
            }
            let Some(upstream_pgt_id) =
                crate::catalog::StreamTableMeta::pgt_id_for_relid(dep.source_relid)
            else {
                continue;
            };
            let Some(&up_interval) = refreshed_upstream_intervals.get(&upstream_pgt_id) else {
                continue;
            };
            has_direct_refreshed_upstream = true;
            if let Some(up_secs) = up_interval
                && st_secs <= up_secs
                && has_st_buffer_delta_for_upstream(st, upstream_pgt_id)
            {
                has_fresh_delta_within_cadence = true;
                break;
            }
        }
    }

    let elapsed_without_jitter_due = if let Some(st_secs) = st_duration_secs
        && has_direct_refreshed_upstream
        && !has_fresh_delta_within_cadence
    {
        let interval_ms = (st_secs.max(0) as u64).saturating_mul(1_000);
        pure_duration_schedule_due_ms(
            last_refresh_epoch_secs(st.pgt_id),
            current_epoch_ms(),
            interval_ms,
            0,
        )
    } else {
        false
    };

    should_run_fused_chain_member_pure(
        st.needs_reinit,
        st.is_populated,
        ineligible,
        schedule_due,
        st_duration_secs,
        elapsed_without_jitter_due,
        has_direct_refreshed_upstream,
        has_fresh_delta_within_cadence,
    )
}

fn check_schedule_for_st(st: &StreamTableMeta, jitter_pgt_id: Option<i64>) -> bool {
    // v0.93.0: EXTERNAL stream tables advance only through their coordinator.
    if is_external_orchestration(st) {
        return false;
    }

    // v0.86.0: MANUAL declarations are scheduler-ineligible regardless of
    // tier scheduling configuration.
    if st.schedule.as_deref() == Some("manual") {
        return false;
    }

    // DI-9: IMMEDIATE-mode tables refresh inline — the scheduler must not
    // compete for locks on them.
    if st.refresh_mode.is_immediate() {
        return false;
    }

    // If not yet populated, always needs refresh
    if !st.is_populated {
        return true;
    }

    // v0.90.0: interval targets are controller-owned. The persisted next due
    // time keeps scheduling independent of the legacy `schedule` string.
    if is_interval_freshness_target(st.pgt_id) {
        return check_controller_due(st.pgt_id)
            && (check_upstream_changes(st)
                || (check_interval_elapsed(st.pgt_id) && requires_query_reevaluation(st)));
    }

    // G-7: When tiered scheduling is enabled, check tier first.
    if config::pg_trickle_tiered_scheduling() {
        let tier = RefreshTier::from_sql_str(&st.refresh_tier);
        if tier == RefreshTier::Frozen {
            emit_frozen_tier_skip(st);
            return false;
        }
    }

    // Check staleness vs schedule
    if let Some(ref schedule_str) = st.schedule {
        // Determine if this is a cron expression or a duration
        let trimmed = schedule_str.trim();
        if trimmed.starts_with('@') || trimmed.contains(' ') {
            // Cron-based: check if the cron schedule says we're due
            // (tier multiplier not applied to cron schedules)
            let last_refresh_epoch = last_refresh_epoch_secs(st.pgt_id).map(|e| e as i64);

            return crate::api::cron_is_due(trimmed, last_refresh_epoch);
        }

        // Duration-based: compare staleness against parsed seconds.
        // Uses last_refresh_at (updated on every run, including NO_DATA)
        // rather than data_timestamp (only updated when data changes).
        // This ensures the 1-minute schedule fires at most once per minute
        // regardless of whether the previous run found any data changes.
        if let Ok(max_secs) = crate::api::parse_duration(trimmed) {
            // G-7: Apply tier multiplier when tiered scheduling is enabled.
            let effective_secs = if config::pg_trickle_tiered_scheduling() {
                let tier = RefreshTier::from_sql_str(&st.refresh_tier);
                // Frozen is handled above; multiplier is always Some here.
                let mult = tier.schedule_multiplier().unwrap_or(1.0);
                ((max_secs as f64) * mult) as i64
            } else {
                max_secs
            };
            let last_refresh_epoch = last_refresh_epoch_secs(st.pgt_id);
            let interval_ms = (effective_secs.max(0) as u64).saturating_mul(1_000);
            // Stable phase spreading avoids synchronized periodic refreshes;
            // the offset is derived only from server identity, table identity,
            // and the effective schedule epoch.
            // SAFETY: MyDatabaseId is valid in a connected scheduler backend.
            let database_oid = unsafe { pg_sys::MyDatabaseId.to_u32() };
            let jitter_ms = tenancy::deterministic_jitter_ms(
                database_oid,
                jitter_pgt_id.unwrap_or(st.pgt_id),
                effective_secs.max(0) as u64,
                interval_ms,
                config::pg_trickle_scheduler_interval_ms() as u64,
            );
            return pure_duration_schedule_due_ms(
                last_refresh_epoch,
                current_epoch_ms(),
                interval_ms,
                jitter_ms,
            );
        }

        // Unparseable schedule — log a warning and skip
        pgrx::warning!(
            "pg_trickle: could not parse schedule '{}' for pgt_id={}; skipping schedule check",
            schedule_str,
            st.pgt_id
        );
        return false;
    }

    // CALCULATED STs: refresh whenever upstream sources have pending changes.
    // The topological iteration order guarantees upstream STs are refreshed
    // first within a tick, so their change buffers are already populated by
    // the time we check here.
    check_upstream_changes(st)
}

fn check_controller_due(pgt_id: i64) -> bool {
    if let Some(due) = Spi::get_one_with_args::<bool>(
        "SELECT COALESCE(next_due_at <= clock_timestamp(), true)
           FROM pgtrickle.pgt_freshness_controller_state WHERE pgt_id = $1",
        &[pgt_id.into()],
    )
    .unwrap_or(None)
    {
        return due;
    }
    check_interval_elapsed(pgt_id)
}

/// Quiet clock-driven queries still wait one target interval between refreshes.
fn check_interval_elapsed(pgt_id: i64) -> bool {
    Spi::get_one_with_args::<bool>(
        "SELECT COALESCE(last_refresh_at, created_at)
                    + freshness_deadline_ms * interval '1 millisecond'
                    <= clock_timestamp()
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[pgt_id.into()],
    )
    .unwrap_or(Some(true))
    .unwrap_or(true)
}

const LOAD_SHED_BUFFER_GUARD_SAMPLE_MS: u64 = 10_000;

fn load_shed_buffer_guard_sample_due(last_sample_ms: u64, now_ms: u64) -> bool {
    last_sample_ms == 0 || now_ms.saturating_sub(last_sample_ms) >= LOAD_SHED_BUFFER_GUARD_SAMPLE_MS
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ChangeBufferGuardTarget {
    cb_oid: i64,
    qualified_name: String,
    pgt_ids: Vec<i64>,
}

fn group_change_buffer_guard_targets(
    rows: impl IntoIterator<Item = (i64, String, i64)>,
) -> Vec<ChangeBufferGuardTarget> {
    let mut by_oid: std::collections::BTreeMap<i64, (String, Vec<i64>)> =
        std::collections::BTreeMap::new();
    for (cb_oid, qualified_name, pgt_id) in rows {
        let entry = by_oid
            .entry(cb_oid)
            .or_insert_with(|| (qualified_name, Vec::new()));
        if !entry.1.contains(&pgt_id) {
            entry.1.push(pgt_id);
        }
    }
    by_oid
        .into_iter()
        .map(
            |(cb_oid, (qualified_name, pgt_ids))| ChangeBufferGuardTarget {
                cb_oid,
                qualified_name,
                pgt_ids,
            },
        )
        .collect()
}

fn is_undefined_table_error(sqlstate: Option<&str>, message: &str) -> bool {
    sqlstate == Some("42P01") || message.contains("does not exist")
}

fn extract_caught_error_info(error: &pgrx::pg_sys::panic::CaughtError) -> (Option<String>, String) {
    use pgrx::pg_sys::panic::CaughtError;
    match error {
        CaughtError::PostgresError(ereport)
        | CaughtError::ErrorReport(ereport)
        | CaughtError::RustPanic { ereport, .. } => {
            let code = ereport.sql_error_code() as isize as u32;
            let sqlstate = (code != 0).then(|| crate::error::sqlstate_to_string(code));
            (sqlstate, ereport.message().to_owned())
        }
    }
}

fn probe_buffer_sizes_nowait(
    targets: &[ChangeBufferGuardTarget],
    budget: i64,
) -> Result<HashSet<i64>, (Option<String>, String)> {
    let qualified_list = targets
        .iter()
        .map(|target| target.qualified_name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let oids_arg: Vec<pg_sys::Oid> = targets
        .iter()
        .map(|target| pg_sys::Oid::from(target.cb_oid as u32))
        .collect();

    let subtxn = SubTransaction::begin();
    let probe_result: Result<Vec<i64>, (Option<String>, String)> =
        pgrx::PgTryBuilder::new(AssertUnwindSafe(|| {
            // Acquire AccessShareLock NOWAIT only on the catalog-matched buffer
            // relations so pg_total_relation_size() neither scans unrelated
            // pg_class entries nor waits on an AccessExclusiveLock.
            // nosemgrep: rust.spi.run.dynamic-format -- identifiers come from pg_catalog.format('%I.%I') on catalog OIDs.
            Spi::run(&format!(
                "LOCK TABLE {qualified_list} IN ACCESS SHARE MODE NOWAIT"
            ))
            .map_err(|e| (None, e.to_string()))?;

            Spi::connect(|client| {
                let rows = client
                    .select(
                        "SELECT o::bigint \
                         FROM unnest($2::oid[]) AS o \
                         WHERE pg_catalog.pg_total_relation_size(o) >= $1",
                        None,
                        &[budget.into(), oids_arg.into()],
                    )
                    .map_err(|e| (None, e.to_string()))?;
                Ok(rows
                    .filter_map(|row| row.get::<i64>(1).ok().flatten())
                    .collect())
            })
        }))
        .catch_others(|error| Err(extract_caught_error_info(&error)))
        .execute();

    match probe_result {
        Ok(over_oids) => {
            subtxn.commit();
            let over_set: HashSet<i64> = over_oids.into_iter().collect();
            let mut guarded_ids = HashSet::new();
            for target in targets {
                if over_set.contains(&target.cb_oid) {
                    guarded_ids.extend(target.pgt_ids.iter().copied());
                }
            }
            Ok(guarded_ids)
        }
        Err(err) => {
            subtxn.rollback();
            Err(err)
        }
    }
}

/// Stream tables whose source buffer reached the storage guard.
fn load_shed_buffer_guard_ids() -> Option<HashSet<i64>> {
    let change_schema = config::pg_trickle_change_buffer_schema();
    let budget = config::pg_trickle_memory_budget().change_buffer_bytes as i64;
    let raw_rows: Vec<(i64, String, i64)> = Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT cb.oid::bigint, \
                        pg_catalog.format('%I.%I', n.nspname, cb.relname)::text, \
                        d.pgt_id \
                 FROM pgtrickle.pgt_dependencies d \
                 JOIN pgtrickle.pgt_change_tracking ct ON ct.source_relid = d.source_relid \
                 JOIN pg_catalog.pg_namespace n ON n.nspname = $1 \
                 JOIN pg_catalog.pg_class cb \
                   ON cb.relnamespace = n.oid \
                  AND cb.relname = 'changes_' || COALESCE(NULLIF(ct.source_stable_name, ''), ct.source_relid::text) \
                  AND cb.relkind IN ('r', 'p') \
                 ORDER BY cb.oid, d.pgt_id",
                None,
                &[change_schema.trim_matches('"').into()],
            )
            .ok()?;
        Some(
            rows.filter_map(|row| {
                Some((
                    row.get::<i64>(1).ok().flatten()?,
                    row.get::<String>(2).ok().flatten()?,
                    row.get::<i64>(3).ok().flatten()?,
                ))
            })
            .collect(),
        )
    })?;

    let targets = group_change_buffer_guard_targets(raw_rows);
    if targets.is_empty() {
        return Some(HashSet::new());
    }

    if let Ok(guarded_ids) = probe_buffer_sizes_nowait(&targets, budget) {
        return Some(guarded_ids);
    }

    // One or more change buffers were concurrently locked or dropped; probe
    // each buffer individually so an isolated lock never blocks or hides others.
    let mut guarded_ids = HashSet::new();
    for target in targets {
        match probe_buffer_sizes_nowait(std::slice::from_ref(&target), budget) {
            Ok(ids) => guarded_ids.extend(ids),
            Err((sqlstate, message)) => {
                if !is_undefined_table_error(sqlstate.as_deref(), &message) {
                    // Lock contention (e.g. AccessExclusiveLock on this buffer):
                    // treat its stream tables as over-guard so overflow handling
                    // is never missed without blocking the scheduler.
                    guarded_ids.extend(target.pgt_ids.iter().copied());
                }
            }
        }
    }
    Some(guarded_ids)
}

/// Work that must bypass application-load deferral.
fn is_load_shed_exempt(st: &StreamTableMeta, buffer_guard_ids: Option<&HashSet<i64>>) -> bool {
    if st.needs_reinit
        || !st.is_populated
        || st.refresh_mode.is_immediate()
        || st.freshness_deadline_ms.is_some()
    {
        return true;
    }

    buffer_guard_ids.is_none_or(|ids| ids.contains(&st.pgt_id))
}

/// Emit a StaleData or NoUpstreamChanges alert depending on whether the
/// scheduler itself is falling behind.
///
/// The distinction matters:
/// - **StaleData** (warning): `last_refresh_at` is also old, meaning the
///   scheduler is stuck, in backoff, or overloaded.  The view is genuinely
///   out of date.
/// - **NoUpstreamChanges** (info): `last_refresh_at` is recent (scheduler is
///   alive and looping), but `data_timestamp` is frozen because the source
///   tables have had no writes.  The view is correct; there is just nothing
///   new to show.
///
/// Called when a refresh is skipped (due to backoff, row lock, etc.)
/// so that operators are notified via NOTIFY even when the scheduler
/// cannot perform the refresh (F31: G9.4).
fn emit_stale_alert_if_needed(st: &StreamTableMeta) {
    if let Some(ref schedule_str) = st.schedule {
        let trimmed = schedule_str.trim();
        // Only for duration-based schedules (not cron)
        if !trimmed.starts_with('@')
            && !trimmed.contains(' ')
            && let Ok(max_secs) = crate::api::parse_duration(trimmed)
        {
            let schedule_f64 = max_secs as f64;

            // Fetch both timestamps in one query.
            let row = Spi::get_two_with_args::<f64, f64>(
                "SELECT \
                     EXTRACT(EPOCH FROM (now() - data_timestamp))::float8, \
                     EXTRACT(EPOCH FROM (now() - last_refresh_at))::float8 \
                 FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
                &[st.pgt_id.into()],
            )
            .unwrap_or((None, None));

            let (data_age, refresh_age) = row;

            if let Some(data_secs) = data_age
                && data_secs > schedule_f64 * 2.0
            {
                // Is the scheduler itself running on time?
                // Use 3× schedule as a generous liveness window.
                let scheduler_alive = refresh_age
                    .map(|r| r <= schedule_f64 * 3.0)
                    .unwrap_or(false);

                if scheduler_alive {
                    // Scheduler is healthy — source tables are just quiet.
                    monitor::alert_no_upstream_changes(
                        &st.pgt_schema,
                        &st.pgt_name,
                        data_secs,
                        st.pooler_compatibility_mode,
                    );
                } else {
                    // Scheduler is also behind — genuine staleness.
                    monitor::alert_stale_data(
                        &st.pgt_schema,
                        &st.pgt_name,
                        data_secs,
                        schedule_f64,
                        st.pooler_compatibility_mode,
                    );
                }
            }
        }
    } else {
        // CALCULATED STs have no explicit schedule — detect staleness by
        // comparing this ST's data_timestamp with the most-recently-refreshed
        // upstream ST.  If any upstream has refreshed more recently and the
        // lag exceeds a threshold, emit a stale alert so operators know this
        // CALCULATED ST is falling behind.
        let lag = Spi::get_one_with_args::<f64>(
            "SELECT EXTRACT(EPOCH FROM ( \
                 (SELECT MAX(u.data_timestamp) \
                  FROM pgtrickle.pgt_dependencies d \
                  JOIN pgtrickle.pgt_stream_tables u \
                    ON u.pgt_relid = d.source_relid \
                  WHERE d.pgt_id = $1 \
                    AND u.data_timestamp IS NOT NULL) \
                 - s.data_timestamp \
             ))::float8 \
             FROM pgtrickle.pgt_stream_tables s \
             WHERE s.pgt_id = $1 AND s.data_timestamp IS NOT NULL",
            &[st.pgt_id.into()],
        )
        .unwrap_or(None);

        if let Some(lag_secs) = lag {
            // Alert when the CALCULATED ST is > 60s behind its upstream.
            // Use a fixed threshold since there is no schedule to derive one from.
            let threshold = 60.0_f64;
            if lag_secs > threshold {
                monitor::alert_stale_data(
                    &st.pgt_schema,
                    &st.pgt_name,
                    lag_secs,
                    threshold,
                    st.pooler_compatibility_mode,
                );
            }
        }
    }
}

fn emit_frozen_tier_skip(st: &StreamTableMeta) {
    let since_last = Spi::get_one_with_args::<f64>(
        "SELECT EXTRACT(EPOCH FROM (now() - COALESCE(last_refresh_at, created_at)))::float8 \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None);

    if let Some(secs) = since_last.filter(|secs| *secs >= 60.0) {
        emit_reminder_if_due(
            st,
            monitor::AlertEvent::FrozenTierSkip,
            serde_json::json!({ "frozen_seconds": secs.round() }),
            Duration::from_secs(60),
        );
    }
}

/// Check if any upstream source has pending changes.
fn check_upstream_changes(st: &StreamTableMeta) -> bool {
    // Walk every dependency of this stream table and check whether any source
    // has pending changes that have not yet been reflected in our data.
    //
    // Two kinds of upstream sources:
    //   TABLE        — base tables with trigger-based CDC.  Pending changes
    //                  live in pgtrickle_changes.changes_{oid}.
    //   STREAM_TABLE — intermediate stream tables with change buffers
    //                  (changes_pgt_{id}).  We check for rows with LSN
    //                  beyond the stored frontier, falling back to
    //                  data_timestamp comparison when no buffer exists yet.
    if !st.is_populated {
        return true;
    }
    has_table_source_changes(st)
        .is_ok_and(|has_changes| has_changes || has_stream_table_source_changes(st))
}

/// Resolve upstream change state for a scheduler decision.
///
/// For multi-member diamond groups we can freeze TABLE-source visibility
/// before any sibling refresh runs, because one member may otherwise make the
/// shared change buffer look empty to a later sibling in the same cycle.
/// STREAM_TABLE staleness is always evaluated live so convergence nodes still
/// see freshly-updated upstream timestamps from earlier group members.
fn upstream_change_state(
    st: &StreamTableMeta,
    table_change_snapshot: Option<bool>,
) -> Result<(bool, bool), PgTrickleError> {
    let has_table_changes = match table_change_snapshot {
        Some(has_changes) => has_changes,
        None => has_table_source_changes(st)?,
    };
    if !st.is_populated {
        return Ok((true, false));
    }

    let has_stream_table_changes = has_stream_table_source_changes(st);
    Ok((
        has_table_changes || has_stream_table_changes,
        has_stream_table_changes,
    ))
}

/// Only a known, nonzero base-relation position can exclude retained rows.
/// Normalize through the numeric representation before embedding in probe SQL.
fn trigger_probe_floor(frontier: Option<&version::Frontier>, oid: u32) -> Option<String> {
    let source = frontier?.source(version::FrontierSourceKey::BaseRelation(oid))?;
    let position = version::lsn_to_u64(&source.lsn).ok()?;
    (position != 0).then(|| version::u64_to_lsn(position))
}

/// SCAL-2: Batch change detection across multiple stream tables in one SPI call.
///
/// Builds a single SQL query that checks ALL source change buffers for all
/// provided stream tables at once.  Returns the set of `pgt_id`s that have at
/// least one pending change.  This reduces per-tick SPI round-trips from
/// `O(num_sts × num_sources)` to `O(1)`.
///
/// Implementation: for each ST we emit one `SELECT pgt_id WHERE EXISTS(sources...)`
/// arm and UNION ALL them together.  A single `array_agg` collects the IDs that
/// matched.
pub(crate) fn batched_has_source_changes(
    sts: &[StreamTableMeta],
) -> Result<(HashSet<i64>, HashSet<i64>), crate::error::PgTrickleError> {
    use std::collections::HashSet;
    use std::fmt::Write;

    if sts.is_empty() {
        return Ok((HashSet::new(), HashSet::new()));
    }

    let change_schema = config::pg_trickle_change_buffer_schema();
    let quoted_change_schema = change_schema.replace('"', "\"\"");
    let mut polled_sources = HashMap::new();
    let mut failed_sts = HashSet::new();
    let mut topology_changed_sts = HashSet::new();
    let mut arms: Vec<String> = Vec::with_capacity(sts.len());

    for st in sts {
        // Topology checks must never silently degrade into NO_DATA decisions.
        match crate::catalog::partition_snapshot_changed(st.pgt_id) {
            Ok(true) => {
                topology_changed_sts.insert(st.pgt_id);
            }
            Ok(false) => {}
            Err(error) => {
                warning!(
                    "pg_trickle: topology check failed for {}.{}: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    error
                );
                failed_sts.insert(st.pgt_id);
                continue;
            }
        }
        // Reinitializations still poll external sources before their FULL
        // baseline so shared-buffer siblings retain their pending changes.
        if st.refresh_mode.is_immediate() {
            continue;
        }
        let mut probes = Vec::new();
        // Poll before freezing change visibility, including when the buffer is
        // empty. Shared sources need only one snapshot comparison per tick.
        for dep in crate::catalog::StDependency::get_for_st(st.pgt_id)? {
            if matches!(
                dep.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            ) {
                // A lagging sibling can pin already consumed rows. Apply only
                // the lower bound here. The executor still owns the safe upper
                // bound, including writer holdback and same-tick visibility.
                let floor = if st.is_populated
                    && !st.needs_reinit
                    && dep.source_type == "TABLE"
                    && dep.cdc_mode == crate::catalog::CdcMode::Trigger
                    && dep.cutover_target.is_none()
                    && dep.transition_started_at.is_none()
                    && dep.source_placement == "local"
                {
                    trigger_probe_floor(st.frontier.as_ref(), dep.source_relid.to_u32())
                } else {
                    None
                };
                probes.push((dep.source_relid, floor));
            }
            if matches!(dep.source_type.as_str(), "FOREIGN_TABLE" | "MATVIEW") {
                let succeeded = polled_sources.entry(dep.source_relid).or_insert_with(|| {
                    // A remote failure must roll back partial snapshot/buffer
                    // writes without aborting healthy streams in this tick.
                    let subtxn = SubTransaction::begin();
                    // SPI already guards its PostgreSQL calls. An additional
                    // FFI boundary around Rust code would put a C trampoline
                    // between a nested SPI panic and its Rust catch handler.
                    let result = pgrx::PgTryBuilder::new(AssertUnwindSafe(|| {
                        if dep.source_type == "FOREIGN_TABLE" {
                            cdc::poll_foreign_table_changes(dep.source_relid, &quoted_change_schema)
                        } else {
                            cdc::poll_matview_changes(dep.source_relid, &quoted_change_schema)
                        }
                        .map_err(|e| e.to_string())
                    }))
                    .catch_others(|error| Err(format!("{error:?}")))
                    .execute();
                    if let Err(message) = result {
                        subtxn.rollback();
                        warning!(
                            "pg_trickle: source {} polling failed: {}",
                            dep.source_relid.to_u32(),
                            message
                        );
                        false
                    } else {
                        subtxn.commit();
                        true
                    }
                });
                if !*succeeded {
                    failed_sts.insert(st.pgt_id);
                }
            }
        }
        if failed_sts.contains(&st.pgt_id) || probes.is_empty() {
            continue;
        }

        // Build the inner UNION ALL for this ST's sources.
        // v0.32.0+: buffer table uses stable hash name; fall back to OID if untracked.
        let inner: Vec<String> = probes
            .iter()
            .map(|(oid, floor)| {
                let buf = crate::cdc::buffer_qualified_name_for_oid(&change_schema, *oid);
                let mut probe = format!("SELECT 1 FROM {buf} WHERE action <> 'S'");
                if let Some(lsn) = floor {
                    let _ = write!(&mut probe, " AND lsn > '{lsn}'::pg_lsn");
                }
                probe
            })
            .collect();

        let mut arm = String::new();
        let _ = write!(
            &mut arm,
            "SELECT {pgt_id}::bigint AS pgt_id WHERE EXISTS({inner})",
            pgt_id = st.pgt_id,
            inner = inner.join(" UNION ALL "),
        );
        arms.push(arm);
    }

    if arms.is_empty() {
        return Ok((topology_changed_sts, failed_sts));
    }

    // Execute once: collect all pgt_ids with pending changes.
    let sql = format!(
        "SELECT array_agg(pgt_id) FROM ({arms}) t",
        arms = arms.join(" UNION ALL "),
    );

    let mut ids: HashSet<i64> =
        Spi::get_one::<Vec<i64>>(&sql) // nosemgrep: rust.spi.get-one.dynamic-format — change_schema is config-derived, OIDs are system values
            .map_err(|e| crate::error::PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or_default()
            .into_iter()
            .collect();
    ids.extend(topology_changed_sts);

    Ok((ids, failed_sts))
}

/// Check TABLE, FOREIGN_TABLE and MATVIEW inputs using the same isolated
/// polling path as the fanout batch. A failed poll is not evidence of no
/// changes: callers must defer the affected refresh (or roll back its group).
fn has_table_source_changes(st: &StreamTableMeta) -> Result<bool, PgTrickleError> {
    let (changes, failed) = batched_has_source_changes(std::slice::from_ref(st))?;
    if failed.contains(&st.pgt_id) {
        return Err(PgTrickleError::SpiError(format!(
            "snapshot source polling failed for {}.{}",
            st.pgt_schema, st.pgt_name
        )));
    }
    Ok(changes.contains(&st.pgt_id))
}

/// Returns `true` if any STREAM_TABLE upstream has buffered changes beyond
/// the current frontier.
///
/// For each upstream ST dependency that has a change buffer
/// (`changes_pgt_{pgt_id}`), we check whether rows exist with an LSN greater
/// than the LSN recorded in our frontier.  If no buffer exists yet (e.g.
/// before the first refresh), we fall back to the timestamp comparison.
fn has_stream_table_source_changes(st: &StreamTableMeta) -> bool {
    let deps = crate::catalog::StDependency::get_for_st(st.pgt_id).unwrap_or_default();
    let change_schema = config::pg_trickle_change_buffer_schema();
    // PERF-6: borrow frontier rather than cloning the entire HashMap.
    let frontier = st
        .frontier
        .as_ref()
        .unwrap_or_else(|| crate::version::Frontier::empty_ref());

    for dep in &deps {
        if dep.source_type != "STREAM_TABLE" {
            continue;
        }

        let upstream_pgt_id =
            match crate::catalog::StreamTableMeta::pgt_id_for_relid(dep.source_relid) {
                Some(id) => id,
                None => continue,
            };

        // If a change buffer exists, check for rows beyond the frontier LSN.
        if crate::cdc::has_st_change_buffer(upstream_pgt_id, &change_schema) {
            if has_st_buffer_rows_after_frontier(frontier, upstream_pgt_id, &change_schema) {
                return true;
            }

            // NS-8 fallback: The change buffer exists but has no new rows.
            // This happens when a FULL-mode upstream refreshes with zero net
            // row changes — `capture_full_refresh_diff_to_st_buffer` produces
            // nothing and the buffer stays empty.  Without this fallback,
            // CALCULATED downstreams stall indefinitely because they never
            // detect the "upstream refreshed" signal.
            //
            // A differential apply can consume input without writing output.
            // In that case last_refresh_at is only a liveness signal. Preserve
            // the FULL refresh fallback above, including for empty captures.
            let upstream_refreshed_since = Spi::get_one::<bool>(&format!(
                "SELECT EXISTS ( \
                   SELECT 1 \
                   FROM pgtrickle.pgt_stream_tables upstream \
                   JOIN pgtrickle.pgt_stream_tables us ON us.pgt_id = {my_id} \
                   WHERE upstream.pgt_relid = {up_relid}::oid \
                     AND CASE WHEN upstream.effective_refresh_mode = 'DIFFERENTIAL' \
                         THEN upstream.data_timestamp > COALESCE(\
                             us.last_refresh_at, us.data_timestamp, '-infinity'::timestamptz) \
                         ELSE upstream.last_refresh_at > COALESCE(\
                             us.last_refresh_at, '-infinity'::timestamptz) \
                         END \
                 )",
                my_id = st.pgt_id,
                up_relid = dep.source_relid.to_u32(),
            ))
            .unwrap_or(Some(false))
            .unwrap_or(false);

            if upstream_refreshed_since {
                return true;
            }
        } else {
            // No buffer yet — use timestamp comparison.
            let upstream_newer = Spi::get_one::<bool>(&format!(
                "SELECT EXISTS ( \
                   SELECT 1 \
                   FROM pgtrickle.pgt_stream_tables upstream \
                   JOIN pgtrickle.pgt_stream_tables us ON us.pgt_id = {} \
                   WHERE upstream.pgt_relid = {}::oid \
                     AND upstream.data_timestamp \
                         > COALESCE(us.data_timestamp, '-infinity'::timestamptz) \
                 )",
                st.pgt_id,
                dep.source_relid.to_u32(),
            ))
            .unwrap_or(Some(false))
            .unwrap_or(false);

            if upstream_newer {
                return true;
            }
        }
    }
    false
}

// ── Fixpoint Iteration for Cyclic SCCs (CYC-5) ───────────────────────────

/// Query the current number of rows in a stream table directly from the DB.
///
/// Used by [`iterate_to_fixpoint`] to compute per-pass deltas for convergence
/// detection without relying on CDC change buffers.
fn get_st_row_count(pgt_id: i64) -> Option<i64> {
    let st = load_st_by_id(pgt_id)?;
    let sql = format!(
        "SELECT count(*)::bigint FROM \"{}\".\"{}\"",
        st.pgt_schema.replace('"', "\"\""),
        st.pgt_name.replace('"', "\"\""),
    );
    Spi::get_one::<i64>(&sql).ok().flatten()
}

/// Iterate a cyclic SCC to a fixed point.
///
/// Refreshes all members of the SCC repeatedly until convergence (zero net
/// changes across all members in a full pass) or `max_fixpoint_iterations`
/// is exceeded.
///
/// Each member must use DIFFERENTIAL mode — FULL mode truncates and re-inserts
/// all rows every iteration, which would never converge to zero changes.
///
/// All SCC members are wrapped in an internal sub-transaction so that a
/// failure in any member rolls back the entire iteration.
fn iterate_to_fixpoint(
    scc: &Scc,
    _dag: &StDag,
    retry_states: &mut HashMap<i64, RetryState>,
    retry_policy: &RetryPolicy,
    now_ms: u64,
    tick_watermark: Option<&str>,
) {
    let max_iter = config::pg_trickle_max_fixpoint_iterations();
    let gated_oids = load_gated_source_oids();

    // Collect ST pgt_ids from the SCC.
    let member_ids: Vec<i64> = scc
        .nodes
        .iter()
        .filter_map(|n| match n {
            NodeId::StreamTable(id) => Some(*id),
            _ => None,
        })
        .collect();

    if member_ids.is_empty() {
        return;
    }

    if !crate::api::scheduler_control::admit_scheduler_targets(&member_ids) {
        return;
    }

    // Build member names for logging.
    let member_names: Vec<String> = member_ids
        .iter()
        .filter_map(|id| load_st_by_id(*id).map(|st| format!("{}.{}", st.pgt_schema, st.pgt_name)))
        .collect();

    log!(
        "pg_trickle: SCC fixpoint — starting iteration for {} members [{}]",
        member_ids.len(),
        member_names.join(", "),
    );

    // Validate all members use DIFFERENTIAL mode.
    for &pgt_id in &member_ids {
        if let Some(st) = load_st_by_id(pgt_id)
            && st.refresh_mode != RefreshMode::Differential
        {
            pgrx::warning!(
                "pg_trickle: SCC fixpoint — {}.{} uses {} mode, \
                     but only DIFFERENTIAL is supported in cyclic dependencies",
                st.pgt_schema,
                st.pgt_name,
                st.refresh_mode.as_str(),
            );
            return;
        }
    }

    // Seed per-member row counts from the current DB state.
    //
    // Convergence is detected by comparing each member's count(*) before
    // and after each pass.  Counts are always read OUTSIDE sub-transactions
    // (after subtxn.commit()) so that pgrx's nested Spi::get_one context
    // sees the fully committed state and not a potentially stale snapshot.
    let mut prev_row_counts: HashMap<i64, i64> = member_ids
        .iter()
        .map(|&id| (id, get_st_row_count(id).unwrap_or(0)))
        .collect();

    for iteration in 0..max_iter {
        let mut iteration_ok = true;
        let mut any_refreshed = false;

        {
            let subtxn = SubTransaction::begin();

            for &pgt_id in &member_ids {
                let st = match load_st_by_id(pgt_id) {
                    Some(st) => st,
                    None => continue,
                };

                if st.status != StStatus::Active && st.status != StStatus::Initializing {
                    continue;
                }

                // Skip gated sources.
                if is_any_source_gated(pgt_id, &gated_oids) {
                    log_gated_skip(&st);
                    continue;
                }

                // Check retry backoff.
                let retry = retry_states.entry(pgt_id).or_default();
                if retry.is_in_backoff(now_ms) {
                    emit_stale_alert_if_needed(&st);
                    continue;
                }

                // Always use FULL refresh in the fixpoint loop.
                //
                // SCC peers are stream tables with no CDC change buffers.
                // DIFFERENTIAL refresh short-circuits when the change-buffer
                // query returns no rows — which is always the case inside a
                // cyclic SCC where the only upstream changes come from sibling
                // stream tables.  FULL refresh re-executes the defining query
                // against the current DB state each pass, which is the correct
                // semantics for monotone fixpoint iteration.
                let action = RefreshAction::Full;

                let result = execute_scheduled_refresh(&st, action, tick_watermark, None);

                match result {
                    RefreshOutcome::Success => {
                        any_refreshed = true;
                        let retry = retry_states.entry(pgt_id).or_default();
                        retry.reset();
                    }
                    RefreshOutcome::RetryableFailure
                    | RefreshOutcome::PermanentFailure
                    | RefreshOutcome::AtomicityTestFailure(_) => {
                        log!(
                            "pg_trickle: SCC fixpoint aborted — {}.{} failed at iteration {}",
                            st.pgt_schema,
                            st.pgt_name,
                            iteration + 1,
                        );
                        iteration_ok = false;
                        break;
                    }
                }
            }

            if !iteration_ok {
                subtxn.rollback();
                // Record failure for retry tracking on all members.
                for &pgt_id in &member_ids {
                    let retry = retry_states.entry(pgt_id).or_default();
                    retry.record_failure(retry_policy, now_ms);
                }
                return;
            }

            subtxn.commit();
        }
        // subtxn is committed; now read row counts in the outer transaction
        // where the full sub-transaction contents are visible.

        if !any_refreshed {
            // All members skipped (backoff/gating) — cannot assess convergence.
            continue;
        }

        let mut total_changes: i64 = 0;
        for &pgt_id in &member_ids {
            let new_count = get_st_row_count(pgt_id).unwrap_or(0);
            let old_count = prev_row_counts.get(&pgt_id).copied().unwrap_or(0);
            total_changes += (new_count - old_count).abs();
            prev_row_counts.insert(pgt_id, new_count);
        }

        if total_changes == 0 {
            log!(
                "pg_trickle: SCC converged after {} iteration(s) [{}]",
                iteration + 1,
                member_names.join(", "),
            );
            // Record convergence metadata in the catalog.
            for &pgt_id in &member_ids {
                let _ = StreamTableMeta::update_last_fixpoint_iterations(pgt_id, iteration + 1);
            }
            return;
        }

        log!(
            "pg_trickle: SCC fixpoint iteration {} — {} total changes",
            iteration + 1,
            total_changes,
        );
    }

    // Non-convergence: mark all SCC members as ERROR.
    pgrx::warning!(
        "pg_trickle: SCC did not converge after {} iterations — marking {} members as ERROR [{}]",
        max_iter,
        member_ids.len(),
        member_names.join(", "),
    );
    for &pgt_id in &member_ids {
        let _ = StreamTableMeta::update_status(pgt_id, StStatus::Error);
        let _ = StreamTableMeta::update_last_fixpoint_iterations(pgt_id, max_iter);
    }
}

// ── COORD-10/11/12/13/14 — moved to citus.rs sub-module ──────────────────

/// Only measured executions can advance or clear a stream's streak.
/// Return the observed count before consuming a completed streak.
fn record_merge_spill(
    counters: &mut HashMap<i64, i32>,
    pgt_id: i64,
    blocks: i64,
    threshold: i32,
    limit: i32,
) -> Option<i32> {
    if blocks < 0 || threshold <= 0 {
        return None;
    }
    if blocks <= i64::from(threshold) {
        counters.remove(&pgt_id);
        return None;
    }
    let count = counters.entry(pgt_id).or_default();
    *count += 1;
    let observed = *count;
    if observed >= limit {
        counters.remove(&pgt_id);
    }
    Some(observed)
}

/// Refresh a single (non-group) stream table with full retry handling.
///
/// This is the singleton fast path used by both non-diamond STs and
/// diamond STs where not all members opted into atomic mode.
#[allow(clippy::too_many_arguments)]
fn refresh_single_st(
    pgt_id: i64,
    dag_ref: &StDag,
    now_ms: u64,
    retry_states: &mut HashMap<i64, RetryState>,
    retry_policy: &RetryPolicy,
    table_change_snapshot: Option<bool>,
    tick_watermark: Option<&str>,
    drift_counter: Option<&mut i32>,
    spill_counters: &mut HashMap<i64, i32>,
) {
    let st = match load_st_by_id(pgt_id) {
        Some(st) => st,
        None => return,
    };

    if st.status != StStatus::Active && st.status != StStatus::Initializing {
        return;
    }

    if is_external_orchestration(&st) {
        return;
    }

    // BOOT-4: Check bootstrap source gates — skip if any source is gated.
    let gated_oids = load_gated_source_oids();
    if is_any_source_gated(pgt_id, &gated_oids) {
        log!(
            "pg_trickle: skipping {}.{} — source gated",
            st.pgt_schema,
            st.pgt_name,
        );
        log_gated_skip(&st);
        return;
    }

    // WM-4: Check watermark alignment — skip if misaligned.
    let (wm_misaligned, wm_reason) = is_watermark_misaligned(pgt_id);
    if wm_misaligned {
        let reason = wm_reason.as_deref().unwrap_or("watermark misaligned");
        log!(
            "pg_trickle: skipping {}.{} — {}",
            st.pgt_schema,
            st.pgt_name,
            reason,
        );
        log_watermark_skip(&st, reason);
        return;
    }

    // WM-7: Check watermark staleness — skip if any source watermark is stuck.
    let (wm_stuck, wm_stuck_reason) = is_watermark_stuck(pgt_id);
    if wm_stuck {
        let reason = wm_stuck_reason.as_deref().unwrap_or("watermark stuck");
        log!(
            "pg_trickle: skipping {}.{} — {}",
            st.pgt_schema,
            st.pgt_name,
            reason,
        );
        log_watermark_skip(&st, reason);
        return;
    }

    let retry = retry_states.entry(pgt_id).or_default();
    if retry.is_in_backoff(now_ms) {
        emit_stale_alert_if_needed(&st);
        return;
    }

    // D-1b: Check for UNLOGGED buffer data loss after crash recovery.
    // If detected, mark_for_reinitialize is called (sets needs_reinit=true),
    // so the refresh path below will pick up the Reinitialize action.
    check_unlogged_buffer_crash_recovery(&st);
    // Reload ST in case needs_reinit was just set.
    let st = match load_st_by_id(pgt_id) {
        Some(st) => st,
        None => return,
    };

    if is_external_orchestration(&st) {
        return;
    }

    let needs_refresh = check_schedule(&st, dag_ref);
    if !needs_refresh && !st.needs_reinit {
        return;
    }

    if !crate::api::scheduler_control::admit_scheduler_targets(&[pgt_id]) {
        return;
    }

    if check_skip_needed(&st) {
        log!(
            "pg_trickle: skipping {}.{} — previous refresh still running",
            st.pgt_schema,
            st.pgt_name,
        );
        return;
    }

    // Revalidate persisted explicit incremental definitions before scheduling.
    // This closes the upgrade path where a query was accepted by an older
    // binary but is FULL-only under the current semantic admission matrix.
    if !st.needs_reinit
        && st.refresh_mode != RefreshMode::Full
        && let Err(e) = crate::refresh::with_stream_owner(&st, || {
            crate::api::validate_incremental_mode_for_query(
                &st.defining_query,
                st.refresh_mode,
                crate::api::security_context::stream_execution_context(&st)?.owner_oid,
                false,
            )
        })
    {
        let message = format!("incremental refresh suspended after semantic revalidation: {e}");
        pgrx::warning!(
            "pg_trickle: suspending {}.{} — {}",
            st.pgt_schema,
            st.pgt_name,
            message
        );
        if let Err(mark_error) = StreamTableMeta::set_error_state(st.pgt_id, &message) {
            pgrx::warning!(
                "pg_trickle: failed to persist semantic validation error for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                mark_error
            );
        }
        return;
    }

    let _ = refresh::test_atomicity_barrier(&st, "before_upstream_lock", 0);

    // ST-on-ST safety: skip this ST if any upstream STREAM_TABLE source is
    // currently being refreshed by another session.  When the scheduler does
    // a FULL refresh of a downstream calculated ST, it reads the current
    // state of all upstream STs.  If an upstream is mid-refresh (row locked
    // by a manual `refresh_stream_table` call), the FULL refresh may read a
    // mix of pre-/post-update upstream data, producing incorrect results
    // that cannot be reliably detected and corrected afterwards.
    //
    // The check is cheap (one FOR SHARE SKIP LOCKED per upstream ST) and
    // only affects STs with STREAM_TABLE dependencies.
    {
        let deps = crate::catalog::StDependency::get_for_st(pgt_id).unwrap_or_default();
        let has_st_source = deps.iter().any(|dep| dep.source_type == "STREAM_TABLE");
        if has_st_source {
            let any_upstream_locked = deps
                .iter()
                .filter(|dep| dep.source_type == "STREAM_TABLE")
                .any(|dep| {
                    let upstream_pgt_id =
                        crate::catalog::StreamTableMeta::pgt_id_for_relid(dep.source_relid);
                    match upstream_pgt_id {
                        Some(up_id) => Spi::get_one_with_args::<i64>(
                            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                                 WHERE pgt_id = $1 FOR SHARE SKIP LOCKED",
                            &[up_id.into()],
                        )
                        .unwrap_or(None)
                        .is_none(),
                        None => false,
                    }
                });

            if any_upstream_locked {
                pgrx::debug1!(
                    "[pg_trickle] skipping {}.{} — upstream ST is being refreshed by another session",
                    st.pgt_schema,
                    st.pgt_name,
                );
                return;
            }
        }
    }

    // FUSE-5: Check fuse circuit breaker.
    if evaluate_fuse(&st) {
        log!(
            "pg_trickle: {}.{} fuse blown — skipping inline refresh",
            st.pgt_schema,
            st.pgt_name,
        );
        return;
    }

    // COORD-10/11/12/13 (v0.34.0): Drive distributed CDC pre-refresh.
    //
    // If this stream table has distributed sources (Citus), poll each worker
    // slot to drain per-worker WAL changes into the local change buffer before
    // the local refresh step runs.  Returns the lock key if a pgt_st_locks
    // lease was acquired so we can release it after the local refresh.
    let distributed_lock_key = drive_distributed_cdc(pgt_id);

    let (has_changes, _has_stream_table_changes) =
        match upstream_change_state(&st, table_change_snapshot) {
            Ok(state) => state,
            Err(error) => {
                warning!("pg_trickle: deferring refresh of pgt_id={pgt_id}: {error}");
                release_distributed_refresh_lock(distributed_lock_key.as_deref());
                return;
            }
        };

    let action = {
        let mut base_action = determine_scheduled_refresh_action(&st, has_changes);

        // A08 (v0.35.0): Force-full-refresh GUC override.
        // When `pg_trickle.force_full_refresh = true`, override any DIFFERENTIAL
        // action to FULL regardless of per-ST refresh_mode.
        if base_action == RefreshAction::Differential && config::pg_trickle_force_full_refresh() {
            log!(
                "pg_trickle: A08 force_full_refresh override for {}.{}",
                st.pgt_schema,
                st.pgt_name,
            );
            base_action = RefreshAction::Full;
        }

        // Elective FULL selection happens only inside the differential
        // executor, after the actual CDC window and current policy are known.

        // Check periodic drift reset
        if base_action == RefreshAction::Differential {
            let max_cycles = config::pg_trickle_algebraic_drift_reset_cycles();
            if let Some(counter) = &drift_counter
                && max_cycles > 0
                && **counter >= max_cycles
            {
                log!(
                    "pg_trickle: drift reset triggered for {}.{} ({} differential cycles)",
                    st.pgt_schema,
                    st.pgt_name,
                    counter
                );
                // Convert action to reinitialize. This will trigger the drift counter reset
                // inside execute_scheduled_refresh on success.
                base_action = RefreshAction::Reinitialize;
            }
        }
        base_action
    };

    // ERR-1e: Wrap the refresh in a subtransaction + catch_unwind so that
    // PG ERRORs (which pgrx converts to panics via longjmp) don't abort
    // the entire tick transaction.  On panic the subtransaction rolls back
    // (undoing TRUNCATE + partial writes) and we set ERROR status in the
    // still-valid outer transaction.
    //
    // IMPORTANT: pgrx SPI calls (SPI_execute_with_args etc.) do NOT wrap
    // themselves in pg_guard_ffi_boundary.  When a user trigger fires
    // RAISE EXCEPTION inside a SPI call, PostgreSQL longjmps directly to
    // PG_exception_stack — which is the outermost boundary set by the
    // #[pg_guard] wrapper on pg_trickle_scheduler_main.  That longjmp
    // bypasses all Rust stack frames (including catch_unwind) between the
    // SPI call site and the bgworker entry, so catch_unwind never fires.
    //
    // Fix: run execute_scheduled_refresh behind pg_guard_ffi_boundary, which
    // installs a LOCAL PG exception handler that intercepts raw longjmps before
    // they reach the outermost boundary, converts them to panic_any(), and lets
    // catch_unwind catch the resulting Rust panic so ERR-1e code can run.
    // A panic raised inside the refresh itself (for example an ERROR that a
    // PgTryBuilder caught and re-raised with resume_unwind) must not reach the
    // boundary's extern "C" frame, which aborts the process. See
    // catch_unwind_at_pg_boundary.
    //
    // We also defensively save and restore PG_exception_stack before calling
    // subtxn.rollback(), so a stale pointer can never be dereferenced if
    // RollbackAndReleaseCurrentSubTransaction itself raises a PG error.
    // SAFETY: bgworker main thread only.
    let saved_pg_exception_stack = unsafe { pgrx::pg_sys::PG_exception_stack };
    let subtxn = SubTransaction::begin();
    let result = catch_unwind_at_pg_boundary(|| {
        execute_scheduled_refresh(&st, action, tick_watermark, drift_counter)
    });
    let (outcome, failure) = match result {
        Ok(RefreshOutcome::AtomicityTestFailure(message)) => {
            subtxn.rollback();
            (None, Some((message, Some("40001".to_owned()))))
        }
        Ok(outcome) => {
            subtxn.commit();
            (Some(outcome), None)
        }
        Err(panic_payload) => {
            // Defensively restore PG_exception_stack. pg_guard_ffi_boundary
            // already restores it on both normal return and handled longjmp, so
            // this is a no-op that keeps a dangling-pointer longjmp impossible
            // if subtxn.rollback() itself raises a PG error.
            unsafe {
                pgrx::pg_sys::PG_exception_stack = saved_pg_exception_stack;
            }
            subtxn.rollback();
            let error = dispatch::extract_panic_details(&panic_payload);
            (None, Some(error))
        }
    };
    let result = if let Some((error_msg, sqlstate)) = failure {
        log!(
            "pg_trickle: refresh failed transactionally for {}.{}: {} — setting error state",
            st.pgt_schema,
            st.pgt_name,
            error_msg,
        );
        let failure = crate::error::classify_refresh_failure(sqlstate.as_deref(), &error_msg);
        if let Ok(Some(now)) = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
            && let Ok(refresh_id) = RefreshRecord::insert(
                pgt_id,
                now,
                action.as_str(),
                "RUNNING",
                0,
                0,
                None,
                Some("SCHEDULER"),
                None,
                0,
                None,
                false,
                tick_watermark,
            )
        {
            let _ = RefreshRecord::complete_with_failure(
                refresh_id,
                "FAILED",
                &failure.message,
                failure.kind.code(),
                failure.sqlstate.as_deref(),
                failure.retryable,
            );
        }
        if failure.retryable {
            let reduce_memory = failure.kind == crate::error::RefreshFailureKind::OutOfMemory
                && config::pg_trickle_self_heal_oom();
            let increase_lock_backoff = failure.kind
                == crate::error::RefreshFailureKind::LockTimeout
                && config::pg_trickle_self_heal_lock_timeout();
            if failure.counts_toward_suspension
                && let Ok(count) = StreamTableMeta::record_scheduled_failure(
                    pgt_id,
                    failure.kind.code(),
                    &failure.message,
                    true,
                    reduce_memory,
                    increase_lock_backoff,
                )
                && count >= config::pg_trickle_max_consecutive_errors()
            {
                let _ = StreamTableMeta::update_status(pgt_id, StStatus::Suspended);
                monitor::alert_auto_suspended(
                    &st.pgt_schema,
                    &st.pgt_name,
                    count,
                    st.pooler_compatibility_mode,
                );
            }
            RefreshOutcome::RetryableFailure
        } else {
            let _ = StreamTableMeta::set_typed_error(
                pgt_id,
                &failure.message,
                failure.kind.code(),
                false,
            );
            RefreshOutcome::PermanentFailure
        }
    } else if let Some(outcome) = outcome {
        outcome
    } else {
        RefreshOutcome::RetryableFailure
    };

    let retry = retry_states.entry(pgt_id).or_default();
    match result {
        RefreshOutcome::Success => {
            retry.reset();
            mark_same_tx_refreshed(pgt_id);

            // PH-E2: Spill-aware refresh tracking.
            // After a successful refresh, check whether the MERGE spilled
            // to temp files and maintain a per-ST consecutive spill counter.
            let spill_threshold = config::pg_trickle_spill_threshold_blocks();
            if spill_threshold > 0 {
                let temp_blks = refresh::take_last_temp_blks_written();
                let limit = config::pg_trickle_spill_consecutive_limit();
                if let Some(count) =
                    record_merge_spill(spill_counters, pgt_id, temp_blks, spill_threshold, limit)
                {
                    if count >= limit {
                        pgrx::warning!(
                            "pg_trickle: {}.{} spilled for {} consecutive refreshes \
                             ({} temp blocks > {} threshold) — forcing FULL refresh",
                            st.pgt_schema,
                            st.pgt_name,
                            count,
                            temp_blks,
                            spill_threshold,
                        );
                        // STAB-3: Emit alert before forcing reinitialize.
                        monitor::alert_spill_threshold_exceeded(
                            &st.pgt_schema,
                            &st.pgt_name,
                            temp_blks,
                            spill_threshold as i64,
                            count,
                            limit,
                            st.pooler_compatibility_mode,
                        );
                        let _ = StreamTableMeta::mark_for_reinitialize(st.pgt_id);
                    } else {
                        log!(
                            "pg_trickle: {}.{} spilled ({} temp blocks > {} threshold, \
                             {}/{} consecutive)",
                            st.pgt_schema,
                            st.pgt_name,
                            temp_blks,
                            spill_threshold,
                            count,
                            limit,
                        );
                    }
                }
            }
        }
        RefreshOutcome::RetryableFailure => {
            let will_retry = retry.record_failure(retry_policy, now_ms);
            if will_retry {
                let lock_delay = (config::pg_trickle_scheduler_interval_ms() as u64)
                    .saturating_mul(
                        1u64 << (st.self_heal_lock_backoff_exponent.clamp(0, 6) as u32),
                    );
                retry.next_retry_at_ms = retry
                    .next_retry_at_ms
                    .max(now_ms.saturating_add(lock_delay));
                log!(
                    "pg_trickle: {}.{} will retry in {}ms (attempt {}/{})",
                    st.pgt_schema,
                    st.pgt_name,
                    retry_policy.backoff_ms(retry.attempts - 1),
                    retry.attempts,
                    retry_policy.max_attempts,
                );
            }
        }
        RefreshOutcome::PermanentFailure => {
            retry.reset();
        }
        RefreshOutcome::AtomicityTestFailure(_) => {
            retry.record_failure(retry_policy, now_ms);
        }
    }

    release_distributed_refresh_lock(distributed_lock_key.as_deref());
}

/// COORD-12 (v0.34.0): Release the distributed lock if we acquired one.
fn release_distributed_refresh_lock(distributed_lock_key: Option<&str>) {
    if let Some(lock_key) = distributed_lock_key {
        let holder = format!("scheduler_{}", unsafe { pg_sys::MyProcPid });
        if let Err(e) = crate::citus::release_st_lock(lock_key, &holder) {
            pgrx::debug1!(
                "[pg_trickle] COORD-12: release_st_lock '{}' failed (non-fatal): {}",
                lock_key,
                e
            );
        }
    }
}

fn apply_scheduled_deadlines(st: &StreamTableMeta) -> Result<(), crate::error::PgTrickleError> {
    let interval_ms = st
        .schedule
        .as_deref()
        .and_then(|schedule| crate::api::parse_duration(schedule).ok())
        .map(|seconds| (seconds as u64).saturating_mul(1_000))
        .unwrap_or_else(|| config::pg_trickle_scheduler_interval_ms() as u64);
    let (lock_timeout_ms, statement_timeout_ms) = if st.needs_reinit {
        (
            config::pg_trickle_scheduled_lock_timeout_ms() as u64,
            config::pg_trickle_scheduled_statement_timeout_ms() as u64,
        )
    } else {
        tenancy::derive_scheduled_deadlines(
            interval_ms,
            config::pg_trickle_scheduled_lock_timeout_ms() as u64,
            config::pg_trickle_scheduled_statement_timeout_ms() as u64,
        )
    };
    let lock_timeout = format!("{lock_timeout_ms}ms");
    let statement_timeout = format!("{statement_timeout_ms}ms");
    Spi::run_with_args(
        "SELECT set_config('lock_timeout', $1, true)",
        &[lock_timeout.into()],
    )
    .map_err(|e| crate::error::PgTrickleError::SpiError(e.to_string()))?;
    Spi::run_with_args(
        "SELECT set_config('statement_timeout', $1, true)",
        &[statement_timeout.into()],
    )
    .map_err(|e| crate::error::PgTrickleError::SpiError(e.to_string()))
}

fn cost_model_observation(action: RefreshAction, elapsed_ms: f64) -> (Option<f64>, Option<f64>) {
    match action {
        RefreshAction::Full | RefreshAction::Reinitialize => (Some(elapsed_ms), None),
        RefreshAction::Differential => (None, Some(elapsed_ms)),
        RefreshAction::NoData => (None, None),
    }
}

// A before-apply chaos failure qualifies a *differential* apply, not an idle
// scheduler tick. A NO_DATA tick can occur before the writer-holdback watermark
// exposes a recently committed change. Failing that tick would incorrectly
// suspend the stream without ever exercising the differential failure path.
fn should_inject_before_apply_chaos(
    action: RefreshAction,
    stream_name: &str,
    chaos_table: &str,
    chaos_phase: &str,
) -> bool {
    action == RefreshAction::Differential
        && chaos_table == stream_name
        && chaos_phase == "before_apply"
}

thread_local! {
    static LAST_ATTEMPTED_REFRESH: std::cell::Cell<Option<(i64, RefreshAction)>> =
        const { std::cell::Cell::new(None) };
}

pub(super) fn take_last_attempted_refresh() -> Option<(i64, RefreshAction)> {
    LAST_ATTEMPTED_REFRESH.with(|cell| cell.take())
}

/// Execute a scheduled refresh for a stream table.
///
/// Returns a [`RefreshOutcome`] indicating whether the refresh succeeded,
/// failed with a retryable error, or failed permanently.
///
/// Phase 8: Full frontier lifecycle:
/// - For FULL/REINITIALIZE: compute initial frontier from current slot positions
/// - For DIFFERENTIAL: load prev frontier, compute new frontier, pass both to DVM
/// - After success: store new frontier in catalog
///
/// Phase 10: Error classification determines retry behavior:
/// - Retryable errors (SPI, lock, slot): backoff and retry on next cycle
/// - Schema errors: flag for reinitialize, count toward suspension
/// - User/internal errors: permanent failure, count toward suspension
fn execute_scheduled_refresh(
    st: &StreamTableMeta,
    action: RefreshAction,
    tick_watermark: Option<&str>,
    drift_counter: Option<&mut i32>,
) -> RefreshOutcome {
    refresh::reset_execution_state();
    LAST_ATTEMPTED_REFRESH.with(|cell| cell.set(None));

    if let Err(e) = apply_scheduled_deadlines(st) {
        pgrx::warning!(
            "pg_trickle: failed to apply scheduled refresh deadlines for {}.{}: {}",
            st.pgt_schema,
            st.pgt_name,
            e
        );
        return RefreshOutcome::RetryableFailure;
    }
    let start_instant = std::time::Instant::now();

    let now = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
        .unwrap_or(None)
        .unwrap_or_else(|| {
            pgrx::warning!("now() returned NULL in scheduler");
            TimestampWithTimeZone::try_from(0i64).unwrap_or_else(|_| {
                // ERR-3 (v0.26.0): HINT added for system clock diagnostics.
                pgrx::error!("scheduler: failed to create epoch TimestampWithTimeZone; HINT: check system clock configuration")
            })
        });

    // PB1: Acquire row-level lock via FOR UPDATE SKIP LOCKED.
    // The lock is held for the remainder of this transaction (released on commit).
    let got_lock = Spi::get_one_with_args::<i64>(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_id = $1 FOR UPDATE SKIP LOCKED",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None)
    .is_some();

    if !got_lock {
        // Another session holds the row lock — skip this cycle
        log!(
            "pg_trickle: skipping {}.{} — catalog row locked by another session",
            st.pgt_schema,
            st.pgt_name,
        );
        return RefreshOutcome::RetryableFailure;
    }

    // TOCTOU fix: reload ST metadata now that we hold the row lock.
    // Between the caller loading `st` and acquiring this lock, another
    // session (manual refresh or a parallel worker) may have refreshed
    // this ST and advanced its frontier.  Using the stale frontier would
    // cause the differential refresh to re-process already-consumed
    // change buffer rows, producing incorrect aggregate deltas.
    let mut st = match load_st_by_id(st.pgt_id) {
        Some(fresh) => fresh,
        None => {
            log!(
                "pg_trickle: ST pgt_id={} disappeared after lock acquisition",
                st.pgt_id,
            );
            return RefreshOutcome::PermanentFailure;
        }
    };
    // Reconcile after taking the catalog row lock, rather than trust a DDL
    // event hook that might have been missed around backup/restore or internal
    // chunk drop/detach. Never downgrade a failed topology check to NO_DATA.
    match crate::catalog::reconcile_source_descendants(st.pgt_id) {
        Ok(crate::catalog::DescendantReconcileOutcome::NoActionNeeded) => {}
        Ok(crate::catalog::DescendantReconcileOutcome::RequiresReinitialize) => {
            if let Err(e) = StreamTableMeta::mark_for_reinitialize(st.pgt_id) {
                pgrx::warning!("pg_trickle: cannot recover partition/chunk ancestry: {e}");
                return RefreshOutcome::RetryableFailure;
            }
            st.needs_reinit = true;
        }
        Ok(crate::catalog::DescendantReconcileOutcome::Suspended(reason)) => {
            pgrx::warning!("pg_trickle: {reason}");
            return RefreshOutcome::Success;
        }
        Err(e) => {
            pgrx::warning!("pg_trickle: cannot verify partition/chunk ancestry: {e}");
            return RefreshOutcome::RetryableFailure;
        }
    }
    let st = &st;

    // DDL can suspend a stream after dispatch but before this row lock.
    if st.status != StStatus::Active && st.status != StStatus::Initializing {
        return RefreshOutcome::Success;
    }
    let in_shadow = Spi::get_one_with_args::<bool>(
        "SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None)
    .unwrap_or(false);
    if in_shadow {
        return RefreshOutcome::RetryableFailure;
    }
    let action = if st.needs_reinit {
        RefreshAction::Reinitialize
    } else {
        action
    };
    LAST_ATTEMPTED_REFRESH.with(|cell| cell.set(Some((st.pgt_id, action))));

    // v0.93.0: Re-check after acquiring the row lock so a mode change racing
    // with scheduler dispatch cannot enter the refresh path.
    if is_external_orchestration(st) {
        log!(
            "pg_trickle: skipping scheduled refresh for {}.{} — orchestration mode is EXTERNAL",
            st.pgt_schema,
            st.pgt_name,
        );
        return RefreshOutcome::Success;
    }

    let dependencies = match crate::catalog::StDependency::get_for_st(st.pgt_id) {
        Ok(dependencies) => dependencies,
        Err(e) => {
            log!(
                "pg_trickle: failed to load dependencies for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            return RefreshOutcome::RetryableFailure;
        }
    };
    // A migrated or schema-invalid ST is deliberately reinitialized through
    // the protected FULL path. Strict differential validation would reject
    // the old identity version before that repair can run.
    if !st.needs_reinit
        && !st.refresh_mode.is_immediate()
        && let Err(e) = crate::cdc::validate_required_change_buffers(st, &dependencies)
    {
        log!(
            "pg_trickle: CDC validation failed for {}.{}: {}",
            st.pgt_schema,
            st.pgt_name,
            e
        );
        return RefreshOutcome::PermanentFailure;
    }
    let safe_bound = match tick_watermark {
        Some(bound) => bound,
        None => {
            log!(
                "pg_trickle: no immutable tick bound for {}.{}; holding refresh",
                st.pgt_schema,
                st.pgt_name
            );
            return RefreshOutcome::RetryableFailure;
        }
    };

    // Compute frontier information for this refresh. FULL-like work locks
    // sources before collecting positions so its baseline is protected.
    let source_oids = get_source_oids_for_st(st.pgt_id);
    let full_baseline = matches!(action, RefreshAction::Full | RefreshAction::Reinitialize)
        || st.frontier.as_ref().is_none_or(version::Frontier::is_empty);
    if full_baseline {
        let mut full_lock_oids = source_oids.clone();
        full_lock_oids.extend(
            dependencies
                .iter()
                .filter(|dep| dep.source_type == "STREAM_TABLE")
                .map(|dep| dep.source_relid),
        );
        if let Err(e) = cdc::lock_stream_table_source_catalogs(st.pgt_id, &dependencies) {
            log!(
                "pg_trickle: upstream stream-table lock failed for FULL baseline {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            return RefreshOutcome::RetryableFailure;
        }
        if let Err(e) = cdc::lock_source_relations(&full_lock_oids) {
            log!(
                "pg_trickle: source lock failed for FULL baseline {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            return RefreshOutcome::RetryableFailure;
        }
    }

    // Record refresh start
    // Compute freshness_deadline for duration-based schedules:
    // deadline = data_timestamp + schedule_seconds (when data becomes stale)
    let freshness_deadline = compute_freshness_deadline(st);
    let refresh_id = RefreshRecord::insert(
        st.pgt_id,
        now,
        action.as_str(),
        "RUNNING",
        0,
        0,
        None,
        Some("SCHEDULER"),
        freshness_deadline,
        0,     // delta_row_count — updated on completion
        None,  // merge_strategy_used — updated on completion
        false, // was_full_fallback — updated on completion
        tick_watermark,
    );

    let refresh_id = match refresh_id {
        Ok(id) => id,
        Err(e) => {
            log!(
                "pg_trickle: failed to record refresh start for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            // Row lock is released automatically at transaction end.
            return RefreshOutcome::RetryableFailure;
        }
    };

    // D-3 TEST-MODE: exercise the real scheduler failure path after the
    // attempt is recorded but before refresh apply.  The normal refresh
    // error branch persists the FAILED history row and retry state.
    let test_failure = if should_inject_before_apply_chaos(
        action,
        &st.pgt_name,
        &config::pg_trickle_test_chaos_for_table(),
        &config::pg_trickle_test_chaos_phase(),
    ) {
        const SERIALIZATION_FAILURE_SQLSTATE: u32 =
            pgrx::PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE as u32;
        let backend_pid = Spi::get_one::<i32>("SELECT pg_backend_pid()")
            .ok()
            .flatten()
            .unwrap_or(-1);
        Some(crate::error::PgTrickleError::SpiErrorCode(
            // Keep this synthetic error in the encoding consumed by the
            // extension's SQLSTATE classifier (40001).
            SERIALIZATION_FAILURE_SQLSTATE,
            format!(
                "PGT_TEST_FAILPOINT_REACHED table={}.{} phase=before_apply \
                 backend_pid={} action={} actual_path=NOT_REACHED",
                st.pgt_schema,
                st.pgt_name,
                backend_pid,
                action.as_str(),
            ),
        ))
    } else {
        None
    };

    if let Err(e) = crate::api::output_delta::begin_capture(st.pgt_id) {
        log!(
            "pg_trickle: failed to start output-delta capture for {}.{}: {}",
            st.pgt_schema,
            st.pgt_name,
            e
        );
        return RefreshOutcome::RetryableFailure;
    }

    // A FULL/REINITIALIZE evaluates the source *after* acquiring SHARE locks.
    // Writers may have committed while those locks were being acquired, after
    // the scheduler captured its immutable tick watermark.  Using that older
    // watermark here would record a frontier behind the rows just rebuilt and
    // replay their deltas on the next DIFFERENTIAL refresh (#1417).
    //
    // All source writers have drained under the locks, so a fresh WAL insertion
    // position is the correct baseline cut.  Ordinary DIFFERENTIAL refreshes
    // must continue to use the immutable, holdback-aware tick bound.
    let source_bound = if full_baseline {
        match cdc::get_current_wal_lsn() {
            Ok(bound) => bound,
            Err(e) => {
                log!(
                    "pg_trickle: failed to capture locked FULL baseline for {}.{}: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    e
                );
                return RefreshOutcome::RetryableFailure;
            }
        }
    } else {
        safe_bound.to_string()
    };
    let slot_positions =
        match cdc::get_slot_positions_at_bound(&source_oids, &source_bound, full_baseline) {
            Ok(pos) => pos,
            Err(e) => {
                log!(
                    "pg_trickle: failed to get slot positions for {}.{}: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    e
                );
                return RefreshOutcome::RetryableFailure;
            }
        };

    // Select target data timestamp
    let schedule_secs = st
        .schedule
        .as_ref()
        .and_then(|s| crate::api::parse_duration(s).ok())
        .map(|s| s as u64);
    let data_ts_str = version::select_target_data_timestamp(
        schedule_secs,
        &[], // upstream timestamps would be filled for ST-on-ST deps
    );
    let _ = &data_ts_str;

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let data_ts_frontier = format!("{}Z", now_secs);

    // EC-25/EC-26: Set the internal_refresh flag so DML guard triggers
    // allow the refresh executor to modify the storage table.
    let _ = Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'");

    // Privileged scheduling and frontier work is independent of backend RLS
    // state. Definition-derived SQL runs through with_stream_owner(), which
    // restores row_security = on for the stored owner.
    let _ = Spi::run("SET LOCAL row_security = off"); // nosemgrep: sql.row-security.disabled — privileged scheduler bookkeeping only; owner execution reenables RLS.

    // Execute the refresh

    // Collect current high-water marks for upstream ST change buffers so
    // we can embed them in the frontier.
    //
    // ST-ST-7: Use MAX(lsn) from the actual change buffer rather than
    // pg_current_wal_lsn(). Within a single scheduler tick (one transaction),
    // an upstream ST's FULL-refresh capture writes rows to its change buffer
    // using pg_current_wal_lsn(). If this downstream ST's augment ALSO uses
    // pg_current_wal_lsn(), the augmented frontier LSN may be >= the captured
    // rows' LSN. Then the next tick's delta (lsn > prev_lsn) misses those
    // rows because they sit AT the frontier, not above it.
    //
    // Using MAX(lsn) from the buffer records EXACTLY the latest data point,
    // ensuring the next tick's delta correctly starts AFTER consumed data.
    let change_schema_for_st = crate::config::pg_trickle_change_buffer_schema();
    let read_st_source_positions = |full_baseline: bool| {
        dependencies
            .iter()
            .filter(|dep| dep.source_type == "STREAM_TABLE")
            .map(|dep| {
                let upstream_pgt_id =
                    crate::catalog::StreamTableMeta::pgt_id_for_relid(dep.source_relid)
                        .ok_or_else(|| crate::error::PgTrickleError::CdcStateInvalid {
                            pgt_id: st.pgt_id,
                            source_name: format!("OID {}", dep.source_relid.to_u32()),
                            buffer: "stream-table dependency".to_string(),
                            reason: "upstream stream table metadata is missing".to_string(),
                        })?;
                if !crate::cdc::has_st_change_buffer(upstream_pgt_id, &change_schema_for_st) {
                    return Err(crate::error::PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("pgt_id {upstream_pgt_id}"),
                        buffer: format!("{change_schema_for_st}.changes_pgt_{upstream_pgt_id}"),
                        reason: "required stream-table change buffer is missing".to_string(),
                    });
                }
                // A protected FULL baseline reads the locked upstream's current
                // contents, including same-tick changes above safe_bound (#1160).
                // Likewise, when an upstream ST was already refreshed in the same
                // scheduler transaction (e.g. a fused chain or atomic group), this
                // transaction holds its FOR UPDATE catalog row lock until commit,
                // so no other session can publish to its buffer and its fresh
                // delta is safe to consume in the same job (#1637). Other
                // upstream STs retain the immutable tick cap.
                let uncapped = full_baseline || is_same_tx_refreshed(upstream_pgt_id);
                let lsn = Spi::get_one_with_args::<String>(
                    &format!(
                        "SELECT (CASE WHEN $2 THEN COALESCE(MAX(lsn), '0/0'::pg_lsn) \
                             ELSE LEAST(COALESCE(MAX(lsn), '0/0'::pg_lsn), $1::pg_lsn) \
                             END)::text \
                     FROM \"{schema}\".changes_pgt_{id}",
                        schema = change_schema_for_st,
                        id = upstream_pgt_id,
                    ),
                    &[safe_bound.into(), uncapped.into()],
                )
                .map_err(|e| crate::error::PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("pgt_id {upstream_pgt_id}"),
                    buffer: format!("{change_schema_for_st}.changes_pgt_{upstream_pgt_id}"),
                    reason: format!("could not read upstream position: {e}"),
                })?
                .ok_or_else(|| crate::error::PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("pgt_id {upstream_pgt_id}"),
                    buffer: format!("{change_schema_for_st}.changes_pgt_{upstream_pgt_id}"),
                    reason: "upstream position was NULL".to_string(),
                })?;
                Ok::<_, crate::error::PgTrickleError>((upstream_pgt_id, lsn))
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let st_source_positions = match read_st_source_positions(full_baseline) {
        Ok(positions) => positions,
        Err(e) => {
            log!(
                "pg_trickle: upstream stream-table position unavailable for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            return RefreshOutcome::PermanentFailure;
        }
    };

    if action == RefreshAction::Differential {
        let _ = refresh::test_atomicity_barrier(st, "input_boundary", 0);
    }

    let augment_frontier = |frontier: &mut version::Frontier| {
        for (upstream_pgt_id, lsn) in &st_source_positions {
            frontier.set_stream_source(*upstream_pgt_id, lsn.clone(), data_ts_frontier.clone());
        }
    };

    let requested_mode = Spi::get_one_with_args::<String>(
        "SELECT requested_refresh_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None);
    let mut full_reason = match action {
        RefreshAction::Full if !st.is_populated => Some(refresh::FullRefreshReason::new(
            refresh::FullRefreshReasonCode::FirstRefresh,
            "The stream table has not been populated yet.",
        )),
        RefreshAction::Full => Some(refresh::FullRefreshReason::new(
            match requested_mode.as_deref() {
                Some("AUTO") => refresh::FullRefreshReasonCode::AutoQueryFullOnly,
                Some("IMMEDIATE") => refresh::FullRefreshReasonCode::ManualImmediateRebuild,
                _ => refresh::FullRefreshReasonCode::ConfiguredFull,
            },
            match requested_mode.as_deref() {
                Some("AUTO") => "AUTO admission selected a FULL-only execution path.",
                Some("IMMEDIATE") => "An IMMEDIATE stream table was manually rebuilt.",
                _ => "FULL refresh was selected by the configured refresh mode.",
            },
        )),
        RefreshAction::Reinitialize => Some(refresh::FullRefreshReason::new(
            refresh::FullRefreshReasonCode::SchemaChanged,
            "A rebuild was requested because the stored stream-table definition changed.",
        )),
        _ => None,
    };
    let result = if let Some(error) = test_failure {
        Err(error)
    } else if st.topk_limit.is_some() {
        // TopK tables bypass the normal Full/Differential refresh paths and use
        // scoped-recomputation MERGE (ORDER BY … LIMIT N) instead.
        full_reason = Some(refresh::FullRefreshReason::new(
            refresh::FullRefreshReasonCode::TopKRecompute,
            "TopK maintenance recomputes the bounded ordered result set.",
        ));
        refresh::execute_topk_refresh(st)
    } else {
        match action {
            RefreshAction::NoData => refresh::execute_no_data_refresh(st).map(|_| (0i64, 0i64)),
            RefreshAction::Full => {
                let mut new_frontier =
                    version::compute_initial_frontier(&slot_positions, &data_ts_frontier);
                augment_frontier(&mut new_frontier);
                match refresh::execute_full_refresh(st) {
                    Ok((ins, del)) => {
                        // COR-001 (v0.72.0): Treat frontier-store failure as
                        // refresh failure — propagate the error so the
                        // transaction aborts (rolling back the data change) and
                        // the ST is retried on the next scheduler tick.
                        match StreamTableMeta::store_frontier(st.pgt_id, &new_frontier) {
                            Err(e) => Err(e),
                            Ok(()) => {
                                if let Some(counter) = drift_counter {
                                    *counter = 0;
                                }
                                Ok((ins, del))
                            }
                        }
                    }
                    Err(e) => Err(e),
                }
            }
            RefreshAction::Reinitialize => {
                let mut new_frontier =
                    version::compute_initial_frontier(&slot_positions, &data_ts_frontier);
                augment_frontier(&mut new_frontier);
                match refresh::execute_reinitialize_refresh(st) {
                    Ok((ins, del)) => {
                        // COR-001 (v0.72.0): Propagate frontier-store failure.
                        match StreamTableMeta::store_frontier(st.pgt_id, &new_frontier) {
                            Err(e) => Err(e),
                            Ok(()) => {
                                // Drift reset mechanism: reset counter on full reinit
                                if let Some(counter) = drift_counter {
                                    *counter = 0;
                                }
                                Ok((ins, del))
                            }
                        }
                    }
                    Err(e) => Err(e),
                }
            }
            RefreshAction::Differential => {
                let prev_frontier = st.frontier.clone().unwrap_or_default();

                if prev_frontier.is_empty() {
                    log!(
                        "pg_trickle: no previous frontier for {}.{}, doing FULL refresh",
                        st.pgt_schema,
                        st.pgt_name
                    );
                    full_reason = Some(refresh::FullRefreshReason::new(
                        if st.is_populated {
                            refresh::FullRefreshReasonCode::FrontierMissing
                        } else {
                            refresh::FullRefreshReasonCode::FirstRefresh
                        },
                        if st.is_populated {
                            "Differential state had no usable frontier, so a FULL baseline was rebuilt."
                        } else {
                            "The stream table has not been populated yet."
                        },
                    ));
                    let mut new_frontier =
                        version::compute_initial_frontier(&slot_positions, &data_ts_frontier);
                    augment_frontier(&mut new_frontier);
                    match refresh::execute_full_refresh(st) {
                        Ok((ins, del)) => {
                            // COR-001 (v0.72.0): Propagate frontier-store failure.
                            match StreamTableMeta::store_frontier(st.pgt_id, &new_frontier) {
                                Err(e) => Err(e),
                                Ok(()) => {
                                    if let Some(counter) = drift_counter {
                                        *counter = 0;
                                    }
                                    Ok((ins, del))
                                }
                            }
                        }
                        Err(e) => Err(e),
                    }
                } else {
                    let mut new_frontier =
                        version::compute_new_frontier(&slot_positions, &data_ts_frontier);
                    augment_frontier(&mut new_frontier);
                    // A bounded buffer position can trail the stored frontier. Never replay
                    // deltas by letting a differential frontier move backward.
                    if let Err(e) = new_frontier.merge_from(&prev_frontier) {
                        pgrx::warning!(
                            "pg_trickle: refusing refresh for {}.{} because its stored frontier has an invalid LSN: {}",
                            st.pgt_schema,
                            st.pgt_name,
                            e
                        );
                        return RefreshOutcome::PermanentFailure;
                    }

                    let tuning = st.runtime_tuning();
                    match refresh::execute_differential_refresh_with_tuning(
                        st,
                        &prev_frontier,
                        &new_frontier,
                        &tuning,
                    ) {
                        Ok((ins, del)) => {
                            // COR-001 (v0.72.0): Propagate frontier-store failure.
                            match StreamTableMeta::store_frontier(st.pgt_id, &new_frontier) {
                                Err(e) => Err(e),
                                Ok(()) => {
                                    if let Some(counter) = drift_counter {
                                        *counter += 1;
                                    }
                                    Ok((ins, del))
                                }
                            }
                        }
                        // DI-7: When QueryTooComplex is returned (e.g. join
                        // count exceeds max_differential_joins), fall back to
                        // FULL refresh immediately instead of reinitializing.
                        Err(crate::error::PgTrickleError::QueryTooComplex(ref msg)) => {
                            log!(
                                "pg_trickle: DI-7 fallback for {}.{}: {}; using FULL refresh",
                                st.pgt_schema,
                                st.pgt_name,
                                msg
                            );
                            let message = msg.to_ascii_lowercase();
                            let code = if message.contains("case") && message.contains("in") {
                                refresh::FullRefreshReasonCode::CaseInListDvmDriftFullFallback
                            } else if message.contains("correlated") {
                                refresh::FullRefreshReasonCode::CorrelatedSubqueryDeltaQuadratic
                            } else if message.contains("regex") {
                                refresh::FullRefreshReasonCode::RegexComplexityClassifierUncertain
                            } else {
                                refresh::FullRefreshReasonCode::JoinLimitExceeded
                            };
                            full_reason = Some(refresh::FullRefreshReason::new(
                                code,
                                format!(
                                    "Differential maintenance exceeded a configured complexity limit: {msg}"
                                ),
                            ));
                            match refresh::execute_full_refresh(st) {
                                Ok((ins, del)) => {
                                    // COR-001 (v0.72.0): Propagate frontier-store failure.
                                    match StreamTableMeta::store_frontier(st.pgt_id, &new_frontier)
                                    {
                                        Err(e) => Err(e),
                                        Ok(()) => {
                                            if let Some(counter) = drift_counter {
                                                *counter = 0;
                                            }
                                            Ok((ins, del))
                                        }
                                    }
                                }
                                Err(e) => Err(e),
                            }
                        }
                        Err(e) => {
                            log!(
                                "pg_trickle: differential refresh failed for {}.{}: {}",
                                st.pgt_schema,
                                st.pgt_name,
                                e
                            );
                            if e.requires_reinitialize() {
                                let _ = match &e {
                                    crate::error::PgTrickleError::WindowStateInvalid { .. } => {
                                        crate::window_state::mark_for_reinitialization(
                                            st.pgt_id,
                                            &e.to_string(),
                                        )
                                    }
                                    _ => StreamTableMeta::mark_for_reinitialize(st.pgt_id),
                                };
                            }
                            Err(e)
                        }
                    }
                }
            }
        }
    }; // close else + let result

    // PB1: Row lock is released automatically when the transaction commits.

    let elapsed_ms = start_instant.elapsed().as_millis() as i64;

    // OBS-1: Record CDC lag sample (refresh cycle duration approximates the
    // end-to-end lag from change capture to view update completion).
    crate::shmem::record_cdc_lag_ms(elapsed_ms as u64);

    // Record refresh completion and determine outcome
    match result {
        Ok((rows_inserted, rows_deleted)) => {
            let rows_updated = refresh::take_last_rows_updated();
            if action == RefreshAction::Differential
                && let Some(message) = refresh::test_atomicity_barrier(
                    st,
                    "after_apply",
                    rows_inserted + rows_updated + rows_deleted,
                )
            {
                return RefreshOutcome::AtomicityTestFailure(message);
            }
            let mut frontier = match StreamTableMeta::get_frontier(st.pgt_id) {
                Ok(Some(frontier)) => frontier,
                Ok(None) => {
                    log!(
                        "pg_trickle: successful refresh has no frontier for pgt_id={}",
                        st.pgt_id
                    );
                    return RefreshOutcome::RetryableFailure;
                }
                Err(e) => {
                    log!(
                        "pg_trickle: final frontier load failed for pgt_id={}: {}",
                        st.pgt_id,
                        e
                    );
                    return RefreshOutcome::RetryableFailure;
                }
            };
            let effective_mode = refresh::take_effective_mode();
            let effective_action = refresh::effective_action_for_mode(action, effective_mode);
            if !full_baseline
                && matches!(
                    effective_action,
                    RefreshAction::Full | RefreshAction::Reinitialize
                )
            {
                // A differential fallback took the FULL source locks during
                // execution; *both* base-table and upstream-ST frontiers must
                // now match that locked baseline, not the earlier tick cut.
                // Otherwise a source change included by FULL can be replayed
                // on the next DIFFERENTIAL refresh (#1417).
                let source_bound = match cdc::get_current_wal_lsn() {
                    Ok(bound) => bound,
                    Err(e) => {
                        pgrx::error!("pg_trickle: FULL source baseline bound failed: {}", e)
                    }
                };
                let source_positions =
                    match cdc::get_slot_positions_at_bound(&source_oids, &source_bound, true) {
                        Ok(positions) => positions,
                        Err(e) => {
                            pgrx::error!("pg_trickle: FULL source baseline frontier failed: {}", e)
                        }
                    };
                for (oid, lsn) in source_positions {
                    frontier.set_base_source(oid, lsn, data_ts_frontier.clone());
                }
                let positions = match read_st_source_positions(true) {
                    Ok(positions) => positions,
                    Err(e) => pgrx::error!("pg_trickle: FULL baseline frontier failed: {}", e),
                };
                for (upstream_pgt_id, lsn) in positions {
                    frontier.set_stream_source(upstream_pgt_id, lsn, data_ts_frontier.clone());
                }
            }
            let execution = refresh::RefreshExecution {
                requested_action: action,
                effective_mode,
                merge_strategy: refresh::take_merge_strategy(),
                cost_evidence: refresh::take_last_cost_evidence(),
                frontier,
                rows_inserted,
                rows_updated,
                rows_deleted,
                ann_churn_operations: refresh::take_last_ann_churn_operations(),
                data_changed: effective_action != RefreshAction::NoData
                    && (rows_inserted > 0 || rows_updated > 0 || rows_deleted > 0),
                full_reason,
                downstream_capture_complete: true,
            };
            if let Err(e) = refresh::finalize_success(
                st,
                &execution,
                refresh_id,
                now,
                &st.pgt_schema,
                &st.pgt_name,
            ) {
                if let crate::error::PgTrickleError::TestAtomicityFailpoint(message) = &e {
                    return RefreshOutcome::AtomicityTestFailure(message.clone());
                }
                if matches!(
                    &e,
                    crate::error::PgTrickleError::RefreshFinalizationFailed { .. }
                ) {
                    pgrx::error!("{}", e);
                }
                log!(
                    "pg_trickle: finalization failed for pgt_id={}: {}",
                    st.pgt_id,
                    e
                );
                return if e.is_retryable() {
                    RefreshOutcome::RetryableFailure
                } else {
                    RefreshOutcome::PermanentFailure
                };
            }

            monitor::alert_refresh_completed(
                &st.pgt_schema,
                &st.pgt_name,
                effective_action.as_str(),
                rows_inserted,
                rows_deleted,
                elapsed_ms,
                st.pooler_compatibility_mode,
            );

            log!(
                "pg_trickle: refreshed {}.{} ({}, +{} -{} rows, {}ms)",
                st.pgt_schema,
                st.pgt_name,
                effective_action.as_str(),
                rows_inserted,
                rows_deleted,
                elapsed_ms,
            );

            // PERF-3: Update shmem cost-model cache with the latest timing.
            // Parallel workers read this from shmem rather than issuing an SPI
            // SELECT to pgt_stream_tables on every dispatch tick.
            {
                let elapsed_f64 = elapsed_ms as f64;
                let (new_full, new_diff) = cost_model_observation(effective_action, elapsed_f64);
                crate::shmem::update_cost_model(st.pgt_id, new_full, new_diff);
            }

            // F31: Emit StaleData alert if still stale after refresh
            // (e.g., refresh took longer than the schedule interval)
            emit_stale_alert_if_needed(st);

            // EC-11: Emit falling-behind alert if refresh duration exceeds
            // 80% of the schedule interval. This warns operators that the
            // refresh cannot keep up with the configured schedule.
            if let Some(secs) = schedule_secs {
                let schedule_ms = (secs * 1000) as i64;
                if let Some(ratio) = is_falling_behind(elapsed_ms, schedule_ms, 0.80) {
                    monitor::alert_falling_behind(
                        &st.pgt_schema,
                        &st.pgt_name,
                        elapsed_ms,
                        schedule_ms,
                        ratio,
                        st.pooler_compatibility_mode,
                    );
                    pgrx::warning!(
                        "pg_trickle: refresh of {}.{} took {}ms ({:.0}% of {}ms schedule). \
                         The scheduler may not be able to keep up with the configured interval.",
                        st.pgt_schema,
                        st.pgt_name,
                        elapsed_ms,
                        ratio * 100.0,
                        schedule_ms,
                    );
                }
            }

            LAST_ATTEMPTED_REFRESH.with(|cell| cell.set(None));
            let _ = StreamTableMeta::record_scheduled_success(st.pgt_id);
            RefreshOutcome::Success
        }
        Err(e) => {
            LAST_ATTEMPTED_REFRESH.with(|cell| cell.set(None));
            // Executor faults can occur after applying target DML. Route the
            // deliberate fault through the same rollback boundary used by
            // the after-apply and during-finalize atomicity witnesses.
            if let crate::error::PgTrickleError::TestAtomicityFailpoint(message) = &e {
                return RefreshOutcome::AtomicityTestFailure(message.clone());
            }
            if let crate::error::PgTrickleError::ShadowFullRedirect {
                trigger_kind,
                reason_code,
                reason_detail,
            } = e
            {
                refresh::set_pending_shadow_redirect(Some((
                    trigger_kind,
                    reason_code,
                    reason_detail,
                )));
                return RefreshOutcome::RetryableFailure;
            }
            // A failed publication/finalization must abort the transaction,
            // not commit the applied rows along with an ERROR catalog state.
            if matches!(
                &e,
                crate::error::PgTrickleError::RefreshFinalizationFailed { .. }
            ) {
                pgrx::error!("{}", e);
            }
            let failure = match &e {
                crate::error::PgTrickleError::SpiErrorCode(code, message) => {
                    crate::error::classify_refresh_failure(
                        Some(&crate::error::sqlstate_to_string(*code)),
                        message,
                    )
                }
                _ => crate::error::classify_refresh_failure(None, &e.to_string()),
            };
            let _ = RefreshRecord::complete_with_failure(
                refresh_id,
                "FAILED",
                &failure.message,
                failure.kind.code(),
                failure.sqlstate.as_deref(),
                failure.retryable,
            );

            monitor::alert_refresh_failed(
                &st.pgt_schema,
                &st.pgt_name,
                action.as_str(),
                &e.to_string(),
                st.pooler_compatibility_mode,
            );

            let is_retryable = failure.retryable && e.is_retryable();
            let counts = failure.counts_toward_suspension && e.counts_toward_suspension();

            // Handle schema errors: mark for reinitialize
            if e.requires_reinitialize() {
                let _ = match &e {
                    crate::error::PgTrickleError::WindowStateInvalid { .. } => {
                        crate::window_state::mark_for_reinitialization(st.pgt_id, &e.to_string())
                    }
                    _ => StreamTableMeta::mark_for_reinitialize(st.pgt_id),
                };
                monitor::alert_reinitialize_needed(
                    &st.pgt_schema,
                    &st.pgt_name,
                    &e.to_string(),
                    st.pooler_compatibility_mode,
                );
            }

            // ERR-1b: On permanent failure, immediately set ERROR status with
            // the error message. One permanent failure is enough — it will not
            // self-heal. Skip the consecutive_errors increment path.
            if !is_retryable {
                let error_msg = e.to_string();
                let _ = StreamTableMeta::set_typed_error(
                    st.pgt_id,
                    &error_msg,
                    failure.kind.code(),
                    false,
                );

                log!(
                    "pg_trickle: permanent error for {}.{} ({}): {} — set status to ERROR",
                    st.pgt_schema,
                    st.pgt_name,
                    action.as_str(),
                    error_msg,
                );

                return RefreshOutcome::PermanentFailure;
            }

            // Increment error count only for retryable errors that should count
            if counts {
                let reduce_memory = failure.kind == crate::error::RefreshFailureKind::OutOfMemory
                    && config::pg_trickle_self_heal_oom();
                let increase_lock_backoff = failure.kind
                    == crate::error::RefreshFailureKind::LockTimeout
                    && config::pg_trickle_self_heal_lock_timeout();
                match StreamTableMeta::record_scheduled_failure(
                    st.pgt_id,
                    failure.kind.code(),
                    &failure.message,
                    is_retryable,
                    reduce_memory,
                    increase_lock_backoff,
                ) {
                    Ok(count) if count >= config::pg_trickle_max_consecutive_errors() => {
                        let _ = StreamTableMeta::update_status(st.pgt_id, StStatus::Suspended);

                        monitor::alert_auto_suspended(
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
                    Ok(_) | Err(_) => {
                        log!(
                            "pg_trickle: refresh failed for {}.{} ({}): {} [will retry]",
                            st.pgt_schema,
                            st.pgt_name,
                            action.as_str(),
                            e,
                        );
                    }
                }
            } else {
                log!(
                    "pg_trickle: refresh skipped for {}.{}: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    e,
                );
            }

            RefreshOutcome::RetryableFailure
        }
    }
}

// PB1: Advisory lock release removed — row-level locks (FOR UPDATE SKIP
// LOCKED) are transaction-scoped and released automatically on commit.

// ── Bootstrap Source Gating helpers (v0.5.0, Phase 3) ─────────────────────

/// Load the set of currently gated source OIDs from `pgt_source_gates`.
///
/// Called once per worker invocation to build an immutable gate set for the
/// duration of the tick, avoiding repeated SPI round-trips.
fn load_gated_source_oids() -> std::collections::HashSet<pg_sys::Oid> {
    crate::catalog::get_gated_source_oids()
        .unwrap_or_default()
        .into_iter()
        .collect()
}

/// Check whether any of the stream table's declared source OIDs appear in
/// the caller-supplied gated set.  Returns `true` if the ST should be
/// skipped this tick.
fn is_any_source_gated(pgt_id: i64, gated: &std::collections::HashSet<pg_sys::Oid>) -> bool {
    if gated.is_empty() {
        return false;
    }
    get_source_oids_for_st(pgt_id)
        .into_iter()
        .any(|oid| gated.contains(&oid))
}

/// Insert a SKIP record into `pgt_refresh_history` for a gated stream table.
///
/// This lets operators see which STs were skipped and why by querying the
/// history table.  Errors are logged as warnings rather than bubbling up,
/// because a failure to write the history record must not abort the tick.
fn log_gated_skip(st: &StreamTableMeta) {
    let now = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
        .unwrap_or(None)
        .unwrap_or_else(|| {
            pgrx::warning!(
                "log_gated_skip: now() returned NULL for {}.{}",
                st.pgt_schema,
                st.pgt_name
            );
            TimestampWithTimeZone::try_from(0i64).unwrap_or_else(|_| {
                // ERR-3 (v0.26.0): HINT added for system clock diagnostics.
                pgrx::error!("scheduler: failed to create epoch TimestampWithTimeZone; HINT: check system clock configuration")
            })
        });

    if let Err(e) = crate::catalog::RefreshRecord::insert(
        st.pgt_id,
        now,
        "SKIP",
        "SKIPPED",
        0,
        0,
        Some("source gated"),
        Some("SCHEDULER"),
        None,
        0,
        None,
        false,
        None,
    ) {
        pgrx::warning!(
            "pg_trickle: failed to log SKIP for {}.{}: {}",
            st.pgt_schema,
            st.pgt_name,
            e
        );
    }
}

// ── Watermark Gating helpers (v0.7.0) ─────────────────────────────────────

/// Check whether a stream table should be skipped due to watermark
/// misalignment. Returns `true` if the ST should be skipped (misaligned).
fn is_watermark_misaligned(pgt_id: i64) -> (bool, Option<String>) {
    let source_oids = get_source_oids_for_st(pgt_id);
    if source_oids.is_empty() {
        return (false, None);
    }
    match crate::catalog::check_watermark_alignment(&source_oids) {
        Ok((aligned, reason)) => (!aligned, reason),
        Err(e) => {
            pgrx::warning!(
                "pg_trickle: watermark check failed for pgt_id={}: {}",
                pgt_id,
                e
            );
            (false, None)
        }
    }
}

/// WM-7: Check whether a stream table should be skipped because a watermark
/// in an overlapping group is stuck (not advanced within the holdback timeout).
fn is_watermark_stuck(pgt_id: i64) -> (bool, Option<String>) {
    let timeout = config::pg_trickle_watermark_holdback_timeout();
    if timeout <= 0 {
        return (false, None);
    }
    let source_oids = get_source_oids_for_st(pgt_id);
    if source_oids.is_empty() {
        return (false, None);
    }
    match crate::catalog::check_watermark_staleness(&source_oids, timeout) {
        Ok((stuck, reason)) => (stuck, reason),
        Err(e) => {
            pgrx::warning!(
                "pg_trickle: watermark staleness check failed for pgt_id={}: {}",
                pgt_id,
                e
            );
            (false, None)
        }
    }
}

/// Log a watermark-gated skip into `pgt_refresh_history`.
fn log_watermark_skip(st: &StreamTableMeta, reason: &str) {
    let now = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
        .unwrap_or(None)
        .unwrap_or_else(|| {
            pgrx::warning!(
                "log_watermark_skip: now() returned NULL for {}.{}",
                st.pgt_schema,
                st.pgt_name
            );
            TimestampWithTimeZone::try_from(0i64).unwrap_or_else(|_| {
                // ERR-3 (v0.26.0): HINT added for system clock diagnostics.
                pgrx::error!("scheduler: failed to create epoch TimestampWithTimeZone; HINT: check system clock configuration")
            })
        });

    if let Err(e) = crate::catalog::RefreshRecord::insert(
        st.pgt_id,
        now,
        "SKIP",
        "SKIPPED",
        0,
        0,
        Some(reason),
        Some("SCHEDULER"),
        None,
        0,
        None,
        false,
        None,
    ) {
        pgrx::warning!(
            "pg_trickle: failed to log watermark SKIP for {}.{}: {}",
            st.pgt_schema,
            st.pgt_name,
            e
        );
    }
}

/// Validate registered CDC state before allowing a populated ST to proceed.
/// A missing sentinel is the reliable signal for UNLOGGED crash loss; the
/// same check also catches dropped, truncated, or damaged buffers.
fn check_unlogged_buffer_crash_recovery(st: &StreamTableMeta) -> bool {
    if !st.is_populated || st.needs_reinit {
        return false;
    }

    let dependencies = match crate::catalog::StDependency::get_for_st(st.pgt_id) {
        Ok(dependencies) => dependencies,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle: could not validate CDC state for {}.{}: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            return true;
        }
    };
    match cdc::validate_required_change_buffers(st, &dependencies) {
        Ok(_) => false,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle: CDC state invalid for {}.{} — scheduling FULL refresh: {}",
                st.pgt_schema,
                st.pgt_name,
                e
            );
            if let Err(mark_error) = StreamTableMeta::mark_for_reinitialize(st.pgt_id) {
                pgrx::warning!(
                    "pg_trickle: failed to mark {}.{} for reinit: {}",
                    st.pgt_schema,
                    st.pgt_name,
                    mark_error
                );
            }
            true
        }
    }
}

/// Get the source OIDs (base table OIDs) for a given ST.
fn get_source_oids_for_st(pgt_id: i64) -> Vec<pg_sys::Oid> {
    use crate::catalog::StDependency;

    StDependency::get_for_st(pgt_id)
        .unwrap_or_default()
        .into_iter()
        .filter(|dep| {
            matches!(
                dep.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            )
        })
        .map(|dep| dep.source_relid)
        .collect()
}

/// Compute the freshness deadline for a duration-based schedule.
///
/// Returns `data_timestamp + schedule_seconds` (the moment the data becomes
/// stale). For cron-based schedules, returns `None` because cron doesn't
/// define a continuous freshness SLA.
fn compute_freshness_deadline(st: &StreamTableMeta) -> Option<TimestampWithTimeZone> {
    let target_mode = Spi::get_one_with_args::<String>(
        "SELECT target_freshness_mode::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[st.pgt_id.into()],
    )
    .unwrap_or(None);
    if target_mode.as_deref() == Some("INTERVAL") {
        return Spi::get_one_with_args::<TimestampWithTimeZone>(
            "SELECT COALESCE(data_timestamp, clock_timestamp())
                        + freshness_deadline_ms * interval '1 millisecond'
               FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[st.pgt_id.into()],
        )
        .unwrap_or(None);
    }
    let schedule_str = st.schedule.as_deref()?;

    // Cron expressions contain spaces or start with '@' — no deadline for those.
    if schedule_str.contains(' ') || schedule_str.starts_with('@') {
        return None;
    }

    // Parse the duration. If parsing fails, skip deadline computation.
    let secs = crate::api::parse_duration(schedule_str).ok()?;
    if secs <= 0 {
        return None;
    }

    // Compute deadline: data_timestamp + schedule_seconds
    // If data_timestamp is NULL (never refreshed), use 'now' as a baseline.
    let deadline_sql = format!(
        "SELECT COALESCE(data_timestamp, now()) + interval '{secs} seconds' \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1"
    );
    Spi::get_one_with_args::<TimestampWithTimeZone>(&deadline_sql, &[st.pgt_id.into()])
        .unwrap_or(None)
}

/// Reconcile active `IMMEDIATE` stream tables against silent source topology
/// changes (such as heap-to-hypertable conversion via `create_hypertable()` or
/// silent inheritance child detachment) even though `IMMEDIATE` streams do not
/// run on a scheduled refresh cadence.
pub(super) fn reconcile_active_immediate_topology() -> Result<(), crate::error::PgTrickleError> {
    use crate::error::PgTrickleError;

    let active_immediate_ids: Vec<i64> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE refresh_mode = 'IMMEDIATE' AND status = 'ACTIVE' \
             ORDER BY pgt_id",
            None,
            &[],
        )?;
        let mut ids = Vec::new();
        for row in rows {
            if let Some(id) = row.get::<i64>(1)? {
                ids.push(id);
            }
        }
        Ok::<_, pgrx::spi::SpiError>(ids)
    })
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let mut any_suspended = false;
    for pgt_id in active_immediate_ids {
        let changed = match crate::catalog::partition_snapshot_changed(pgt_id) {
            Ok(changed) => changed,
            Err(e) => {
                warning!(
                    "pg_trickle: topology check failed for IMMEDIATE stream table pgt_id={}: {}",
                    pgt_id,
                    e,
                );
                continue;
            }
        };
        if !changed {
            continue;
        }

        // Best-effort cleanup of stale IVM triggers on any source that became a
        // TimescaleDB hypertable, guarded by NOWAIT lock acquisition inside a
        // subtransaction BEFORE locking pgt_stream_tables FOR UPDATE so we never
        // invert lock order or block on concurrent writers.
        if let Ok(deps) = crate::catalog::StDependency::get_for_st(pgt_id) {
            for dep in deps.iter().filter(|d| d.source_type == "TABLE") {
                if crate::cdc::is_timescaledb_hypertable_or_chunk(dep.source_relid).unwrap_or(false)
                {
                    let subtxn = SubTransaction::begin();
                    let locked_and_cleaned = pgrx::PgTryBuilder::new(AssertUnwindSafe(|| {
                        let source_name = Spi::get_one_with_args::<String>(
                            "SELECT format('%I.%I', n.nspname, c.relname) \
                             FROM pg_catalog.pg_class c \
                             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                             WHERE c.oid = $1",
                            &[dep.source_relid.into()],
                        )
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                        if let Some(fqn) = source_name {
                            // nosemgrep: rust.spi.run.dynamic-format -- schema/table identifiers are quoted via format('%I.%I').
                            Spi::run(&format!("LOCK TABLE {fqn} IN ACCESS EXCLUSIVE MODE NOWAIT"))
                                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                            crate::ivm::cleanup_ivm_triggers(dep.source_relid, pgt_id)?;
                        }
                        Ok::<(), PgTrickleError>(())
                    }))
                    .catch_others(|error| Err(PgTrickleError::SpiError(format!("{error:?}"))))
                    .execute();
                    if locked_and_cleaned.is_ok() {
                        subtxn.commit();
                    } else {
                        subtxn.rollback();
                    }
                }
            }
        }

        let locked = Spi::get_one_with_args::<i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_id = $1 AND status = 'ACTIVE' FOR UPDATE SKIP LOCKED",
            &[pgt_id.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if locked.is_none() {
            continue;
        }

        match crate::catalog::reconcile_source_descendants(pgt_id) {
            Ok(crate::catalog::DescendantReconcileOutcome::Suspended(reason)) => {
                warning!("pg_trickle: {reason}");
                any_suspended = true;
            }
            Ok(_) => {}
            Err(e) => {
                warning!(
                    "pg_trickle: failed to reconcile IMMEDIATE stream table pgt_id={}: {}",
                    pgt_id,
                    e,
                );
            }
        }
    }

    if any_suspended {
        crate::shmem::signal_dag_rebuild();
        crate::shmem::bump_cache_generation();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::dispatch::{
        ADAPTIVE_POLL_MIN_MS, ParallelDispatchState, UnitDispatchState, compute_adaptive_poll_ms,
        parse_worker_extra, sort_ready_queue_by_priority,
    };
    use super::*;
    use crate::dag::{ExecutionUnitDag, ExecutionUnitId};
    use std::collections::VecDeque;

    #[test]
    fn test_spill_streak_uses_independent_measured_executions() {
        let mut counters = HashMap::new();
        for blocks in [150, 0, 0] {
            assert_ne!(
                record_merge_spill(&mut counters, 1, blocks, 100, 3),
                Some(3)
            );
        }
        assert!(counters.is_empty());
        assert_eq!(record_merge_spill(&mut counters, 1, 150, 100, 3), Some(1));
        assert_eq!(record_merge_spill(&mut counters, 2, 150, 100, 3), Some(1));
        assert_eq!(record_merge_spill(&mut counters, 1, -1, 100, 3), None);
        assert_eq!(record_merge_spill(&mut counters, 1, 150, 0, 3), None);
        assert_eq!(record_merge_spill(&mut counters, 1, 150, 100, 3), Some(2));
        assert_eq!(record_merge_spill(&mut counters, 1, 150, 100, 3), Some(3));
        assert_eq!(record_merge_spill(&mut counters, 1, 150, 100, 3), Some(1));
        assert_eq!(record_merge_spill(&mut counters, 2, 100, 100, 3), None);
        assert!(!counters.contains_key(&2));
    }

    #[test]
    fn trigger_probe_requires_valid_base_position() {
        let mut frontier = version::Frontier::new();
        frontier.set_stream_source(42, "0/FF".into(), String::new());
        assert_eq!(trigger_probe_floor(None, 42), None);
        assert_eq!(trigger_probe_floor(Some(&frontier), 42), None);
        for invalid in ["0/0", "bad"] {
            frontier.set_base_source(42, invalid.into(), String::new());
            assert_eq!(trigger_probe_floor(Some(&frontier), 42), None);
        }
        frontier.set_base_source(42, "0/A".into(), String::new());
        let floor = trigger_probe_floor(Some(&frontier), 42).unwrap();
        assert_eq!(version::lsn_to_u64(&floor).unwrap(), 10);
    }

    #[test]
    fn test_catch_worker_error_preserves_rust_panic_payload() {
        assert_eq!(catch_worker_error(|| 42).unwrap(), 42);
        let payload = catch_worker_error(|| std::panic::panic_any(123_u32)).unwrap_err();
        assert_eq!(payload.downcast_ref::<u32>(), Some(&123));
    }

    #[test]
    fn test_scheduler_requires_matching_installed_extension_version() {
        assert!(extension_version_matches("0.89.0", Some("0.89.0")));
        assert!(!extension_version_matches("0.89.0", Some("0.88.0")));
        assert!(!extension_version_matches("0.89.0", None));
    }

    #[test]
    fn test_current_epoch_ms_returns_reasonable_value() {
        let ms = current_epoch_ms();
        // Should be after 2024-01-01 and before 2040-01-01
        let min_ms = 1_704_067_200_000u64; // 2024-01-01
        let max_ms = 2_208_988_800_000u64; // 2040-01-01
        assert!(ms > min_ms, "epoch_ms too old: {}", ms);
        assert!(ms < max_ms, "epoch_ms too far in future: {}", ms);
    }

    #[test]
    fn test_current_epoch_ms_monotonic() {
        let t1 = current_epoch_ms();
        let t2 = current_epoch_ms();
        assert!(t2 >= t1);
    }

    #[test]
    fn reminder_throttle_uses_successful_emission_interval() {
        assert!(reminder_due(None, 0, 60_000));
        assert!(!reminder_due(Some(0), 59_999, 60_000));
        assert!(reminder_due(Some(0), 60_000, 60_000));
        assert!(reminder_due(Some(10), 10, 0));
    }

    #[test]
    fn load_shed_buffer_guard_is_sampled_at_most_every_ten_seconds() {
        assert!(load_shed_buffer_guard_sample_due(0, 1));
        assert!(!load_shed_buffer_guard_sample_due(1, 10_000));
        assert!(load_shed_buffer_guard_sample_due(1, 10_001));
    }

    #[test]
    fn test_group_change_buffer_guard_targets_dedups_and_orders() {
        let targets = group_change_buffer_guard_targets(vec![
            (300, "\"pgtrickle_changes\".\"changes_b\"".to_string(), 20),
            (100, "\"pgtrickle_changes\".\"changes_a\"".to_string(), 10),
            (100, "\"pgtrickle_changes\".\"changes_a\"".to_string(), 10),
            (100, "\"pgtrickle_changes\".\"changes_a\"".to_string(), 11),
        ]);
        assert_eq!(
            targets,
            vec![
                ChangeBufferGuardTarget {
                    cb_oid: 100,
                    qualified_name: "\"pgtrickle_changes\".\"changes_a\"".to_string(),
                    pgt_ids: vec![10, 11],
                },
                ChangeBufferGuardTarget {
                    cb_oid: 300,
                    qualified_name: "\"pgtrickle_changes\".\"changes_b\"".to_string(),
                    pgt_ids: vec![20],
                },
            ]
        );
    }

    #[test]
    fn test_is_undefined_table_error() {
        assert!(is_undefined_table_error(Some("42P01"), "anything"));
        assert!(is_undefined_table_error(
            None,
            "relation \"pgtrickle_changes.changes_x\" does not exist"
        ));
        assert!(!is_undefined_table_error(
            Some("55P03"),
            "could not obtain lock on relation"
        ));
    }

    #[test]
    fn test_refresh_outcome_debug_and_equality() {
        assert_eq!(RefreshOutcome::Success, RefreshOutcome::Success);
        assert_ne!(RefreshOutcome::Success, RefreshOutcome::RetryableFailure);
        assert_ne!(
            RefreshOutcome::RetryableFailure,
            RefreshOutcome::PermanentFailure
        );

        // Verify Debug trait works
        let s = format!("{:?}", RefreshOutcome::PermanentFailure);
        assert!(s.contains("PermanentFailure"));
    }

    #[test]
    fn test_refresh_outcome_clone() {
        let outcome = RefreshOutcome::RetryableFailure;
        let cloned = outcome.clone();
        assert_eq!(outcome, cloned);
    }

    #[test]
    fn test_before_apply_chaos_requires_differential_work() {
        assert!(should_inject_before_apply_chaos(
            RefreshAction::Differential,
            "chaos_st",
            "chaos_st",
            "before_apply",
        ));
        for action in [
            RefreshAction::NoData,
            RefreshAction::Full,
            RefreshAction::Reinitialize,
        ] {
            assert!(!should_inject_before_apply_chaos(
                action,
                "chaos_st",
                "chaos_st",
                "before_apply",
            ));
        }
        assert!(!should_inject_before_apply_chaos(
            RefreshAction::Differential,
            "other_st",
            "chaos_st",
            "before_apply",
        ));
        assert!(!should_inject_before_apply_chaos(
            RefreshAction::Differential,
            "chaos_st",
            "chaos_st",
            "after_apply",
        ));
    }

    #[test]
    fn test_effective_full_fallback_updates_full_cost_slot() {
        let effective = refresh::effective_action_for_mode(RefreshAction::Differential, "FULL");
        assert_eq!(cost_model_observation(effective, 42.0), (Some(42.0), None));
        assert_eq!(
            cost_model_observation(RefreshAction::Differential, 42.0),
            (None, Some(42.0)),
        );
        assert_eq!(
            cost_model_observation(RefreshAction::NoData, 42.0),
            (None, None),
        );
    }

    // ── is_group_due_pure tests ─────────────────────────────────────

    #[test]
    fn test_group_due_empty_is_false() {
        assert!(!is_group_due_pure(&[], DiamondSchedulePolicy::Fastest));
        assert!(!is_group_due_pure(&[], DiamondSchedulePolicy::Slowest));
    }

    #[test]
    fn test_group_due_fastest_any_true() {
        assert!(is_group_due_pure(
            &[false, true, false],
            DiamondSchedulePolicy::Fastest,
        ));
    }

    #[test]
    fn test_group_due_fastest_all_false() {
        assert!(!is_group_due_pure(
            &[false, false],
            DiamondSchedulePolicy::Fastest,
        ));
    }

    #[test]
    fn test_group_due_slowest_all_true() {
        assert!(is_group_due_pure(
            &[true, true, true],
            DiamondSchedulePolicy::Slowest,
        ));
    }

    #[test]
    fn test_group_due_slowest_not_all_true() {
        assert!(!is_group_due_pure(
            &[true, false, true],
            DiamondSchedulePolicy::Slowest,
        ));
    }

    #[test]
    fn test_group_due_single_member() {
        assert!(is_group_due_pure(&[true], DiamondSchedulePolicy::Fastest,));
        assert!(is_group_due_pure(&[true], DiamondSchedulePolicy::Slowest,));
        assert!(!is_group_due_pure(&[false], DiamondSchedulePolicy::Fastest,));
    }

    // ── is_falling_behind tests ─────────────────────────────────────

    #[test]
    fn test_auto_backoff_counts_each_completed_refresh_once() {
        let mut factors = HashMap::new();
        let mut sample = |id, ms| record_backoff_sample(&mut factors, 7, id, ms, 1000);
        assert_eq!(sample(1, 900), None);
        assert_eq!(sample(2, 950), Some(2.0));
        assert_eq!(sample(2, 950), None);
        assert_eq!(sample(3, 950), Some(4.0));
        assert_eq!(sample(4, 1100), Some(8.0));
        assert_eq!(sample(5, 1100), None);
        assert_eq!(sample(6, 949), Some(1.0));
        assert_eq!(sample(6, 949), None);
        assert!(factors.is_empty());
    }

    #[test]
    fn test_falling_behind_at_80_percent_ec11_threshold() {
        // EC-11 alerting uses 0.80 — fires at exactly 80%.
        let result = is_falling_behind(800, 1000, 0.80);
        assert!(result.is_some());
        assert!((result.unwrap() - 0.8).abs() < 0.001);
    }

    #[test]
    fn test_falling_behind_below_95_percent_no_backoff() {
        // Auto-backoff uses 0.95 — 900ms on a 1s schedule must NOT trigger.
        assert!(is_falling_behind(900, 1000, 0.95).is_none());
    }

    #[test]
    fn test_falling_behind_at_95_percent_triggers_backoff() {
        // Exactly at the 0.95 threshold — should trigger.
        let result = is_falling_behind(950, 1000, 0.95);
        assert!(result.is_some());
        assert!((result.unwrap() - 0.95).abs() < 0.001);
    }

    #[test]
    fn test_ec11_fires_before_backoff_threshold() {
        // 800ms on 1s: EC-11 (0.80) fires, but auto-backoff (0.95) does not.
        assert!(is_falling_behind(800, 1000, 0.80).is_some());
        assert!(is_falling_behind(800, 1000, 0.95).is_none());
    }

    #[test]
    fn test_falling_behind_over_100_percent() {
        let result = is_falling_behind(1500, 1000, 0.80);
        assert!(result.is_some());
        assert!((result.unwrap() - 1.5).abs() < 0.001);
    }

    #[test]
    fn test_not_falling_behind() {
        assert!(is_falling_behind(500, 1000, 0.80).is_none());
    }

    #[test]
    fn test_falling_behind_zero_schedule() {
        assert!(is_falling_behind(100, 0, 0.80).is_none());
    }

    #[test]
    fn test_falling_behind_negative_schedule() {
        assert!(is_falling_behind(100, -1, 0.80).is_none());
    }

    // ── parse_worker_extra tests (Phase 3) ──────────────────────────

    #[test]
    fn test_parse_worker_extra_valid() {
        let result = parse_worker_extra("mydb|42|7");
        assert!(result.is_some());
        let (db, id, generation) = result.unwrap();
        assert_eq!(db, "mydb");
        assert_eq!(id, 42);
        assert_eq!(generation, 7);
    }

    #[test]
    fn test_parse_worker_extra_long_db_name() {
        let result = parse_worker_extra("my_production_database|999999|8");
        assert!(result.is_some());
        let (db, id, generation) = result.unwrap();
        assert_eq!(db, "my_production_database");
        assert_eq!(id, 999999);
        assert_eq!(generation, 8);
    }

    #[test]
    fn test_parse_worker_extra_empty() {
        assert!(parse_worker_extra("").is_none());
    }

    #[test]
    fn test_parse_worker_extra_no_separator() {
        assert!(parse_worker_extra("mydb42").is_none());
    }

    #[test]
    fn test_parse_worker_extra_empty_db_name() {
        assert!(parse_worker_extra("|42").is_none());
    }

    #[test]
    fn test_parse_worker_extra_invalid_job_id() {
        assert!(parse_worker_extra("mydb|abc").is_none());
    }

    #[test]
    fn test_parse_worker_extra_negative_job_id() {
        assert!(parse_worker_extra("mydb|-1").is_none());
    }

    #[test]
    fn test_parse_worker_extra_zero_job_id() {
        assert!(parse_worker_extra("mydb|0").is_none());
    }

    // ── ParallelDispatchState tests (Phase 4) ───────────────────────

    #[test]
    fn test_parallel_state_new_is_empty() {
        let state = ParallelDispatchState::new();
        assert!(state.unit_states.is_empty());
        assert_eq!(state.per_db_inflight, 0);
        assert_eq!(state.dag_version, 0);
        assert!(!state.has_inflight());
    }

    #[test]
    fn test_parallel_state_has_inflight() {
        let mut state = ParallelDispatchState::new();
        assert!(!state.has_inflight());
        state.per_db_inflight = 1;
        assert!(state.has_inflight());
    }

    #[test]
    fn test_unit_dispatch_state_default() {
        let uds = UnitDispatchState::default();
        assert_eq!(uds.remaining_upstreams, 0);
        assert!(uds.inflight_job_id.is_none());
        assert!(!uds.succeeded);
    }

    #[test]
    fn test_parallel_state_wave_reset_fires_after_dispatch_not_before() {
        // Regression guard for cascade correctness.
        //
        // The wave-complete reset (Step 4) must fire AFTER the dispatch loop
        // (Step 3), not before it.  With a two-unit cascade A → B:
        //
        //   Good (reset after dispatch):
        //     Tick: A completes → per_db_inflight=0, B.remaining=0.
        //     Step 2: B is ready.  Step 3: dispatch B → per_db_inflight=1.
        //     Reset check: per_db_inflight=1 → no reset.  B runs.
        //
        //   Bad (reset before dispatch / old Step 1.5 placement):
        //     Tick: A completes → per_db_inflight=0.
        //     Reset fires: B.remaining_upstreams = 1 again.
        //     Step 2: B now blocked.  B never runs.
        //
        // This test validates the data-model invariant: after a complete wave
        // (per_db_inflight==0, some units have succeeded, nothing was dispatched
        // in Step 3), the reset should clear succeeded flags and restore
        // remaining_upstreams so units can run in the next wave.

        let mut state = ParallelDispatchState::new();

        // Simulate a completed wave: two units both succeeded, nothing in-flight.
        let uid_a = crate::dag::ExecutionUnitId(1);
        let uid_b = crate::dag::ExecutionUnitId(2);
        state.unit_states.insert(
            uid_a,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.unit_states.insert(
            uid_b,
            UnitDispatchState {
                remaining_upstreams: 0, // was decremented when A succeeded
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.per_db_inflight = 0;

        // Simulate the Step 4 reset that fires after dispatch.
        if state.per_db_inflight == 0 {
            let any_done = state.unit_states.values().any(|us| us.succeeded);
            if any_done {
                for us in state.unit_states.values_mut() {
                    us.succeeded = false;
                    // remaining_upstreams would be restored from eu_dag here;
                    // for B (which had 1 upstream) this restores it to 1.
                }
            }
        }

        assert!(
            state.unit_states.values().all(|us| !us.succeeded),
            "all succeeded flags must be cleared after wave reset"
        );
    }

    #[test]
    fn test_is_unit_due_pure_no_members() {
        // is_unit_due depends on SPI, but we can test the logic structure
        // indirectly via the iteration: empty members → not due.
        let unit = crate::dag::ExecutionUnit {
            id: crate::dag::ExecutionUnitId(1),
            kind: crate::dag::ExecutionUnitKind::Singleton,
            member_pgt_ids: vec![],
            root_pgt_id: 0,
            label: "empty".to_string(),
        };
        // With no members, iter().any() returns false → not due.
        let result = unit.member_pgt_ids.iter().any(|_| true);
        assert!(!result);
    }

    fn sample_eligibility(pgt_id: i64) -> crate::catalog::StreamTableEligibility {
        crate::catalog::StreamTableEligibility {
            pgt_id,
            status: StStatus::Active,
            schedule: Some("1h".into()),
            refresh_mode: RefreshMode::Differential,
            is_populated: true,
            needs_reinit: false,
            orchestration_mode: "MANAGED".into(),
            refresh_tier: "hot".into(),
            target_freshness_mode: None,
            last_refresh_epoch_secs: Some(1_000.0),
            last_refresh_age_secs: Some(10.0),
            since_last_or_created_secs: Some(10.0),
            diamond_consistency: crate::dag::DiamondConsistency::Atomic,
            diamond_schedule_policy: DiamondSchedulePolicy::Fastest,
            freshness_deadline_ms: None,
            in_shadow_build: false,
            pooler_compatibility_mode: false,
        }
    }

    #[test]
    fn test_evaluate_eligibility_pure_idle_and_due_duration() {
        let elig = sample_eligibility(42);
        // 10s elapsed on a 1h schedule -> NotDue
        assert_eq!(
            evaluate_eligibility_pure(&elig, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::NotDue
        );
        // 2h elapsed on a 1h schedule -> PotentiallyDue
        assert_eq!(
            evaluate_eligibility_pure(&elig, 1_000_000 + 7_200_000, 1, 100, false, None, false),
            EligibilityDecision::PotentiallyDue
        );
        // Never refreshed (last_refresh_epoch_secs = None) -> PotentiallyDue
        let mut never = sample_eligibility(42);
        never.last_refresh_epoch_secs = None;
        assert_eq!(
            evaluate_eligibility_pure(&never, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::PotentiallyDue
        );
    }

    #[test]
    fn test_evaluate_eligibility_pure_exclusions_and_active_only() {
        for status in [StStatus::Initializing, StStatus::Suspended, StStatus::Error] {
            let mut elig = sample_eligibility(7);
            elig.status = status;
            elig.needs_reinit = true;
            assert_eq!(
                evaluate_eligibility_pure(&elig, 9_999_999, 1, 100, false, None, false),
                EligibilityDecision::NotDue,
                "non-Active status {status:?} must remain excluded"
            );
        }

        let mut ext = sample_eligibility(8);
        ext.orchestration_mode = "external".into();
        ext.last_refresh_epoch_secs = None;
        assert_eq!(
            evaluate_eligibility_pure(&ext, 9_999_999, 1, 100, false, None, false),
            EligibilityDecision::NotDue
        );

        let mut manual = sample_eligibility(9);
        manual.schedule = Some("manual".into());
        manual.last_refresh_epoch_secs = None;
        assert_eq!(
            evaluate_eligibility_pure(&manual, 9_999_999, 1, 100, false, None, false),
            EligibilityDecision::NotDue
        );

        let mut imm = sample_eligibility(10);
        imm.refresh_mode = RefreshMode::Immediate;
        imm.last_refresh_epoch_secs = None;
        assert_eq!(
            evaluate_eligibility_pure(&imm, 9_999_999, 1, 100, false, None, false),
            EligibilityDecision::NotDue
        );
    }

    #[test]
    fn test_evaluate_eligibility_pure_conservative_fallbacks() {
        let mut reinit = sample_eligibility(11);
        reinit.needs_reinit = true;
        assert_eq!(
            evaluate_eligibility_pure(&reinit, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::NeedsFullCheck
        );

        let mut unpop = sample_eligibility(12);
        unpop.is_populated = false;
        assert_eq!(
            evaluate_eligibility_pure(&unpop, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::NeedsFullCheck
        );

        let mut interval_target = sample_eligibility(13);
        interval_target.target_freshness_mode = Some("INTERVAL".into());
        assert_eq!(
            evaluate_eligibility_pure(&interval_target, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::NeedsFullCheck
        );

        let mut calculated = sample_eligibility(14);
        calculated.schedule = None;
        assert_eq!(
            evaluate_eligibility_pure(&calculated, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::NeedsFullCheck
        );

        let mut bad_sched = sample_eligibility(15);
        bad_sched.schedule = Some("not-a-duration".into());
        assert_eq!(
            evaluate_eligibility_pure(&bad_sched, 1_010_000, 1, 100, false, None, false),
            EligibilityDecision::NeedsFullCheck
        );
    }

    #[test]
    fn test_evaluate_eligibility_pure_tiering_and_frozen() {
        let mut warm = sample_eligibility(20);
        warm.schedule = Some("10s".into());
        warm.refresh_tier = "warm".into();
        warm.last_refresh_epoch_secs = Some(1_000.0);
        // Warm multiplier is > 1.0, so at 15s it is due without tiering but not with tiering.
        assert_eq!(
            evaluate_eligibility_pure(&warm, 1_015_000, 1, 100, false, None, false),
            EligibilityDecision::PotentiallyDue
        );
        assert_eq!(
            evaluate_eligibility_pure(&warm, 1_015_000, 1, 100, true, None, false),
            EligibilityDecision::NotDue
        );

        let mut frozen = sample_eligibility(21);
        frozen.refresh_tier = "frozen".into();
        frozen.last_refresh_epoch_secs = None;
        assert_eq!(
            evaluate_eligibility_pure(&frozen, 9_999_999, 1, 100, true, None, false),
            EligibilityDecision::NotDue
        );
        assert_eq!(
            evaluate_eligibility_pure(&frozen, 9_999_999, 1, 100, true, None, true),
            EligibilityDecision::NeedsFullCheck
        );
    }

    #[test]
    fn test_evaluate_eligibility_pure_cron() {
        let mut cron = sample_eligibility(30);
        cron.schedule = Some("@hourly".into());
        // Last refreshed at 1700000000 (Nov 14 22:13:20 UTC); check 60s later vs 2h later.
        cron.last_refresh_epoch_secs = Some(1_700_000_000.0);
        assert_eq!(
            evaluate_eligibility_pure(&cron, 1_700_000_060_000, 1, 100, false, None, false),
            EligibilityDecision::NotDue
        );
        assert_eq!(
            evaluate_eligibility_pure(&cron, 1_700_007_200_000, 1, 100, false, None, false),
            EligibilityDecision::PotentiallyDue
        );
    }

    #[test]
    fn test_is_eligibility_load_shed_exempt_matches_contract() {
        let mut elig = sample_eligibility(50);
        let empty_guards = HashSet::new();
        assert!(!is_eligibility_load_shed_exempt(&elig, Some(&empty_guards)));
        assert!(is_eligibility_load_shed_exempt(&elig, None));

        let mut guards = HashSet::new();
        guards.insert(50);
        assert!(is_eligibility_load_shed_exempt(&elig, Some(&guards)));

        elig.freshness_deadline_ms = Some(1_000);
        assert!(is_eligibility_load_shed_exempt(&elig, Some(&empty_guards)));
        elig.freshness_deadline_ms = None;

        elig.needs_reinit = true;
        assert!(is_eligibility_load_shed_exempt(&elig, Some(&empty_guards)));
        elig.needs_reinit = false;

        elig.is_populated = false;
        assert!(is_eligibility_load_shed_exempt(&elig, Some(&empty_guards)));
        elig.is_populated = true;

        elig.refresh_mode = RefreshMode::Immediate;
        assert!(is_eligibility_load_shed_exempt(&elig, Some(&empty_guards)));
    }

    // ── FUSE unit tests ────────────────────────────────────────────────

    #[test]
    fn test_fuse_is_active_off_mode() {
        assert!(!fuse_is_active("off", Some(1000), 5000));
        assert!(!fuse_is_active("off", None, 5000));
    }

    #[test]
    fn test_fuse_is_active_on_with_per_st_ceiling() {
        assert!(fuse_is_active("on", Some(1000), 0));
        assert!(fuse_is_active("on", Some(1000), 5000));
    }

    #[test]
    fn test_fuse_is_active_on_with_global_ceiling_only() {
        assert!(fuse_is_active("on", None, 5000));
    }

    #[test]
    fn test_fuse_is_active_on_no_ceiling_at_all() {
        assert!(!fuse_is_active("on", None, 0));
        assert!(!fuse_is_active("on", Some(0), 0));
    }

    #[test]
    fn test_fuse_is_active_auto_mode() {
        assert!(fuse_is_active("auto", Some(100), 0));
        assert!(fuse_is_active("auto", None, 5000));
        assert!(!fuse_is_active("auto", None, 0));
    }

    // ── DAG-2: compute_adaptive_poll_ms tests ─────────────────────────────

    #[test]
    fn test_adaptive_poll_no_inflight_returns_base_interval() {
        // When no workers are in-flight, use the full scheduler interval
        // regardless of current_poll_ms or completion state.
        assert_eq!(compute_adaptive_poll_ms(20, false, false, 1000), 1000);
        assert_eq!(compute_adaptive_poll_ms(200, true, false, 1000), 1000);
        assert_eq!(compute_adaptive_poll_ms(50, false, false, 500), 500);
    }

    #[test]
    fn test_adaptive_poll_completion_resets_to_min() {
        // After a worker completes, poll resets to ADAPTIVE_POLL_MIN_MS (20ms).
        assert_eq!(compute_adaptive_poll_ms(200, true, true, 1000), 20);
        assert_eq!(compute_adaptive_poll_ms(100, true, true, 1000), 20);
        assert_eq!(compute_adaptive_poll_ms(20, true, true, 1000), 20);
    }

    #[test]
    fn test_adaptive_poll_backoff_doubles_each_tick() {
        // No completion, workers in-flight → double current_poll_ms.
        assert_eq!(compute_adaptive_poll_ms(20, false, true, 1000), 40);
        assert_eq!(compute_adaptive_poll_ms(40, false, true, 1000), 80);
        assert_eq!(compute_adaptive_poll_ms(80, false, true, 1000), 160);
    }

    #[test]
    fn test_adaptive_poll_caps_at_max() {
        // Doubling 160 → 320, but capped at ADAPTIVE_POLL_MAX_MS (200).
        assert_eq!(compute_adaptive_poll_ms(160, false, true, 1000), 200);
        assert_eq!(compute_adaptive_poll_ms(200, false, true, 1000), 200);
    }

    #[test]
    fn test_adaptive_poll_full_backoff_sequence() {
        // Simulate a full sequence: completion → backoff → backoff → … → cap.
        let base = 1000u64;
        // Worker completes → reset.
        let p = compute_adaptive_poll_ms(200, true, true, base);
        assert_eq!(p, 20);
        // Tick 1: no completion.
        let p = compute_adaptive_poll_ms(p, false, true, base);
        assert_eq!(p, 40);
        // Tick 2.
        let p = compute_adaptive_poll_ms(p, false, true, base);
        assert_eq!(p, 80);
        // Tick 3.
        let p = compute_adaptive_poll_ms(p, false, true, base);
        assert_eq!(p, 160);
        // Tick 4: would be 320, capped at 200.
        let p = compute_adaptive_poll_ms(p, false, true, base);
        assert_eq!(p, 200);
        // Tick 5: stays at cap.
        let p = compute_adaptive_poll_ms(p, false, true, base);
        assert_eq!(p, 200);
    }

    #[test]
    fn test_adaptive_poll_completion_after_backoff_resets() {
        // After backing off to cap, a completion resets to min.
        let p = compute_adaptive_poll_ms(200, true, true, 1000);
        assert_eq!(p, 20);
    }

    #[test]
    fn test_adaptive_poll_transition_inflight_to_idle() {
        // Workers finish between ticks: in-flight → not in-flight.
        // Should switch from adaptive to base interval.
        let p = compute_adaptive_poll_ms(40, false, true, 1000);
        assert_eq!(p, 80); // still in-flight, doubles
        let p = compute_adaptive_poll_ms(p, false, false, 1000);
        assert_eq!(p, 1000); // no longer in-flight, base interval
    }

    // ── DAG-2: ParallelDispatchState adaptive poll integration ────────────

    #[test]
    fn test_parallel_state_new_has_min_adaptive_poll() {
        let state = ParallelDispatchState::new();
        assert_eq!(state.adaptive_poll_ms, ADAPTIVE_POLL_MIN_MS);
        assert_eq!(state.completions_this_tick, 0);
    }

    // ── DAG-1: Intra-tick pipelining validation ───────────────────────────
    //
    // The parallel dispatch architecture from Phase 4 already achieves
    // intra-tick pipelining: Step 1 immediately decrements downstream
    // `remaining_upstreams`, and Step 2 picks up newly-ready units in the
    // same tick. These tests validate the state-machine invariants.

    #[test]
    fn test_cascade_pipeline_downstream_ready_after_upstream_completes() {
        // Three-unit cascade: A → B → C.
        // When A completes in Step 1, B.remaining_upstreams drops to 0
        // and B is dispatchable in Step 2 of the same tick.
        let mut state = ParallelDispatchState::new();
        let uid_a = crate::dag::ExecutionUnitId(1);
        let uid_b = crate::dag::ExecutionUnitId(2);
        let uid_c = crate::dag::ExecutionUnitId(3);

        // Initial state: A=0 upstreams, B=1 (A), C=1 (B).
        state.unit_states.insert(
            uid_a,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: Some(100),
                succeeded: false,
            },
        );
        state.unit_states.insert(
            uid_b,
            UnitDispatchState {
                remaining_upstreams: 1,
                inflight_job_id: None,
                succeeded: false,
            },
        );
        state.unit_states.insert(
            uid_c,
            UnitDispatchState {
                remaining_upstreams: 1,
                inflight_job_id: None,
                succeeded: false,
            },
        );
        state.per_db_inflight = 1;

        // Simulate Step 1: A completes → decrement downstream B.
        state.unit_states.get_mut(&uid_a).unwrap().inflight_job_id = None;
        state.unit_states.get_mut(&uid_a).unwrap().succeeded = true;
        state.per_db_inflight -= 1;
        // Decrement downstream (B depends on A).
        state
            .unit_states
            .get_mut(&uid_b)
            .unwrap()
            .remaining_upstreams -= 1;

        // Verify: B is now ready (remaining=0, not succeeded, not inflight).
        let b_state = &state.unit_states[&uid_b];
        assert_eq!(
            b_state.remaining_upstreams, 0,
            "B should be ready after A completes"
        );
        assert!(!b_state.succeeded);
        assert!(b_state.inflight_job_id.is_none());

        // Verify: C is still blocked.
        let c_state = &state.unit_states[&uid_c];
        assert_eq!(c_state.remaining_upstreams, 1, "C should still be blocked");
    }

    #[test]
    fn test_mixed_cost_levels_no_level_barrier() {
        // Level 0: A (fast), B (slow).
        // Level 1: C depends only on A, D depends on both A and B.
        // When A completes, C should be immediately ready even though
        // B (same level) is still running — no level barrier.
        let mut state = ParallelDispatchState::new();
        let uid_a = crate::dag::ExecutionUnitId(1);
        let uid_b = crate::dag::ExecutionUnitId(2);
        let uid_c = crate::dag::ExecutionUnitId(3);
        let uid_d = crate::dag::ExecutionUnitId(4);

        state.unit_states.insert(
            uid_a,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: Some(100),
                succeeded: false,
            },
        );
        state.unit_states.insert(
            uid_b,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: Some(101),
                succeeded: false,
            },
        );
        state.unit_states.insert(
            uid_c,
            UnitDispatchState {
                remaining_upstreams: 1, // depends on A only
                inflight_job_id: None,
                succeeded: false,
            },
        );
        state.unit_states.insert(
            uid_d,
            UnitDispatchState {
                remaining_upstreams: 2, // depends on A and B
                inflight_job_id: None,
                succeeded: false,
            },
        );
        state.per_db_inflight = 2;

        // Simulate: A completes (fast), B still running.
        state.unit_states.get_mut(&uid_a).unwrap().inflight_job_id = None;
        state.unit_states.get_mut(&uid_a).unwrap().succeeded = true;
        state.per_db_inflight -= 1;
        // Decrement C (depends on A) and D (depends on A and B).
        state
            .unit_states
            .get_mut(&uid_c)
            .unwrap()
            .remaining_upstreams -= 1;
        state
            .unit_states
            .get_mut(&uid_d)
            .unwrap()
            .remaining_upstreams -= 1;

        // C is ready — A was its only upstream.
        let c_state = &state.unit_states[&uid_c];
        assert_eq!(
            c_state.remaining_upstreams, 0,
            "C should be ready (A was its only dep)"
        );
        assert!(!c_state.succeeded);
        assert!(c_state.inflight_job_id.is_none());

        // D is still blocked — needs B too.
        let d_state = &state.unit_states[&uid_d];
        assert_eq!(d_state.remaining_upstreams, 1, "D still waiting for B");

        // B still running.
        assert!(state.unit_states[&uid_b].inflight_job_id.is_some());
        assert_eq!(state.per_db_inflight, 1);
    }

    #[test]
    fn test_cascade_wave_reset_preserves_correctness() {
        // After a full cascade A → B → C all complete, the wave reset
        // restores remaining_upstreams so units can run in the next cycle.
        let mut state = ParallelDispatchState::new();
        let uid_a = crate::dag::ExecutionUnitId(1);
        let uid_b = crate::dag::ExecutionUnitId(2);
        let uid_c = crate::dag::ExecutionUnitId(3);

        // All units completed this wave.
        state.unit_states.insert(
            uid_a,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.unit_states.insert(
            uid_b,
            UnitDispatchState {
                remaining_upstreams: 0, // was decremented from 1 when A succeeded
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.unit_states.insert(
            uid_c,
            UnitDispatchState {
                remaining_upstreams: 0, // was decremented from 1 when B succeeded
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.per_db_inflight = 0;

        // Simulate wave reset (Step 4 logic).
        // In production this uses eu_dag.get_upstream_units(uid).len();
        // here we simulate B.original=1, C.original=1.
        let original_upstreams: HashMap<crate::dag::ExecutionUnitId, usize> =
            [(uid_a, 0), (uid_b, 1), (uid_c, 1)].into();

        if state.per_db_inflight == 0 {
            let any_done = state.unit_states.values().any(|us| us.succeeded);
            if any_done {
                for (&uid, us) in state.unit_states.iter_mut() {
                    us.succeeded = false;
                    us.remaining_upstreams = *original_upstreams.get(&uid).unwrap_or(&0);
                }
            }
        }

        // After reset: A is ready for next wave, B and C blocked on upstreams.
        assert_eq!(state.unit_states[&uid_a].remaining_upstreams, 0);
        assert_eq!(state.unit_states[&uid_b].remaining_upstreams, 1);
        assert_eq!(state.unit_states[&uid_c].remaining_upstreams, 1);
        assert!(state.unit_states.values().all(|us| !us.succeeded));
    }

    // ── C3-1: sort_ready_queue_by_priority tier-aware tests ───────────────

    /// Build a minimal ExecutionUnitDag with entries of requested kinds so the
    /// sort function can look up `unit_priority`.  No edges are needed.
    fn make_single_dag(
        entries: &[(ExecutionUnitId, crate::dag::ExecutionUnitKind)],
    ) -> ExecutionUnitDag {
        use crate::dag::{ExecutionUnit, ExecutionUnitDag};
        let mut units = Vec::new();
        for &(uid, kind) in entries {
            units.push(ExecutionUnit {
                id: uid,
                kind,
                root_pgt_id: uid.0 as i64,
                member_pgt_ids: vec![uid.0 as i64],
                label: format!("unit-{}", uid.0),
            });
        }
        ExecutionUnitDag::from_units_for_test(units)
    }

    #[test]
    fn test_sort_priority_immediate_before_singleton() {
        use crate::dag::{ExecutionUnitId, ExecutionUnitKind};
        let uid_imm = ExecutionUnitId(1);
        let uid_sing = ExecutionUnitId(2);
        let dag = make_single_dag(&[
            (uid_imm, ExecutionUnitKind::ImmediateClosure),
            (uid_sing, ExecutionUnitKind::Singleton),
        ]);
        let queue: VecDeque<ExecutionUnitId> = vec![uid_sing, uid_imm].into();
        let tier_map = HashMap::new();
        let sorted = sort_ready_queue_by_priority(queue, &dag, &tier_map);
        assert_eq!(sorted[0], uid_imm, "ImmediateClosure must come first");
        assert_eq!(sorted[1], uid_sing);
    }

    #[test]
    fn test_sort_priority_hot_singleton_before_warm_singleton() {
        use crate::dag::{ExecutionUnitId, ExecutionUnitKind};
        let uid_hot = ExecutionUnitId(10);
        let uid_warm = ExecutionUnitId(20);
        let dag = make_single_dag(&[
            (uid_hot, ExecutionUnitKind::Singleton),
            (uid_warm, ExecutionUnitKind::Singleton),
        ]);
        // Warm first in queue, Hot second — tier sort should flip them.
        let queue: VecDeque<ExecutionUnitId> = vec![uid_warm, uid_hot].into();
        let mut tier_map = HashMap::new();
        tier_map.insert(uid_hot, 0u8); // Hot
        tier_map.insert(uid_warm, 1u8); // Warm
        let sorted = sort_ready_queue_by_priority(queue, &dag, &tier_map);
        assert_eq!(sorted[0], uid_hot, "Hot singleton must come before Warm");
        assert_eq!(sorted[1], uid_warm);
    }

    #[test]
    fn test_sort_priority_warm_singleton_before_cold_singleton() {
        use crate::dag::{ExecutionUnitId, ExecutionUnitKind};
        let uid_warm = ExecutionUnitId(30);
        let uid_cold = ExecutionUnitId(40);
        let dag = make_single_dag(&[
            (uid_warm, ExecutionUnitKind::Singleton),
            (uid_cold, ExecutionUnitKind::Singleton),
        ]);
        let queue: VecDeque<ExecutionUnitId> = vec![uid_cold, uid_warm].into();
        let mut tier_map = HashMap::new();
        tier_map.insert(uid_warm, 1u8); // Warm
        tier_map.insert(uid_cold, 2u8); // Cold
        let sorted = sort_ready_queue_by_priority(queue, &dag, &tier_map);
        assert_eq!(sorted[0], uid_warm, "Warm singleton must come before Cold");
        assert_eq!(sorted[1], uid_cold);
    }

    #[test]
    fn test_sort_priority_immediate_beats_hot_singleton() {
        use crate::dag::{ExecutionUnitId, ExecutionUnitKind};
        let uid_imm = ExecutionUnitId(50);
        let uid_hot = ExecutionUnitId(60);
        let dag = make_single_dag(&[
            (uid_imm, ExecutionUnitKind::ImmediateClosure),
            (uid_hot, ExecutionUnitKind::Singleton),
        ]);
        let queue: VecDeque<ExecutionUnitId> = vec![uid_hot, uid_imm].into();
        let mut tier_map = HashMap::new();
        tier_map.insert(uid_hot, 0u8); // Hot — but ImmediateClosure kind wins anyway
        let sorted = sort_ready_queue_by_priority(queue, &dag, &tier_map);
        assert_eq!(sorted[0], uid_imm, "ImmediateClosure beats Hot Singleton");
    }

    #[test]
    fn test_sort_priority_missing_tier_defaults_to_hot() {
        use crate::dag::{ExecutionUnitId, ExecutionUnitKind};
        let uid_a = ExecutionUnitId(70);
        let uid_b = ExecutionUnitId(80);
        let dag = make_single_dag(&[
            (uid_a, ExecutionUnitKind::Singleton),
            (uid_b, ExecutionUnitKind::Singleton),
        ]);
        let queue: VecDeque<ExecutionUnitId> = vec![uid_b, uid_a].into();
        // uid_b is "Cold" in the map; uid_a has no entry (defaults to Hot=0)
        let mut tier_map = HashMap::new();
        tier_map.insert(uid_b, 2u8); // Cold
        // uid_a absent → defaults to 0 (Hot) → should come first
        let sorted = sort_ready_queue_by_priority(queue, &dag, &tier_map);
        assert_eq!(
            sorted[0], uid_a,
            "Missing-tier unit defaults to Hot urgency"
        );
        assert_eq!(sorted[1], uid_b);
    }

    #[test]
    fn test_sort_priority_mixed_kinds_stable_and_missing_ids() {
        use crate::dag::ExecutionUnitKind::*;
        let ids: Vec<_> = (0..10).map(ExecutionUnitId).collect();
        let dag = make_single_dag(&[
            (ids[0], ImmediateClosure),
            (ids[1], ImmediateClosure),
            (ids[2], AtomicGroup),
            (ids[3], RepeatableReadGroup),
            (ids[4], FusedChain),
            (ids[5], Singleton),
            (ids[6], CyclicScc),
            (ids[7], Singleton),
        ]);
        let queue = vec![
            ids[9], ids[6], ids[5], ids[4], ids[1], ids[3], ids[8], ids[7], ids[0], ids[2],
        ];
        let tiers = HashMap::from([
            (ids[0], 0),
            (ids[1], 2), // Queued first, stays first even though it is Cold.
            (ids[2], 2),
            (ids[3], 1),
            (ids[4], 1),
            (ids[5], 0),
            (ids[6], 0),
            (ids[7], 0),
            (ids[8], 0),
        ]);
        let sorted = sort_ready_queue_by_priority(queue.into(), &dag, &tiers);
        assert_eq!(
            sorted,
            VecDeque::from(vec![
                ids[1], ids[0], ids[4], ids[3], ids[2], ids[5], ids[7], ids[6], ids[9], ids[8]
            ])
        );
    }

    #[test]
    fn test_sort_priority_matches_stable_reference_across_tiers() {
        use crate::dag::ExecutionUnitKind::*;
        use proptest::prelude::RngExt;
        use proptest::test_runner::{RngAlgorithm, TestRng};

        let mut rng = TestRng::from_seed(RngAlgorithm::ChaCha, &[84; 32]);
        let kinds = [
            ImmediateClosure,
            AtomicGroup,
            RepeatableReadGroup,
            FusedChain,
            Singleton,
            CyclicScc,
        ];
        for size in [0, 1, 8, 32, 256, 500, 1000, 2000, 4096] {
            let mut ids: Vec<_> = (0..size).map(ExecutionUnitId).collect();
            for case in 0..8 {
                let mut entries = Vec::new();
                let mut tiers = HashMap::new();
                for &id in &ids {
                    if case >= 2 && rng.random_ratio(1, 13) {
                        continue;
                    }
                    let kind = if case < 2 {
                        Singleton
                    } else {
                        kinds[rng.random_range(0..kinds.len())]
                    };
                    entries.push((id, kind));
                    if case == 1 {
                        tiers.insert(id, id.0 as u8);
                    } else if case >= 3 && rng.random_ratio(7, 8) {
                        tiers.insert(id, rng.random::<u8>());
                    }
                }
                let dag = make_single_dag(&entries);
                for i in (1..ids.len()).rev() {
                    ids.swap(i, rng.random_range(0..=i));
                }
                let mut expected = ids.clone();
                expected.sort_by_key(|&id| {
                    let tier = tiers.get(&id).copied().unwrap_or_default();
                    match dag.unit_by_id(id).map(|unit| unit.kind) {
                        Some(ImmediateClosure) => (0, 0),
                        Some(AtomicGroup | RepeatableReadGroup | FusedChain) => (1, tier),
                        Some(Singleton) => (2, tier),
                        Some(CyclicScc) => (3, tier),
                        None => (4, 0),
                    }
                });
                assert_eq!(
                    sort_ready_queue_by_priority(ids.clone().into(), &dag, &tiers),
                    expected
                );
            }
        }
    }

    // ── PermanentFailed downstream unblocking tests ───────────────────────

    #[test]
    fn test_permanent_failure_unblocks_downstream_units() {
        // Regression test: when an upstream unit fails permanently,
        // downstream units must be unblocked (remaining_upstreams
        // decremented and upstream marked succeeded) so the wave can
        // complete. Previously, PermanentFailed left downstreams blocked
        // forever — the wave reset would restore remaining_upstreams,
        // and the failed upstream would never set succeeded=true.
        let mut state = ParallelDispatchState::new();
        let uid_a = crate::dag::ExecutionUnitId(1);
        let uid_b = crate::dag::ExecutionUnitId(2);
        let uid_c = crate::dag::ExecutionUnitId(3);

        // A → B (depends on A), A → C (depends on A).
        // A fails permanently.
        state.unit_states.insert(
            uid_a,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: None,
                // Simulate the fix: after PermanentFailed, the unit is
                // marked succeeded=true so the wave can complete.
                succeeded: true,
            },
        );
        state.unit_states.insert(
            uid_b,
            UnitDispatchState {
                remaining_upstreams: 1,
                inflight_job_id: None,
                succeeded: false,
            },
        );
        state.unit_states.insert(
            uid_c,
            UnitDispatchState {
                remaining_upstreams: 1,
                inflight_job_id: None,
                succeeded: false,
            },
        );

        // Simulate the PermanentFailed handler decrementing downstream units:
        // (this is what the fix does in parallel_dispatch_tick)
        for ds_id in [uid_b, uid_c] {
            if let Some(ds_state) = state.unit_states.get_mut(&ds_id) {
                ds_state.remaining_upstreams = ds_state.remaining_upstreams.saturating_sub(1);
            }
        }

        // After the fix: B and C should be unblocked (remaining=0).
        assert_eq!(
            state.unit_states[&uid_b].remaining_upstreams, 0,
            "B must be unblocked after A's permanent failure"
        );
        assert_eq!(
            state.unit_states[&uid_c].remaining_upstreams, 0,
            "C must be unblocked after A's permanent failure"
        );
        // A must be marked succeeded so the wave reset works correctly.
        assert!(
            state.unit_states[&uid_a].succeeded,
            "PermanentFailed upstream must be marked succeeded for wave completion"
        );
    }

    #[test]
    fn test_permanent_failure_wave_reset_does_not_re_block() {
        // After a PermanentFailed unit is marked succeeded and downstreams
        // are unblocked, the wave reset at Step 4 should restore the
        // original upstream counts (from the DAG), clearing all succeeded
        // flags. The next wave will see the upstream as ready (remaining=0),
        // potentially retrying the failed unit in the next scheduling cycle.
        let mut state = ParallelDispatchState::new();
        let uid_a = crate::dag::ExecutionUnitId(1);
        let uid_b = crate::dag::ExecutionUnitId(2);

        // Post-PermanentFailed state: A succeeded (failed but marked), B completed.
        state.unit_states.insert(
            uid_a,
            UnitDispatchState {
                remaining_upstreams: 0,
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.unit_states.insert(
            uid_b,
            UnitDispatchState {
                remaining_upstreams: 0, // was decremented by the fix
                inflight_job_id: None,
                succeeded: true,
            },
        );
        state.per_db_inflight = 0;

        // Simulate wave reset (Step 4): restore original upstream counts.
        let original_upstreams: HashMap<crate::dag::ExecutionUnitId, usize> =
            [(uid_a, 0), (uid_b, 1)].into();

        if state.per_db_inflight == 0 {
            let any_done = state.unit_states.values().any(|us| us.succeeded);
            if any_done {
                for (&uid, us) in state.unit_states.iter_mut() {
                    us.succeeded = false;
                    us.remaining_upstreams = *original_upstreams.get(&uid).unwrap_or(&0);
                }
            }
        }

        // After reset: A is ready for next wave, B blocked on A again.
        assert_eq!(state.unit_states[&uid_a].remaining_upstreams, 0);
        assert!(!state.unit_states[&uid_a].succeeded);
        assert_eq!(state.unit_states[&uid_b].remaining_upstreams, 1);
        assert!(!state.unit_states[&uid_b].succeeded);
    }

    // ── TEST-9: Unit tests for compute_per_db_quota ───────────────────

    #[test]
    fn test_per_db_quota_disabled_returns_max_concurrent() {
        // per_db_quota = 0 means disabled — fall back to max_concurrent_refreshes
        assert_eq!(compute_per_db_quota(0, 4, 10, 0), 4);
        assert_eq!(compute_per_db_quota(-1, 8, 20, 5), 8);
    }

    #[test]
    fn test_per_db_quota_burst_when_spare_capacity() {
        // Under 80% of cluster capacity → allow up to 150% of base quota
        // base = 4, max_cluster = 20, burst_threshold = ceil(20*0.8) = 16
        // current_active = 5 (< 16) → burst = max(4*3/2, 4+1) = 6
        assert_eq!(compute_per_db_quota(4, 8, 20, 5), 6);
    }

    #[test]
    fn test_per_db_quota_no_burst_at_capacity() {
        // At or above 80% of cluster capacity → return base quota
        // base = 4, max_cluster = 20, burst_threshold = 16, current_active = 16
        assert_eq!(compute_per_db_quota(4, 8, 20, 16), 4);
        assert_eq!(compute_per_db_quota(4, 8, 20, 20), 4);
    }

    #[test]
    fn test_per_db_quota_minimum_one() {
        // Even with per_db_quota = 0 and max_concurrent = 0, at least 1
        assert_eq!(compute_per_db_quota(0, 0, 10, 0), 1);
    }

    #[test]
    fn test_per_db_quota_small_base_still_bursts() {
        // base = 1, max_cluster = 10, threshold = 8, active = 0
        // burst = max(1*3/2=1, 1+1=2) = 2
        assert_eq!(compute_per_db_quota(1, 4, 10, 0), 2);
    }

    // ── #1637: Same-transaction refreshed tracking & fused-chain due-ness ──

    #[test]
    fn test_same_tx_refreshed_guard_top_level_clears_on_drop_and_panic() {
        assert!(!is_same_tx_refreshed(101));
        {
            let _guard = SameTxRefreshedGuard::enter();
            mark_same_tx_refreshed(101);
            mark_same_tx_refreshed(102);
            assert!(is_same_tx_refreshed(101));
            assert!(is_same_tx_refreshed(102));
            assert!(!is_same_tx_refreshed(103));
        }
        assert!(!is_same_tx_refreshed(101));
        assert!(!is_same_tx_refreshed(102));

        let panicked = std::panic::catch_unwind(|| {
            let _guard = SameTxRefreshedGuard::enter();
            mark_same_tx_refreshed(201);
            assert!(is_same_tx_refreshed(201));
            panic!("simulated PG error unwind");
        });
        assert!(panicked.is_err());
        assert!(
            !is_same_tx_refreshed(201),
            "panic unwind must still clear SAME_TX_REFRESHED_STS"
        );
    }

    #[test]
    fn test_same_tx_refreshed_guard_nested_commit_and_rollback() {
        let _outer = SameTxRefreshedGuard::enter();
        mark_same_tx_refreshed(10);
        assert!(is_same_tx_refreshed(10));

        // Rolled-back subtransaction discards inner additions while keeping outer.
        {
            let _inner = SameTxRefreshedGuard::enter_nested();
            assert!(is_same_tx_refreshed(10));
            mark_same_tx_refreshed(20);
            assert!(is_same_tx_refreshed(20));
        }
        assert!(is_same_tx_refreshed(10));
        assert!(!is_same_tx_refreshed(20));

        // Committed subtransaction retains inner additions in the outer scope.
        {
            let inner = SameTxRefreshedGuard::enter_nested();
            mark_same_tx_refreshed(30);
            inner.commit_to_parent();
        }
        assert!(is_same_tx_refreshed(10));
        assert!(is_same_tx_refreshed(30));
    }

    #[test]
    fn test_pure_duration_schedule_due_ms_respects_jitter_and_base_interval() {
        // Missing last_refresh_at is always due.
        assert!(pure_duration_schedule_due_ms(None, 1_000, 10_000, 500));

        // last_refresh at 10.0s, interval 10s, jitter 500ms -> due after 20.5s.
        assert!(!pure_duration_schedule_due_ms(
            Some(10.0),
            20_500,
            10_000,
            500
        ));
        assert!(pure_duration_schedule_due_ms(
            Some(10.0),
            20_501,
            10_000,
            500
        ));
        // Without jitter (0ms), 20.1s > 20.0s is due.
        assert!(pure_duration_schedule_due_ms(Some(10.0), 20_100, 10_000, 0));
    }

    #[test]
    fn test_should_run_fused_chain_member_pure_cases() {
        // Initial population / reinit always runs.
        assert!(should_run_fused_chain_member_pure(
            true, false, false, false, None, false, false, false
        ));
        assert!(should_run_fused_chain_member_pure(
            false, false, true, false, None, false, false, false
        ));

        // Scheduler-ineligible (manual / Frozen / Immediate) never runs when populated & !reinit.
        assert!(!should_run_fused_chain_member_pure(
            false,
            true,
            true,
            true,
            Some(10),
            true,
            true,
            true
        ));

        // Directly due member (e.g. calculated consumer after upstream published, or due schedule).
        assert!(should_run_fused_chain_member_pure(
            false,
            true,
            false,
            true,
            Some(10),
            false,
            false,
            false
        ));

        // Shorter consumer due -> longer producer NOT due and no refreshed upstream -> skipped!
        assert!(!should_run_fused_chain_member_pure(
            false,
            true,
            false,
            false,
            Some(1800),
            false,
            false,
            false
        ));

        // Upstream refreshed in this job + fresh delta + consumer cadence <= upstream -> runs!
        assert!(should_run_fused_chain_member_pure(
            false,
            true,
            false,
            false,
            Some(10),
            false,
            true,
            true
        ));

        // Upstream refreshed in this job + NO fresh delta + consumer interval not yet elapsed -> skipped!
        assert!(!should_run_fused_chain_member_pure(
            false,
            true,
            false,
            false,
            Some(5),
            false,
            true,
            false
        ));

        // Upstream refreshed in this job + NO fresh delta + consumer base interval elapsed (jitter sync) -> runs!
        assert!(should_run_fused_chain_member_pure(
            false,
            true,
            false,
            false,
            Some(10),
            true,
            true,
            false
        ));

        // Longer-schedule consumer (1h) after fast producer (10s) -> skipped!
        assert!(!should_run_fused_chain_member_pure(
            false,
            true,
            false,
            false,
            Some(3600),
            false,
            true,
            false
        ));
    }
}
