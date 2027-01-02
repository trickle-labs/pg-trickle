//! CQ-10-01 (v0.49.0): Scheduler main loops and BGW registration.
//!
//! Extracted from `scheduler/mod.rs` as part of the scheduler decomposition.
//! Contains:
//!   - `register_launcher_worker` — static BGW registration
//!   - `pg_trickle_launcher_main` — launcher BGW entry point
//!   - `register_scheduler_worker` — per-DB BGW registration
//!   - `pg_trickle_scheduler_main` — per-DB scheduler BGW entry point

use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;

use pgrx::bgworkers::*;
use pgrx::prelude::*;

use crate::catalog::SchedulerJob;
use crate::config;
use crate::dag::{
    DiamondConsistency, DiamondSchedulePolicy, ExecutionUnitDag, NodeId, StDag, StStatus,
};
use crate::error::{RetryPolicy, RetryState};
use crate::monitor;
use crate::shmem;
use crate::wal_decoder;

// Private items from the parent module accessible in child modules.
use super::dispatch::{
    ParallelDispatchState, compute_adaptive_poll_ms, parallel_dispatch_tick,
    reconcile_parallel_state, spawn_refresh_worker,
};
use super::tenancy::{LoadSnapshot, PressureState};
use super::watermark::compute_coordinator_tick_watermark;
use super::{
    EligibilityDecision, RefreshOutcome, SameTxRefreshedGuard, SubTransaction,
    batched_has_source_changes, check_cdc_transition_health, check_extension_version_match,
    check_schedule, check_skip_needed, check_upstream_changes, current_epoch_ms,
    determine_scheduled_refresh_action, emit_stale_alert_if_needed, evaluate_eligibility,
    evaluate_fuse, execute_scheduled_refresh, group_schedule_policy, has_table_source_changes,
    is_any_source_gated, is_eligibility_load_shed_exempt, is_group_due, is_load_shed_exempt,
    is_watermark_misaligned, is_watermark_stuck, iterate_to_fixpoint, load_gated_source_oids,
    load_shed_buffer_guard_ids, load_shed_buffer_guard_sample_due, load_st_by_id,
    load_st_eligibilities_by_ids, log_gated_skip, log_watermark_skip, mark_same_tx_refreshed,
    reconcile_active_immediate_topology, recover_from_crash, refresh_single_st,
    self_monitoring_auto_apply_tick, sla_tier_adjustment_tick, update_backoff_factor,
    upstream_change_state,
};
use crate::refresh::orchestrator::{
    backfill_cost_model_summary_nonblocking, update_cost_model_percentiles,
};

fn sample_load_snapshot() -> LoadSnapshot {
    let available_cpus = std::thread::available_parallelism()
        .map(|count| count.get() as u64)
        .unwrap_or(1);
    let fallback = LoadSnapshot::new(0, 1, 0, available_cpus, 0);
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::connect(|client| {
            client
                .select(
                    "SELECT count(*) FILTER (WHERE backend_type = 'client backend')::bigint, \
                            current_setting('max_connections')::bigint, \
                            count(*) FILTER (WHERE backend_type = 'client backend' \
                                              AND state = 'active')::bigint, \
                            count(*) FILTER (WHERE backend_type = 'client backend' \
                                              AND state = 'active' \
                                              AND wait_event_type = 'Lock')::bigint \
                            FROM pg_stat_activity",
                    None,
                    &[],
                )
                .ok()
                .map(|rows| {
                    let row = rows.first();
                    let value =
                        |ordinal| row.get::<i64>(ordinal).ok().flatten().unwrap_or(0).max(0) as u64;
                    LoadSnapshot::new(
                        value(1),
                        value(2).max(1),
                        value(3),
                        available_cpus.max(1),
                        value(4),
                    )
                })
                .unwrap_or(fallback)
        })
    }))
}

/// Register the launcher background worker.
///
/// Called from `_PG_init()` when loaded via `shared_preload_libraries`.
/// The launcher discovers all databases on the server and spawns a separate
/// per-database scheduler worker for each one that has pg_trickle installed.
pub fn register_launcher_worker() {
    BackgroundWorkerBuilder::new("pg_trickle launcher")
        .set_function("pg_trickle_launcher_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::RecoveryFinished)
        .set_restart_time(Some(std::time::Duration::from_secs(5)))
        .load();
}

/// Main entry point for the launcher background worker.
///
/// Runs once per server. Connects to `postgres` (always present) to query
/// `pg_database` and `pg_stat_activity`, then dynamically spawns a scheduler
/// worker for every database where pg_trickle is installed.
///
/// # Safety
/// Called directly by PostgreSQL as a background worker entry point.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_launcher_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    // Connect to `postgres` — always available; used only for system catalog queries.
    BackgroundWorker::connect_worker_to_spi(Some("postgres"), None);

    // Check for replica — launcher cannot spawn workers on standbys.
    let is_replica = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
        // OBS-5: Tag this connection so it is identifiable in pg_stat_activity.
        // Must be inside a transaction context in a background worker.
        let _ = Spi::run("SET application_name = 'pg_trickle_launcher'");
        Spi::get_one::<bool>("SELECT pg_is_in_recovery()")
            .unwrap_or(Some(false))
            .unwrap_or(false)
    }));
    if is_replica {
        info!("pg_trickle launcher: running on read replica, sleeping until promotion");
        loop {
            let ok = BackgroundWorker::wait_latch(Some(std::time::Duration::from_secs(30)));
            if !ok {
                return;
            }
            let still = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
                Spi::get_one::<bool>("SELECT pg_is_in_recovery()")
                    .unwrap_or(Some(false))
                    .unwrap_or(false)
            }));
            if !still {
                break;
            }
        }
    }

    info!("pg_trickle launcher started");

    // Track the DAG rebuild signal so we can detect CREATE EXTENSION in any
    // database and immediately re-probe, rather than waiting for skip_ttl.
    let mut last_dag_version = shmem::current_dag_version();

    // SCAL-002 (v0.70.0): Track the install epoch to detect CREATE/DROP EXTENSION.
    // When the epoch is stable, the launcher uses a 60-second steady-state
    // poll interval instead of 10 seconds, reducing catalog fan-out at scale.
    let mut last_install_epoch = shmem::LAUNCHER_INSTALL_EPOCH
        .get()
        .load(std::sync::atomic::Ordering::Relaxed);

    // last_attempt[db] = when we last tried to spawn a worker for that DB.
    // Used to avoid hammering databases where pg_trickle is not installed.
    let mut last_attempt: HashMap<String, std::time::Instant> = HashMap::new();
    // DBs where we have seen a scheduler successfully start at least once this
    // session. Used to distinguish "never had pg_trickle" (long backoff) from
    // "had a running scheduler that crashed" (short backoff).
    let mut had_scheduler: HashSet<String> = HashSet::new();
    // How long to wait before re-probing a DB that has never had pg_trickle.
    let skip_ttl = std::time::Duration::from_secs(300);
    // How long to wait before respawning a scheduler that crashed / exited
    // on a DB where pg_trickle was previously confirmed running.  Kept short
    // so DROP EXTENSION + CREATE EXTENSION doesn't stall for 5 minutes.
    let retry_ttl = std::time::Duration::from_secs(15);

    // STAB-3 (v0.30.0): Track last time we ran the age-based template-cache purge.
    // The purge runs at most once per hour per launcher tick to avoid per-tick
    // catalog load. It is not per-database (the launcher connects to `postgres`).
    let last_cache_purge = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(7200))
        .unwrap_or_else(std::time::Instant::now);

    loop {
        // PERF-004: Combined launcher discovery query (databases + active scheduler flag).
        let scan_start = std::time::Instant::now();
        let discovered: Vec<(String, bool)> =
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                Spi::connect(|client| -> Vec<(String, bool)> {
                    match client.select(
                        "SELECT
                        d.datname::text AS datname,
                        EXISTS (
                            SELECT 1
                            FROM pg_stat_activity a
                            WHERE a.backend_type = 'pg_trickle scheduler'
                              AND a.datname = d.datname
                        ) AS has_scheduler
                     FROM pg_database d
                     WHERE NOT d.datistemplate
                       AND d.datallowconn",
                        None,
                        &[],
                    ) {
                        Ok(result) => {
                            let mut out = Vec::new();
                            for row in result {
                                let db = row.get_by_name::<String, _>("datname").ok().flatten();
                                let has_scheduler = row
                                    .get_by_name::<bool, _>("has_scheduler")
                                    .ok()
                                    .flatten()
                                    .unwrap_or(false);
                                if let Some(db_name) = db {
                                    out.push((db_name, has_scheduler));
                                }
                            }
                            out
                        }
                        Err(_) => Vec::new(),
                    }
                })
            }));
        let databases: Vec<String> = discovered.iter().map(|(db, _)| db.clone()).collect();
        let active: HashSet<String> = discovered
            .iter()
            .filter_map(|(db, has_scheduler)| {
                if *has_scheduler {
                    Some(db.clone())
                } else {
                    None
                }
            })
            .collect();

        let scan_ms = scan_start.elapsed().as_millis() as u64;
        let now_epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        crate::shmem::set_launcher_scan_metrics(
            scan_ms,
            databases.len() as u64,
            active.len() as u64,
            now_epoch,
        );

        // If any backend bumped the DAG signal (create_st, alter, drop,
        // CREATE EXTENSION finalize, manual rescan nudge, etc.) since our last
        // loop, clear the skip-cache so we re-probe promptly.
        //
        // This is intentionally unconditional. A CREATE EXTENSION in a newly
        // created database can race with the launcher's first probe of that
        // database: the launcher may spawn a scheduler before the extension
        // transaction commits, observe "not installed", and cache a fresh
        // `last_attempt` entry. If we preserve that fresh entry on the very DAG
        // signal emitted by CREATE EXTENSION, the database remains classified as
        // a long-backoff `skip_ttl` database and the scheduler may not appear
        // for minutes.
        //
        // DDL-driven DAG bumps are relatively rare and semantically important,
        // so favor immediate correctness over preserving the old skip-cache on
        // those events. Non-DDL steady-state operation still uses the normal
        // skip_ttl / retry_ttl back-off between signals.
        let dag_version = shmem::current_dag_version();
        if dag_version != last_dag_version {
            last_dag_version = dag_version;
            last_attempt.clear();
        }

        // SCAL-002 (v0.70.0): Also clear the skip-cache on install epoch change
        // (CREATE/DROP EXTENSION events bump LAUNCHER_INSTALL_EPOCH via hooks.rs).
        let install_epoch = shmem::LAUNCHER_INSTALL_EPOCH
            .get()
            .load(std::sync::atomic::Ordering::Relaxed);
        let epoch_changed = install_epoch != last_install_epoch;
        if epoch_changed {
            last_install_epoch = install_epoch;
            last_attempt.clear();
        }

        for db in &databases {
            if active.contains(db) {
                // Worker healthy — record that this DB has had a running
                // scheduler so we can use the short retry_ttl if it crashes.
                had_scheduler.insert(db.clone());
                last_attempt.remove(db);
                continue;
            }

            // Choose the right backoff: short for DBs that previously ran a
            // scheduler (crash / DROP EXTENSION scenario), long for DBs that
            // have never had pg_trickle installed.
            let ttl = if had_scheduler.contains(db) {
                retry_ttl
            } else {
                skip_ttl
            };

            // Should we (re)try this database?
            let retry = last_attempt
                .get(db)
                .map(|t| t.elapsed() >= ttl)
                .unwrap_or(true);
            if !retry {
                continue;
            }

            last_attempt.insert(db.clone(), std::time::Instant::now());

            match BackgroundWorkerBuilder::new("pg_trickle scheduler")
                .set_function("pg_trickle_scheduler_main")
                .set_library("pg_trickle")
                .enable_spi_access()
                // Pass the database name via bgw_extra (max 128 bytes).
                .set_extra(db.as_str())
                // No restart_time — the launcher itself handles respawning.
                .set_restart_time(None)
                .load_dynamic()
            {
                Ok(_) => {
                    info!(
                        "pg_trickle launcher: spawned scheduler for database '{}'",
                        db
                    );
                }
                Err(_) => {
                    warning!(
                        "pg_trickle launcher: could not spawn scheduler for database '{}'",
                        db
                    );
                }
            }
        }

        // STAB-3 (v0.30.0): Age-based purge of the L2 catalog template cache.
        // Run at most once per hour. The launcher connects to `postgres` which
        // does not have pg_trickle installed, so we skip the purge here — the
        // per-database scheduler workers run the purge in their own DB context.
        let _ = last_cache_purge; // suppress unused-variable warning

        // SCAL-002 (v0.70.0): Use a 60-second steady-state poll interval when
        // no extension install/drop has been signalled.  Reset to 10 seconds
        // when an epoch change is detected so new databases are picked up quickly.
        let launcher_wait_secs = if epoch_changed { 10u64 } else { 60u64 };
        let should_continue =
            BackgroundWorker::wait_latch(Some(std::time::Duration::from_secs(launcher_wait_secs)));

        unsafe {
            if pg_sys::ConfigReloadPending != 0 {
                pg_sys::ConfigReloadPending = 0;
                pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
                pgrx::info!(
                    "pg_trickle scheduler: SIGHUP processed, allow_circular is now {}",
                    config::pg_trickle_allow_circular()
                );
            }
        }

        if !should_continue {
            info!("pg_trickle launcher shutting down");
            break;
        }
    }
}

/// Register the scheduler background worker (single-database, legacy).
///
/// Kept for reference — `_PG_init()` now registers the launcher instead.
/// The launcher dynamically spawns instances of this worker, one per database.
pub fn register_scheduler_worker() {
    BackgroundWorkerBuilder::new("pg_trickle scheduler")
        .set_function("pg_trickle_scheduler_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::RecoveryFinished)
        .set_restart_time(Some(std::time::Duration::from_secs(5)))
        .load();
}

/// Main entry point for the scheduler background worker.
///
/// # Safety
/// This function is called directly by PostgreSQL as a background worker
/// entry point. It must follow the C-unwind calling convention.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_scheduler_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    // Determine which database to connect to.
    // Dynamic workers spawned by the launcher have the DB name in bgw_extra.
    let extra = BackgroundWorker::get_extra();
    let db_name = if extra.is_empty() {
        "postgres".to_string()
    } else {
        extra.to_string()
    };
    BackgroundWorker::connect_worker_to_spi(Some(db_name.as_str()), None);

    // Exit cleanly if pg_trickle is not installed in this database.
    // The launcher will re-probe after its skip TTL (5 min) expires.
    let is_installed = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
        // OBS-5: Tag this connection so it is identifiable in pg_stat_activity.
        // Must be inside a transaction context in a background worker.
        let _ = Spi::run("SET application_name = 'pg_trickle_scheduler'");
        Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_trickle')",
        )
        .unwrap_or(Some(false))
        .unwrap_or(false)
    }));
    if !is_installed {
        info!(
            "pg_trickle scheduler: pg_trickle not installed in database '{}', exiting",
            db_name
        );
        return;
    }

    // UG1: Version mismatch check — warn if the compiled .so version differs
    // from the SQL-installed extension version (stale install).
    let version_matches =
        BackgroundWorker::transaction(AssertUnwindSafe(check_extension_version_match));
    if !version_matches {
        warning!(
            "pg_trickle scheduler: refusing to refresh database '{}' until ALTER EXTENSION completes",
            db_name
        );
        return;
    }

    // F16 (G8.2): Detect read replicas — the scheduler cannot write on a
    // standby. Skip all work and sleep until promotion.
    let is_replica = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
        Spi::get_one::<bool>("SELECT pg_is_in_recovery()")
            .unwrap_or(Some(false))
            .unwrap_or(false)
    }));
    if is_replica {
        info!(
            "pg_trickle scheduler: running on a read replica (pg_is_in_recovery() = true). \
             Scheduler will sleep until promotion."
        );
        // Sleep in a loop — if the server is promoted, pg_is_in_recovery()
        // changes to false and we can start working.
        loop {
            let should_continue =
                BackgroundWorker::wait_latch(Some(std::time::Duration::from_secs(30)));
            if !should_continue {
                info!("pg_trickle scheduler shutting down (replica)");
                return;
            }
            let still_replica = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
                Spi::get_one::<bool>("SELECT pg_is_in_recovery()")
                    .unwrap_or(Some(false))
                    .unwrap_or(false)
            }));
            if !still_replica {
                info!("pg_trickle scheduler: replica promoted — starting normal operation");
                break;
            }
        }
    }

    info!(
        "pg_trickle scheduler started (interval={}ms)",
        config::pg_trickle_scheduler_interval_ms(),
    );

    // A session lock also covers pristine slot creation in later transactions.
    let exclusive_scheduler = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::get_one::<bool>("SELECT pg_try_advisory_lock(1346851927, 0)")
            .ok()
            .flatten()
            .unwrap_or(false)
    }));
    if !exclusive_scheduler {
        info!("pg_trickle scheduler: another coordinator owns this database");
        return;
    }

    // Mark scheduler as running in shared memory so cluster_worker_summary()
    // and other shmem-based health consumers reflect the correct state.
    // SAFETY: MyProcPid is always valid inside a background worker.
    let my_pid = unsafe { pg_sys::MyProcPid };
    let now_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    crate::shmem::set_scheduler_meta(my_pid, true, now_ts);
    let database_oid = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::get_one::<pg_sys::Oid>(
            "SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()",
        )
        .ok()
        .flatten()
        .map(|oid| oid.to_u32())
        .unwrap_or(0)
    }));
    if !crate::shmem::register_database_scheduler(database_oid, my_pid) {
        pgrx::error!(
            "pg_trickle scheduler: database scheduler registry is full (database_oid={})",
            database_oid
        );
    }

    let mut dag_version: u64 = 0;
    let mut dag: Option<StDag> = None;
    // Follow-up flag: after an incremental rebuild, schedule a full rebuild
    // on the next tick.  ALTER operations change dependency edges but not
    // the node set, so the stale-snapshot guard (which only checks for
    // missing nodes) cannot detect stale edges.  A follow-up full rebuild
    // with a fresh snapshot captures the committed edge changes.
    let mut pending_full_rebuild = false;

    let mut writer_fences = crate::cdc::WriterFences::default();
    let mut dispatch_tick_id: i64 = 0;

    // Per-ST retry state (in-memory only, reset on scheduler restart)
    let mut retry_states: HashMap<i64, RetryState> = HashMap::new();
    let retry_policy = RetryPolicy::default();

    // Phase 4: Parallel dispatch state (persisted across ticks)
    let mut parallel_state = ParallelDispatchState::new();
    let mut pressure_state = PressureState::new();
    let mut load_shed_buffer_guards = Some(HashSet::new());
    let mut load_shed_buffer_guards_sampled_at_ms = 0;

    // Per-ST drift reset counters (differential cycles since last reinit)
    let mut drift_counters: HashMap<i64, i32> = HashMap::new();

    // v0.90.0: status memory is only for transition notifications. Durable
    // freshness status remains in the controller table and survives restart.
    let mut freshness_statuses: HashMap<i64, String> = HashMap::new();

    // P3-5: Per-ST auto-backoff factors (multiplicative schedule stretch).
    // When auto_backoff is enabled and a ST is falling behind, the factor
    // doubles each consecutive cycle; resets to 1.0 on the first on-time cycle.
    let mut backoff_factors: HashMap<i64, super::ScheduleBackoff> = HashMap::new();

    // PH-E2: Per-ST consecutive spill counters.
    // When a differential refresh writes temp blocks exceeding the threshold,
    // the counter increments.  After spill_consecutive_limit consecutive spills,
    // the scheduler forces a FULL refresh.  Resets on any non-spilling refresh.
    let mut spill_counters: HashMap<i64, i32> = HashMap::new();

    // Timestamp for periodic CDC trigger health check (~every 60s).
    let mut last_trigger_health_ms: u64 = 0;

    // WM-7: Timestamp for periodic stuck-watermark alerting (~every 60s).
    let mut last_watermark_stuck_check_ms: u64 = 0;
    // WM-7: Track source OIDs that have already been reported as stuck to
    // avoid spamming the NOTIFY channel every check cycle.
    let mut reported_stuck_sources: HashSet<u32> = HashSet::new();

    // SCAL-1 (v0.31.0): Per-source consecutive-cycle counter for back-pressure
    // alerting. Maps source_relid (u32) to the number of consecutive scheduler
    // ticks where that source's change buffer has exceeded the alert threshold.
    let mut backpressure_cycles: HashMap<u32, i32> = HashMap::new();

    // DB-5: Timestamp for daily history retention cleanup.
    // PERF-003 (v0.70.0): Interval is now read from the
    // pg_trickle.history_prune_interval_seconds GUC instead of the
    // previous hard-coded 24-hour constant.
    let mut last_history_cleanup_ms: u64 = 0;
    let mut last_scheduler_job_prune_ms: u64 = 0;
    let mut last_buffer_alert_check_ms: u64 = 0;
    // DF-G2: Dog-feeding auto-apply — timestamp-gated, rate-limited.
    let mut last_auto_apply_ms: u64 = 0;
    const AUTO_APPLY_INTERVAL_MS: u64 = 10 * 60 * 1000; // 10 minutes
    let mut cost_model_backfill_pending = false;
    let mut last_shadow_reaper_ms: u64 = 0;
    const SHADOW_REAPER_INTERVAL_MS: u64 = 5_000; // 5 seconds

    // Phase 10: Crash recovery — mark any interrupted RUNNING records
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        recover_from_crash();
    }));

    // Phase 2: Reconcile parallel refresh state (orphaned jobs, worker tokens)
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        reconcile_parallel_state();
    }));

    // EC-20: Post-restart CDC TRANSITIONING health check.
    // If the scheduler was restarted during an active TRIGGER→WAL transition,
    // verify the transition is still valid. Invalid transitions (stale slot,
    // missing publication) are rolled back to TRIGGER mode.
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        check_cdc_transition_health();
    }));

    // Timestamp for periodic shmem wake-time update (every 60s).
    let mut last_wake_ts_update_ms: u64 = current_epoch_ms();

    // OPS-6: Workload-aware poll — overlap count from df_scheduling_interference.
    // Refreshed once per auto-apply cycle (10 min).
    let mut interference_overlap_count: i64 = 0;
    let mut capture_gate_blocked = false;

    // OP-2: Start the Prometheus metrics HTTP server if metrics_port is non-zero.
    let mut metrics_server = {
        let port = config::pg_trickle_metrics_port();
        if port > 0 {
            crate::metrics_server::MetricsServer::start_with_address(
                &config::pg_trickle_metrics_bind_address(),
                port as u16,
            )
            .unwrap_or_else(|e| {
                pgrx::warning!("[pg_trickle] metrics endpoint unavailable: {e}");
                None
            })
        } else {
            None
        }
    };

    loop {
        // DAG-2: Adaptive poll interval — exponential backoff (20ms → 200ms)
        // that resets to 20ms on worker completion, making parallel mode
        // competitive for cheap refreshes.
        let scheduler_interval_ms = config::pg_trickle_scheduler_interval_ms() as u64;
        // PressureState::observe already spaces admissions via
        // last_pressure_admission_ms. Keep coordinator wakeups at the base
        // interval so writer fences keep advancing and recovery after a burst
        // completes within two ticks rather than sleeping up to 16x longer.
        let mut base_interval_ms = scheduler_interval_ms;

        // OPS-6: Workload-aware poll — if df_scheduling_interference detects
        // heavy overlap, slightly increase the base interval to reduce
        // contention. This is a gentle back-off: +10% per overlap pair,
        // capped at 2× the configured interval.
        if interference_overlap_count > 0 {
            let boost = base_interval_ms / 10 * (interference_overlap_count as u64).min(10);
            base_interval_ms = (base_interval_ms + boost).min(base_interval_ms * 2);
        }

        let poll_ms = compute_adaptive_poll_ms(
            parallel_state.adaptive_poll_ms,
            parallel_state.completions_this_tick > 0,
            parallel_state.has_inflight(),
            base_interval_ms,
        );
        parallel_state.adaptive_poll_ms = poll_ms;
        parallel_state.completions_this_tick = 0;

        let should_continue =
            BackgroundWorker::wait_latch(Some(std::time::Duration::from_millis(poll_ms)));

        // OP-2: Service one pending Prometheus scrape request per tick (non-blocking).
        if let Some(ref mut ms) = metrics_server {
            let timeout = config::pg_trickle_metrics_request_timeout_ms().max(1) as u64;
            ms.set_request_timeout(std::time::Duration::from_millis(timeout));
            ms.poll(|remaining| {
                BackgroundWorker::transaction(std::panic::AssertUnwindSafe(|| {
                    crate::monitor::collect_metrics_text_with_deadline(remaining)
                }))
            });
        }

        // Update the last-wake timestamp in shared memory every 60 seconds.
        let now_for_stats = current_epoch_ms();
        if now_for_stats.saturating_sub(last_wake_ts_update_ms) >= 60_000 {
            last_wake_ts_update_ms = now_for_stats;

            // Update the last-wake timestamp in shared memory for monitoring.
            // SAFETY: MyProcPid is always valid inside a background worker.
            let my_pid = unsafe { pg_sys::MyProcPid };
            crate::shmem::set_scheduler_meta(my_pid, true, (now_for_stats / 1000) as i64);
            crate::shmem::update_database_scheduler(database_oid, |slot| {
                slot.scheduler_pid = my_pid;
                slot.running = true;
                slot.last_wake_epoch_secs = (now_for_stats / 1000) as i64;
            });

            // v0.90.0: export one bounded freshness metrics batch per database
            // on the existing monitoring cadence. HTTP is best-effort and
            // runs asynchronously after the SPI transaction closes.
            if let Some(endpoint) = config::pg_trickle_otel_endpoint().filter(|e| !e.is_empty()) {
                let payload = BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    monitor::collect_otel_freshness_metrics()
                }));
                if let Some(payload) = payload {
                    crate::otel::export_metrics_background(endpoint, payload);
                }
            }
        }

        unsafe {
            if pg_sys::ConfigReloadPending != 0 {
                pg_sys::ConfigReloadPending = 0;
                pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
                pgrx::info!(
                    "pg_trickle scheduler: SIGHUP processed, allow_circular is now {}",
                    config::pg_trickle_allow_circular()
                );
            }
        }

        if !should_continue {
            // SIGTERM received — shut down gracefully.
            info!("pg_trickle scheduler shutting down");
            crate::shmem::unregister_database_scheduler(database_oid, my_pid);
            crate::shmem::set_scheduler_meta(0, false, 0);
            break;
        }

        // A35 (v0.36.0): Process pending drain requests on every tick — even
        // when the scheduler is disabled — so that pgtrickle.drain() never
        // hangs indefinitely.  When a drain is requested and no refresh workers
        // are active, this marks the drain as completed (DRAIN_COMPLETED =
        // DRAIN_REQUESTED) and returns true.  We skip new dispatches for that
        // tick so callers see a clean quiesced state before drain() returns.
        let queued_depth = BackgroundWorker::transaction(AssertUnwindSafe(|| {
            Spi::get_one::<i64>(
                "SELECT count(*)::bigint \
                 FROM pgtrickle.pgt_scheduler_jobs \
                 WHERE status = 'QUEUED'",
            )
        }));
        if let Ok(Some(depth)) = queued_depth {
            crate::shmem::update_database_scheduler(database_oid, |slot| {
                slot.queue_depth = depth.max(0) as u32;
            });
        }
        if crate::shmem::scheduler_check_and_complete_drain(database_oid) {
            parallel_state.capacity_blocked_units = 0;
            crate::shmem::update_database_scheduler(database_oid, |slot| {
                slot.blocked_units = 0;
                slot.feasible_at_risk = 0;
            });
            continue;
        }

        // Check that pg_trickle is still installed in this database.  It can
        // be dropped at any time via DROP EXTENSION, which removes the schema
        // and all catalog tables.  Without this guard the very next SPI query
        // that references pgtrickle.* would crash the worker with exit code 1,
        // causing the launcher to apply the full 5-minute skip_ttl backoff.
        // Exiting cleanly here lets the launcher detect the fresh install
        // using the shorter retry_ttl for databases that previously had a
        // running scheduler.
        let still_installed = BackgroundWorker::transaction(AssertUnwindSafe(|| -> bool {
            Spi::get_one::<bool>(
                "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_trickle')",
            )
            .unwrap_or(Some(false))
            .unwrap_or(false)
        }));
        if !still_installed {
            info!(
                "pg_trickle scheduler: pg_trickle was dropped from database '{}', exiting",
                db_name
            );
            crate::shmem::set_scheduler_meta(0, false, 0);
            crate::shmem::unregister_database_scheduler(database_oid, my_pid);
            return;
        }

        // Prune terminal jobs at the configured scheduler cadence instead
        // of only during startup reconciliation. The batch remains bounded.
        let job_prune_now_ms = current_epoch_ms();
        if job_prune_now_ms.saturating_sub(last_scheduler_job_prune_ms) >= scheduler_interval_ms {
            last_scheduler_job_prune_ms = job_prune_now_ms;
            BackgroundWorker::transaction(AssertUnwindSafe(
                || match SchedulerJob::prune_completed(
                    config::pg_trickle_scheduler_job_retention_seconds() as i64,
                    config::pg_trickle_scheduler_maintenance_batch_size(),
                ) {
                    Ok(count) if count > 0 => {
                        info!("pg_trickle: pruned {} old scheduler job(s)", count);
                    }
                    Ok(_) => {}
                    Err(error) => warning!("pg_trickle: scheduler job prune error: {}", error),
                },
            ));
        }

        if !config::pg_trickle_enabled() {
            parallel_state.capacity_blocked_units = 0;
            crate::shmem::update_database_scheduler(database_oid, |slot| {
                slot.blocked_units = 0;
                slot.feasible_at_risk = 0;
            });
            continue;
        }

        // Lossless CDC pause: keep capture active, but do not consume buffers
        // until the operator lifts the pause.
        if config::pg_trickle_cdc_paused()
            && config::pg_trickle_cdc_capture_mode() == config::CdcCaptureMode::Hold
        {
            parallel_state.capacity_blocked_units = 0;
            crate::shmem::update_database_scheduler(database_oid, |slot| {
                slot.blocked_units = 0;
                slot.feasible_at_risk = 0;
            });
            continue;
        }

        // v0.90.0: settle completed visibility XIDs before refreshing the
        // bounded SLA summaries. Missing commit timestamps remain NULL and
        // therefore cannot become fabricated freshness evidence.
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            if let Err(error) = crate::catalog::RefreshRecord::settle_visibility_timestamps() {
                pgrx::warning!("pg_trickle: visibility settlement failed: {}", error);
            }
        }));
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            if let Err(error) = crate::catalog::RefreshRecord::refresh_freshness_states() {
                pgrx::warning!("pg_trickle: freshness maintenance failed: {}", error);
            }
        }));
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            if let Err(error) = crate::catalog::RefreshRecord::refresh_controller_advisories() {
                pgrx::warning!(
                    "pg_trickle: freshness advisory maintenance failed: {}",
                    error
                );
            }
        }));

        // The transition notification uses SPI too. Keep it in the read
        // transaction, after releasing the SPI client used for the snapshot.
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let freshness_transitions = Spi::connect(|client| {
                client
                    .select(
                        "SELECT s.pgt_id, s.pgt_schema::text, s.pgt_name::text,
                                s.freshness_deadline_ms, f.p95_freshness_ms,
                                f.sla_status::text
                           FROM pgtrickle.pgt_stream_tables s
                           JOIN pgtrickle.pgt_freshness_controller_state f
                             ON f.pgt_id = s.pgt_id
                          WHERE s.target_freshness_mode = 'INTERVAL'
                          ORDER BY s.pgt_id",
                        None,
                        &[],
                    )
                    .ok()
                    .map(|rows| {
                        rows.filter_map(|row| {
                            Some((
                                row.get::<i64>(1).ok().flatten()?,
                                row.get::<String>(2).ok().flatten()?,
                                row.get::<String>(3).ok().flatten()?,
                                row.get::<i64>(4).ok().flatten()?,
                                row.get::<f64>(5).ok().flatten(),
                                row.get::<String>(6).ok().flatten()?,
                            ))
                        })
                        .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            });
            for (pgt_id, schema, name, target_ms, p95_ms, status) in freshness_transitions {
                let previous = freshness_statuses.insert(pgt_id, status.clone());
                let event = freshness_transition(previous.as_deref(), &status);
                if let Some(event) = event {
                    monitor::alert_freshness_transition(
                        event,
                        &schema,
                        &name,
                        target_ms,
                        p95_ms,
                        status.as_str(),
                    );
                }
            }
        }));

        let now_ms = current_epoch_ms();
        let load_snapshot = sample_load_snapshot();
        let load_deferred = pressure_state.observe(
            load_snapshot.pressure(),
            config::pg_trickle_load_shed_threshold(),
            now_ms,
            scheduler_interval_ms,
        );
        shmem::record_scheduler_load(
            load_snapshot.pressure(),
            load_deferred,
            pressure_state.deferral_factor(),
        );
        // v0.90.0: one cluster-wide adaptive admission signal. This only
        // changes the target below the existing hard reservation limit; live
        // workers are never cancelled when the target shrinks.
        let feasible_at_risk = BackgroundWorker::transaction(AssertUnwindSafe(|| {
            Spi::get_one::<i64>(
                "SELECT count(*)::bigint
                   FROM pgtrickle.pgt_freshness_controller_state
                  WHERE sla_status = 'AT_RISK' AND evidence_state = 'EXACT'",
            )
        }))
        .ok()
        .flatten()
        .unwrap_or(0)
        .max(0) as u32;
        shmem::update_database_scheduler(database_oid, |slot| {
            slot.blocked_units = parallel_state.capacity_blocked_units;
            slot.feasible_at_risk = feasible_at_risk;
        });
        let (cluster_queue_depth, cluster_feasible_at_risk) = shmem::cluster_adaptive_demand();
        shmem::adjust_adaptive_worker_target(
            config::pg_trickle_adaptive_workers(),
            config::pg_trickle_max_dynamic_refresh_workers().max(1) as u32,
            config::pg_trickle_adaptive_workers_min().max(1) as u32,
            config::pg_trickle_adaptive_workers_max().max(1) as u32,
            None, // v0.87 has no valid host CPU sample on this platform.
            cluster_feasible_at_risk,
            cluster_queue_depth,
            shmem::active_worker_count(),
            now_ms,
        );

        // Durable capture ownership gates WAL polling, transitions, replay,
        // and acknowledgement as well as refresh dispatch.
        let capture_gate = BackgroundWorker::transaction(AssertUnwindSafe(|| {
            crate::api::recovery::capture_gate_allows_work()
        }));
        let capture_gate_error = match capture_gate {
            Ok(true) => {
                capture_gate_blocked = false;
                None
            }
            Ok(false) => Some("capture is quarantined or quiesced".to_string()),
            Err(error) => Some(format!("capture ownership transaction failed: {error}")),
        };
        if let Some(error) = capture_gate_error {
            if !capture_gate_blocked {
                warning!(
                    "pg_trickle scheduler: {}; WAL work and refresh dispatch are disabled",
                    error
                );
            }
            parallel_state.capacity_blocked_units = 0;
            shmem::update_database_scheduler(database_oid, |slot| {
                slot.blocked_units = 0;
            });
            capture_gate_blocked = true;
            continue;
        }

        // Retirement was committed by an earlier API/worker transaction.
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            if let Err(error) = wal_decoder::drain_retired_replication_slots() {
                warning!("pg_trickle: WAL slot retirement deferred: {}", error);
            }
        }));

        // WAL transition processing — three phases with separate transactions
        // to ensure slot creation happens in a pristine transaction (no prior
        // SPI reads that could assign an XID via hint-bit WAL writes).
        //
        // Phase 1: Check eligibility, poll WAL sources, collect pending slots
        // Phase 2: Create replication slots (NO SPI — pristine transaction)
        // Phase 3: Finish transitions (publication + catalog update)
        let mut pending_slots = Vec::new();
        let mut pending_aborts = Vec::new();
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let change_schema = config::pg_trickle_change_buffer_schema();
            match wal_decoder::advance_wal_transitions_phase1(&change_schema) {
                Ok(result) => {
                    pending_slots = result.pending_slots;
                    pending_aborts = result.pending_aborts;
                }
                Err(e) => warning!("pg_trickle: WAL transition phase 1 error: {}", e),
            }
            // NOTE: check_slot_health_and_alert() is intentionally NOT called
            // here.  Phase 1's WAL poll for a missing/invalid replication slot
            // can abort the current SPI session (even when the Rust-level
            // the worker catches the error), which silently breaks subsequent
            // SPI calls — including the EC-34 slot-existence check inside
            // check_slot_health_and_alert().  Running the health check in its
            // own transaction (below) guarantees a pristine SPI connection and
            // ensures reliable fallback-to-TRIGGER detection.
        }));

        // Slot health check in its own pristine transaction.
        // Must be separate from Phase 1 so that WAL poll errors (which can
        // corrupt the Phase 1 SPI session) do not prevent the EC-34 missing-
        // slot detection from running.  This is the primary path for automatic
        // fallback from WAL mode to TRIGGER mode when a replication slot is
        // externally dropped.
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            monitor::check_wal_slot_health_and_alert();
        }));

        // SCAL-1 (v0.31.0): Periodic buffer-growth and back-pressure check.
        // Guard against faster-than-interval adaptive polls (200ms while workers
        // are active) so backpressure_consecutive_limit still counts once per
        // scheduler_interval_ms cycle with the original ~3s detection contract.
        let now_for_buffer_alert = current_epoch_ms();
        if buffer_alert_scan_due(
            last_buffer_alert_check_ms,
            now_for_buffer_alert,
            scheduler_interval_ms,
        ) {
            last_buffer_alert_check_ms = now_for_buffer_alert;
            let limit = config::pg_trickle_backpressure_consecutive_limit();
            let threshold = config::pg_trickle_buffer_alert_threshold();
            if threshold > 0 {
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    let over = monitor::check_buffer_alerts_and_sizes();
                    for (oid, pending, cnt) in
                        update_backpressure_cycles(&mut backpressure_cycles, &over, limit)
                    {
                        monitor::alert_change_buffer_backpressure(oid, pending, cnt, threshold);
                        pgrx::info!(
                            "[pg_trickle] SCAL-1: back-pressure alert for source OID {} \
                             — {} rows over threshold {} for {} consecutive cycles",
                            oid,
                            pending,
                            threshold,
                            cnt,
                        );
                    }
                }));
            }
        }

        // Periodic CDC trigger health check: detect disabled/missing triggers
        // on source tables.  Runs every ~60s to avoid per-tick overhead.
        let now_for_trigger_check = current_epoch_ms();
        if now_for_trigger_check.saturating_sub(last_trigger_health_ms) >= 60_000 {
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                monitor::check_cdc_trigger_health();
            }));
            last_trigger_health_ms = now_for_trigger_check;

            // STAB-3 (v0.30.0): Age-based purge of the L2 catalog template cache.
            // Runs on the same ~60s cadence as the CDC trigger health check to
            // avoid adding another time-tracking variable.
            let max_age_hours = config::pg_trickle_template_cache_max_age_hours();
            if max_age_hours > 0 {
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    let purged = crate::template_cache::purge_stale_entries(max_age_hours);
                    if purged > 0 {
                        pgrx::info!(
                            "[pg_trickle] STAB-3: purged {} stale template cache entries \
                             older than {} hours",
                            purged,
                            max_age_hours,
                        );
                    }
                }));
            }
        }

        // WM-7: Periodic stuck-watermark detection and alerting (~every 60s).
        let timeout = config::pg_trickle_watermark_holdback_timeout();
        if timeout > 0 {
            let now_for_wm_check = current_epoch_ms();
            if now_for_wm_check.saturating_sub(last_watermark_stuck_check_ms) >= 60_000 {
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    match crate::catalog::find_stuck_watermarks(timeout) {
                        Ok(stuck_list) => {
                            // Collect currently-stuck OIDs for comparison.
                            let current_stuck: HashSet<u32> =
                                stuck_list.iter().map(|(_, oid, _)| *oid).collect();

                            // Emit NOTIFY for newly-stuck sources only.
                            for (group_name, source_oid, age_secs) in &stuck_list {
                                if !reported_stuck_sources.contains(source_oid) {
                                    let _ = monitor::emit_alert_without_stream(
                                        monitor::AlertEvent::WatermarkStuck,
                                        serde_json::json!({
                                            "group": group_name,
                                            "source_oid": source_oid,
                                            "age_secs": (*age_secs).round(),
                                        }),
                                    );
                                    pgrx::warning!(
                                        "pg_trickle: watermark stuck in group '{}' — \
                                         source OID {} not advanced for {:.0}s (timeout {}s)",
                                        group_name,
                                        source_oid,
                                        age_secs,
                                        timeout,
                                    );
                                }
                            }

                            // Emit recovery NOTIFY for sources that were stuck but
                            // have since advanced (auto-resume).
                            for previously_stuck in &reported_stuck_sources {
                                if !current_stuck.contains(previously_stuck) {
                                    let _ = monitor::emit_alert_without_stream(
                                        monitor::AlertEvent::WatermarkResumed,
                                        serde_json::json!({
                                            "source_oid": previously_stuck,
                                        }),
                                    );
                                    pgrx::info!(
                                        "pg_trickle: watermark resumed for source OID {}",
                                        previously_stuck,
                                    );
                                }
                            }

                            reported_stuck_sources = current_stuck;
                        }
                        Err(e) => {
                            pgrx::warning!("pg_trickle: stuck watermark check failed: {}", e,);
                        }
                    }
                }));
                last_watermark_stuck_check_ms = now_for_wm_check;
            }
        }

        // DB-5: Periodic history retention cleanup.
        // PERF-003 (v0.70.0): Interval driven by
        // pg_trickle.history_prune_interval_seconds GUC instead of a
        // hard-coded 24-hour constant.
        {
            let now_for_cleanup = current_epoch_ms();
            let prune_interval_secs = config::pg_trickle_history_prune_interval_seconds() as u64;
            let prune_interval_ms = prune_interval_secs.saturating_mul(1_000);
            if prune_interval_ms > 0
                && now_for_cleanup.saturating_sub(last_history_cleanup_ms) >= prune_interval_ms
            {
                let retention_days = config::pg_trickle_history_retention_days();
                if retention_days > 0 {
                    // A10 (v0.35.0): Batched DELETEs — delete up to 10,000 rows per
                    // transaction to limit lock contention on pgt_refresh_history.
                    // Repeat until fewer than the batch size are deleted.
                    let batch_size: i64 = 10_000;
                    let mut total_deleted: i64 = 0;
                    loop {
                        // OBS-002 (v0.70.0): Return Result so SPI errors are
                        // visible instead of silently collapsed to 0.
                        let batch_result: Result<i64, String> =
                            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                                Spi::get_one_with_args::<i64>(
                                    "WITH batch AS (\
                                        SELECT refresh_id FROM pgtrickle.pgt_refresh_history \
                                        WHERE start_time < now() - make_interval(days => $1) \
                                        LIMIT $2 \
                                    ), deleted AS (\
                                        DELETE FROM pgtrickle.pgt_refresh_history \
                                        WHERE refresh_id IN (SELECT refresh_id FROM batch) \
                                        RETURNING 1\
                                    ) SELECT count(*) FROM deleted",
                                    &[retention_days.into(), batch_size.into()],
                                )
                                .map(|v| v.unwrap_or(0))
                                .map_err(|e| e.to_string())
                            }));
                        match batch_result {
                            Ok(deleted) => {
                                total_deleted += deleted;
                                if deleted < batch_size {
                                    break;
                                }
                            }
                            Err(e) => {
                                pgrx::warning!("pg_trickle: history prune failed: {}", e);
                                crate::shmem::increment_history_prune_errors();
                                break;
                            }
                        }
                    }
                    if total_deleted > 0 {
                        info!(
                            "pg_trickle: history cleanup — deleted {} rows older than {} days (batched)",
                            total_deleted, retention_days,
                        );
                    }
                }
                last_history_cleanup_ms = now_for_cleanup;
            }
        }

        // #1519 Phase 1: Periodic shadow-build & retired-relation reaper.
        {
            let now_for_reaper = current_epoch_ms();
            if now_for_reaper.saturating_sub(last_shadow_reaper_ms) >= SHADOW_REAPER_INTERVAL_MS {
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    if let Err(e) = crate::refresh::shadow_lifecycle::reap_abandoned_shadow_builds()
                    {
                        pgrx::warning!("pg_trickle: shadow build reaper failed: {}", e);
                    }
                }));
                last_shadow_reaper_ms = now_for_reaper;
            }
        }

        // DF-G2: Dog-feeding auto-apply — read df_threshold_advice, apply changes.
        {
            let now_for_auto_apply = current_epoch_ms();
            let auto_apply_due =
                now_for_auto_apply.saturating_sub(last_auto_apply_ms) >= AUTO_APPLY_INTERVAL_MS;
            if auto_apply_due {
                let auto_apply_mode = config::pg_trickle_self_monitoring_auto_apply();
                if auto_apply_mode != config::SelfMonitoringAutoApply::Off {
                    BackgroundWorker::transaction(AssertUnwindSafe(|| {
                        self_monitoring_auto_apply_tick();
                    }));
                }
                last_auto_apply_ms = now_for_auto_apply;

                // SLA-3: Dynamic tier re-assignment — check and adjust tiers
                // for stream tables with SLA configured.
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    sla_tier_adjustment_tick();
                }));
            }

            // P-3 (v0.78.0): Backfill missing cost-model summary rows non-blockingly
            // and refresh historical percentiles in separate transactions so each
            // summary row is modified at most once per transaction. If a stream-table
            // row is locked by an active refresh, retry backfill on subsequent ticks
            // until the lock clears.
            if auto_apply_due || cost_model_backfill_pending {
                let skipped_locked = BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    match backfill_cost_model_summary_nonblocking() {
                        Ok(skipped) => skipped,
                        Err(e) => {
                            pgrx::warning!(
                                "[pg_trickle] P-3: failed to backfill pgt_cost_model_summary: {e}"
                            );
                            false
                        }
                    }
                }));
                cost_model_backfill_pending = skipped_locked;
                if auto_apply_due || !skipped_locked {
                    BackgroundWorker::transaction(AssertUnwindSafe(|| {
                        update_cost_model_percentiles();
                    }));
                }
            }

            if auto_apply_due {
                // OPS-6: Refresh interference overlap count for workload-aware poll.
                // Only reads if the DF ST exists (safe even without self-monitoring).
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    let si_exists: bool = Spi::get_one(
                        "SELECT EXISTS ( \
                            SELECT 1 FROM pgtrickle.pgt_stream_tables \
                            WHERE pgt_schema = 'pgtrickle' \
                              AND pgt_name = 'df_scheduling_interference' \
                        )",
                    )
                    .unwrap_or(Some(false))
                    .unwrap_or(false);
                    if si_exists {
                        interference_overlap_count = Spi::get_one(
                            "SELECT coalesce(sum(overlap_count), 0)::bigint \
                             FROM pgtrickle.df_scheduling_interference",
                        )
                        .unwrap_or(Some(0))
                        .unwrap_or(0);
                    } else {
                        interference_overlap_count = 0;
                    }
                }));
            }
        }

        // Phase 2: Create each pending slot in its own pristine transaction.
        // No SPI calls — just the C replication API.
        let mut created_slots = Vec::new();
        for pending in pending_slots {
            let slot_name = pending.slot_name.clone();
            let mut slot_lsn = None;
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                match wal_decoder::create_replication_slot_pristine(&slot_name) {
                    Ok(lsn) => {
                        info!("pg_trickle: created replication slot '{}'", slot_name);
                        slot_lsn = Some(lsn);
                    }
                    Err(e) => {
                        warning!(
                            "pg_trickle: failed to create replication slot '{}': {}",
                            slot_name,
                            e
                        );
                    }
                }
            }));
            if let Some(lsn) = slot_lsn {
                created_slots.push((pending, lsn));
            }
        }

        // Phase 3: Finish transitions (publications + catalog updates)
        if !created_slots.is_empty() {
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                if let Err(e) = wal_decoder::advance_wal_transitions_phase3(&created_slots) {
                    warning!("pg_trickle: WAL transition phase 3 error: {}", e);
                }
            }));
        }

        // Phase 4: Abort WAL transitions that need fallback to triggers.
        // Each abort runs in its own transaction because Phase 1's SPI may
        // be broken after a caught panic from a missing slot.
        for abort in pending_aborts {
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                let change_schema = config::pg_trickle_change_buffer_schema();
                if let Err(e) = wal_decoder::abort_wal_transition(
                    abort.source_relid,
                    abort.pgt_id,
                    &change_schema,
                ) {
                    warning!(
                        "pg_trickle: WAL abort (fallback to triggers) failed for OID {}: {}",
                        abort.source_relid.to_u32(),
                        e
                    );
                }
            }));
        }

        // v0.103.0: replay durable WAL receipts and acknowledge the exact
        // slot sequence in separate transactions. A worker crash between
        // these phases leaves a receipt available for replay.
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let change_schema = config::pg_trickle_change_buffer_schema();
            if let Err(e) = wal_decoder::replay_pending_wal_receipts(&change_schema) {
                warning!("pg_trickle: WAL receipt replay failed: {}", e);
            }
        }));
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let change_schema = config::pg_trickle_change_buffer_schema();
            if let Err(e) = wal_decoder::acknowledge_pending_wal_receipts(&change_schema) {
                warning!("pg_trickle: WAL receipt acknowledgement failed: {}", e);
            }
        }));

        // #1661: Reconcile active IMMEDIATE stream tables against silent source
        // topology changes (e.g., heap-to-hypertable conversion) before
        // snapshotting the DAG version for this tick.
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            if let Err(e) = reconcile_active_immediate_topology() {
                warning!("pg_trickle: IMMEDIATE topology reconciliation error: {}", e);
            }
        }));

        // Collect jobs to spawn (populated inside the transaction, spawned after).
        let mut pending_spawns: Vec<(String, i64, u64)> = Vec::new();

        // Run the scheduler tick inside a transaction
        shmem::clear_inline_refreshes_for_database(database_oid);
        // Observe commit-time invalidations before taking this tick's snapshot,
        // so an older snapshot cannot consume the final committed graph version.
        let current_version = shmem::current_dag_version();
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let _same_tx_guard = SameTxRefreshedGuard::enter();
            // CSS1 / #536: Capture tick watermark for cross-source snapshot consistency
            // with frontier holdback to prevent silent data loss from long-running
            // transactions that span a tick boundary.
            let cuts = compute_coordinator_tick_watermark(database_oid, &mut writer_fences);
            let bound_for = |ids: &[i64]| cuts.as_ref().and_then(|cuts| cuts.bound(ids));
            dispatch_tick_id = dispatch_tick_id.saturating_add(1);

            // Step A: Check if DAG needs rebuild
            if current_version != dag_version || dag.is_none() || pending_full_rebuild {
                let force_full = pending_full_rebuild;
                pending_full_rebuild = false;

                // C2-1: Drain the invalidation ring buffer.
                let invalidated = shmem::drain_invalidations();

                // G-8: Try incremental rebuild when we have specific pgt_ids
                // and an existing DAG. Falls back to full rebuild on overflow,
                // no existing DAG, or incremental failure.
                // Skip incremental if a follow-up full rebuild was requested.
                let incremental_ok = if force_full {
                    false
                } else if let Some(ids) = &invalidated {
                    if !ids.is_empty() {
                        if let Some(ref mut existing_dag) = dag {
                            match existing_dag.rebuild_incremental(
                                ids,
                                config::pg_trickle_default_schedule_seconds(),
                            ) {
                                Ok(()) => {
                                    info!(
                                        "pg_trickle: DAG incrementally updated for pgt_ids {:?} (version={})",
                                        ids, current_version,
                                    );
                                    true
                                }
                                Err(e) => {
                                    warning!(
                                        "pg_trickle: incremental DAG rebuild failed ({}), falling back to full rebuild",
                                        e,
                                    );
                                    false
                                }
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    // Overflow → full rebuild
                    info!("pg_trickle: DAG invalidation overflow → full rebuild");
                    false
                };

                if !incremental_ok {
                    match StDag::build_from_catalog(config::pg_trickle_default_schedule_seconds()) {
                        Ok(new_dag) => {
                            dag = Some(new_dag);
                            info!("pg_trickle: DAG rebuilt (version={})", current_version);
                        }
                        Err(e) => {
                            warning!("pg_trickle: failed to rebuild DAG: {}", e);
                            return;
                        }
                    }
                }

                // A follow-up rebuild can change edges without changing the
                // shared version. Rebuild its derived dispatch graph too.
                parallel_state.eu_dag = None;

                // Race-condition guard: verify all invalidated pgt_ids are visible
                // in the rebuilt DAG.  `signal_dag_invalidation` is called inside
                // the creating transaction before it commits, so the scheduler can
                // read the new version while the transaction is still in-flight.
                // If the SPI snapshot captured at tick start pre-dates that commit,
                // the catalog query misses the new ST and the DAG is built without
                // it.  Detect this by checking whether every invalidated id is
                // present; if not, trigger a full-rebuild signal and skip updating
                // dag_version so the next tick rebuilds with a fresh snapshot that
                // includes all committed STs.
                let stale_snapshot_detected = if let (Some(ids), Some(d)) = (&invalidated, &dag) {
                    ids.iter().any(|&id| !d.has_st_node(id))
                } else {
                    false
                };

                if stale_snapshot_detected {
                    info!(
                        "pg_trickle: DAG rebuild used stale snapshot — some invalidated pgt_ids \
                         not yet visible (version={}); triggering full rebuild next tick",
                        current_version
                    );
                    // Signal a full rebuild (overflow) so the next tick uses a fresh
                    // snapshot.  This is necessary because without the overflow flag,
                    // an incremental rebuild for a *different* pgt_id arriving between
                    // ticks could satisfy the version-mismatch check while still
                    // missing the not-yet-committed ST — permanently excluding it from
                    // the DAG.  The overflow path forces a full build_from_catalog()
                    // on the next tick regardless of what else arrives in the ring.
                    //
                    // Do NOT update dag_version — the stale tick's version is not
                    // trusted.
                    shmem::signal_dag_rebuild();
                } else {
                    dag_version = current_version;
                    // After an incremental rebuild, schedule a follow-up full
                    // rebuild to catch edge-stale scenarios.  ALTER operations
                    // update dependency edges but preserve the node; the stale
                    // guard above only detects missing *nodes*.  A full rebuild
                    // on the next tick (with a fresh snapshot that sees the
                    // committed edge updates) closes this window.
                    if incremental_ok {
                        pending_full_rebuild = true;
                    }
                }
            }

            let dag_ref = match &dag {
                Some(d) => d,
                None => return,
            };

            // Step B: Validate topological order (detect cycles)
            // When circular dependencies are allowed (allow_circular=true),
            // we use the condensation order (SCC-based) instead of rejecting
            // cycles outright. Cyclic SCCs are handled by fixpoint iteration.
            let allow_circular = config::pg_trickle_allow_circular();
            if !allow_circular && let Err(e) = dag_ref.topological_order() {
                warning!("pg_trickle: DAG has cycles: {}", e);
                return;
            }

            if load_deferred
                && load_shed_buffer_guard_sample_due(load_shed_buffer_guards_sampled_at_ms, now_ms)
            {
                load_shed_buffer_guards = load_shed_buffer_guard_ids();
                load_shed_buffer_guards_sampled_at_ms = now_ms;
            }
            let load_shed_buffer_guards = load_shed_buffer_guards.as_ref();

            // Step B2: Build execution unit DAG for parallel-refresh awareness.
            let parallel_mode = config::pg_trickle_parallel_refresh_mode();
            match parallel_mode {
                config::ParallelRefreshMode::Off => {
                    parallel_state.capacity_blocked_units = 0;
                }
                config::ParallelRefreshMode::DryRun => {
                    parallel_state.capacity_blocked_units = 0;
                    let eu_dag = ExecutionUnitDag::build_from_st_dag(dag_ref, |pgt_id| {
                        load_st_by_id(pgt_id).map(|st| st.refresh_mode)
                    });
                    info!(
                        "pg_trickle: parallel refresh (dry_run): {}",
                        eu_dag.summary()
                    );
                    info!("{}", eu_dag.dry_run_log());
                    // Fall through to sequential refresh.
                }
                config::ParallelRefreshMode::On => {
                    // Phase 4: Parallel dispatch replaces sequential refresh.
                    if parallel_state.dag_version != dag_version || parallel_state.eu_dag.is_none()
                    {
                        let eu_dag = ExecutionUnitDag::build_from_st_dag(dag_ref, |pgt_id| {
                            load_st_by_id(pgt_id).map(|st| st.refresh_mode)
                        });
                        info!(
                            "pg_trickle: parallel dispatch — EU DAG rebuilt: {}",
                            eu_dag.summary()
                        );
                        parallel_state.rebuild(eu_dag, dag_version);
                    }

                    parallel_dispatch_tick(
                        &mut parallel_state,
                        dag_ref,
                        now_ms,
                        &mut retry_states,
                        &retry_policy,
                        &db_name,
                        &mut pending_spawns,
                        dispatch_tick_id,
                        cuts.as_ref(),
                        load_deferred,
                        pressure_state.deferred(),
                        load_shed_buffer_guards,
                    );
                    shmem::update_database_scheduler(database_oid, |slot| {
                        slot.blocked_units = parallel_state.capacity_blocked_units;
                    });

                    // Prune retry states for STs that no longer exist.
                    if let Some(ref eu) = parallel_state.eu_dag {
                        let active_ids: HashSet<i64> = eu
                            .units()
                            .flat_map(|u| u.member_pgt_ids.iter().copied())
                            .collect();
                        retry_states.retain(|id, _| active_ids.contains(id));
                    }

                    return; // Skip sequential refresh.
                }
            }

            // Step B3: Handle cyclic SCCs via fixpoint iteration.
            // Process cyclic SCCs before the regular consistency group refresh
            // so that SCC members are up-to-date when downstream STs check
            // for upstream changes.
            // Collect SCC member IDs so Step C can skip them.
            let mut scc_member_ids: HashSet<i64> = HashSet::new();
            if allow_circular {
                let sccs = dag_ref.condensation_order().unwrap_or_else(|e| {
                    pgrx::warning!(
                        "pg_trickle: SCC computation error in scheduler (returning empty SCC list): {}",
                        e
                    );
                    Vec::new()
                });
                for scc in &sccs {
                    if !scc.is_cyclic {
                        continue; // Singletons handled below in Step C
                    }
                    // Record members so Step C skips them.
                    for node in &scc.nodes {
                        if let NodeId::StreamTable(id) = node {
                            scc_member_ids.insert(*id);
                        }
                    }
                    // Check if any SCC member needs refresh
                    let any_due = scc.nodes.iter().any(|node| {
                        if let NodeId::StreamTable(id) = node {
                            load_st_by_id(*id)
                                .map(|st| {
                                    (st.status == StStatus::Active
                                        || st.status == StStatus::Initializing)
                                        && (check_schedule(&st, dag_ref)
                                            || check_upstream_changes(&st)
                                            || st.needs_reinit)
                                })
                                .unwrap_or(false)
                        } else {
                            false
                        }
                    });
                    if !any_due {
                        continue;
                    }
                    let members = scc
                        .nodes
                        .iter()
                        .filter_map(|node| match node {
                            NodeId::StreamTable(id) => Some(*id),
                            NodeId::BaseTable(_) => None,
                        })
                        .collect::<Vec<_>>();
                    iterate_to_fixpoint(
                        scc,
                        dag_ref,
                        &mut retry_states,
                        &retry_policy,
                        now_ms,
                        bound_for(&members).as_deref(),
                    );
                }
            }

            // Step C: Compute consistency groups and refresh group-by-group
            let groups = dag_ref.compute_consistency_groups();
            // #1681: Batch-load narrow eligibility projections once for this
            // sequential sweep so idle streams skip full metadata loads,
            // gating/watermark SPI calls, and redundant schedule checks.
            let mut seq_pgt_ids: Vec<i64> = groups
                .iter()
                .flat_map(|g| g.members.iter())
                .filter_map(|m| match m {
                    NodeId::StreamTable(id) => Some(*id),
                    NodeId::BaseTable(_) => None,
                })
                .collect();
            seq_pgt_ids.sort_unstable();
            seq_pgt_ids.dedup();
            let elig_map = load_st_eligibilities_by_ids(&seq_pgt_ids);

            let all_groups_load_deferred = load_deferred
                && !groups.iter().any(|group| {
                    group.members.iter().any(|member| match member {
                        NodeId::StreamTable(pgt_id) => match &elig_map {
                            Some(map) => map.get(pgt_id).is_none_or(|e| {
                                is_eligibility_load_shed_exempt(e, load_shed_buffer_guards)
                            }),
                            None => load_st_by_id(*pgt_id)
                                .is_none_or(|st| is_load_shed_exempt(&st, load_shed_buffer_guards)),
                        },
                        NodeId::BaseTable(_) => false,
                    })
                });

            // PERF-1 (v0.62.0): Build a per-tick change-buffer fanout cache.
            //
            // When `pg_trickle.enable_change_buffer_fanout` is true (default),
            // we issue ONE batched EXISTS query across ALL stream tables at
            // once instead of one per stream table per group.  This eliminates
            // O(N) redundant SPI round-trips for deployments where many stream
            // tables share the same source table.
            //
            // If fanout is disabled we fall back to the per-group per-member
            // path used in earlier versions.
            let mut failed_poll_sts = HashSet::new();
            let fanout_cache: Option<HashMap<i64, bool>> =
                if !all_groups_load_deferred && config::pg_trickle_enable_change_buffer_fanout() {
                    let sts: Vec<_> = seq_pgt_ids
                        .iter()
                        .filter(|&&id| match &elig_map {
                            Some(map) => map.get(&id).is_some_and(|elig| {
                                evaluate_eligibility(elig, database_oid, None)
                                    != EligibilityDecision::NotDue
                            }),
                            None => true,
                        })
                        .filter_map(|&id| load_st_by_id(id))
                        .filter(|st| check_schedule(st, dag_ref) || st.needs_reinit)
                        .collect();

                    match batched_has_source_changes(&sts) {
                        Ok((changes, failed)) => {
                            failed_poll_sts = failed;
                            Some(
                                sts.into_iter()
                                    .map(|st| (st.pgt_id, changes.contains(&st.pgt_id)))
                                    .collect(),
                            )
                        }
                        Err(e) => {
                            warning!("pg_trickle: failed to detect source changes: {}", e);
                            return;
                        }
                    }
                } else {
                    None
                };

            for group in &groups {
                // Keep an atomic group intact when one source is unavailable;
                // independent healthy groups may still refresh this tick.
                if group.members.iter().any(|member| {
                    matches!(member, NodeId::StreamTable(id) if failed_poll_sts.contains(id))
                }) {
                    continue;
                }
                // Committed changes remain buffered while ordinary scheduled work yields
                // to application load. Repairs, explicit freshness targets, initial
                // population, IMMEDIATE work, and full buffers bypass deferral.
                if load_deferred
                    && !group.members.iter().any(|member| match member {
                        NodeId::StreamTable(pgt_id) => match &elig_map {
                            Some(map) => map.get(pgt_id).is_none_or(|e| {
                                is_eligibility_load_shed_exempt(e, load_shed_buffer_guards)
                            }),
                            None => load_st_by_id(*pgt_id)
                                .is_none_or(|st| is_load_shed_exempt(&st, load_shed_buffer_guards)),
                        },
                        NodeId::BaseTable(_) => false,
                    })
                {
                    continue;
                }
                // A missing snapshot means the ST was not due when the batch
                // query ran; refresh_single_st may find it due later this tick.
                // Leave it uncached so it checks the live change buffer then.
                let initial_table_changes: HashMap<i64, bool> = match &fanout_cache {
                    Some(cache) => group
                        .members
                        .iter()
                        .filter_map(|member| match member {
                            NodeId::StreamTable(id) => {
                                cache.get(id).map(|has_changes| (*id, *has_changes))
                            }
                            _ => None,
                        })
                        .collect(),
                    None => {
                        let mut snapshots = HashMap::new();
                        let mut poll_failed = false;
                        for member in &group.members {
                            let NodeId::StreamTable(id) = member else {
                                continue;
                            };
                            if let Some(ref map) = elig_map {
                                let Some(elig) = map.get(id) else {
                                    continue;
                                };
                                if evaluate_eligibility(elig, database_oid, None)
                                    == EligibilityDecision::NotDue
                                {
                                    continue;
                                }
                            }
                            let Some(st) = load_st_by_id(*id) else {
                                continue;
                            };
                            if check_schedule(&st, dag_ref) || st.needs_reinit {
                                match has_table_source_changes(&st) {
                                    Ok(changes) => {
                                        snapshots.insert(*id, changes);
                                    }
                                    Err(error) => {
                                        warning!("pg_trickle: deferring group: {error}");
                                        poll_failed = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if poll_failed {
                            continue;
                        }
                        snapshots
                    }
                };

                if group.is_singleton() {
                    // Fast path: no SAVEPOINT overhead for non-diamond STs.
                    let pgt_id = match &group.members[0] {
                        NodeId::StreamTable(id) => *id,
                        _ => continue,
                    };
                    // Skip SCC members already handled by fixpoint iteration.
                    if scc_member_ids.contains(&pgt_id) {
                        continue;
                    }
                    // API-1/2 (v0.62.0): Skip nodes that are paused via
                    // pgtrickle.pause_scheduler().
                    if crate::shmem::is_node_paused_for_database(database_oid, pgt_id) {
                        log!("pg_trickle scheduler: skipping {pgt_id} — node is paused");
                        continue;
                    }
                    // #1681: Stage 1 eligibility guard. Skip clearly NotDue
                    // (or non-active) streams without loading full metadata,
                    // checking gates/watermarks, or locking inline refresh slots.
                    // Streams in retry backoff still enter refresh_single_st so
                    // stale alerts continue to be emitted.
                    let in_retry_backoff = retry_states
                        .get(&pgt_id)
                        .is_some_and(|r| r.is_in_backoff(now_ms));
                    if let Some(ref map) = elig_map {
                        let Some(elig) = map.get(&pgt_id) else {
                            continue;
                        };
                        if !in_retry_backoff
                            && evaluate_eligibility(elig, database_oid, None)
                                == EligibilityDecision::NotDue
                        {
                            continue;
                        }
                    }
                    // P3-5: Auto-backoff — skip this tick if the backoff
                    // factor indicates we should wait longer.
                    let bf = backoff_factors
                        .get(&pgt_id)
                        .map_or(1.0, |state| state.factor);
                    if bf > 1.0 {
                        // Check if enough time has passed since last refresh
                        // (effective interval = schedule * backoff_factor).
                        let should_skip = match &elig_map {
                            Some(map) => match map.get(&pgt_id) {
                                Some(elig) => {
                                    if let Some(ref schedule_str) = elig.schedule
                                        && let Ok(max_secs) =
                                            crate::api::parse_duration(schedule_str)
                                    {
                                        let effective_secs: f64 = max_secs as f64 * bf;
                                        let stale = elig
                                            .last_refresh_age_secs
                                            .is_none_or(|age| age > effective_secs);
                                        !stale
                                    } else {
                                        false
                                    }
                                }
                                None => true,
                            },
                            None => {
                                // NOTE: We are already inside the outer BackgroundWorker::transaction,
                                // so we must NOT call BackgroundWorker::transaction here — PostgreSQL
                                // does not allow StartTransactionCommand when already in TBLOCK_STARTED
                                // state (causes elog(FATAL)). Use Spi directly instead.
                                if let Some(st) = load_st_by_id(pgt_id)
                                    && let Some(ref schedule_str) = st.schedule
                                    && let Ok(max_secs) = crate::api::parse_duration(schedule_str)
                                {
                                    let effective_secs: f64 = max_secs as f64 * bf;
                                    let stale = Spi::get_one_with_args::<bool>(
                                        "SELECT CASE WHEN last_refresh_at IS NULL THEN true \
                                         ELSE EXTRACT(EPOCH FROM (now() - last_refresh_at)) > $2 END \
                                         FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
                                        &[st.pgt_id.into(), effective_secs.into()],
                                    )
                                    .unwrap_or(Some(false))
                                    .unwrap_or(false);
                                    !stale // skip if not yet due under backoff schedule
                                } else {
                                    false
                                }
                            }
                        };
                        if should_skip {
                            continue;
                        }
                    }
                    if !crate::shmem::begin_inline_refreshes_for_database(database_oid, &[pgt_id]) {
                        log!("pg_trickle scheduler: skipping {pgt_id} — node is paused");
                        continue;
                    }
                    let mut entry = drift_counters.entry(pgt_id).or_insert(0);
                    refresh_single_st(
                        pgt_id,
                        dag_ref,
                        now_ms,
                        &mut retry_states,
                        &retry_policy,
                        initial_table_changes.get(&pgt_id).copied(),
                        bound_for(&[pgt_id]).as_deref(),
                        Some(&mut entry),
                        &mut spill_counters,
                    );
                    // P3-5: Update auto-backoff factor based on last refresh timing.
                    // NOTE: We are already inside the outer BackgroundWorker::transaction,
                    // so we must NOT call BackgroundWorker::transaction here — calling
                    // StartTransactionCommand in TBLOCK_STARTED state causes elog(FATAL).
                    if config::pg_trickle_auto_backoff() {
                        update_backoff_factor(pgt_id, &mut backoff_factors);
                    }
                    continue;
                }

                // Multi-member group: check if all members have diamond_consistency = 'atomic'.
                // Skip groups where all members are SCC-handled.
                let non_scc_members: Vec<&NodeId> = group
                    .members
                    .iter()
                    .filter(|m| {
                        if let NodeId::StreamTable(id) = m {
                            !scc_member_ids.contains(id)
                        } else {
                            true
                        }
                    })
                    .collect();
                if non_scc_members.is_empty() {
                    continue;
                }

                let all_atomic = group.isolation_level
                    == crate::dag::IsolationLevel::RepeatableRead
                    || group.members.iter().all(|m| {
                        if let NodeId::StreamTable(id) = m {
                            match &elig_map {
                                Some(map) => map.get(id).is_some_and(|e| {
                                    e.diamond_consistency == DiamondConsistency::Atomic
                                }),
                                None => load_st_by_id(*id)
                                    .map(|st| st.diamond_consistency == DiamondConsistency::Atomic)
                                    .unwrap_or(false),
                            }
                        } else {
                            false
                        }
                    });

                if !all_atomic {
                    // Not all members opted in — fall back to independent refreshes.
                    for member in &group.members {
                        let pgt_id = match member {
                            NodeId::StreamTable(id) => *id,
                            _ => continue,
                        };
                        // API-1/2 (v0.62.0): Skip paused nodes.
                        if crate::shmem::is_node_paused_for_database(database_oid, pgt_id) {
                            log!(
                                "pg_trickle scheduler: skipping {pgt_id} — node is paused (group)"
                            );
                            continue;
                        }
                        let in_retry_backoff = retry_states
                            .get(&pgt_id)
                            .is_some_and(|r| r.is_in_backoff(now_ms));
                        if let Some(ref map) = elig_map {
                            let Some(elig) = map.get(&pgt_id) else {
                                continue;
                            };
                            if !in_retry_backoff
                                && evaluate_eligibility(elig, database_oid, None)
                                    == EligibilityDecision::NotDue
                            {
                                continue;
                            }
                        }
                        if !crate::shmem::begin_inline_refreshes_for_database(
                            database_oid,
                            &[pgt_id],
                        ) {
                            log!(
                                "pg_trickle scheduler: skipping {pgt_id} — node is paused (group)"
                            );
                            continue;
                        }
                        let mut entry = drift_counters.entry(pgt_id).or_insert(0);
                        refresh_single_st(
                            pgt_id,
                            dag_ref,
                            now_ms,
                            &mut retry_states,
                            &retry_policy,
                            initial_table_changes.get(&pgt_id).copied(),
                            bound_for(&[pgt_id]).as_deref(),
                            Some(&mut entry),
                            &mut spill_counters,
                        );
                    }
                    continue;
                }

                // Atomic group: check group-level schedule policy.
                let policy = group_schedule_policy(group, elig_map.as_ref());
                if !is_group_due(group, policy, dag_ref, elig_map.as_ref(), database_oid) {
                    // When the Slowest policy is active, the group waits for all
                    // members to be due simultaneously.  In asymmetric pipelines
                    // (e.g. a diamond where only one branch has CDC events on a
                    // given tick), convergence nodes can accumulate staleness
                    // indefinitely.  Emit stale-data alerts so operators are
                    // notified rather than silently waiting.
                    if policy == DiamondSchedulePolicy::Slowest {
                        for node in &group.convergence_points {
                            if let NodeId::StreamTable(id) = node
                                && let Some(conv_st) = load_st_by_id(*id)
                            {
                                emit_stale_alert_if_needed(&conv_st);
                            }
                        }
                    }
                    continue;
                }

                if all_atomic
                    && group.members.iter().any(|member| match member {
                        NodeId::StreamTable(id) => {
                            crate::shmem::is_node_paused_for_database(database_oid, *id)
                        }
                        NodeId::BaseTable(_) => false,
                    })
                {
                    log!("pg_trickle scheduler: deferring atomic group with a paused member");
                    continue;
                }

                let inline_pgt_ids: Vec<i64> = group
                    .members
                    .iter()
                    .filter_map(|member| match member {
                        NodeId::StreamTable(id) => Some(*id),
                        NodeId::BaseTable(_) => None,
                    })
                    .collect();
                if !crate::shmem::begin_inline_refreshes_for_database(database_oid, &inline_pgt_ids)
                {
                    log!("pg_trickle scheduler: deferring atomic group with a paused member");
                    continue;
                }

                let group_bound = bound_for(&inline_pgt_ids);
                // All members due (per policy) — wrap in an internal sub-transaction.
                //
                // Background workers cannot use `Spi::run("SAVEPOINT …")` because
                // PostgreSQL rejects transaction-control commands issued via SPI
                // (SPI_ERROR_TRANSACTION).  The correct approach is the internal
                // C-level sub-transaction API which bypasses SPI entirely.
                //
                // SAFETY: BeginInternalSubTransaction sets up a sub-transaction
                // within the current worker transaction using PostgreSQL's resource-
                // owner mechanism.  We save and restore CurrentMemoryContext and
                // CurrentResourceOwner to ensure no context leak regardless of
                // whether the sub-transaction commits or rolls back.  All work
                // inside is done through SPI (which handles its own C-level exception
                // boundaries), so a Rust-visible panic from this block is not
                // expected.
                let member_ids: Vec<i64> = group
                    .members
                    .iter()
                    .filter_map(|member| match member {
                        NodeId::StreamTable(id) => Some(*id),
                        _ => None,
                    })
                    .collect();
                if !crate::api::scheduler_control::admit_scheduler_targets(&member_ids) {
                    continue;
                }
                let subtxn = SubTransaction::begin();
                let group_same_tx_guard = SameTxRefreshedGuard::enter_nested();

                let mut group_ok = true;
                let mut refreshed_ids: Vec<i64> = Vec::new();

                for member in &group.members {
                    let pgt_id = match member {
                        NodeId::StreamTable(id) => *id,
                        _ => continue,
                    };

                    let st = match load_st_by_id(pgt_id) {
                        Some(st) => st,
                        None => continue,
                    };

                    // Skip non-active STs
                    if st.status != StStatus::Active && st.status != StStatus::Initializing {
                        continue;
                    }

                    // BOOT-4: Skip if any source is gated.
                    let gated_oids = load_gated_source_oids();
                    if is_any_source_gated(pgt_id, &gated_oids) {
                        info!(
                            "pg_trickle: skipping {}.{} in atomic group — source gated",
                            st.pgt_schema, st.pgt_name,
                        );
                        log_gated_skip(&st);
                        continue;
                    }

                    // WM-4: Skip if watermarks misaligned.
                    let (wm_misaligned, wm_reason) = is_watermark_misaligned(pgt_id);
                    if wm_misaligned {
                        let reason = wm_reason.as_deref().unwrap_or("watermark misaligned");
                        info!(
                            "pg_trickle: skipping {}.{} in atomic group — {}",
                            st.pgt_schema, st.pgt_name, reason,
                        );
                        log_watermark_skip(&st, reason);
                        continue;
                    }

                    // WM-7: Skip if any source watermark is stuck.
                    let (wm_stuck, wm_stuck_reason) = is_watermark_stuck(pgt_id);
                    if wm_stuck {
                        let reason = wm_stuck_reason.as_deref().unwrap_or("watermark stuck");
                        info!(
                            "pg_trickle: skipping {}.{} in atomic group — {}",
                            st.pgt_schema, st.pgt_name, reason,
                        );
                        log_watermark_skip(&st, reason);
                        continue;
                    }

                    // Check retry backoff
                    let retry = retry_states.entry(pgt_id).or_default();
                    if retry.is_in_backoff(now_ms) {
                        emit_stale_alert_if_needed(&st);
                        continue;
                    }

                    // Skip if catalog row locked by another session
                    if check_skip_needed(&st) {
                        continue;
                    }

                    // FUSE-5: Check fuse circuit breaker.
                    if evaluate_fuse(&st) {
                        info!(
                            "pg_trickle: {}.{} fuse blown — skipping in diamond group",
                            st.pgt_schema, st.pgt_name,
                        );
                        continue;
                    }

                    let (has_changes, _has_stream_table_changes) = match upstream_change_state(
                        &st,
                        initial_table_changes.get(&pgt_id).copied(),
                    ) {
                        Ok(state) => state,
                        Err(error) => {
                            warning!("pg_trickle: atomic group source check failed: {error}");
                            group_ok = false;
                            break;
                        }
                    };
                    let action = determine_scheduled_refresh_action(&st, has_changes);
                    if !crate::shmem::begin_inline_refreshes_for_database(database_oid, &[pgt_id]) {
                        group_ok = false;
                        break;
                    }
                    let result =
                        execute_scheduled_refresh(&st, action, group_bound.as_deref(), None);

                    match result {
                        RefreshOutcome::Success => {
                            refreshed_ids.push(pgt_id);
                            mark_same_tx_refreshed(pgt_id);
                        }
                        RefreshOutcome::RetryableFailure
                        | RefreshOutcome::PermanentFailure
                        | RefreshOutcome::AtomicityTestFailure(_) => {
                            warning!(
                                "pg_trickle: diamond group rollback — member {}.{} failed",
                                st.pgt_schema,
                                st.pgt_name,
                            );
                            group_ok = false;
                            break;
                        }
                    }
                }

                if group_ok {
                    subtxn.commit();
                    group_same_tx_guard.commit_to_parent();
                    // Reset retry states for all refreshed members
                    for id in &refreshed_ids {
                        retry_states.entry(*id).or_default().reset();
                    }
                } else {
                    subtxn.rollback();
                    // Record failure for retry tracking on all attempted members
                    for id in &refreshed_ids {
                        let retry = retry_states.entry(*id).or_default();
                        retry.record_failure(&retry_policy, now_ms);
                    }
                    warning!(
                        "pg_trickle: diamond group rolled back ({} members)",
                        group.members.len(),
                    );
                }
            }

            // Step D & E: Handled in the pre-refresh transaction above.

            // Step F: Prune retry states for STs that no longer exist
            // (avoid accumulating stale state)
            let active_ids: std::collections::HashSet<i64> = groups
                .iter()
                .flat_map(|g| g.members.iter())
                .filter_map(|n| match n {
                    NodeId::StreamTable(id) => Some(*id),
                    _ => None,
                })
                .collect();
            retry_states.retain(|id, _| active_ids.contains(id));
        }));
        shmem::clear_inline_refreshes_for_database(database_oid);

        // Phase 4: Spawn workers outside the transaction (after commit).
        for (db, job_id, generation) in pending_spawns.drain(..) {
            if let Err(e) = spawn_refresh_worker(&db, job_id, generation) {
                let database_oid = unsafe { pg_sys::MyDatabaseId.to_u32() };
                shmem::release_worker_slot(database_oid, job_id, generation);
                parallel_state.per_db_inflight = parallel_state.per_db_inflight.saturating_sub(1);
                // Find and clear the in-flight tracking for this job.
                for us in parallel_state.unit_states.values_mut() {
                    if us.inflight_job_id == Some(job_id) {
                        us.inflight_job_id = None;
                        break;
                    }
                }
                warning!(
                    "pg_trickle: parallel dispatch — failed to spawn worker for job {}: {}",
                    job_id,
                    e,
                );
                // Cancel the enqueued job row.
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    let _ = SchedulerJob::cancel(job_id, &format!("Worker spawn failed: {}", e));
                }));
            }
        }
    }
}

fn freshness_transition(previous: Option<&str>, status: &str) -> Option<monitor::AlertEvent> {
    use monitor::AlertEvent::{FreshnessBreach, FreshnessInfeasible, FreshnessRecovered};

    match (previous, status) {
        (_, "BREACHING") if previous != Some("BREACHING") => Some(FreshnessBreach),
        (_, "INFEASIBLE") if previous != Some("INFEASIBLE") => Some(FreshnessInfeasible),
        (Some("BREACHING" | "INFEASIBLE"), "MEETING") => Some(FreshnessRecovered),
        _ => None,
    }
}

fn buffer_alert_scan_due(last_scan_ms: u64, now_ms: u64, scheduler_interval_ms: u64) -> bool {
    last_scan_ms == 0 || now_ms.saturating_sub(last_scan_ms) >= scheduler_interval_ms
}

fn update_backpressure_cycles(
    backpressure_cycles: &mut std::collections::HashMap<u32, i32>,
    over: &[(u32, i64)],
    limit: i32,
) -> Vec<(u32, i64, i32)> {
    if limit <= 0 {
        backpressure_cycles.clear();
        return Vec::new();
    }
    let now_over: std::collections::HashSet<u32> = over.iter().map(|(oid, _)| *oid).collect();
    let mut triggered = Vec::new();
    for &(oid, pending) in over {
        let cnt = backpressure_cycles
            .entry(oid)
            .and_modify(|c| *c += 1)
            .or_insert(1);
        if *cnt >= limit {
            triggered.push((oid, pending, *cnt));
        }
    }
    // Reset counters for sources that came back under threshold.
    backpressure_cycles.retain(|oid, _| now_over.contains(oid));
    triggered
}

// ── Unit tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::{buffer_alert_scan_due, update_backpressure_cycles};
    use std::collections::HashMap;

    #[test]
    fn test_sla_alerts_follow_settlements_once_per_transition() {
        use crate::monitor::AlertEvent::{
            FreshnessBreach, FreshnessInfeasible, FreshnessRecovered,
        };
        use crate::scheduler::controller::{FiniteMs, SlaHysteresis};

        let mut state = SlaHysteresis::default();
        let mut previous = "AT_RISK";
        for (token, status, event) in [
            (101, "AT_RISK", None),
            (102, "AT_RISK", None),
            (103, "BREACHING", Some(FreshnessBreach)),
            (104, "BREACHING", None),
            (105, "BREACHING", None),
            (106, "MEETING", Some(FreshnessRecovered)),
            (107, "AT_RISK", None),
            (108, "AT_RISK", None),
            (109, "INFEASIBLE", Some(FreshnessInfeasible)),
            (110, "INFEASIBLE", None),
            (111, "INFEASIBLE", None),
            (112, "MEETING", Some(FreshnessRecovered)),
        ] {
            for tick in 0..3 {
                let before = state;
                let exceeds = matches!(token, 101..=103 | 107..=109);
                state.observe_breach_sample(token, exceeds);
                let slow = (107..=109).contains(&token);
                let cost = FiniteMs::new(if slow { 200 } else { 10 });
                state.observe_infeasible_sample(token, Some(cost), FiniteMs::new(100), 20);
                if tick > 0 {
                    assert_eq!(state, before);
                }
                let still_infeasible =
                    previous == "INFEASIBLE" && state.infeasible_recovery_streak < 3;
                let infeasible = state.is_infeasible() || still_infeasible;
                assert_eq!(infeasible, status == "INFEASIBLE");
                let recovering = previous == "BREACHING" && state.recovery_streak < 3;
                let breaching = state.is_breaching() || recovering;
                assert_eq!(breaching && !infeasible, status == "BREACHING");
                assert_eq!(
                    super::freshness_transition(Some(previous), status),
                    if tick == 0 { event } else { None }
                );
                previous = status;
            }
        }
    }

    #[test]
    fn test_buffer_alert_scan_due_preserves_scheduler_interval_cadence() {
        assert!(buffer_alert_scan_due(0, 1, 1_000));
        // Adaptive 200ms worker poll before the 1s scheduler tick elapses is skipped.
        assert!(!buffer_alert_scan_due(1_000, 1_200, 1_000));
        assert!(!buffer_alert_scan_due(1_000, 1_999, 1_000));
        // Every full 1s scheduler interval scans to preserve backpressure_consecutive_limit cadence.
        assert!(buffer_alert_scan_due(1_000, 2_000, 1_000));
        assert!(buffer_alert_scan_due(1_000, 1_100, 100));
        assert!(!buffer_alert_scan_due(1_000, 9_999, 10_000));
        assert!(buffer_alert_scan_due(1_000, 11_000, 10_000));
    }

    #[test]
    fn test_update_backpressure_cycles_persistent_and_transient_pressure() {
        let mut cycles = HashMap::new();
        // Transient spike of 2 cycles (< limit 3) must not fire.
        assert!(update_backpressure_cycles(&mut cycles, &[(42, 200)], 3).is_empty());
        assert!(update_backpressure_cycles(&mut cycles, &[(42, 210)], 3).is_empty());
        // Returning below threshold resets the consecutive counter.
        assert!(update_backpressure_cycles(&mut cycles, &[], 3).is_empty());
        assert!(update_backpressure_cycles(&mut cycles, &[(42, 220)], 3).is_empty());
        assert!(update_backpressure_cycles(&mut cycles, &[(42, 230)], 3).is_empty());
        // Third consecutive cycle fires the backpressure alert.
        assert_eq!(
            update_backpressure_cycles(&mut cycles, &[(42, 240)], 3),
            vec![(42, 240, 3)]
        );
    }
    // scheduler_loop.rs contains the launcher BGW entry point and the per-DB
    // scheduler main loop.  All functions either register background workers
    // (which requires PostgreSQL startup) or call SPI (which requires a live
    // backend connection).  Behaviour is covered by:
    //   - tests/e2e_bgworker_tests.rs  — launcher lifecycle
    //   - tests/e2e_scheduler_tests.rs — per-DB scheduler decisions
    //
    // This module exists to satisfy the coverage sweep (T-4e) and to serve as
    // the anchor for future extracted helpers.

    #[test]
    fn test_module_is_reachable() {
        // Structural smoke test: the module compiles and links correctly.
        // Pure-logic helpers extracted from this file in future versions
        // will have tests added here.
        let _ = 1_u32.saturating_add(0);
    }
}
