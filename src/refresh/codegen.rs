// ARCH-1B: SQL code-generation sub-module for the refresh pipeline.
//
// Contains: SQL template builders, MERGE SQL cache, prepared-statement
// helpers, change-buffer cleanup, planner hints, ST-to-ST delta capture.
//
// Q-1 (v0.79.0): Removed per-import #[allow(unused_imports)] shims and the
// unused `use super::*` glob. Imports are now concrete; rustc/clippy will
// warn if any become stale, catching stale imports early.

use crate::catalog::StreamTableMeta;

use crate::dvm;
use crate::error::PgTrickleError;
use crate::version::Frontier;
use lru::LruCache;
use pgrx::prelude::*;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

// ── MERGE SQL template cache ────────────────────────────────────────

/// Cached MERGE SQL template for a stream table.
///
/// The template has LSN placeholders embedded in the delta SQL portion.
/// It also stores the MERGE "shell" (the parts that wrap the delta SQL),
/// the source OIDs for placeholder resolution, and the cleanup DO block
/// template.
#[derive(Clone)]
pub(crate) struct CachedMergeTemplate {
    /// Hash of the defining query — invalidation key.
    pub(crate) defining_query_hash: u64,
    /// Source-statistics epoch that selected this physical template.
    pub(crate) statistics_epoch: String,
    /// Private SQL template format version used to build this template.
    pub(crate) planning_version: u16,
    /// MERGE SQL template with `__PGS_PREV_LSN_{oid}__` / `__PGS_NEW_LSN_{oid}__`
    /// placeholder tokens. Resolved to concrete LSN values before each execution.
    /// PERF-3: stored as Arc<str> so cache-hit clones are O(1) ref-count increments.
    pub(crate) merge_sql_template: Arc<str>,
    /// Parameterized MERGE SQL with `$1`, `$2`, … for LSN values (D-2).
    /// Parameter order: for each source OID (in `source_oids` order),
    /// `$2i-1` = prev_lsn, `$2i` = new_lsn.
    pub(crate) parameterized_merge_sql: Arc<str>,
    /// Source OIDs for LSN placeholder resolution.
    pub(crate) source_oids: Vec<u32>,
    /// Source OIDs whose bounded historical stage (`__pgt_bound_*`) is
    /// referenced by the cached delta/MERGE SQL template.
    pub(crate) required_bounded_sources: HashSet<u32>,
    /// Cleanup template with `__PGS_{PREV,NEW}_LSN_{oid}__` tokens.
    pub(crate) cleanup_sql_template: Arc<str>,

    // ── User-trigger explicit DML templates ──────────────────────────
    // These templates reference `__pgt_delta_{pgt_id}` (a temp table
    // materialized at execution time) and do NOT contain LSN placeholders.
    /// DELETE statement for the trigger-enabled DML path.
    /// Deletes rows where the delta action is 'D'.
    pub(crate) trigger_delete_template: Arc<str>,
    /// UPDATE statement for the trigger-enabled DML path.
    /// Updates existing rows where the delta action is 'I' and values changed.
    pub(crate) trigger_update_template: Arc<str>,
    /// INSERT statement for the trigger-enabled DML path.
    /// Inserts genuinely new rows where the delta action is 'I'.
    pub(crate) trigger_insert_template: Arc<str>,
    /// USING clause template with LSN placeholders (for materializing delta
    /// into a temp table in the user-trigger path).
    pub(crate) trigger_using_template: Arc<str>,
    /// A1-2: Raw delta SQL template with LSN placeholders.
    /// Used at refresh time to compute partition key range (MIN/MAX) for A1-3
    /// predicate injection. Only populated when `st_partition_key` is set,
    /// but stored for all STs to keep the struct layout consistent.
    pub(crate) delta_sql_template: Arc<str>,
    /// B-1: When true, all aggregates are algebraically invertible and the
    /// explicit DML fast-path can be used instead of MERGE.
    pub(crate) is_all_algebraic: bool,
    /// When true, the delta output has at most one row per `__pgt_row_id`.
    /// Non-deduplicated deltas (joins) may produce phantom rows that require
    /// PH-D1 with ON CONFLICT rather than MERGE.
    pub(crate) is_deduplicated: bool,
}

/// P-8: Default capacity for the MERGE template `LruCache`.
///
/// When `pg_trickle.template_cache_max_entries == 0` (the default, meaning
/// "unbounded"), the LruCache is initialised with this large capacity so that
/// no entry is ever evicted in practice. When the GUC is set to a positive
/// value, `lru_cache_resize_if_needed()` adjusts the capacity before the next
/// insertion, enabling O(1) eviction via the `lru` crate's built-in LRU logic.
// 65536 is a positive non-zero compile-time constant. This `expect()` evaluates
// at compile time and can never be reached from a SQL-callable function at runtime.
const LRU_DEFAULT_UNBOUNDED_CAP: NonZeroUsize =
    NonZeroUsize::new(65536).expect("LRU_DEFAULT_UNBOUNDED_CAP must be non-zero"); // nosemgrep: semgrep.rust.panic-in-sql-path

thread_local! {
    /// Per-session cache of MERGE SQL templates, keyed by `pgt_id`.
    ///
    /// Cross-session invalidation (G8.1): flushed when the shared
    /// `CACHE_GENERATION` counter advances.
    ///
    /// P-8 / CACHE-2: Replaced `HashMap` + O(N) manual LRU scan with
    /// `lru::LruCache` which provides O(1) put/get/eviction.
    /// `LruCache::put()` automatically evicts the least-recently-used entry
    /// when the cache is at capacity.
    pub(crate) static MERGE_TEMPLATE_CACHE: RefCell<LruCache<i64, CachedMergeTemplate>> =
        RefCell::new(LruCache::new(LRU_DEFAULT_UNBOUNDED_CAP));

    /// Local snapshot of the shared `CACHE_GENERATION` counter.
    pub(crate) static LOCAL_MERGE_CACHE_GEN: Cell<u64> = const { Cell::new(0) };
}

// ── D-2: Prepared statement tracking ────────────────────────────────

thread_local! {
    /// Tracks which `pgt_id`s have a SQL `PREPARE`d MERGE statement
    /// in the current session.  Used by the prepared-statement path
    /// to skip re-issuing `PREPARE` on cache-hit refreshes.
    pub(crate) static PREPARED_MERGE_STMTS: RefCell<HashSet<i64>> =
        RefCell::new(HashSet::new());
}

// ── C-1: Deferred change buffer cleanup ─────────────────────────────

/// Pending cleanup work from a previous differential refresh.
///
/// Instead of cleaning up consumed change buffer rows synchronously in
/// the critical path, we defer the cleanup to the start of the next
/// refresh cycle.
///
/// **IMPORTANT:** Multiple stream tables may share the same change buffer
/// (source table).  The cleanup must only delete entries that ALL consumers
/// have already processed.  We use the minimum frontier across all STs
/// that depend on each source OID as the safe cleanup threshold.
pub(crate) struct PendingCleanup {
    pub(crate) change_schema: String,
    pub(crate) source_oids: Vec<u32>,
}

thread_local! {
    /// Queue of deferred cleanup operations from previous refreshes.
    pub(crate) static PENDING_CLEANUP: RefCell<Vec<PendingCleanup>> = const { RefCell::new(Vec::new()) };
}

thread_local! {
    // NS-3: Consecutive failure counts for deferred cleanup per source OID.
    // Emits a WARNING after the 3rd consecutive failure so operators are
    // alerted to persistent cleanup problems without flooding the log.
    static CLEANUP_FAILURE_COUNTS: RefCell<std::collections::HashMap<u32, u32>> =
        RefCell::new(std::collections::HashMap::new());
}

fn upsert_cleanup_status(
    source_oid: u32,
    buffer_table: &str,
    operation: &str,
    error_message: &str,
    backlog_rows: i64,
) {
    let _ = Spi::run_with_args(
        "INSERT INTO pgtrickle.pgt_cleanup_status (
             source_relid,
             buffer_table,
             attempt_count,
             blocked,
             last_error,
             last_operation,
             last_attempt_at,
             next_retry_at,
             backlog_rows,
             updated_at
         )
         VALUES (
             $1,
             $2,
             1,
             false,
             $3,
             $4,
             now(),
             now() + interval '5 seconds',
             $5,
             now()
         )
         ON CONFLICT (source_relid) DO UPDATE SET
             buffer_table = EXCLUDED.buffer_table,
             attempt_count = pgtrickle.pgt_cleanup_status.attempt_count + 1,
             blocked = (pgtrickle.pgt_cleanup_status.attempt_count + 1) >= 3,
             last_error = EXCLUDED.last_error,
             last_operation = EXCLUDED.last_operation,
             last_attempt_at = now(),
             next_retry_at = now() + make_interval(secs => LEAST(300, 5 * (pgtrickle.pgt_cleanup_status.attempt_count + 1))),
             backlog_rows = EXCLUDED.backlog_rows,
             updated_at = now()",
        &[
            pg_sys::Oid::from(source_oid).into(),
            buffer_table.into(),
            error_message.into(),
            operation.into(),
            backlog_rows.into(),
        ],
    );
}

fn clear_cleanup_status(source_oid: u32) {
    let _ = Spi::run_with_args(
        "DELETE FROM pgtrickle.pgt_cleanup_status WHERE source_relid = $1",
        &[pg_sys::Oid::from(source_oid).into()],
    );
}

thread_local! {
    /// DI-2: Source table OIDs whose per-leaf delta fraction exceeds
    /// `max_delta_fraction`. These leaves fall back from NOT EXISTS
    /// (index-based) to EXCEPT ALL (hash-based) in snapshot construction.
    static FALLBACK_LEAF_OIDS: RefCell<std::collections::HashSet<u32>> =
        RefCell::new(std::collections::HashSet::new());
}

/// DI-2: Set the per-leaf fallback OIDs for the current refresh cycle.
pub fn set_fallback_leaf_oids(oids: std::collections::HashSet<u32>) {
    FALLBACK_LEAF_OIDS.with(|m| *m.borrow_mut() = oids);
}

/// DI-2: Return the current per-leaf fallback OIDs.
pub fn get_fallback_leaf_oids() -> std::collections::HashSet<u32> {
    FALLBACK_LEAF_OIDS.with(|m| m.borrow().clone())
}

/// DI-2: Clear the per-leaf fallback OIDs.
pub fn clear_fallback_leaf_oids() {
    FALLBACK_LEAF_OIDS.with(|m| m.borrow_mut().clear());
}

/// Execute any pending cleanups from previous refresh cycles.
///
/// Called at the start of `execute_differential_refresh` to drain the
/// deferred cleanup queue.  Errors are logged but not propagated since
/// stale change-buffer rows are harmless due to LSN range predicates.
///
/// **Multi-ST safety:** When multiple stream tables depend on the same
/// source table, each ST may have a different frontier.  We compute the
/// minimum frontier LSN across all dependent STs for each source OID.
/// Only change buffer entries at or below this minimum are safe to delete,
/// because all consumers have already advanced past them.
///
/// **Robustness:** Each change buffer table is checked for existence via
/// `pg_class` before any DML is attempted.  When a stream table is dropped
/// and its change buffer tables are removed, stale pending-cleanup entries
/// referencing those tables are silently skipped.
pub(crate) fn drain_pending_cleanups() {
    let pending: Vec<PendingCleanup> =
        PENDING_CLEANUP.with(|q| std::mem::take(&mut *q.borrow_mut()));

    if pending.is_empty() {
        return;
    }

    // Deduplicate source OIDs and collect a consistent change schema.
    let mut all_oids = std::collections::HashSet::new();
    let mut change_schema = String::new();
    for job in &pending {
        if change_schema.is_empty() {
            change_schema.clone_from(&job.change_schema);
        }
        for &oid in &job.source_oids {
            all_oids.insert(oid);
        }
    }

    for oid in all_oids {
        // CITUS-4: Compute stable buffer name for this source OID.
        let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(oid));
        // Check that the change buffer table still exists before
        // attempting any DML.
        // PERF-2: Accept both 'r' (regular) and 'p' (partitioned) relkinds.
        let table_exists = Spi::get_one::<bool>(&format!(
            "SELECT EXISTS(\
               SELECT 1 FROM pg_class c \
               JOIN pg_namespace n ON n.oid = c.relnamespace \
               WHERE n.nspname = '{schema}' \
                 AND c.relname = '{buf_name}' \
                 AND c.relkind IN ('r', 'p')\
             )",
            schema = change_schema,
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false);

        if !table_exists {
            pgrx::debug1!(
                "[pg_trickle] Deferred cleanup: skipping {} (table dropped)",
                buf_name,
            );
            continue;
        }

        // D-1 / #1519 I-4: Unified per-source retention lock around min-frontier + shadow-pin computation + DML.
        let lock_acquired = crate::refresh::shadow_lifecycle::acquire_retention_xact_lock(
            pg_sys::Oid::from(oid),
            false,
        )
        .unwrap_or(false);
        if !lock_acquired {
            pgrx::debug1!(
                "[pg_trickle] D-1: cleanup advisory lock contended for OID {}, \
                 skipping this cycle",
                oid,
            );
            continue;
        }

        let safe_lsn = match crate::refresh::shadow_lifecycle::compute_locked_source_safe_gc_lsn(
            oid,
            crate::version::FrontierSourceKey::BaseRelation(oid),
            &["TABLE"],
            false,
        )
        .ok()
        .flatten()
        {
            Some(lsn) if lsn != "0/0" => lsn,
            _ => {
                pgrx::debug1!(
                    "[pg_trickle] Deferred cleanup: no safe threshold for {}, skipping",
                    buf_name,
                );
                continue;
            }
        };

        // Task 3.3: Partitioned buffer cleanup via DETACH + DROP.
        if crate::cdc::is_buffer_partitioned(&change_schema, oid) {
            match crate::cdc::detach_consumed_partitions(&change_schema, oid, &safe_lsn) {
                Ok(n) if n > 0 => {
                    pgrx::debug1!(
                        "[pg_trickle] Deferred cleanup: detached {} partition(s) from {}",
                        n,
                        buf_name,
                    );
                }
                Err(e) => {
                    pgrx::debug1!(
                        "[pg_trickle] Deferred cleanup partition detach failed: {}",
                        e,
                    );
                }
                _ => {}
            }
            // DEFAULT and partially consumed partitions still contain rows
            // eligible for bounded cleanup. Preserve the sentinel below.
        }

        // NS-3: record a failed cleanup attempt; warn after 3 consecutive failures.
        let record_cleanup_failure = |oid: u32, operation: &str, msg: &str| {
            CLEANUP_FAILURE_COUNTS.with(|m| {
                let mut m = m.borrow_mut();
                let count = m.entry(oid).or_insert(0);
                *count += 1;
                if *count >= 3 {
                    pgrx::warning!(
                        "[pg_trickle] Deferred cleanup {} failed {} consecutive times for \
                         {}: {}",
                        operation,
                        count,
                        buf_name,
                        msg
                    );
                    // Emit NOTIFY alert on 3rd and every subsequent 10th failure
                    if *count == 3 || *count % 10 == 0 {
                        let _ = crate::monitor::emit_alert(
                            crate::monitor::AlertEvent::CleanupFailure,
                            "",
                            &buf_name,
                            serde_json::json!({
                                "source_oid": oid,
                                "consecutive_failures": *count,
                                "operation": operation,
                                "error": msg,
                            }),
                            false,
                        );
                    }
                } else {
                    pgrx::debug1!(
                        "[pg_trickle] Deferred cleanup {} failed (attempt {}): {}",
                        operation,
                        count,
                        msg
                    );
                }
            });

            let backlog_rows = Spi::get_one::<i64>(&format!(
                "SELECT count(*)::bigint FROM \"{schema}\".{buf_name}",
                schema = change_schema,
            ))
            .unwrap_or(Some(0))
            .unwrap_or(0);
            upsert_cleanup_status(oid, &buf_name, operation, msg, backlog_rows);
        };

        let delete_sql = format!(
            "DELETE FROM \"{schema}\".{buf_name} \
             WHERE action IN ('I', 'D', 'T') \
               AND lsn <= '{safe_lsn}'::pg_lsn",
            schema = change_schema,
        );
        match Spi::run(&delete_sql) {
            Ok(()) => {
                CLEANUP_FAILURE_COUNTS.with(|m| {
                    m.borrow_mut().remove(&oid);
                });
                clear_cleanup_status(oid);
            }
            Err(e) => record_cleanup_failure(oid, "DELETE", &e.to_string()),
        }
    }
}

/// Frontier-based cleanup: delete stale change buffer rows using the persisted
/// frontier in `pgt_stream_tables` rather than thread-local state.
///
/// Use a bounded DELETE even when all visible rows are consumed. An uncommitted
/// writer can be invisible to an emptiness check and commit while TRUNCATE waits
/// for its lock, losing an unconsumed change. DELETE also preserves the sentinel.
///
/// This complements `drain_pending_cleanups` by handling the case where the
/// deferred cleanup was queued on a different PostgreSQL backend process
/// (e.g., when a connection pool dispatches successive refresh calls to
/// different backends).
///
/// For each source OID, computes the minimum frontier LSN across ALL stream
/// tables that depend on it, then deletes change buffer entries at or below
/// that threshold.  This is safe because all consumers have already advanced
/// past those entries.
pub(crate) fn cleanup_change_buffers_by_frontier(change_schema: &str, source_oids: &[u32]) {
    if source_oids.is_empty() {
        return;
    }

    let mut sorted_oids: Vec<u32> = source_oids.to_vec();
    sorted_oids.sort_unstable();
    sorted_oids.dedup();

    let locked_oids: Vec<u32> = sorted_oids
        .into_iter()
        .filter(|&oid| {
            crate::refresh::shadow_lifecycle::acquire_retention_xact_lock(
                pg_sys::Oid::from(oid),
                false,
            )
            .unwrap_or(false)
        })
        .collect();

    if locked_oids.is_empty() {
        return;
    }

    for oid in locked_oids {
        // CITUS-4: Compute stable buffer name.
        let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(oid));

        let table_exists = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS(
                 SELECT 1
                   FROM pg_class c
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1
                    AND c.relname = $2
                    AND c.relkind IN ('r', 'p')
             )",
            &[change_schema.into(), buf_name.as_str().into()],
        )
        .unwrap_or(Some(false))
        .unwrap_or(false);

        if !table_exists {
            continue;
        }

        let safe_lsn = match crate::refresh::shadow_lifecycle::compute_locked_source_safe_gc_lsn(
            oid,
            crate::version::FrontierSourceKey::BaseRelation(oid),
            &["TABLE", "FOREIGN_TABLE", "MATVIEW"],
            false,
        )
        .ok()
        .flatten()
        {
            Some(lsn) if lsn != "0/0" => lsn,
            _ => continue,
        };

        // Quick check: are there any entries to clean up?
        let has_stale = Spi::get_one::<bool>(&format!(
            "SELECT EXISTS(\
               SELECT 1 FROM \"{schema}\".{buf_name} \
               WHERE action IN ('I', 'D', 'T') AND lsn <= '{safe_lsn}'::pg_lsn \
               LIMIT 1\
             )",
            schema = change_schema,
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false);

        if !has_stale {
            continue;
        }

        // Task 3.3: Partitioned buffer cleanup via DETACH + DROP.
        if crate::cdc::is_buffer_partitioned(change_schema, oid) {
            match crate::cdc::detach_consumed_partitions(change_schema, oid, &safe_lsn) {
                Ok(n) if n > 0 => {
                    pgrx::debug1!(
                        "[pg_trickle] Frontier cleanup: detached {} partition(s) from {}",
                        n,
                        buf_name,
                    );
                    clear_cleanup_status(oid);
                }
                Err(e) => {
                    pgrx::debug1!(
                        "[pg_trickle] Frontier cleanup partition detach failed: {}",
                        e,
                    );
                    let backlog_rows = Spi::get_one::<i64>(&format!(
                        "SELECT count(*)::bigint FROM \"{schema}\".{buf_name}",
                        schema = change_schema,
                    ))
                    .unwrap_or(Some(0))
                    .unwrap_or(0);
                    upsert_cleanup_status(
                        oid,
                        &buf_name,
                        "DETACH_PARTITIONS",
                        &e.to_string(),
                        backlog_rows,
                    );
                }
                _ => {}
            }
            // DEFAULT and partially consumed partitions still contain rows
            // eligible for bounded cleanup. Preserve the sentinel below.
        }

        let delete_sql = format!(
            "DELETE FROM \"{schema}\".{buf_name} \
             WHERE action IN ('I', 'D', 'T') \
               AND lsn <= '{safe_lsn}'::pg_lsn",
            schema = change_schema,
        );
        if let Err(e) = Spi::run(&delete_sql) {
            pgrx::debug1!("[pg_trickle] Frontier-based cleanup DELETE failed: {}", e);
            let backlog_rows = Spi::get_one::<i64>(&format!(
                "SELECT count(*)::bigint FROM \"{schema}\".{buf_name}",
                schema = change_schema,
            ))
            .unwrap_or(Some(0))
            .unwrap_or(0);
            upsert_cleanup_status(oid, &buf_name, "DELETE", &e.to_string(), backlog_rows);
        } else {
            clear_cleanup_status(oid);
        }
    }
}

/// Frontier-based cleanup for ST change buffers (`changes_pgt_{id}`).
///
/// For each upstream ST source, computes the minimum frontier LSN across all
/// downstream stream tables that depend on it, then deletes consumed rows.
pub(crate) fn cleanup_st_change_buffers_by_frontier(
    change_schema: &str,
    st_source_pgt_ids: &[i64],
) {
    if st_source_pgt_ids.is_empty() {
        return;
    }

    for &upstream_pgt_id in st_source_pgt_ids {
        let Some(upstream_relid) = Spi::get_one_with_args::<pg_sys::Oid>(
            "SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[upstream_pgt_id.into()],
        )
        .ok()
        .flatten() else {
            continue;
        };

        // Acquire unified per-source retention lock BEFORE reading consumer
        // frontiers or shadow pins (#1519 I-4).
        if !crate::refresh::shadow_lifecycle::acquire_retention_xact_lock(upstream_relid, false)
            .unwrap_or(false)
        {
            pgrx::debug1!(
                "[pg_trickle] ST buffer cleanup retention lock contended for pgt_id={}, skipping",
                upstream_pgt_id
            );
            continue;
        }

        // Check that the ST change buffer table exists.
        if let Err(e) = crate::cdc::validate_st_change_buffer(upstream_pgt_id, change_schema) {
            pgrx::warning!(
                "[pg_trickle] ST buffer validation failed for {}: {}",
                upstream_pgt_id,
                e
            );
            continue;
        }

        let safe_lsn = match crate::refresh::shadow_lifecycle::compute_locked_source_safe_gc_lsn(
            upstream_relid.to_u32(),
            crate::version::FrontierSourceKey::StreamTable(upstream_pgt_id),
            &["STREAM_TABLE"],
            true,
        )
        .ok()
        .flatten()
        {
            Some(lsn) if lsn != "0/0" => lsn,
            _ => continue,
        };

        let delete_sql = format!(
            "DELETE FROM \"{schema}\".changes_pgt_{id} \
             WHERE action IN ('I', 'D') \
               AND lsn <= '{safe_lsn}'::pg_lsn",
            schema = change_schema,
            id = upstream_pgt_id,
        );
        if let Err(e) = Spi::run(&delete_sql) {
            pgrx::debug1!(
                "[pg_trickle] ST buffer cleanup DELETE failed for changes_pgt_{}: {}",
                upstream_pgt_id,
                e,
            );
        }
    }
}

/// Flush pending cleanup entries that reference any of the given source OIDs.
///
/// Called during `drop_stream_table` to prevent stale cleanup entries from
/// referencing change buffer tables that are about to be dropped.
pub fn flush_pending_cleanups_for_oids(oids: &[u32]) {
    if oids.is_empty() {
        return;
    }
    PENDING_CLEANUP.with(|q| {
        let mut queue = q.borrow_mut();
        for entry in queue.iter_mut() {
            entry.source_oids.retain(|o| !oids.contains(o));
        }
        // Remove entries with no remaining OIDs.
        queue.retain(|e| !e.source_oids.is_empty());
    });
}

// ── D-1: Planner hint thresholds ────────────────────────────────────

/// Minimum delta rows before disabling nested-loop joins.
pub(crate) const PLANNER_HINT_NESTLOOP_THRESHOLD: i64 = 100;

/// Minimum delta rows before raising `work_mem` for hash joins.
pub(crate) const PLANNER_HINT_WORKMEM_THRESHOLD: i64 = 10_000;

/// Minimum Scan-node count before deep-join planner hints activate.
/// At 5+ tables the delta SQL generates cascading L₀ snapshot CTEs
/// whose intermediate hash joins can spill multi-GB temp files under
/// PostgreSQL's default planner choices (nested loops, low work_mem).
pub(crate) const DEEP_JOIN_SCAN_THRESHOLD: usize = 5;

/// Whether nested loops may stay available to a medium-sized delta.
///
/// The nested-loop hint guards against joining delta CTEs to each other
/// quadratically when their cardinality is misestimated. Disabling nested loops
/// also hides source indexes, so every affected-key join scans whole sources.
/// Keep them while the quadratic worst case is no larger than those scans;
/// [`delta_plan_repeats_source_scans`] then checks the plan for repeated scans.
/// `source_rows` is zero when the change count or source sizes are not known.
pub(crate) fn nested_loops_bounded_by_source_scan(delta_rows: i64, source_rows: i64) -> bool {
    delta_rows
        .checked_mul(delta_rows)
        .is_some_and(|worst_case| worst_case <= source_rows)
}

/// Tuple visits above which repeating one relation scan is too expensive.
const RESCAN_LIMIT_ROWS: i64 = 1_000_000;

/// Whether a plan repeats a full relation scan for each nested-loop outer row.
///
/// Delta CTEs are often estimated at one row, so the planner can rate repeated
/// scans of a large source as cheap. `loops` is the real changed-row count.
fn plan_rescans_relation(plan: &serde_json::Value, loops: i64) -> bool {
    // PostgreSQL charges at least cpu_tuple_cost (0.01) per scanned row.
    repeated_scan_cost(plan, false) * loops as f64 >= RESCAN_LIMIT_ROWS as f64 * 0.01
}

/// Planned cost of one pass over every relation scan, including each partition,
/// that a nested loop repeats without an index condition.
fn repeated_scan_cost(plan: &serde_json::Value, repeated: bool) -> f64 {
    let text = |key: &str| plan.get(key).and_then(serde_json::Value::as_str);
    let cost = |key: &str| {
        plan.get(key)
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0)
    };
    let own = if repeated
        && plan.get("Relation Name").is_some()
        && plan.get("Index Cond").is_none()
        && plan.get("Recheck Cond").is_none()
    {
        cost("Total Cost") - cost("Startup Cost")
    } else {
        0.0
    };
    let nested_loop = text("Node Type") == Some("Nested Loop");
    let children = plan
        .get("Plans")
        .and_then(serde_json::Value::as_array)
        .map_or(0.0, |children| {
            children
                .iter()
                .map(|child| {
                    let relationship = child
                        .get("Parent Relationship")
                        .and_then(serde_json::Value::as_str);
                    let repeated = match relationship {
                        // Uncorrelated subplans and hash tables are built once.
                        Some("InitPlan" | "SubPlan") => false,
                        _ if text("Node Type") == Some("Hash") => false,
                        Some("Inner") if nested_loop => true,
                        _ => repeated,
                    };
                    repeated_scan_cost(child, repeated)
                })
                .sum()
        });
    own + children
}

/// Whether nested loops that [`nested_loops_bounded_by_source_scan`] kept for a
/// medium delta must be disabled after all, because the delta plan would rescan
/// a large source for every changed row. Runs as the stream owner after all other
/// hints. The caller applies the setting: leaving the owner context reverts it.
pub(crate) fn delta_plan_repeats_source_scans(
    delta_sql: &str,
    delta_rows: i64,
    source_rows: i64,
) -> Result<bool, PgTrickleError> {
    if crate::refresh::is_retention_catchup()
        || delta_rows < PLANNER_HINT_NESTLOOP_THRESHOLD
        || !nested_loops_bounded_by_source_scan(delta_rows, source_rows)
        || !crate::config::pg_trickle_merge_planner_hints()
        || crate::config::pg_trickle_merge_join_strategy() != crate::config::MergeJoinStrategy::Auto
        || Spi::get_one::<bool>("SELECT current_setting('enable_nestloop')::bool")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            != Some(true)
    {
        return Ok(false);
    }
    // nosemgrep: rust.spi.query.dynamic-format -- extension-generated delta SQL, planned but not executed.
    let plan = Spi::get_one::<pgrx::Json>(&format!("EXPLAIN (FORMAT JSON) {delta_sql}"))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Ok(plan
        .as_ref()
        .and_then(|json| json.0.get(0))
        .and_then(|entry| entry.get("Plan"))
        .is_some_and(|plan| plan_rescans_relation(plan, delta_rows)))
}

fn planner_work_mem(
    requested_mb: i32,
    cap_mb: i32,
    full_policy: crate::refresh::FullPolicy,
) -> (i32, bool) {
    let cap_exceeded = cap_mb > 0 && requested_mb > cap_mb;
    let effective_mb = if cap_exceeded { cap_mb } else { requested_mb };
    let fallback_to_full = cap_exceeded && full_policy == crate::refresh::FullPolicy::Allow;
    (effective_mb, fallback_to_full)
}

/// Apply `SET LOCAL` planner hints based on the estimated delta size
/// and the join depth (scan count) of the defining query.
///
/// - Small delta (ratio < merge_seqscan_threshold): `SET LOCAL enable_seqscan = off`
///   to force index lookups on the stream table.
/// - delta 100–9 999: `SET LOCAL enable_nestloop = off`, unless
///   [`nested_loops_bounded_by_source_scan`]
/// - delta >= 10 000: also `SET LOCAL work_mem = '<N>MB'`
/// - scan_count >= 5 (deep join): disable nest loops, raise work_mem,
///   raise join_collapse_limit, and remove temp_file_limit only when the hint is not clamped. The delta
///   SQL for 5+ table joins produces O(n) snapshot CTEs whose hash
///   joins can exceed default temp_file_limit under poor plans.
///
/// `SET LOCAL` is automatically reset at the end of the current transaction,
/// so these hints cannot leak to other queries.
///
/// Returns `true` if a large-delta work_mem hint requires an allowed FULL
/// fallback. Deep joins continue at the cap under either full policy.
pub(crate) fn apply_planner_hints(
    estimated_delta: i64,
    source_rows: i64,
    st_relid: pg_sys::Oid,
    scan_count: usize,
    tuning: &crate::catalog::RefreshRuntimeTuning,
    avoid_elective_full: bool,
) -> bool {
    if crate::refresh::is_retention_catchup() {
        // Delta construction joins staged CDC rows to per-key CTEs. Both
        // inputs can be large and unindexed. Permit set-oriented generation;
        // the materialized apply phase installs indexed storage probes.
        return false;
    }
    if !crate::config::pg_trickle_merge_planner_hints() {
        return false;
    }

    // PH-D2: Manual join strategy override — bypass heuristics entirely.
    let strategy = crate::config::pg_trickle_merge_join_strategy();
    if strategy != crate::config::MergeJoinStrategy::Auto {
        apply_fixed_join_strategy(strategy, tuning);
        return false;
    }

    // ── Deep-join hints (DI-11) ─────────────────────────────────────
    // For 5+ table joins the delta SQL generates cascading L₀ snapshot
    // CTEs. Without planner guidance, PostgreSQL may choose nested-loop
    // plans that create pathological temp file spills (>8 GB at SF=0.01).
    // Fix: disable nest loops, raise work_mem, bump join_collapse_limit
    // so the planner considers all join orderings. Capped plans retain
    // the caller's temporary-file budget.
    if scan_count >= DEEP_JOIN_SCAN_THRESHOLD {
        let requested_mb = tuning.merge_work_mem_mb.max(512);

        let cap = tuning.delta_work_mem_cap_mb;
        let mb = if cap > 0 {
            requested_mb.min(cap)
        } else {
            requested_mb
        };
        if mb != requested_mb {
            pgrx::notice!(
                "[pg_trickle] SCAL-3: deep-join work_mem ({requested_mb}MB) exceeds \
                 delta_work_mem_cap_mb ({cap}MB). Continuing DIFFERENTIAL at the cap.",
            );
        }

        if let Err(e) = Spi::run("SET LOCAL enable_nestloop = off") {
            pgrx::debug1!(
                "[pg_trickle] DI-11: failed to SET LOCAL enable_nestloop: {}",
                e
            );
        }
        // mb is a config integer, not user-supplied input; SET LOCAL cannot use parameterized queries.
        let work_mem_sql = format!("SET LOCAL work_mem = '{mb}MB'");
        if let Err(e) = Spi::run(&work_mem_sql) {
            pgrx::debug1!("[pg_trickle] DI-11: failed to SET LOCAL work_mem: {}", e);
        }
        // orderings for the inlined NOT MATERIALIZED snapshot CTEs.
        // Default is 8; deep joins can exceed this after CTE inlining.
        let jcl = (scan_count + 2).max(12);
        // jcl is a computed integer, not user-supplied input; SET LOCAL cannot use parameterized queries.
        let jcl_sql = format!("SET LOCAL join_collapse_limit = {jcl}");
        if let Err(e) = Spi::run(&jcl_sql) {
            pgrx::debug1!(
                "[pg_trickle] DI-11: failed to SET LOCAL join_collapse_limit: {}",
                e
            );
        }
        let fcl_sql = format!("SET LOCAL from_collapse_limit = {jcl}");
        if let Err(e) = Spi::run(&fcl_sql) {
            pgrx::debug1!(
                "[pg_trickle] DI-11: failed to SET LOCAL from_collapse_limit: {}",
                e
            );
        }
        // A clamped memory hint must not remove the caller's disk-spill limit.
        if mb == requested_mb
            && let Err(e) = Spi::run("SET LOCAL temp_file_limit = -1")
        {
            pgrx::debug1!(
                "[pg_trickle] DI-11: failed to SET LOCAL temp_file_limit: {}",
                e
            );
        }
        pgrx::debug1!(
            "[pg_trickle] DI-11: deep join (scan_count={scan_count}) — \
             disabled nestloop, work_mem={mb}MB, join_collapse_limit={jcl}",
        );
        // Skip the normal delta-size hints below — deep-join hints
        // already cover nest-loop and work_mem.
        return false;
    }

    // P3-4: For small deltas against large stream tables, disable seqscan
    // to force index lookups on __pgt_row_id.
    let seqscan_threshold = crate::config::pg_trickle_merge_seqscan_threshold();
    if seqscan_threshold > 0.0
        && estimated_delta > 0
        && estimated_delta < PLANNER_HINT_NESTLOOP_THRESHOLD
    {
        let st_rows: i64 = Spi::get_one_with_args::<i64>(
            "SELECT GREATEST(reltuples::bigint, 1) FROM pg_class WHERE oid = $1",
            &[st_relid.into()],
        )
        .unwrap_or(Some(1000))
        .unwrap_or(1000);

        let ratio = estimated_delta as f64 / st_rows as f64;
        if ratio < seqscan_threshold {
            if let Err(e) = Spi::run("SET LOCAL enable_seqscan = off") {
                pgrx::debug1!(
                    "[pg_trickle] P3-4: failed to SET LOCAL enable_seqscan: {}",
                    e
                );
            } else {
                pgrx::debug1!(
                    "[pg_trickle] P3-4: delta/ST ratio {:.6} < threshold {:.4}, disabled seqscan",
                    ratio,
                    seqscan_threshold,
                );
            }
        }
    }

    if estimated_delta >= PLANNER_HINT_WORKMEM_THRESHOLD {
        // Large delta: disable nested loops AND raise work_mem for hash joins
        let requested_mb = tuning.merge_work_mem_mb;

        let cap = tuning.delta_work_mem_cap_mb;
        let (mb, fallback_to_full) = planner_work_mem(
            requested_mb,
            cap,
            if avoid_elective_full {
                crate::refresh::FullPolicy::Error
            } else {
                crate::refresh::current_full_policy()
            },
        );
        if fallback_to_full {
            pgrx::notice!(
                "[pg_trickle] SCAL-3: large-delta work_mem ({requested_mb}MB) exceeds \
                 delta_work_mem_cap_mb ({cap}MB). Falling back to FULL refresh.",
            );
            return true;
        }
        if mb != requested_mb {
            pgrx::notice!(
                "[pg_trickle] SCAL-3: large-delta work_mem ({requested_mb}MB) exceeds \
                 delta_work_mem_cap_mb ({cap}MB). Continuing DIFFERENTIAL at the cap.",
            );
        }

        if let Err(e) = Spi::run("SET LOCAL enable_nestloop = off") {
            pgrx::debug1!(
                "[pg_trickle] D-1: failed to SET LOCAL enable_nestloop: {}",
                e
            );
        }
        // nosemgrep: rust.spi.run.dynamic-format — mb is a numeric value; SET LOCAL cannot use params
        if let Err(e) = Spi::run(&format!("SET LOCAL work_mem = '{mb}MB'")) {
            pgrx::debug1!("[pg_trickle] D-1: failed to SET LOCAL work_mem: {}", e);
        }
    } else if estimated_delta >= PLANNER_HINT_NESTLOOP_THRESHOLD
        && !nested_loops_bounded_by_source_scan(estimated_delta, source_rows)
    {
        // Medium delta: just disable nested loops
        if let Err(e) = Spi::run("SET LOCAL enable_nestloop = off") {
            pgrx::debug1!(
                "[pg_trickle] D-1: failed to SET LOCAL enable_nestloop: {}",
                e
            );
        }
    }
    false
}

/// PH-D2: Apply a fixed join strategy override via `SET LOCAL` hints.
pub(crate) fn apply_fixed_join_strategy(
    strategy: crate::config::MergeJoinStrategy,
    tuning: &crate::catalog::RefreshRuntimeTuning,
) {
    let (nestloop, hashjoin, mergejoin, label) = match strategy {
        crate::config::MergeJoinStrategy::HashJoin => ("off", "on", "on", "hash_join"),
        crate::config::MergeJoinStrategy::NestedLoop => ("on", "off", "off", "nested_loop"),
        crate::config::MergeJoinStrategy::MergeJoin => ("off", "off", "on", "merge_join"),
        crate::config::MergeJoinStrategy::Auto => return,
    };

    for (param, val) in [
        ("enable_nestloop", nestloop),
        ("enable_hashjoin", hashjoin),
        ("enable_mergejoin", mergejoin),
    ] {
        // param is from a fixed extension-controlled array; val is a bool; SET LOCAL cannot use parameterized queries.
        let set_sql = format!("SET LOCAL {param} = {val}");
        if let Err(e) = Spi::run(&set_sql) {
            pgrx::debug1!("[pg_trickle] PH-D2: failed to SET LOCAL {param}: {}", e);
        }
    }

    // For hash_join strategy, also raise work_mem to avoid hash spills.
    if strategy == crate::config::MergeJoinStrategy::HashJoin {
        let mb = tuning.merge_work_mem_mb;
        // mb is a config integer, not user-supplied input; SET LOCAL cannot use parameterized queries.
        let work_mem_sql = format!("SET LOCAL work_mem = '{mb}MB'");
        if let Err(e) = Spi::run(&work_mem_sql) {
            pgrx::debug1!("[pg_trickle] PH-D2: failed to SET LOCAL work_mem: {}", e);
        }
    }

    pgrx::debug1!("[pg_trickle] PH-D2: fixed join strategy={label} applied",);
}

// ── ST-to-ST Delta Capture (Phase 8.2/8.3) ─────────────────────────────

/// Build a SQL expression that computes a content-hash of all user columns.
///
/// Downstream stream tables always see an upstream ST as keyless (no PK
/// constraint), so they compute `__pgt_row_id` from ALL user columns via
/// `row_id_key_columns()`.  The `__pgt_row_id` stored in the ST change buffer
/// **must** match that all-column content hash — otherwise the downstream
/// MERGE will never find the existing row to DELETE.
///
/// This is a pure-logic helper for unit testing.
pub fn build_content_hash_expr(prefix: &str, user_cols: &[String]) -> String {
    build_content_hash_expr_for_domain(prefix, user_cols, "KEYLESS_ROW")
}

/// Build a typed V3 identity for the supplied semantic domain.
pub fn build_content_hash_expr_for_domain(
    prefix: &str,
    user_cols: &[String],
    domain: &str,
) -> String {
    match user_cols.len() {
        0 => "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string(),
        1 => {
            let c = user_cols[0].replace('"', "\"\"");
            format!("pgtrickle.encode_row_id_v3('{domain}', ROW({prefix}\"{c}\"))")
        }
        _ => {
            let args: Vec<String> = user_cols
                .iter()
                .map(|c| {
                    let escaped = c.replace('"', "\"\"");
                    format!("{prefix}\"{escaped}\"")
                })
                .collect();
            crate::hash::build_row_identity_expr(domain, &args)
        }
    }
}

/// Graph members publish their transactional deltas at the shared graph bound
/// so later topological members can consume them in the same graph pass.
fn graph_change_capture_lsn() -> Option<String> {
    crate::refresh::current_safe_bound()
}

fn change_capture_lsn_expr(lsn_override: Option<&str>) -> String {
    lsn_override
        .filter(|lsn| *lsn != "0/0")
        .map(|lsn| format!("'{lsn}'::pg_lsn"))
        .unwrap_or_else(|| "pg_current_wal_insert_lsn()".to_string())
}

/// Capture delta rows from a materialized delta temp table into the ST's
/// change buffer for downstream ST consumption.
///
/// Called after the MERGE (or explicit DML) when the ST has downstream
/// consumers. The delta is already materialized in `__pgt_delta_{pgt_id}`
/// as a temp table with `__pgt_row_id`, `__pgt_action`, and user columns.
///
/// Only `'I'` (insert) and `'D'` (delete) actions are captured — updates
/// in the delta are already expressed as D+I pairs by the DVM.
pub(crate) fn capture_delta_to_st_buffer(
    st: &StreamTableMeta,
    user_cols: &[String],
) -> Result<i64, PgTrickleError> {
    let raw_change_schema = crate::config::pg_trickle_change_buffer_schema();
    let pgt_id = st.pgt_id;
    let graph_lsn = graph_change_capture_lsn();
    let lsn_expr = change_capture_lsn_expr(graph_lsn.as_deref());

    let target_table = crate::cdc::lock_and_validate_st_change_buffer(pgt_id, &raw_change_schema)?;
    let source_commit_at = crate::catalog::RefreshRecord::source_commit_at_sql_for_refresh(pgt_id)?;

    // nosemgrep: rust.spi.query.dynamic-format — __pgt_delta_{pgt_id} is an internal temp table keyed by i64 pgt_id.
    let expected = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM __pgt_delta_{pgt_id} WHERE __pgt_action IN ('I', 'D')"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(0);

    // A44-10: ST change buffers use flat D+I schema (no new_/old_ prefix).
    let flat_col_list: String = user_cols
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    let d_col_list: String = user_cols
        .iter()
        .map(|c| format!("d.\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    // Internal CDC is always a signed D/I history, regardless of legacy
    // display-format settings. A merged U event cannot carry the old image.
    let sql = format!(
        "INSERT INTO {target_table} \
         (lsn, action, __pgt_row_id, source_xid, source_commit_at, {flat_col_list}) \
         SELECT {lsn_expr}, d.__pgt_action, d.__pgt_row_id, \
                NULL::xid, {source_commit_at}, {d_col_list} \
         FROM __pgt_delta_{pgt_id} d \
         WHERE d.__pgt_action IN ('I', 'D')"
    );

    let count = Spi::connect_mut(|client| {
        let result = client
            .update(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Ok::<i64, PgTrickleError>(result.len() as i64)
    })?;
    if count != expected {
        return Err(PgTrickleError::InternalError(format!(
            "downstream change buffer {target_table} published {count} of {expected} expected delta rows"
        )));
    }

    if count > 0 {
        pgrx::debug1!(
            "[pg_trickle] ST-ST: captured {} delta rows to changes_pgt_{} for {}.{}",
            count,
            pgt_id,
            st.pgt_schema,
            st.pgt_name,
        );
    }

    Ok(count)
}

/// Select only identities present in the retention delta before probing storage.
pub(crate) fn retention_scoped_rows_sql(
    table: &str,
    delta: &str,
    user_cols: &[String],
    numbered: bool,
    partition_key: Option<&str>,
) -> String {
    let columns = user_cols
        .iter()
        .map(|column| format!("st.{}", crate::sql_builder::ident(column)))
        .collect::<Vec<_>>()
        .join(", ");
    let columns = if columns.is_empty() {
        String::new()
    } else {
        format!(", {columns}")
    };
    let occurrence = if numbered {
        ", row_number() OVER (PARTITION BY st.__pgt_row_id ORDER BY st.tableoid, st.ctid) AS __pgt_occurrence"
    } else {
        ""
    };
    let key = partition_key.filter(|key| user_cols.iter().any(|column| column.as_str() == *key));
    let selected_key = key
        .map(|key| format!(", {}", crate::sql_builder::ident(key)))
        .unwrap_or_default();
    let partition_match = key
        .map(|key| {
            let key = crate::sql_builder::ident(key);
            format!(" AND st.{key} OPERATOR(pg_catalog.=) affected.{key}")
        })
        .unwrap_or_default();
    format!(
        "SELECT scoped.* FROM (SELECT DISTINCT __pgt_row_id{selected_key} FROM {delta}) affected \
         CROSS JOIN LATERAL (SELECT st.__pgt_row_id{columns}{occurrence} FROM {table} st \
         WHERE {}{partition_match} OFFSET 0) scoped",
        build_row_id_match("st.__pgt_row_id", "affected.__pgt_row_id"),
    )
}

/// Shared pre/post diff logic for capturing D+I pairs into a target table.
///
/// Used by persistent ST change-buffer capture paths.
///
/// `target_table` must already exist with the appropriate schema
/// (`lsn, action, __pgt_row_id, col1, col2, ...` — flat D+I schema, A44-10).
/// Reads the pre-snapshot from `__pgt_pre_{pgt_id}` and compares with the
/// current state of the ST backing table.
///
/// `lsn_override`: when present, the given LSN is used instead of
/// `pg_current_wal_insert_lsn()`. Graph V1 needs the override so later
/// members can consume deltas produced earlier in the same graph pass.
/// `retention_pre_scoped` requires a pre-snapshot containing only delta identities.
pub(crate) fn capture_diff_to_table(
    st: &StreamTableMeta,
    user_cols: &[String],
    target_table: &str,
    pgt_id: i64,
    lsn_override: Option<&str>,
    delta_scoped: bool,
    retention_pre_scoped: bool,
) -> Result<i64, PgTrickleError> {
    if user_cols.is_empty() {
        return Ok(0);
    }
    let schema = &st.pgt_schema;
    let name = &st.pgt_name;
    let quoted_table = format!(
        "\"{}\".\"{}\"",
        schema.replace('"', "\"\""),
        name.replace('"', "\"\""),
    );

    // A44-10: ST change buffers use flat D+I schema (no new_/old_ prefix).
    let flat_col_list: String = user_cols
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    let pre_col_refs: String = user_cols
        .iter()
        .map(|c| format!("pre.\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    let post_col_refs: String = user_cols
        .iter()
        .map(|c| format!("post.\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    // Preserve pgvector's binary value, including signed zero, for downstream expressions.
    let vector_senders = Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attname::text, n.nspname::text, p.proname::text \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
             JOIN pg_catalog.pg_depend td ON td.classid = 'pg_catalog.pg_type'::regclass \
               AND td.objid = a.atttypid AND td.deptype = 'e' \
             JOIN pg_catalog.pg_extension e ON e.oid = td.refobjid AND e.extname = 'vector' \
             JOIN pg_catalog.pg_proc p ON p.oid = t.typsend AND p.proisstrict AND p.prorettype = 'pg_catalog.bytea'::regtype \
             JOIN pg_catalog.pg_depend pd ON pd.classid = 'pg_catalog.pg_proc'::regclass \
               AND pd.objid = p.oid AND pd.refobjid = e.oid AND pd.deptype = 'e' \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE t.typname IN ('vector', 'halfvec', 'sparsevec') AND a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped",
            None, &[st.pgt_relid.into()],
        )?;
        let mut result = HashMap::new();
        for row in rows {
            if let (Some(column), Some(schema), Some(name)) = (row.get::<String>(1)?, row.get::<String>(2)?, row.get::<String>(3)?) {
                result.insert(column, crate::sql_builder::qualified(&schema, &name));
            }
        }
        Ok::<_, pgrx::spi::Error>(result)
    }).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let is_distinct_pairs: String = user_cols
        .iter()
        .map(|c| {
            let qc = format!("\"{}\"", c.replace('"', "\"\""));
            if let Some(sender) = vector_senders.get(c) {
                format!("{sender}(pre.{qc}) IS DISTINCT FROM {sender}(post.{qc})")
            } else {
                observable_change_sql(&format!("pre.{qc}"), &format!("post.{qc}"))
            }
        })
        .collect::<Vec<_>>()
        .join(" OR ");

    let pre_post_match = format!(
        "{} AND pre.__pgt_occurrence = post.__pgt_occurrence",
        build_row_id_match("pre.__pgt_row_id", "post.__pgt_row_id")
    );
    let pre_delta_filter = if delta_scoped {
        format!(
            "WHERE EXISTS (SELECT 1 FROM pg_temp.__pgt_delta_{pgt_id} delta WHERE {})",
            build_row_id_match("pre.__pgt_row_id", "delta.__pgt_row_id")
        )
    } else {
        String::new()
    };
    let post_delta_filter = if delta_scoped {
        format!(
            "WHERE EXISTS (SELECT 1 FROM pg_temp.__pgt_delta_{pgt_id} delta WHERE {})",
            build_row_id_match("post.__pgt_row_id", "delta.__pgt_row_id")
        )
    } else {
        String::new()
    };
    let post_numbered = if delta_scoped && crate::refresh::is_retention_catchup() {
        format!(
            "({}) post",
            retention_scoped_rows_sql(
                &quoted_table,
                &format!("pg_temp.__pgt_delta_{pgt_id}"),
                user_cols,
                true,
                crate::refresh::retention_partition_key(pgt_id).as_deref(),
            )
        )
    } else {
        format!(
            "(SELECT post.*, row_number() OVER (PARTITION BY post.__pgt_row_id ORDER BY post.tableoid, post.ctid) AS __pgt_occurrence \
             FROM {quoted_table} post {post_delta_filter}) post"
        )
    };
    let source_commit_at = crate::catalog::RefreshRecord::source_commit_at_sql_for_refresh(pgt_id)?;

    // Preserve the explicit shared graph bound when supplied.
    let lsn_expr = change_capture_lsn_expr(lsn_override);

    if retention_pre_scoped {
        if !vector_senders.is_empty() {
            return Err(PgTrickleError::InvalidArgument(
                "retention capture does not support vector output columns".into(),
            ));
        }
        let columns = format!("__pgt_row_id, {flat_col_list}");
        let before = format!("SELECT {columns} FROM __pgt_pre_{pgt_id}");
        let after = format!(
            "SELECT {columns} FROM ({}) scoped",
            retention_scoped_rows_sql(
                &quoted_table,
                &format!("pg_temp.__pgt_delta_{pgt_id}"),
                user_cols,
                false,
                crate::refresh::retention_partition_key(pgt_id).as_deref(),
            )
        );
        // EXCEPT ALL applies SQL equality and can cancel observably different
        // representations. Rank complete images and expand their signed counts.
        let vacant = |prefix: &str| {
            let mut name = prefix.to_string();
            while user_cols.contains(&name) {
                name.push('_');
            }
            name
        };
        let sign = vacant("__pgt_capture_sign");
        let rank = vacant("__pgt_capture_rank");
        let weight = vacant("__pgt_capture_weight");
        let occurrence = vacant("__pgt_capture_occurrence");
        let sql = format!(
            "INSERT INTO {target_table} (lsn, action, __pgt_row_id, source_xid, source_commit_at, {flat_col_list}) \
             SELECT {lsn_expr}, CASE WHEN {weight} > 0 THEN 'I' ELSE 'D' END, \
                    __pgt_row_id, NULL::xid, {source_commit_at}, {flat_col_list} \
             FROM (SELECT ranked.*, SUM({sign}) OVER (PARTITION BY {rank}) AS {weight}, \
                          ROW_NUMBER() OVER (PARTITION BY {rank}) AS {occurrence} \
                   FROM (SELECT images.*, dense_rank() OVER (ORDER BY ROW({columns}) USING OPERATOR(pg_catalog.*<)) AS {rank} \
                         FROM (SELECT {columns}, -1 AS {sign} FROM ({before}) old_image \
                               UNION ALL SELECT {columns}, 1 AS {sign} FROM ({after}) new_image) images) ranked) weighted \
             CROSS JOIN LATERAL generate_series(1, ABS(weighted.{weight})) expanded \
             WHERE {occurrence} = 1 AND {weight} <> 0"
        );
        return Spi::connect_mut(|c| {
            Ok::<i64, PgTrickleError>(
                c.update(&sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .len() as i64,
            )
        });
    }

    let mut total: i64 = 0;

    // Pair duplicate identities by occurrence so count changes produce one
    // buffer event per added or removed row instead of disappearing in an
    // existence check on __pgt_row_id.
    let del_sql = format!(
        "INSERT INTO {target_table} (lsn, action, __pgt_row_id, source_xid, source_commit_at, {flat_col_list}) \
         SELECT {lsn_expr}, 'D', pre.__pgt_row_id, NULL::xid, {source_commit_at}, {pre_col_refs} \
         FROM (SELECT pre.*, row_number() OVER (PARTITION BY pre.__pgt_row_id ORDER BY pre.tableoid, pre.ctid) AS __pgt_occurrence \
               FROM __pgt_pre_{pgt_id} pre {pre_delta_filter}) pre \
         LEFT JOIN {post_numbered} ON {pre_post_match} \
         WHERE post.__pgt_occurrence IS NULL OR ({is_distinct_pairs})"
    );
    total += Spi::connect_mut(|c| {
        Ok::<i64, PgTrickleError>(
            c.update(&del_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .len() as i64,
        )
    })?;

    // Also preserve value changes as D+I pairs while emitting one event for
    // every unmatched duplicate occurrence.
    let ins_sql = format!(
        "INSERT INTO {target_table} (lsn, action, __pgt_row_id, source_xid, source_commit_at, {flat_col_list}) \
         SELECT {lsn_expr}, 'I', post.__pgt_row_id, NULL::xid, {source_commit_at}, {post_col_refs} \
         FROM {post_numbered} \
         LEFT JOIN (SELECT pre.*, row_number() OVER (PARTITION BY pre.__pgt_row_id ORDER BY pre.tableoid, pre.ctid) AS __pgt_occurrence \
                    FROM __pgt_pre_{pgt_id} pre {pre_delta_filter}) pre ON {pre_post_match} \
         WHERE pre.__pgt_occurrence IS NULL OR ({is_distinct_pairs})"
    );
    total += Spi::connect_mut(|c| {
        Ok::<i64, PgTrickleError>(
            c.update(&ins_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .len() as i64,
        )
    })?;

    Ok(total)
}

/// Capture the effective delta from a DIFFERENTIAL refresh into the ST's
/// change buffer using a pre/post snapshot comparison.
///
/// Called after the explicit DML (DELETE + UPDATE + INSERT) when the ST has
/// downstream consumers.  Delegates to [`capture_diff_to_table`] with the
/// persistent `changes_pgt_{pgt_id}` buffer as the target.
pub(crate) fn capture_incremental_diff_to_st_buffer(
    st: &StreamTableMeta,
    user_cols: &[String],
) -> Result<i64, PgTrickleError> {
    let raw_change_schema = crate::config::pg_trickle_change_buffer_schema();
    let pgt_id = st.pgt_id;
    let graph_lsn = graph_change_capture_lsn();

    let target_table = crate::cdc::lock_and_validate_st_change_buffer(pgt_id, &raw_change_schema)?;
    let total = capture_diff_to_table(
        st,
        user_cols,
        &target_table,
        pgt_id,
        graph_lsn.as_deref(),
        true,
        crate::refresh::is_retention_catchup(),
    )?;
    if total > 0 {
        pgrx::debug1!(
            "[pg_trickle] ST-ST INCR: captured {} diff rows to changes_pgt_{} for {}.{}",
            total,
            pgt_id,
            st.pgt_schema,
            st.pgt_name,
        );
    }
    Ok(total)
}

#[cfg(all(feature = "e2e-unsafe-test-hooks", not(test)))]
#[pgrx::pg_extern(schema = "pgtrickle")]
fn retention_capture_multiset_test(pgt_id: i64) -> i64 {
    let st = StreamTableMeta::get_by_id(pgt_id)
        .unwrap_or_else(|error| pgrx::error!("test stream lookup: {}", error))
        .unwrap_or_else(|| pgrx::error!("test stream not found"));
    capture_diff_to_table(
        &st,
        &["val".to_string()],
        "pg_temp.__pgt_capture_test",
        pgt_id,
        None,
        true,
        true,
    )
    .unwrap_or_else(|error| pgrx::error!("test capture: {}", error))
}

/// Capture the full-refresh diff into the ST's change buffer.
///
/// Called after a FULL refresh when the ST has downstream consumers.
/// Compares a pre-refresh snapshot (`__pgt_pre_{pgt_id}`) against the
/// post-refresh state to produce I/D pairs.
pub(crate) fn capture_full_refresh_diff_to_st_buffer(
    st: &StreamTableMeta,
    user_cols: &[String],
) -> Result<i64, PgTrickleError> {
    let raw_change_schema = crate::config::pg_trickle_change_buffer_schema();
    let pgt_id = st.pgt_id;
    let graph_lsn = graph_change_capture_lsn();

    let target_table = crate::cdc::lock_and_validate_st_change_buffer(pgt_id, &raw_change_schema)?;
    capture_diff_to_table(
        st,
        user_cols,
        &target_table,
        pgt_id,
        graph_lsn.as_deref(),
        false,
        false,
    )
}

/// Get user-facing output columns for an ST (for delta capture).
///
/// Excludes internal columns (__pgt_row_id, __pgt_count, etc.).
pub fn get_st_user_columns(st: &StreamTableMeta) -> Vec<String> {
    crate::cdc::resolve_st_output_columns(st.pgt_relid)
        .unwrap_or_default()
        .into_iter()
        .map(|(name, _)| name)
        .collect()
}

/// Check whether this ST has downstream ST consumers that need delta capture.
pub fn has_downstream_st_consumers(pgt_id: i64) -> bool {
    // Compatibility for the legacy worker-local bypass, pending #1489.
    // On an unknown count do not claim there are no consumers. Every actual
    // storage/capture path uses the checked function below.
    match has_downstream_st_consumers_checked(pgt_id) {
        Ok(found) => found,
        Err(e) => {
            pgrx::warning!("could not determine downstream consumers for ST {pgt_id}: {e}");
            true
        }
    }
}

/// A failed catalog read is not proof that no output needs publication.
pub(crate) fn has_downstream_st_consumers_checked(pgt_id: i64) -> Result<bool, PgTrickleError> {
    crate::cdc::sync_st_change_buffer_capture(pgt_id)
}

/// Bind the shared delta once. If a wrapper ever gains its own frontier
/// tokens or changes shape, resolve it independently to retain validation.
pub(crate) fn bind_merge_templates(
    merge: &str,
    using: &str,
    delta: &str,
    bind: impl Fn(&str) -> Result<String, PgTrickleError>,
) -> Result<(String, String, String), PgTrickleError> {
    let bound = bind(delta)?;
    let wrap = |template: &str| {
        if !delta.is_empty()
            && let Some((before, after)) = template.split_once(delta)
            && !before.contains("__PGS_")
            && !after.contains("__PGS_")
        {
            return Ok(format!("{before}{bound}{after}"));
        }
        bind(template)
    };
    Ok((wrap(merge)?, wrap(using)?, bound))
}

/// Resolve LSN placeholders in a SQL template with actual frontier values.
///
/// B3-1: When `zero_change_oids` contains a source OID, the entire LSN-range
/// predicate for that source is replaced with `FALSE`, enabling PostgreSQL's
/// planner to recognise the scan CTE as empty at plan time and skip
/// downstream join branches.
///
/// Returns `Err(PgTrickleError::UnresolvedPlaceholder)` if any
/// frontier token remains. Partition placeholders are resolved later.
pub(crate) fn resolve_lsn_placeholders(
    template: &str,
    source_oids: &[u32],
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    zero_change_oids: &std::collections::HashSet<u32>,
) -> Result<String, PgTrickleError> {
    if !template.contains("__PGS_") {
        return Ok(template.to_owned());
    }

    // Keep bindings local to this execution, even on a MERGE cache hit.
    struct Window {
        prev: String,
        new: String,
        saw_prev: bool,
        saw_new: bool,
        prune_tail: Option<String>,
    }

    let mut windows = HashMap::new();
    for &oid in source_oids {
        windows.insert(
            oid.to_string(),
            Window {
                prev: prev_frontier.get_base_lsn(oid),
                new: new_frontier.get_base_lsn(oid),
                saw_prev: false,
                saw_new: false,
                prune_tail: zero_change_oids
                    .contains(&oid)
                    .then(|| format!("'::pg_lsn AND c.lsn <= '__PGS_NEW_LSN_{oid}__'::pg_lsn")),
            },
        );
    }

    // Copy literal spans once. Look up complete keys so e.g. 1 and 10
    // cannot alias. Leave unrelated identifiers to the final validator.
    let mut sql = String::with_capacity(template.len());
    let mut rest = template;
    while let Some((literal, token)) = rest.split_once("__PGS_") {
        sql.push_str(literal);
        rest = token;
        let (is_prev, suffix) = if let Some(tail) = token.strip_prefix("PREV_LSN_") {
            (true, tail)
        } else if let Some(tail) = token.strip_prefix("NEW_LSN_") {
            (false, tail)
        } else {
            sql.push_str("__PGS_");
            continue;
        };
        let Some((key, tail)) = suffix.split_once("__") else {
            sql.push_str("__PGS_");
            break;
        };
        if let Some(id) = key.strip_prefix("pgt_")
            && let Ok(id) = id.parse::<i64>()
            && !windows.contains_key(key)
            && key == format!("pgt_{id}")
        {
            windows.insert(
                key.to_owned(),
                Window {
                    prev: prev_frontier.get_stream_lsn(id),
                    new: new_frontier.get_stream_lsn(id),
                    saw_prev: false,
                    saw_new: false,
                    prune_tail: None,
                },
            );
        }
        let Some(window) = windows.get_mut(key) else {
            sql.push_str("__PGS_");
            continue;
        };
        rest = tail;
        if is_prev {
            window.saw_prev = true;
            const PREFIX: &str = "c.lsn > '";
            if let Some(predicate) = &window.prune_tail
                && literal.ends_with(PREFIX)
                && let Some(after) = tail.strip_prefix(predicate.as_str())
            {
                sql.truncate(sql.len() - PREFIX.len());
                sql.push_str("FALSE /* B3-1: zero-change source pruned */");
                window.saw_new = true;
                rest = after;
                continue;
            }
            sql.push_str(&window.prev);
        } else {
            window.saw_new = true;
            sql.push_str(&window.new);
        }
    }
    sql.push_str(rest);

    // C-2: a source may be omitted entirely, but never bind half a window.
    for (key, window) in windows {
        if window.saw_prev != window.saw_new {
            let missing = if window.saw_prev { "NEW" } else { "PREV" };
            return Err(PgTrickleError::UnresolvedPlaceholder {
                token: format!("__PGS_{missing}_LSN_{key}__"),
                context: format!("C-2: asymmetric LSN window for source {key}"),
            });
        }
    }

    // A41-2: Assert no LSN placeholders remain.  __PGT_*__ tokens (e.g.
    // __PGT_PART_PRED__) are resolved in a later stage and must not be
    // flagged here.
    crate::dvm::check_no_remaining_placeholders_for(&sql, "resolve_lsn_placeholders", &["__PGS_"])?;

    Ok(sql)
}

// ── D-2: Prepared statement helpers ─────────────────────────────────

/// Convert a MERGE template with `'__PGS_PREV_LSN_{oid}__'::pg_lsn`
/// tokens into a parameterized SQL string with `$1`, `$2`, … placeholders.
///
/// Parameter mapping: for each source OID (in order), `$2i-1` = prev_lsn,
/// `$2i` = new_lsn.
pub(crate) fn parameterize_lsn_template(template: &str, source_oids: &[u32]) -> String {
    let mut sql = template.to_string();
    for (i, &oid) in source_oids.iter().enumerate() {
        let prev_param = format!("${}", i * 2 + 1);
        let new_param = format!("${}", i * 2 + 2);
        sql = sql.replace(&format!("'__PGS_PREV_LSN_{oid}__'::pg_lsn"), &prev_param);
        sql = sql.replace(&format!("'__PGS_NEW_LSN_{oid}__'::pg_lsn"), &new_param);
    }
    sql
}

/// Build the `(pg_lsn, pg_lsn, …)` type list for a `PREPARE` statement.
pub(crate) fn build_prepare_type_list(n_sources: usize) -> String {
    std::iter::repeat_n("pg_lsn", n_sources * 2)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Build the `('0/1A2B…'::pg_lsn, '0/3C4D…'::pg_lsn, …)` value list
/// for an `EXECUTE` statement.
pub(crate) fn build_execute_params(
    source_oids: &[u32],
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
) -> String {
    source_oids
        .iter()
        .flat_map(|&oid| {
            let prev = prev_frontier.get_base_lsn(oid);
            let new = new_frontier.get_base_lsn(oid);
            [format!("'{prev}'::pg_lsn"), format!("'{new}'::pg_lsn")]
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn deallocate_prepared_merge_statement(_pgt_id: i64) {
    #[cfg(not(test))]
    {
        let pgt_id = _pgt_id;
        let stmt = format!("__pgt_merge_{pgt_id}");
        // nosemgrep: rust.spi.query.dynamic-format — stmt is derived from numeric pgt_id
        let exists = Spi::get_one::<bool>(&format!(
            "SELECT EXISTS(SELECT 1 FROM pg_prepared_statements WHERE name = '{stmt}')"
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false);
        if exists {
            let _ = Spi::run(&format!("DEALLOCATE {stmt}")); // nosemgrep: rust.spi.run.dynamic-format — stmt is derived from numeric pgt_id, not user input
        }
    }
}

pub(crate) fn clear_prepared_merge_statements() {
    let tracked_ids =
        PREPARED_MERGE_STMTS.with(|stmts| stmts.borrow().iter().copied().collect::<Vec<_>>());

    for pgt_id in tracked_ids {
        deallocate_prepared_merge_statement(pgt_id);
    }

    PREPARED_MERGE_STMTS.with(|stmts| stmts.borrow_mut().clear());
}

/// P-8: Resize the `MERGE_TEMPLATE_CACHE` LruCache to match the current
/// `pg_trickle.template_cache_max_entries` GUC value.
///
/// Called before inserting a new cache entry.  When the GUC is 0 (default,
/// meaning "unbounded"), the cache capacity is set to
/// `LRU_DEFAULT_UNBOUNDED_CAP`.  The `lru::LruCache` handles eviction
/// automatically on `put()` — no manual O(N) scan required.
pub(crate) fn maybe_evict_lru_cache_entry() {
    let max_entries = crate::config::pg_trickle_template_cache_max_entries();
    let desired_cap = if max_entries <= 0 {
        LRU_DEFAULT_UNBOUNDED_CAP
    } else {
        // max_entries is > 0 by the branch condition; fall back to the default if
        // the conversion somehow produces zero (should never happen).
        NonZeroUsize::new(max_entries as usize).unwrap_or(LRU_DEFAULT_UNBOUNDED_CAP)
    };
    MERGE_TEMPLATE_CACHE.with(|cache| {
        let mut c = cache.borrow_mut();
        if c.cap() != desired_cap {
            c.resize(desired_cap);
            crate::shmem::set_template_cache_bytes(current_merge_cache_bytes(&c) as u64);
        }
        // LruCache::put() will automatically evict the LRU entry when at
        // capacity — no additional action needed here.
    });
}

fn estimate_cached_merge_template_bytes(entry: &CachedMergeTemplate) -> usize {
    entry.merge_sql_template.len()
        + entry.parameterized_merge_sql.len()
        + entry.cleanup_sql_template.len()
        + entry.trigger_delete_template.len()
        + entry.trigger_update_template.len()
        + entry.trigger_insert_template.len()
        + entry.trigger_using_template.len()
        + entry.delta_sql_template.len()
        + entry.statistics_epoch.len()
        + entry
            .source_oids
            .len()
            .saturating_mul(std::mem::size_of::<u32>())
}

fn current_merge_cache_bytes(cache: &LruCache<i64, CachedMergeTemplate>) -> usize {
    cache
        .iter()
        .map(|(_, entry)| estimate_cached_merge_template_bytes(entry))
        .sum()
}

fn enforce_template_cache_byte_cap(
    cache: &mut LruCache<i64, CachedMergeTemplate>,
    incoming_bytes: usize,
) {
    let max_bytes = crate::config::pg_trickle_template_cache_max_bytes();
    if max_bytes == 0 {
        return;
    }

    loop {
        let current = current_merge_cache_bytes(cache);
        if current.saturating_add(incoming_bytes) <= max_bytes {
            break;
        }

        if cache.pop_lru().is_some() {
            crate::shmem::increment_template_cache_evictions();
        } else {
            break;
        }
    }
}

pub fn invalidate_merge_cache(pgt_id: i64) {
    MERGE_TEMPLATE_CACHE.with(|cache| {
        let mut c = cache.borrow_mut();
        c.pop(&pgt_id);
        crate::shmem::set_template_cache_bytes(current_merge_cache_bytes(&c) as u64);
    });
    // D-2: Also deallocate any prepared statement for this ST.
    if PREPARED_MERGE_STMTS.with(|s| s.borrow_mut().remove(&pgt_id)) {
        deallocate_prepared_merge_statement(pgt_id);
    }
    // Also invalidate the delta SQL template cache, which embeds the
    // CDC bitmask width.  Without this, a cache-miss rebuild of the MERGE
    // template would still pull a stale delta SQL template (e.g. 3-bit
    // mask) from the DELTA_TEMPLATE_CACHE, producing "cannot AND bit
    // strings of different sizes" on the first UPDATE after a CDC rebuild.
    crate::dvm::invalidate_delta_cache(pgt_id);
}

/// CACHE-3: Flush all thread-local template caches for the current backend.
///
/// Called by `pgtrickle.clear_caches()` to evict all L1 entries.
/// The caller is responsible for advancing `CACHE_GENERATION` so other
/// backends also invalidate their L1 caches on the next refresh.
pub fn flush_local_template_cache() {
    // Flush L1: MERGE template cache.
    MERGE_TEMPLATE_CACHE.with(|cache| {
        cache.borrow_mut().clear();
        crate::shmem::set_template_cache_bytes(0);
    });
    // Flush all prepared statements.
    PREPARED_MERGE_STMTS.with(|s| {
        for pgt_id in s.borrow().iter().copied() {
            deallocate_prepared_merge_statement(pgt_id);
        }
        s.borrow_mut().clear();
    });
    // Flush delta SQL template cache.
    crate::dvm::flush_all_delta_caches();
}

/// Compare complete value representations, not SQL equality or a text hash.
/// PostgreSQL's record-image operators compare binary datum images, including
/// NULL framing, without invoking a type's user-defined equality or send
/// function. Call the record comparison functions directly: comparing two
/// ROW constructors with an operator invokes SQL row-wise operator resolution.
/// If the DVM widens an expression's type, conservatively apply it
/// instead of comparing unlike record field types or discarding a change.
pub(crate) fn observable_change_sql(old: &str, new: &str) -> String {
    format!(
        "(CASE WHEN pg_catalog.pg_typeof({old}) = pg_catalog.pg_typeof({new}) \
         THEN pg_catalog.record_image_ne(ROW({old}), ROW({new})) ELSE TRUE END)"
    )
}

/// Never use lossy hash equality to suppress a storage update, irrespective
/// of output width.
pub(crate) fn build_is_distinct_clause(user_cols: &[String]) -> String {
    user_cols
        .iter()
        .map(|c| {
            let qc = crate::sql_builder::ident(c);
            observable_change_sql(&format!("st.{qc}"), &format!("d.{qc}"))
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// B3-2: Build a USING clause with weight aggregation for cross-source
/// deduplication.
///
/// Replaces the previous `DISTINCT ON (__pgt_row_id)` approach which silently
/// discarded corrections that should be algebraically combined.  Weight
/// aggregation correctly handles diamond-flow queries where multiple delta
/// branches produce overlapping corrections for the same `__pgt_row_id`:
///
/// - Net weight > 0 → INSERT
/// - Net weight < 0 → DELETE
/// - Net weight = 0 → filtered out (no-op)
///
/// B3-3: After weight aggregation an outer `DISTINCT ON (__pgt_row_id)` step
/// resolves the UPDATE case where PK-stable row IDs are used for joins.
///
/// When only a non-PK column changes (e.g. category_name), diff_project
/// produces a D row and an I row that share the same `__pgt_row_id` (because
/// the hash is over PK columns only). Weight aggregation separates complete
/// binary payload images, so these two rows land in different groups and both
/// survive the HAVING clause — giving two MERGE source rows targeting the same
/// ST row, which PostgreSQL rejects with "MERGE command cannot affect row a
/// second time".
///
/// The outer `DISTINCT ON` resolves this: for each `__pgt_row_id` that appears
/// as both D and I, `ORDER BY … CASE WHEN action='I' THEN 0 ELSE 1 END`
/// selects the I row (carrying the new column values).  MERGE then performs a
/// single WHEN MATCHED … UPDATE, which is the correct semantic for a non-PK
/// column change.
/// Binary record ordering also preserves SQL-equal numeric representations and
/// supports payloads such as json that have no scalar equality operator.
pub(crate) fn build_weight_agg_using(delta_sql: &str, user_col_list: &str) -> String {
    crate::cdc_elision::keyed_weight_sql(delta_sql, user_col_list)
}

/// EC-06a: Weight-aggregate a keyless delta to cancel within-delta I/D pairs.
///
/// Without this, the 3-step DML (DELETE → UPDATE → INSERT) processes D and I
/// actions independently.  When the EC-02 correction term produces a DELETE
/// with hash H and another part produces an INSERT with the same H (or vice
/// versa), the DELETE step searches *storage* (which may not contain H) while
/// the INSERT step adds a row unconditionally — creating a phantom row.
///
/// Normalize signed images rather than grouping payloads by SQL equality.
/// The identity remains unchanged; the independent image rank distinguishes
/// representations such as numeric 1.0/1.00, even when their logical key agrees.
pub(crate) fn build_keyless_weight_agg(delta_sql: &str, user_col_list: &str) -> String {
    let vacant = |prefix: &str| {
        let mut name = prefix.to_string();
        let mut suffix = 0usize;
        while user_col_list.contains(&name) {
            name = format!("{prefix}_{suffix}");
            suffix += 1;
        }
        name
    };
    let image = vacant("__pgt_image");
    let weight = vacant("__pgt_weight");
    let occurrence = vacant("__pgt_occurrence");
    let expansion = if user_col_list.contains("\"__pgt_count\"") {
        String::new()
    } else {
        format!(", LATERAL generate_series(1, ABS(__w.{weight})) __gs")
    };
    format!(
        "(SELECT __pgt_row_id, CASE WHEN {weight} > 0 THEN 'I' ELSE 'D' END AS __pgt_action, {user_col_list} \
         FROM (SELECT __images.*, SUM(CASE WHEN __pgt_action = 'I' THEN 1 ELSE -1 END) \
                  OVER (PARTITION BY __pgt_row_id, {image}) AS {weight}, \
                  ROW_NUMBER() OVER (PARTITION BY __pgt_row_id, {image}) AS {occurrence} \
               FROM (SELECT __raw.*, dense_rank() OVER (PARTITION BY __pgt_row_id \
                     ORDER BY ROW({user_col_list}) USING OPERATOR(pg_catalog.*<)) AS {image} \
                     FROM ({delta_sql}) __raw) __images) __w{expansion} \
         WHERE {occurrence} = 1 AND {weight} <> 0)"
    )
}

/// EC-06: Build a counted DELETE template for keyless sources.
///
/// For keyless tables, multiple stream table rows can share the same
/// `__pgt_row_id` (content hash). A plain `DELETE ... USING delta` would
/// remove ALL matching rows, not just the intended count. This template
/// uses ROW_NUMBER on both the stream table and delta to pair them 1:1,
/// then deletes only the paired ctids.
pub(crate) fn build_keyless_delete_template(quoted_table: &str, pgt_id: i64) -> String {
    format!(
        "DELETE FROM {quoted_table} \
         WHERE ctid IN (\
           SELECT numbered_st.st_ctid \
           FROM (\
             SELECT st2.ctid AS st_ctid, \
                    st2.__pgt_row_id, \
                    ROW_NUMBER() OVER (\
                      PARTITION BY st2.__pgt_row_id ORDER BY st2.ctid\
                    ) AS st_rn \
             FROM {quoted_table} st2 \
             WHERE EXISTS (\
               SELECT 1 FROM (\
                 SELECT DISTINCT __pgt_row_id \
                 FROM __pgt_delta_{pgt_id} \
                 WHERE __pgt_action = 'D'\
               ) d \
               WHERE pgtrickle.row_probe_v1(st2.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id) \
                 AND st2.__pgt_row_id = d.__pgt_row_id\
             )\
           ) numbered_st \
           JOIN (\
             SELECT __pgt_row_id, \
                    COUNT(*)::INT AS del_count \
             FROM __pgt_delta_{pgt_id} \
             WHERE __pgt_action = 'D' \
             GROUP BY __pgt_row_id\
           ) dc ON pgtrickle.row_probe_v1(numbered_st.__pgt_row_id) = pgtrickle.row_probe_v1(dc.__pgt_row_id) \
                         AND numbered_st.__pgt_row_id = dc.__pgt_row_id \
           WHERE numbered_st.st_rn <= dc.del_count\
         )",
        pgt_id = pgt_id,
    )
}

/// Build an INSERT SQL statement for append-only stream tables.
///
/// Extracts the USING clause from the MERGE template and rewrites it as:
///   INSERT INTO "schema"."table" (__pgt_row_id, user_cols...)
///   SELECT d.__pgt_row_id, d.user_cols...
///   FROM (...delta...) AS d
///   WHERE d.__pgt_action = 'I'
///
/// PH-E1: Estimate the output cardinality of the delta subquery by running
/// a capped COUNT. Returns `None` if the USING clause cannot be extracted or
/// the query fails (estimation is best-effort).
///
/// Extracts the delta subquery from the MERGE SQL's USING clause and runs:
///   `SELECT count(*) FROM (delta_query LIMIT <limit+1>) __pgt_est`
pub(crate) fn estimate_delta_output_rows(merge_sql: &str, limit: i32) -> Option<i64> {
    // Extract USING clause: between "USING " and " AS d ON"
    let using_start = merge_sql.find("USING ").map(|p| p + 6)?;
    let using_end = merge_sql.find(" AS d ON ")?;
    let using_clause = &merge_sql[using_start..using_end];

    let cap = (limit as i64) + 1;
    let estimate_sql = format!("SELECT count(*) FROM ({using_clause} LIMIT {cap}) __pgt_est");

    match Spi::get_one::<i64>(&estimate_sql) {
        Ok(Some(count)) => Some(count),
        Ok(None) => Some(0),
        Err(e) => {
            pgrx::debug1!(
                "[pg_trickle] PH-E1: delta estimation query failed (non-fatal): {}",
                e,
            );
            None
        }
    }
}

/// Check whether the delta SQL contains CTE markers from DVM operators
/// that are **not insert-monotonic** — i.e., where INSERT-only source
/// changes can still produce DELETE or UPDATE actions in the delta output.
///
/// When this returns `true`, the append-only INSERT fast path (A-3a) is
/// unsafe because the bare `INSERT … WHERE __pgt_action = 'I'` would miss
/// delta DELETEs and duplicate-key UPDATEs.
pub(crate) fn has_non_monotonic_cte(sql: &str) -> bool {
    sql.contains("__pgt_cte_agg_") // Aggregate: group updates → 'I' with existing row_id
        || sql.contains("__pgt_cte_join_") // INNER JOIN: source DELETEs/UPDATEs produce delta DELETEs
        || sql.contains("__pgt_cte_left_join_") // LEFT JOIN: right INSERTs remove NULL-padded rows
        || sql.contains("__pgt_cte_lj_") // LEFT JOIN flags CTE
        || sql.contains("__pgt_cte_full_join_") // FULL JOIN
        || sql.contains("__pgt_cte_fj_") // FULL JOIN flags CTE
        || sql.contains("__pgt_cte_anti_join_") // NOT EXISTS / ALL subquery
        || sql.contains("__pgt_cte_semi_join_") // EXISTS subquery
        || sql.contains("__pgt_cte_r_old_") // Semi/anti join pre-change snapshot
        || sql.contains("__pgt_cte_isect_") // INTERSECT: right INSERTs remove left rows
        || sql.contains("__pgt_cte_dist_") // DISTINCT: INSERTs change dedup outcome
        || sql.contains("__pgt_cte_exct_") // EXCEPT: right INSERTs remove left rows
        || sql.contains("__pgt_cte_win_") // Window: INSERTs change partition values
        || sql.contains("__pgt_cte_scalar_sub_") // Scalar subquery: value changes
        || sql.contains("__pgt_cte_sq_gate_") // Scalar subquery gate
        || sql.contains("__pgt_cte_lat_sq_") // Lateral subquery
        || sql.contains("__pgt_cte_rc_") // Recursive CTE
        || sql.contains("__pgt_cte_dred_") // Recursive CTE (DRed)
        || sql.contains("__pgt_cte_lat_changed_") // Lateral function
        || sql.contains("__pgt_cte_lat_old_") // Lateral function
}

/// Build an `INSERT ... SELECT` SQL statement from a MERGE SQL template
/// for append-only stream tables.
///
/// This is significantly faster than MERGE for append-only workloads
/// because it skips the DELETE, UPDATE, and IS DISTINCT FROM checks.
/// When the target lacks a direct unique index on `__pgt_row_id` (e.g.
/// unbounded primary keys using the `row_probe_v1` expression index),
/// deduplicate within the batch and guard against existing rows via
/// `NOT EXISTS` instead of `ON CONFLICT (__pgt_row_id)`.
pub(crate) fn build_append_only_insert_sql(
    schema: &str,
    name: &str,
    merge_sql: &str,
    has_unique_row_id_index: bool,
) -> String {
    let quoted_table = format!(
        "\"{}\".\"{}\"",
        schema.replace('"', "\"\""),
        name.replace('"', "\"\""),
    );

    // Parse the MERGE SQL to extract:
    // 1. The USING clause (delta subquery)
    // 2. The INSERT column list
    //
    // MERGE INTO "schema"."table" AS st USING (...) AS d ON ...
    // ... WHEN NOT MATCHED AND d.__pgt_action = 'I' THEN
    //   INSERT (__pgt_row_id, col1, col2, ...)
    //   VALUES (d.__pgt_row_id, d.col1, d.col2, ...)

    // Extract USING clause: between "USING " and " AS d ON"
    let using_start = merge_sql.find("USING ").map(|p| p + 6).unwrap_or(0);
    let using_end = merge_sql.find(" AS d ON ").unwrap_or(merge_sql.len());
    let using_clause = &merge_sql[using_start..using_end];

    // Extract column list from INSERT clause
    let insert_marker = "INSERT (";
    let insert_start = merge_sql
        .rfind(insert_marker)
        .map(|p| p + insert_marker.len())
        .unwrap_or(0);
    let insert_end = merge_sql[insert_start..]
        .find(')')
        .map(|p| insert_start + p)
        .unwrap_or(merge_sql.len());
    let col_list = &merge_sql[insert_start..insert_end];

    // Extract VALUES column list (d.col prefixed)
    let values_marker = "VALUES (";
    let values_start = merge_sql
        .rfind(values_marker)
        .map(|p| p + values_marker.len())
        .unwrap_or(0);
    let values_end = merge_sql[values_start..]
        .find(')')
        .map(|p| values_start + p)
        .unwrap_or(merge_sql.len());
    let d_col_list = &merge_sql[values_start..values_end];

    if has_unique_row_id_index {
        format!(
            "INSERT INTO {quoted_table} ({col_list}) \
             SELECT {d_col_list} \
             FROM {using_clause} AS d \
             WHERE d.__pgt_action = 'I' \
             ON CONFLICT (__pgt_row_id) DO NOTHING"
        )
    } else {
        let row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id");
        format!(
            "INSERT INTO {quoted_table} ({col_list}) \
             SELECT DISTINCT ON (d.__pgt_row_id) {d_col_list} \
             FROM {using_clause} AS d \
             WHERE d.__pgt_action = 'I' \
               AND NOT EXISTS (\
                 SELECT 1 FROM {quoted_table} AS st \
                 WHERE {row_id_match}\
               ) \
             ORDER BY d.__pgt_row_id"
        )
    }
}

// ── TG2-MERGE: Extracted pure template builders ─────────────────────
//
// These functions are the core MERGE/DML template assembly logic, extracted
// from prewarm_merge_cache() and execute_differential_refresh() so they can
// be unit-tested without a database.

/// Format a quoted column list: `"col1", "col2", "col3"`.
pub(crate) fn format_col_list(user_cols: &[String]) -> String {
    user_cols
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Format a prefixed quoted column list: `d."col1", d."col2"`.
pub(crate) fn format_prefixed_col_list(prefix: &str, user_cols: &[String]) -> String {
    user_cols
        .iter()
        .map(|c| format!("{prefix}.\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Format an UPDATE SET clause: `"col1" = d."col1", "col2" = d."col2"`.
pub(crate) fn format_update_set(user_cols: &[String]) -> String {
    user_cols
        .iter()
        .map(|c| {
            let qc = format!("\"{}\"", c.replace('"', "\"\""));
            format!("{qc} = d.{qc}")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Match candidates with the bounded probe first, then verify complete BYTEA
/// equality. The second comparison is the correctness condition; the probe is
/// only an accelerator and is never treated as an identity.
pub(crate) fn build_row_id_match(left: &str, right: &str) -> String {
    format!("pgtrickle.row_probe_v1({left}) = pgtrickle.row_probe_v1({right}) AND {left} = {right}")
}

/// Build the core MERGE SQL template for differential refresh.
///
/// This is the primary delta-application statement: it merges incoming
/// delta rows (with `__pgt_action` = 'I' or 'D') into the stream table,
/// performing DELETE, UPDATE, or INSERT as appropriate.
///
/// Extracted as a pure function for unit testability (TG2-MERGE).
pub(crate) fn build_merge_sql(
    quoted_table: &str,
    using_clause: &str,
    user_cols: &[String],
    has_partition_key: bool,
) -> String {
    let user_col_list = format_col_list(user_cols);
    let d_user_col_list = format_prefixed_col_list("d", user_cols);
    let update_set_clause = format_update_set(user_cols);
    let is_distinct_clause = build_is_distinct_clause(user_cols);
    let row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id");

    format!(
        "MERGE INTO {quoted_table} AS st \
         USING {using_clause} AS d \
         ON {row_id_match}{part} \
         WHEN MATCHED AND d.__pgt_action = 'D' THEN DELETE \
         WHEN MATCHED AND d.__pgt_action = 'I' AND ({is_distinct_clause}) THEN \
           UPDATE SET {update_set_clause} \
         WHEN NOT MATCHED AND d.__pgt_action = 'I' THEN \
           INSERT (__pgt_row_id, {user_col_list}) \
           VALUES (d.__pgt_row_id, {d_user_col_list})",
        part = if has_partition_key {
            " __PGT_PART_PRED__"
        } else {
            ""
        },
    )
}

/// A non-deduplicated keyless delta is a signed bag of complete row
/// images. Equal logical identities can have different observable payloads.
/// Count deletions by image, and select physical occurrences only from the
/// matching image. tableoid disambiguates ctids in partitioned storage.
pub(crate) fn build_keyless_image_delete_template(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
) -> String {
    let d_cols = format_prefixed_col_list("d", user_cols);
    let st_cols = format_prefixed_col_list("st2", user_cols);
    let all_cols = format_col_list(user_cols);
    // Keep internal rank names separate from any user-selected column name.
    let vacant = |prefix: &str| {
        let mut name = prefix.to_string();
        while user_cols.contains(&name) {
            name.push('_');
        }
        name
    };
    let rank = vacant("__pgt_del_image_rank");
    let count = vacant("__pgt_del_image_count");
    let occurrence = vacant("__pgt_del_image_occurrence");
    format!(
        "DELETE FROM {quoted_table} AS st USING (\
           SELECT matched.tableoid, matched.ctid FROM (\
             SELECT ranked.*, COUNT(*) OVER (PARTITION BY __pgt_row_id, {rank}) AS {count}, \
                    ROW_NUMBER() OVER (PARTITION BY __pgt_row_id, {rank}) AS {occurrence} \
             FROM (SELECT __pgt_row_id, {all_cols}, \
                    dense_rank() OVER (PARTITION BY __pgt_row_id ORDER BY ROW({all_cols}) USING OPERATOR(pg_catalog.*<)) AS {rank} \
                   FROM __pgt_delta_{pgt_id} WHERE __pgt_action = 'D') ranked\
           ) d CROSS JOIN LATERAL (\
             SELECT st2.tableoid, st2.ctid FROM {quoted_table} st2 \
             WHERE {identity_match} AND pg_catalog.record_image_eq(ROW({st_cols}), ROW({d_cols})) \
             ORDER BY st2.tableoid, st2.ctid LIMIT d.{count}\
           ) matched WHERE d.{occurrence} = 1\
         ) chosen WHERE st.tableoid = chosen.tableoid AND st.ctid = chosen.ctid",
        identity_match = build_row_id_match("st2.__pgt_row_id", "d.__pgt_row_id"),
    )
}

pub(crate) fn uses_signed_multiset_apply(
    has_keyless_source: bool,
    is_deduplicated: bool,
    user_cols: &[String],
) -> bool {
    has_keyless_source
        && !is_deduplicated
        && !user_cols.iter().any(|column| column == "__pgt_count")
}

/// Build the trigger-path DELETE template.
///
/// For keyless sources, uses counted DELETE via ROW_NUMBER to avoid
/// removing all rows with a matching row_id. For keyed sources, uses
/// a simple equi-join DELETE.
pub(crate) fn build_trigger_delete_sql(
    quoted_table: &str,
    pgt_id: i64,
    use_keyless: bool,
) -> String {
    if use_keyless {
        build_keyless_delete_template(quoted_table, pgt_id)
    } else {
        format!(
            "DELETE FROM {quoted_table} AS st \
             USING __pgt_delta_{pgt_id} AS d \
             WHERE {row_id_match} \
               AND d.__pgt_action = 'D'",
            row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
        )
    }
}

/// Grouped retention identities are unique; the fallback preserves counted deletes otherwise.
pub(crate) fn build_retention_trigger_delete_sql(
    quoted_table: &str,
    pgt_id: i64,
    partition_key: Option<&str>,
) -> String {
    let key = partition_key.map(crate::sql_builder::ident);
    if let Some(key) = key.as_ref() {
        return format!(
            "DELETE FROM {quoted_table} AS st USING (\
               SELECT __pgt_row_id, {key} FROM __pgt_delta_{pgt_id} \
               WHERE __pgt_action = 'D' GROUP BY __pgt_row_id, {key}\
             ) d WHERE {row_id_match} AND st.{key} OPERATOR(pg_catalog.=) d.{key}",
            row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
        );
    }
    let grouped_key = key
        .as_ref()
        .map(|key| format!(", {key}"))
        .unwrap_or_default();
    let target_key = key
        .as_ref()
        .map(|key| format!(", d.{key}"))
        .unwrap_or_default();
    let lookup_key = key
        .as_ref()
        .map(|key| format!(" AND st2.{key} OPERATOR(pg_catalog.=) d.{key}"))
        .unwrap_or_default();
    let outer_key = key
        .as_ref()
        .map(|key| format!(" AND st.{key} OPERATOR(pg_catalog.=) target.{key}"))
        .unwrap_or_default();
    format!(
        "DELETE FROM {quoted_table} AS st USING (\
           SELECT matched.tableoid, matched.ctid{target_key} \
           FROM (SELECT __pgt_row_id{grouped_key}, COUNT(*) AS n FROM __pgt_delta_{pgt_id} \
                 WHERE __pgt_action = 'D' GROUP BY __pgt_row_id{grouped_key}) d \
           CROSS JOIN LATERAL (SELECT st2.tableoid, st2.ctid FROM {quoted_table} st2 \
             WHERE {row_id_match}{lookup_key} ORDER BY st2.ctid LIMIT d.n) matched\
         ) target WHERE st.tableoid = target.tableoid AND st.ctid = target.ctid{outer_key}",
        row_id_match = build_row_id_match("st2.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Build the trigger-path UPDATE template.
///
/// Updates existing rows where the delta action is 'I' and values changed
/// (IS DISTINCT FROM guard prevents no-op writes).
pub(crate) fn build_trigger_update_sql(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
) -> String {
    let update_set_clause = format_update_set(user_cols);
    let is_distinct_clause = build_is_distinct_clause(user_cols);
    format!(
        "UPDATE {quoted_table} AS st \
         SET {update_set_clause} \
         FROM __pgt_delta_{pgt_id} AS d \
         WHERE {row_id_match} \
           AND d.__pgt_action = 'I' \
           AND ({is_distinct_clause})",
        row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Probe changed identities before updating their physical rows.
pub(crate) fn build_retention_trigger_update_sql(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
    partition_key: Option<&str>,
) -> String {
    let update_set_clause = format_update_set(user_cols);
    let is_distinct_clause = build_is_distinct_clause(user_cols);
    let key = partition_key.map(crate::sql_builder::ident);
    if let Some(key) = key.as_ref() {
        return format!(
            "UPDATE {quoted_table} AS st SET {update_set_clause} \
             FROM __pgt_delta_{pgt_id} AS d WHERE {row_id_match} \
               AND st.{key} OPERATOR(pg_catalog.=) d.{key} \
               AND d.__pgt_action = 'I' AND ({is_distinct_clause})",
            row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
        );
    }
    let lookup_key = key
        .as_ref()
        .map(|key| format!(" AND st2.{key} OPERATOR(pg_catalog.=) d.{key}"))
        .unwrap_or_default();
    let outer_key = key
        .as_ref()
        .map(|key| format!(" AND st.{key} OPERATOR(pg_catalog.=) d.{key}"))
        .unwrap_or_default();
    format!(
        "UPDATE {quoted_table} AS st SET {update_set_clause} \
         FROM __pgt_delta_{pgt_id} AS d CROSS JOIN LATERAL \
           (SELECT st2.tableoid, st2.ctid FROM {quoted_table} st2 \
            WHERE {row_id_match}{lookup_key} OFFSET 0) matched \
         WHERE st.tableoid = matched.tableoid AND st.ctid = matched.ctid{outer_key} \
           AND d.__pgt_action = 'I' AND ({is_distinct_clause})",
        row_id_match = build_row_id_match("st2.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Build the trigger-path INSERT template.
///
/// For keyless sources, uses plain INSERT (no NOT EXISTS check since
/// duplicate row_ids are expected). For keyed sources, uses
/// `ON CONFLICT (__pgt_row_id) DO UPDATE SET …` (upsert) which:
///   - Inserts genuinely new rows (__pgt_row_id absent from ST)
///   - Updates existing rows when column values have changed
///   - Is a no-op when column values are identical
///
/// This replaces the previous `NOT EXISTS` approach which was vulnerable
/// to race conditions when Part 1 and Part 2 of the join delta produce
/// different __pgt_row_id hashes for the same logical row — the phantom
/// rows from prior refreshes could cause duplicate-key violations during
/// the INSERT because the NOT EXISTS check evaluated against a snapshot
/// that didn't include concurrently committed rows.
pub(crate) fn build_trigger_insert_sql(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
    use_keyless: bool,
) -> String {
    let user_col_list = format_col_list(user_cols);
    let d_user_col_list = format_prefixed_col_list("d", user_cols);
    if use_keyless && user_cols.iter().any(|column| column == "__pgt_count") {
        build_trigger_insert_sql_no_conflict(quoted_table, pgt_id, user_cols)
    } else if use_keyless {
        format!(
            "INSERT INTO {quoted_table} (__pgt_row_id, {user_col_list}) \
             SELECT d.__pgt_row_id, {d_user_col_list} \
             FROM __pgt_delta_{pgt_id} AS d \
             WHERE d.__pgt_action = 'I'",
        )
    } else {
        // Keyed: DISTINCT ON eliminates within-delta duplicates; ON CONFLICT
        // is a safety net for any remaining row_id collisions with the ST.
        // Callers that need guaranteed conflict-free inserts (PH-D1) should
        // delete all matching row_ids from the ST before executing this.
        format!(
            "INSERT INTO {quoted_table} (__pgt_row_id, {user_col_list}) \
             SELECT DISTINCT ON (d.__pgt_row_id) d.__pgt_row_id, {d_user_col_list} \
             FROM __pgt_delta_{pgt_id} AS d \
             WHERE d.__pgt_action = 'I' \
             ORDER BY d.__pgt_row_id \
             ON CONFLICT (__pgt_row_id) DO NOTHING",
        )
    }
}

pub(crate) fn build_trigger_insert_for_storage(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
    has_keyless_source: bool,
    is_deduplicated: bool,
    is_partitioned: bool,
) -> String {
    // Non-deduplicated keyless deltas represent a multiset: equal row_ids
    // may be separate occurrences, so neither DISTINCT ON nor NOT EXISTS
    // can be used to discard them.
    if uses_signed_multiset_apply(has_keyless_source, is_deduplicated, user_cols) {
        return build_trigger_insert_sql(quoted_table, pgt_id, user_cols, true);
    }

    // A partitioned parent cannot have a UNIQUE (__pgt_row_id) arbiter.
    // Check the exact identity in existing storage after the UPDATE, and
    // collapse duplicate delta actions to one INSERT for keyed/group rows.
    // This also serves deduplicated keyless sources and counted aggregates.
    if is_partitioned || has_keyless_source {
        build_trigger_insert_sql_no_conflict(quoted_table, pgt_id, user_cols)
    } else {
        build_trigger_insert_sql(quoted_table, pgt_id, user_cols, false)
    }
}

/// Build an INSERT for a deduplicated delta when the target row-id index is
/// non-unique. The preceding UPDATE handles an existing row; this exact
/// `NOT EXISTS` guard prevents the INSERT from duplicating it without relying
/// on `ON CONFLICT (__pgt_row_id)`.
pub(crate) fn build_trigger_insert_sql_no_conflict(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
) -> String {
    let user_col_list = format_col_list(user_cols);
    let d_user_col_list = format_prefixed_col_list("d", user_cols);
    format!(
        "INSERT INTO {quoted_table} (__pgt_row_id, {user_col_list}) \
         SELECT DISTINCT ON (d.__pgt_row_id) d.__pgt_row_id, {d_user_col_list} \
         FROM __pgt_delta_{pgt_id} AS d \
         WHERE d.__pgt_action = 'I' \
           AND NOT EXISTS (\
             SELECT 1 FROM {quoted_table} AS st \
             WHERE {row_id_match}\
           ) \
         ORDER BY d.__pgt_row_id",
        row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Keep the existence probe correlated with each incoming identity.
pub(crate) fn build_retention_trigger_insert_sql(
    quoted_table: &str,
    pgt_id: i64,
    user_cols: &[String],
    partition_key: Option<&str>,
) -> String {
    let user_col_list = format_col_list(user_cols);
    let d_user_col_list = format_prefixed_col_list("d", user_cols);
    let partition_match = partition_key
        .map(|key| {
            let key = crate::sql_builder::ident(key);
            format!(" AND st.{key} OPERATOR(pg_catalog.=) d.{key}")
        })
        .unwrap_or_default();
    format!(
        "INSERT INTO {quoted_table} (__pgt_row_id, {user_col_list}) \
         SELECT DISTINCT ON (d.__pgt_row_id) d.__pgt_row_id, {d_user_col_list} \
         FROM __pgt_delta_{pgt_id} AS d WHERE d.__pgt_action = 'I' \
           AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM {quoted_table} AS st \
             WHERE {row_id_match}{partition_match} OFFSET 0) matched) ORDER BY d.__pgt_row_id",
        row_id_match = build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Pre-warm the delta SQL + MERGE template caches for a stream table.
///
/// Called after `create_stream_table()` to avoid a cold-start penalty on
/// the first differential refresh (cycle 1). This generates the delta SQL
/// template and MERGE SQL template with placeholder tokens, caching them
/// for subsequent refreshes.
///
/// Errors are logged but not propagated — cache pre-warming is optional.
pub fn prewarm_merge_cache(st: &StreamTableMeta) {
    use crate::version::Frontier;
    use std::hash::{Hash, Hasher};

    let schema = &st.pgt_schema;
    let name = &st.pgt_name;

    if matches!(dvm::query_has_recursive_cte(&st.defining_query), Ok(true))
        || matches!(
            crate::refresh::with_stream_owner(st, || {
                dvm::query_requires_concrete_join_plan(&st.defining_query)
            }),
            Ok(true)
        )
    {
        pgrx::debug1!(
            "[pg_trickle] cache pre-warm skipped for {}.{}: query requires runtime strategy or join safety resolution",
            schema,
            name,
        );
        return;
    }

    // Use dummy frontiers — placeholders will be embedded in the template
    let dummy = Frontier::new();

    let delta_result = match dvm::generate_delta_query_cached(
        st.pgt_id,
        &st.defining_query,
        &dummy,
        &dummy,
        schema,
        name,
        None,
    ) {
        Ok(r) => r,
        Err(e) => {
            pgrx::log!(
                "pg_trickle: cache pre-warm skipped for {}.{}: {}",
                schema,
                name,
                e
            );
            return;
        }
    };

    // Build the MERGE template (same logic as the cache-miss path in
    // execute_differential_refresh, but we only store the template).
    let user_cols = &delta_result.output_columns;
    let source_oids = &delta_result.source_oids;

    let quoted_table = format!(
        "\"{}\".\"{}\"",
        schema.replace('"', "\"\""),
        name.replace('"', "\"\""),
    );

    let user_col_list = format_col_list(user_cols);

    let delta_sql_template =
        dvm::get_delta_sql_template(st.pgt_id).unwrap_or(delta_result.delta_sql);

    // Build the USING clause — skip deduplication when the delta is already
    // deduplicated (G-M1 optimization for scan-chain queries).
    //
    // EC-06: For keyless sources the delta is never deduplicated (multiple
    // rows can share the same __pgt_row_id). Skip deduplication unconditionally.
    //
    // B3-2: For non-deduplicated deltas, use weight aggregation instead of
    // DISTINCT ON.  Weight aggregation correctly handles diamond-flow queries
    // where multiple delta branches produce overlapping corrections.
    //
    // A-2: When `has_key_changed` is available on a deduplicated delta, wrap
    // the USING clause with a filter that suppresses D-side rows for value-only
    // UPDATEs (__pgt_key_changed = FALSE).  The remaining I-side row triggers
    // the existing WHEN MATCHED THEN UPDATE clause — converting a DELETE+INSERT
    // cycle into a single UPDATE (cheaper WAL, HOT-eligible, no index churn).
    let using_clause = if delta_result.is_deduplicated && delta_result.has_key_changed {
        format!(
            "(SELECT * FROM ({delta_sql_template}) __d \
             WHERE NOT (__d.__pgt_action = 'D' AND __d.__pgt_key_changed = FALSE))"
        )
    } else if delta_result.is_deduplicated {
        format!("({delta_sql_template})")
    } else if st.has_keyless_source {
        // EC-06a: Weight-aggregate keyless deltas to cancel within-delta
        // I/D pairs.  Without this, the 3-step DML (DELETE → INSERT)
        // processes them independently: the DELETE targets storage rows
        // (which may not exist for intermediate hashes), while the INSERT
        // adds unconditionally — creating phantom rows on every refresh
        // cycle where both join sides change simultaneously (EC-02).
        build_keyless_weight_agg(&delta_sql_template, &user_col_list)
    } else {
        build_weight_agg_using(&delta_sql_template, &user_col_list)
    };

    let merge_template = build_merge_sql(
        &quoted_table,
        &using_clause,
        user_cols,
        st.st_partition_key.is_some(),
    );

    // Build cleanup template.
    let cleanup_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
    let cleanup_stmts: Vec<String> = source_oids
        .iter()
        .map(|oid| {
            // CITUS-4: Use stable buffer name for DELETE; keep OID-keyed LSN tokens.
            let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));
            format!(
                "DELETE FROM \"{cleanup_schema}\".{buf_name} \
                 WHERE lsn > '__PGS_PREV_LSN_{oid}__'::pg_lsn \
                 AND lsn <= '__PGS_NEW_LSN_{oid}__'::pg_lsn",
            )
        })
        .collect();
    let cleanup_template = cleanup_stmts.join(";");

    // PERF-2: Use the hash pre-computed at CREATE/ALTER time and stored in the
    // catalog.  Fall back to computing it if the stored value is 0 (e.g. rows
    // that existed before the v0.59.0 upgrade and haven't been ALTERed yet).
    let query_hash = {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        "v0.108.3-deferred-history:nonfinite-state:raw-aggregate-columns-v1:join-endpoints-v2:partitioned-insert-v2:storage-type-align-v1"
            .hash(&mut hasher);
        if st.defining_query_hash != 0 {
            st.defining_query_hash.hash(&mut hasher);
        } else {
            st.defining_query.hash(&mut hasher);
        }
        hasher.finish()
    };

    // D-2: Parameterize MERGE template for prepared-statement execution.
    let parameterized_merge_sql = parameterize_lsn_template(&merge_template, source_oids);

    // ── User-trigger explicit DML templates ──────────────────────────
    //
    // EC-06: Keyless sources use counted DELETE (ROW_NUMBER matching)
    // and plain INSERT (no NOT EXISTS / ON CONFLICT) since duplicate
    // __pgt_row_id values are expected. The UPDATE step is a no-op
    // because the scan-level net counting decomposes updates into
    // separate D + I rows.
    let signed_multiset = uses_signed_multiset_apply(
        st.has_keyless_source,
        delta_result.is_deduplicated,
        user_cols,
    );
    let trigger_delete_template = if signed_multiset {
        build_keyless_image_delete_template(&quoted_table, st.pgt_id, user_cols)
    } else {
        build_trigger_delete_sql(&quoted_table, st.pgt_id, st.has_keyless_source)
    };

    // Bag deltas express replacements as D + I. An I event must not mutate
    // other occurrences with the same identity. Grouped/deduplicated deltas
    // still use their ordinary UPDATE path.
    let mut trigger_update_template = build_trigger_update_sql(&quoted_table, st.pgt_id, user_cols);
    if signed_multiset {
        trigger_update_template.push_str(" AND FALSE");
    }

    let trigger_insert_template = build_trigger_insert_for_storage(
        &quoted_table,
        st.pgt_id,
        user_cols,
        st.has_keyless_source,
        delta_result.is_deduplicated,
        st.st_partition_key.is_some(),
    );

    // Cache the MERGE template with LSN placeholder tokens.
    // Each refresh resolves the tokens to concrete LSN values
    // via string substitution, then executes the resolved SQL.
    // P-8: Resize LRU cache if needed, then put() (automatically evicts LRU at capacity).
    maybe_evict_lru_cache_entry();
    let new_entry = CachedMergeTemplate {
        defining_query_hash: query_hash,
        statistics_epoch: crate::dvm::planner::statistics_epoch_for_sources(source_oids),
        planning_version: crate::dvm::planner::TEMPLATE_FORMAT_VERSION,
        // PERF-3: convert to Arc<str> so cache-hit clones are O(1).
        merge_sql_template: merge_template.into(),
        parameterized_merge_sql: parameterized_merge_sql.into(),
        source_oids: source_oids.clone(),
        required_bounded_sources: delta_result.required_bounded_sources.clone(),
        cleanup_sql_template: cleanup_template.into(),
        trigger_delete_template: trigger_delete_template.into(),
        trigger_update_template: trigger_update_template.into(),
        trigger_insert_template: trigger_insert_template.into(),
        trigger_using_template: using_clause.clone().into(),
        delta_sql_template: delta_sql_template.clone().into(),
        is_all_algebraic: delta_result.is_all_algebraic,
        is_deduplicated: delta_result.is_deduplicated,
    };
    let incoming_bytes = estimate_cached_merge_template_bytes(&new_entry);

    MERGE_TEMPLATE_CACHE.with(|cache| {
        let mut c = cache.borrow_mut();
        enforce_template_cache_byte_cap(&mut c, incoming_bytes);
        c.put(st.pgt_id, new_entry);
        crate::shmem::set_template_cache_bytes(current_merge_cache_bytes(&c) as u64);
    });

    pgrx::log!(
        "pg_trickle: pre-warmed delta+MERGE cache for {}.{}",
        schema,
        name
    );
}

// CODE-002: Unit tests for pure SQL-generation helpers.
// These run without a PostgreSQL backend using `just test-unit`.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::version::Frontier;

    #[test]
    fn test_plan_rescans_relation_flags_only_repeated_full_scans() {
        let scan = |cond: Option<&str>, relationship: &str| {
            let mut node = serde_json::json!({
                "Node Type": "Seq Scan", "Relation Name": "docs",
                "Parent Relationship": relationship,
                "Startup Cost": 0.0, "Total Cost": 2_000.0,
            });
            if let Some(cond) = cond {
                node[cond] = "(id = d.id)".into();
            }
            node
        };
        let join = |kind: &str, inner: serde_json::Value| {
            serde_json::json!({
                "Node Type": kind,
                "Plans": [{"Node Type": "CTE Scan", "Parent Relationship": "Outer"}, inner],
            })
        };
        let nested = |inner| join("Nested Loop", inner);
        assert!(plan_rescans_relation(&nested(scan(None, "Inner")), 20));
        // One pass is no worse than a hash join, and an index probe is cheap.
        assert!(!plan_rescans_relation(&nested(scan(None, "Inner")), 1));
        assert!(!plan_rescans_relation(
            &nested(scan(Some("Index Cond"), "Inner")),
            20
        ));
        assert!(!plan_rescans_relation(
            &join("Hash Join", scan(None, "Inner")),
            20
        ));
        assert!(!plan_rescans_relation(&nested(scan(None, "SubPlan")), 20));
        // A repeated subtree repeats its outer scans but keeps its hash table.
        let mut hashed = join(
            "Hash Join",
            serde_json::json!({
                "Node Type": "Hash", "Parent Relationship": "Inner",
                "Plans": [scan(None, "Outer")],
            }),
        );
        hashed["Parent Relationship"] = "Inner".into();
        assert!(!plan_rescans_relation(&nested(hashed.clone()), 20));
        hashed["Plans"][0] = scan(None, "Outer");
        assert!(plan_rescans_relation(&nested(hashed), 20));
        // Partitions that are each cheap to scan still add up.
        let mut partition = scan(None, "Member");
        partition["Total Cost"] = 20.0.into();
        let append = |count| {
            serde_json::json!({
                "Node Type": "Append", "Parent Relationship": "Inner",
                "Plans": vec![partition.clone(); count],
            })
        };
        assert!(!plan_rescans_relation(&nested(append(1)), 100));
        assert!(plan_rescans_relation(&nested(append(1_000)), 100));
    }

    #[test]
    fn test_nested_loops_bounded_by_source_scan_requires_known_larger_source() {
        assert!(nested_loops_bounded_by_source_scan(100, 10_000));
        assert!(!nested_loops_bounded_by_source_scan(101, 10_000));
        // Zero marks an incomplete change count or unknown source size.
        assert!(!nested_loops_bounded_by_source_scan(100, 0));
        assert!(!nested_loops_bounded_by_source_scan(i64::MAX, i64::MAX));
    }

    #[test]
    fn test_planner_work_mem_cap_respects_full_policy() {
        assert_eq!(
            planner_work_mem(512, 256, crate::refresh::FullPolicy::Error),
            (256, false)
        );
        assert_eq!(
            planner_work_mem(512, 256, crate::refresh::FullPolicy::Allow),
            (256, true)
        );
        assert_eq!(
            planner_work_mem(512, 0, crate::refresh::FullPolicy::Error),
            (512, false)
        );
    }

    // ── build_content_hash_expr ─────────────────────────────────────

    #[test]
    fn test_build_content_hash_expr_zero_cols_returns_row_id() {
        let result = build_content_hash_expr("t.", &[]);
        assert_eq!(
            result,
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))"
        );
    }

    #[test]
    fn test_build_content_hash_expr_single_col() {
        let result = build_content_hash_expr("t.", &["name".to_string()]);
        assert_eq!(
            result,
            "pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(t.\"name\"))"
        );
    }

    #[test]
    fn test_build_content_hash_expr_single_col_with_prefix() {
        let result = build_content_hash_expr("old.", &["val".to_string()]);
        assert_eq!(
            result,
            "pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(old.\"val\"))"
        );
    }

    #[test]
    fn test_build_content_hash_expr_multi_col() {
        let cols = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let result = build_content_hash_expr("t.", &cols);
        assert_eq!(
            result,
            "pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(t.\"a\", t.\"b\", t.\"c\"))"
        );
    }

    #[test]
    fn test_build_content_hash_expr_col_with_double_quote() {
        // Column names containing double-quotes must be escaped.
        let cols = vec!["my\"col".to_string()];
        let result = build_content_hash_expr("d.", &cols);
        assert!(
            result.contains("\"my\"\"col\""),
            "double-quote in col name should be escaped: got {result}"
        );
    }

    // ── parameterize_lsn_template ───────────────────────────────────

    #[test]
    fn test_parameterize_lsn_template_single_source() {
        let template = "SELECT * FROM t WHERE lsn > '__PGS_PREV_LSN_42__'::pg_lsn AND lsn <= '__PGS_NEW_LSN_42__'::pg_lsn";
        let result = parameterize_lsn_template(template, &[42]);
        assert_eq!(result, "SELECT * FROM t WHERE lsn > $1 AND lsn <= $2");
    }

    #[test]
    fn test_parameterize_lsn_template_multiple_sources() {
        let template = "'__PGS_PREV_LSN_1__'::pg_lsn AND '__PGS_NEW_LSN_1__'::pg_lsn AND '__PGS_PREV_LSN_2__'::pg_lsn AND '__PGS_NEW_LSN_2__'::pg_lsn";
        let result = parameterize_lsn_template(template, &[1, 2]);
        assert_eq!(result, "$1 AND $2 AND $3 AND $4");
    }

    #[test]
    fn test_parameterize_lsn_template_no_sources() {
        let template = "SELECT 1";
        let result = parameterize_lsn_template(template, &[]);
        assert_eq!(
            result, "SELECT 1",
            "empty source list should leave template unchanged"
        );
    }

    // ── build_prepare_type_list ─────────────────────────────────────

    #[test]
    fn test_build_prepare_type_list_zero_sources() {
        assert_eq!(build_prepare_type_list(0), "");
    }

    #[test]
    fn test_build_prepare_type_list_one_source() {
        assert_eq!(build_prepare_type_list(1), "pg_lsn, pg_lsn");
    }

    #[test]
    fn test_build_prepare_type_list_three_sources() {
        let result = build_prepare_type_list(3);
        assert_eq!(result, "pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn");
        assert_eq!(
            result.split(", ").count(),
            6,
            "3 sources * 2 params each = 6 types"
        );
    }

    // ── build_execute_params ────────────────────────────────────────

    fn make_frontier(entries: &[(u32, &str)]) -> Frontier {
        let mut f = Frontier::new();
        for &(oid, lsn) in entries {
            f.set_base_source(oid, lsn.to_string(), "2026-01-01T00:00:00Z".to_string());
        }
        f
    }

    #[test]
    fn bind_shared_delta_once_per_execution() {
        let delta = "__PGS_PREV_LSN_1__ __PGS_NEW_LSN_1__ __PGS_PREV_LSN_1__";
        let using = format!("({delta})");
        let merge = format!("USING {using} AS d ON __PGT_PART_PRED__");
        for lsn in ["0/A", "0/B"] {
            let calls = Cell::new(0);
            let prev = make_frontier(&[(1, lsn)]);
            let new = make_frontier(&[(1, "0/C")]);
            let actual = bind_merge_templates(&merge, &using, delta, |sql| {
                calls.set(calls.get() + 1);
                resolve_lsn_placeholders(sql, &[1], &prev, &new, &HashSet::new())
            })
            .expect("complete base window");
            let expected = format!("{lsn} 0/C {lsn}");
            assert_eq!(calls.get(), 1);
            assert_eq!(
                actual.0,
                format!("USING ({expected}) AS d ON __PGT_PART_PRED__")
            );
            assert_eq!(actual.1, format!("({expected})"));
            assert_eq!(actual.2, expected);
        }
    }

    #[test]
    fn prune_only_exact_ranges_alongside_other_frontiers() {
        let mut prev = make_frontier(&[(1, "0/A"), (10, "0/B")]);
        let mut new = make_frontier(&[(1, "0/C"), (10, "0/D")]);
        prev.set_stream_source(1, "0/E".into(), String::new());
        new.set_stream_source(1, "0/F".into(), String::new());
        let sql = "c.lsn > '__PGS_PREV_LSN_1__'::pg_lsn AND c.lsn <= '__PGS_NEW_LSN_1__'::pg_lsn \
                   __PGS_PREV_LSN_1__ __PGS_NEW_LSN_1__ __PGS_NEW_LSN_10__ __PGS_PREV_LSN_10__ \
                   __PGS_PREV_LSN_pgt_1__ __PGS_NEW_LSN_pgt_1__";
        let zero = HashSet::from([1]);
        let actual = resolve_lsn_placeholders(sql, &[1, 10], &prev, &new, &zero)
            .expect("mixed complete windows");
        assert_eq!(
            actual,
            "FALSE /* B3-1: zero-change source pruned */ 0/A 0/C 0/D 0/B 0/E 0/F"
        );
    }

    #[test]
    fn reject_incomplete_windows_in_delta_or_wrapper() {
        let f = Frontier::new();
        let bind = |sql: &str| resolve_lsn_placeholders(sql, &[1], &f, &f, &HashSet::new());
        for token in [
            "__PGS_PREV_LSN_1__",
            "__PGS_NEW_LSN_1__",
            "__PGS_PREV_LSN_pgt_1__",
            "__PGS_NEW_LSN_pgt_1__",
        ] {
            assert!(bind(token).is_err());
            let merge = format!("USING (SELECT 1) AS d ON {token}");
            assert!(bind_merge_templates(&merge, "(SELECT 1)", "SELECT 1", bind).is_err());
        }
    }

    #[test]
    fn test_build_execute_params_single_source() {
        let prev = make_frontier(&[(10, "0/1000")]);
        let new = make_frontier(&[(10, "0/2000")]);
        let result = build_execute_params(&[10], &prev, &new);
        assert_eq!(result, "'0/1000'::pg_lsn, '0/2000'::pg_lsn");
    }

    #[test]
    fn test_build_execute_params_multiple_sources() {
        let prev = make_frontier(&[(1, "0/A"), (2, "0/B")]);
        let new = make_frontier(&[(1, "0/C"), (2, "0/D")]);
        let result = build_execute_params(&[1, 2], &prev, &new);
        assert_eq!(
            result,
            "'0/A'::pg_lsn, '0/C'::pg_lsn, '0/B'::pg_lsn, '0/D'::pg_lsn"
        );
    }

    #[test]
    fn test_build_execute_params_missing_source_defaults_to_zero() {
        let prev = Frontier::new();
        let new = Frontier::new();
        // OID not in frontier — should default to "0/0"
        let result = build_execute_params(&[99], &prev, &new);
        assert_eq!(result, "'0/0'::pg_lsn, '0/0'::pg_lsn");
    }
}
