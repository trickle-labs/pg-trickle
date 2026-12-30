//! Transactional IVM (Incremental View Maintenance) for IMMEDIATE mode.
//!
//! This module implements statement-level AFTER trigger-based IVM that
//! maintains stream tables synchronously within the same transaction as
//! the base table DML.
//!
//! ## Architecture
//!
//! Instead of row-level CDC triggers that write to change buffer tables
//! (used by DIFFERENTIAL mode), IMMEDIATE mode uses:
//!
//! 1. **Statement-level BEFORE triggers** on each base table.
//!    These acquire an `ExclusiveLock` on the stream table to prevent
//!    concurrent conflicting updates.
//!
//! 2. **Statement-level AFTER triggers** with transition tables
//!    (`REFERENCING NEW TABLE AS ... OLD TABLE AS ...`).
//!    Trigger bodies copy transition data into temp tables
//!    (`__pgt_newtable_<oid>` / `__pgt_oldtable_<oid>`), then call
//!    `pgt_ivm_apply_delta`. The direct ENR path remains disabled because
//!    PostgreSQL does not expose transition ENRs across the PL/pgSQL-to-Rust
//!    SPI boundary.
//!
//! 3. **Delta computation** reuses the existing DVM engine with
//!    `DeltaSource::TransitionTable` — the `Scan` operator reads
//!    from the ENR or temp tables.
//!
//! 4. **Delta application** uses the same explicit DML path (DELETE +
//!    UPDATE + INSERT) as the deferred mode's user-trigger path.
//!
//! ## Current Limitations
//!
//! - TRUNCATE on a base table causes a full refresh of the stream table.
//!   future optimization).
//! - Recursive CTEs emit a warning about potential stack-depth issues.
//! - TopK tables use micro-refresh (recompute top-K on each DML) gated by
//!   `pg_trickle.ivm_topk_max_limit`.

use crate::api::quote_identifier;
use crate::error::PgTrickleError;
use pgrx::prelude::*;

// ── Lock Mode Analysis ─────────────────────────────────────────────────

/// The type of lock acquired by BEFORE triggers on the stream table.
///
/// Determines the concurrency strategy for IMMEDIATE mode:
/// - `Exclusive` — advisory lock prevents all concurrent IVM updates.
///   Required for queries with aggregates, DISTINCT, or multi-table joins
///   where concurrent modifications could produce incorrect results.
/// - `RowExclusive` — lighter lock allowing concurrent inserts to proceed
///   in parallel when safe. Suitable for simple single-table SELECT queries
///   without aggregates or DISTINCT, where each row_id is independent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmLockMode {
    /// ExclusiveLock equivalent — serializes all IVM updates.
    Exclusive,
    /// RowExclusiveLock equivalent — allows concurrent non-conflicting inserts.
    RowExclusive,
}

impl IvmLockMode {
    /// Analyze a defining query to determine the appropriate lock mode.
    ///
    /// Uses `RowExclusive` only when the query is a simple single-table
    /// projection/filter without aggregates or DISTINCT. All other queries
    /// use `Exclusive` to prevent incorrect delta computation from
    /// concurrent modifications.
    pub fn for_query(defining_query: &str) -> Self {
        // Try to parse the defining query. If parsing fails, default to Exclusive.
        let result = match crate::dvm::parse_defining_query(defining_query) {
            Ok(tree) => tree,
            Err(_) => {
                // PERF-3 (v0.31.0): Count parse failures that force Exclusive lock mode.
                crate::shmem::increment_ivm_lock_parse_errors();
                return IvmLockMode::Exclusive;
            }
        };

        Self::for_tree(&result)
    }

    /// Determine the lock mode from an already validated operator tree.
    pub fn for_tree(tree: &crate::dvm::parser::OpTree) -> Self {
        if Self::is_simple_scan_chain(tree) {
            IvmLockMode::RowExclusive
        } else {
            IvmLockMode::Exclusive
        }
    }

    /// Check if an OpTree is a simple scan chain:
    /// Scan → optional Filter → optional Project
    /// (no joins, no aggregates, no distinct, no subqueries, etc.)
    fn is_simple_scan_chain(tree: &crate::dvm::parser::OpTree) -> bool {
        use crate::dvm::parser::OpTree;
        match tree {
            OpTree::Scan { .. } => true,
            OpTree::Filter { child, .. } | OpTree::Project { child, .. } => {
                Self::is_simple_scan_chain(child)
            }
            _ => false,
        }
    }
}

// ── Delta SQL Template Cache ───────────────────────────────────────────

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

/// Cache key for IVM delta templates: (pgt_id, source_oid, has_new, has_old).
///
/// The delta SQL varies by which transition tables are present:
/// - INSERT: has_new=true, has_old=false
/// - UPDATE: has_new=true, has_old=true
/// - DELETE: has_new=false, has_old=true
///
#[derive(Hash, PartialEq, Eq, Clone)]
struct IvmCacheKey {
    pgt_id: i64,
    source_oid: u32,
    has_new: bool,
    has_old: bool,
}

/// A transition scan emits I for NEW and D for OLD. Filters and projections
/// preserve that action. No such inference is safe across joins or aggregates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IvmActions {
    Both,
    Insert,
    Delete,
}

impl IvmActions {
    fn for_tree(tree: &crate::dvm::parser::OpTree, has_new: bool, has_old: bool) -> Self {
        use crate::dvm::parser::OpTree;
        match tree {
            OpTree::Project { child, .. } | OpTree::Filter { child, .. } => {
                Self::for_tree(child, has_new, has_old)
            }
            OpTree::Scan { pk_columns, .. } if !pk_columns.is_empty() => match (has_new, has_old) {
                (true, false) => Self::Insert,
                (false, true) => Self::Delete,
                _ => Self::Both,
            },
            _ => Self::Both,
        }
    }

    /// Even a zero-row statement can fire statement triggers or rewrite rules.
    /// Check live metadata under the same relation lock as the target DML.
    fn for_target(
        self,
        st: &crate::catalog::StreamTableMeta,
        target: &str,
    ) -> Result<Self, PgTrickleError> {
        if self == Self::Both || st.has_keyless_source || st.st_partition_key.is_some() {
            return Ok(Self::Both);
        }
        let lock = format!("LOCK TABLE {target} IN ROW EXCLUSIVE MODE");
        Spi::run(&lock)
            .map_err(|e| PgTrickleError::SpiError(format!("Locking IVM target: {e}")))?;
        // tgtype masks: ROW = 1, INSERT | DELETE | UPDATE = 4 | 8 | 16.
        // INSERT ON CONFLICT can fire UPDATE statement triggers too.
        let unobservable = Spi::get_one_with_args::<bool>(
            "SELECT c.relkind = 'r' AND NOT c.relhassubclass AND NOT c.relispartition \
                    AND NOT c.relhasrules AND NOT c.relrowsecurity \
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t \
                                    WHERE t.tgrelid = c.oid AND (t.tgtype & 1) = 0 \
                                      AND (t.tgtype & 28) <> 0) \
             FROM pg_catalog.pg_class c WHERE c.oid = $1",
            &[st.pgt_relid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(format!("Checking IVM target: {e}")))?;
        Ok(if unobservable == Some(true) {
            self
        } else {
            Self::Both
        })
    }
}

/// Cached IVM delta template — stores the pre-computed delta SQL,
/// output columns, and the hash of the defining query for invalidation.
#[derive(Clone)]
struct CachedIvmDelta {
    /// Hash of the defining query and search_path — for staleness detection.
    defining_query_hash: u64,
    /// Pre-computed delta SQL (references transition temp tables).
    delta_sql: String,
    /// User-facing column names from the delta result.
    user_columns: Vec<String>,
    /// Whether the delta emits at most one row per row identity.
    is_deduplicated: bool,
    actions: IvmActions,
    /// Sorted built-in equality type OIDs observed when building this entry,
    /// if the plan's safety depends on visible `pg_catalog` equality operators.
    builtin_equality_types: Option<Vec<u32>>,
    /// STAB-2 (v0.30.0): Insertion order counter for clock-style eviction.
    last_used: u64,
}

fn hash_str(s: &str) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    s.hash(&mut hasher);
    hasher.finish()
}

thread_local! {
    /// Per-session cache of IVM delta SQL templates.
    /// Keyed by (pgt_id, source_oid, has_new, has_old).
    /// Invalidated when the defining query hash changes or the
    /// shared cache generation counter advances.
    static IVM_DELTA_CACHE: RefCell<HashMap<IvmCacheKey, CachedIvmDelta>> =
        RefCell::new(HashMap::new());

    /// Local snapshot of the shared cache generation counter.
    static LOCAL_IVM_CACHE_GEN: Cell<u64> = const { Cell::new(0) };

    /// STAB-2 (v0.30.0): Monotone insertion counter for clock-style eviction.
    static IVM_CACHE_CLOCK: Cell<u64> = const { Cell::new(0) };

    /// STAB-6 (v0.30.0): Whether the subxact-abort callback has been registered
    /// for this session.  Reset to false only on new session init (never in practice
    /// since thread-locals persist for the session lifetime).
    static IVM_ABORT_CALLBACK_REGISTERED: Cell<bool> = const { Cell::new(false) };
}

/// STAB-6 (v0.30.0): Register a subxact-abort callback that clears IVM_DELTA_CACHE
/// on subxact abort.  Idempotent: uses a thread-local guard to register only once
/// per session.
fn ensure_ivm_abort_callback_registered() {
    IVM_ABORT_CALLBACK_REGISTERED.with(|registered| {
        if registered.get() {
            return;
        }
        // SAFETY: register_subxact_callback is safe to call from a PG function context.
        let _receipt = pgrx::register_subxact_callback(
            pgrx::PgSubXactCallbackEvent::AbortSub,
            |_subid, _parent_subid| {
                // Clear the IVM delta cache on any subxact abort.
                // This ensures stale entries from a failed apply are not reused.
                IVM_DELTA_CACHE.with(|cache| cache.borrow_mut().clear());
                pgrx::debug1!("[pg_trickle] STAB-6: IVM_DELTA_CACHE cleared on subxact abort");
            },
        );
        // Intentionally leak the receipt — we want the callback to live forever.
        std::mem::forget(_receipt);
        registered.set(true);
    });
}

/// Invalidate all cached IVM delta templates for a given pgt_id.
pub fn invalidate_ivm_delta_cache(pgt_id: i64) {
    IVM_DELTA_CACHE.with(|cache| {
        cache.borrow_mut().retain(|k, _| k.pgt_id != pgt_id);
    });
}

// ── IVM trigger / function naming ────────────────────────────────────────

/// Function-name pattern identifying pg_trickle's IVM maintenance triggers.
pub(crate) const IVM_TRIGGER_FUNCTION_PATTERN: &str =
    r"^(pgt_ivm_before|pgt_ivm_after_(ins|upd|del|trunc))_fn_[0-9]+_[0-9]+$";

/// All trigger and function names used by IVM for a single
/// (pgt_id, source_oid) pair.
///
/// Extracted as a pure struct so naming is unit-testable and consistent
/// between `setup_ivm_triggers` and `cleanup_ivm_triggers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IvmTriggerNames {
    // BEFORE triggers (statement-level)
    pub before_insert: String,
    pub before_update: String,
    pub before_delete: String,
    pub before_trunc: String,

    // AFTER triggers (statement-level, with transition tables)
    pub after_ins: String,
    pub after_upd: String,
    pub after_del: String,
    pub after_trunc: String,

    // Trigger functions (PL/pgSQL)
    pub before_fn: String,
    pub after_ins_fn: String,
    pub after_upd_fn: String,
    pub after_del_fn: String,
    pub after_trunc_fn: String,
}

impl IvmTriggerNames {
    /// Generate all names for a given stream table / source table pair.
    pub fn new(pgt_id: i64, source_oid_u32: u32) -> Self {
        Self {
            before_insert: format!("pgt_ivm_before_insert_{pgt_id}"),
            before_update: format!("pgt_ivm_before_update_{pgt_id}"),
            before_delete: format!("pgt_ivm_before_delete_{pgt_id}"),
            before_trunc: format!("pgt_ivm_before_trunc_{pgt_id}"),

            after_ins: format!("pgt_ivm_after_ins_{pgt_id}"),
            after_upd: format!("pgt_ivm_after_upd_{pgt_id}"),
            after_del: format!("pgt_ivm_after_del_{pgt_id}"),
            after_trunc: format!("pgt_ivm_after_trunc_{pgt_id}"),

            before_fn: format!("pgtrickle.pgt_ivm_before_fn_{pgt_id}_{source_oid_u32}"),
            after_ins_fn: format!("pgtrickle.pgt_ivm_after_ins_fn_{pgt_id}_{source_oid_u32}"),
            after_upd_fn: format!("pgtrickle.pgt_ivm_after_upd_fn_{pgt_id}_{source_oid_u32}"),
            after_del_fn: format!("pgtrickle.pgt_ivm_after_del_fn_{pgt_id}_{source_oid_u32}"),
            after_trunc_fn: format!("pgtrickle.pgt_ivm_after_trunc_fn_{pgt_id}_{source_oid_u32}"),
        }
    }

    /// All trigger names (for DROP TRIGGER).
    pub fn all_triggers(&self) -> [&str; 8] {
        [
            &self.before_insert,
            &self.before_update,
            &self.before_delete,
            &self.before_trunc,
            &self.after_ins,
            &self.after_upd,
            &self.after_del,
            &self.after_trunc,
        ]
    }

    /// All function names (for DROP FUNCTION).
    pub fn all_functions(&self) -> [&str; 5] {
        [
            &self.before_fn,
            &self.after_ins_fn,
            &self.after_upd_fn,
            &self.after_del_fn,
            &self.after_trunc_fn,
        ]
    }
}

/// Check that every trigger needed for synchronous maintenance can fire.
pub fn ivm_triggers_ready(source_oid: pg_sys::Oid, pgt_id: i64) -> Result<bool, PgTrickleError> {
    let names = IvmTriggerNames::new(pgt_id, source_oid.to_u32());
    for name in names.all_triggers() {
        let ready = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger \
             WHERE tgrelid = $1 AND tgname = $2 \
               AND NOT tgisinternal AND tgenabled IN ('O', 'A'))",
            &[source_oid.into(), name.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);
        if !ready {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether a dependency relation can host synchronous IVM triggers.
pub fn is_ivm_trigger_source(source_type: &str) -> bool {
    matches!(source_type, "TABLE" | "STREAM_TABLE")
}

/// Install IVM triggers on a source table for an IMMEDIATE-mode stream table.
///
/// Creates statement-level BEFORE and AFTER triggers for INSERT, UPDATE,
/// DELETE, and TRUNCATE operations. The AFTER triggers use `REFERENCING`
/// clauses to capture transition tables.
///
/// # Arguments
///
/// * `source_oid` — OID of the base table to install triggers on.
/// * `pgt_id` — The stream table's `pgt_id` (catalog primary key).
/// * `st_relid` — OID of the stream table (for locking).
/// * `lock_mode` — The lock mode to use for BEFORE triggers.
pub fn setup_ivm_triggers(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
    st_relid: pg_sys::Oid,
    lock_mode: IvmLockMode,
) -> Result<(), PgTrickleError> {
    if crate::cdc::is_timescaledb_hypertable_or_chunk(source_oid)? {
        let source_name = crate::cdc::format_relation_name(source_oid);
        return Err(crate::cdc::immediate_hypertable_rejection_error(
            &source_name,
        ));
    }

    let oid_u32 = source_oid.to_u32();
    let st_oid_u32 = st_relid.to_u32();
    let names = IvmTriggerNames::new(pgt_id, oid_u32);
    // Resolve the fully-qualified source table name.
    let source_table =
        Spi::get_one_with_args::<String>("SELECT $1::oid::regclass::text", &[source_oid.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::NotFound(format!("Table with OID {} not found", oid_u32))
            })?;

    // ── BEFORE triggers (statement-level) ────────────────────────────
    let lock_body = match lock_mode {
        IvmLockMode::Exclusive => format!("PERFORM pg_advisory_xact_lock({st_oid_u32}::BIGINT);"),
        IvmLockMode::RowExclusive => {
            format!("PERFORM pg_try_advisory_xact_lock({st_oid_u32}::BIGINT);")
        }
    };

    let before_fn = &names.before_fn;
    // R4: IVM trigger functions are SECURITY DEFINER for private bookkeeping.
    // Definition-derived delta SQL switches to the stream owner before it is
    // evaluated. SET search_path prevents search_path hijacking.
    // A45-1: BEFORE trigger has restricted search_path (no `public`) because
    // its body only acquires an advisory lock — it never executes user SQL.
    // AFTER trigger functions include `public` in their search_path so that
    // the user's delta SQL can resolve unqualified source table references.
    // The AFTER trigger body only calls schema-qualified `pgtrickle.*` functions,
    // so adding `public` to the header does not introduce shadowing risk for
    // extension internals.
    let create_fn_sql = format!(
        "CREATE OR REPLACE FUNCTION {before_fn}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp
         AS $$
         BEGIN
             -- Lock stream table for IVM ({lock_mode:?} mode).
             {lock_body}
             RETURN NULL;
         END;
         $$"
    );
    Spi::run(&create_fn_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM BEFORE trigger function: {}",
            e
        ))
    })?;

    for (op, trigger_name) in [
        ("INSERT", &names.before_insert),
        ("UPDATE", &names.before_update),
        ("DELETE", &names.before_delete),
    ] {
        let create_trigger_sql = format!(
            "CREATE TRIGGER {trigger_name}
             BEFORE {op} ON {source_table}
             FOR EACH STATEMENT
             EXECUTE FUNCTION {before_fn}()"
        );
        Spi::run(&create_trigger_sql).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "Failed to create IVM BEFORE trigger on {}: {}",
                source_table, e
            ))
        })?;
    }

    // ── BEFORE TRUNCATE trigger ──────────────────────────────────────
    let create_trunc_before_sql = format!(
        "CREATE TRIGGER {trunc_trig}
         BEFORE TRUNCATE ON {source_table}
         FOR EACH STATEMENT
         EXECUTE FUNCTION {before_fn}()",
        trunc_trig = names.before_trunc,
    );
    Spi::run(&create_trunc_before_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM BEFORE TRUNCATE trigger on {}: {}",
            source_table, e
        ))
    })?;

    // ── AFTER triggers (statement-level, with transition tables) ─────

    // AFTER INSERT: only NEW table
    let create_after_ins_fn = format!(
        "CREATE OR REPLACE FUNCTION {fn}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, public, pg_catalog, pg_temp -- nosemgrep: security-definer-after-trigger-includes-public-for-user-delta-sql
         AS $$
         BEGIN
             CREATE TEMP TABLE __pgt_newtable_{oid_u32} ON COMMIT DROP AS
                 SELECT * FROM __pgt_newtable;
             PERFORM pgtrickle.pgt_ivm_apply_delta({pgt_id}, {oid_u32}, true, false);
             DROP TABLE IF EXISTS __pgt_newtable_{oid_u32};
             RETURN NULL;
         END;
         $$",
        fn = names.after_ins_fn,
    );
    Spi::run(&create_after_ins_fn).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create IVM AFTER INSERT function: {}", e))
    })?;

    let create_after_ins_trigger = format!(
        "CREATE TRIGGER {trig}
         AFTER INSERT ON {source_table}
         REFERENCING NEW TABLE AS __pgt_newtable
         FOR EACH STATEMENT
         EXECUTE FUNCTION {fn}()",
        trig = names.after_ins,
        fn = names.after_ins_fn,
    );
    Spi::run(&create_after_ins_trigger).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM AFTER INSERT trigger on {}: {}",
            source_table, e
        ))
    })?;

    // AFTER UPDATE: both OLD and NEW tables
    let create_after_upd_fn = format!(
        "CREATE OR REPLACE FUNCTION {fn}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, public, pg_catalog, pg_temp -- nosemgrep: security-definer-after-trigger-includes-public-for-user-delta-sql
         AS $$
         BEGIN
             CREATE TEMP TABLE __pgt_newtable_{oid_u32} ON COMMIT DROP AS
                 SELECT * FROM __pgt_newtable;
             CREATE TEMP TABLE __pgt_oldtable_{oid_u32} ON COMMIT DROP AS
                 SELECT * FROM __pgt_oldtable;
             PERFORM pgtrickle.pgt_ivm_apply_delta({pgt_id}, {oid_u32}, true, true);
             DROP TABLE IF EXISTS __pgt_newtable_{oid_u32};
             DROP TABLE IF EXISTS __pgt_oldtable_{oid_u32};
             RETURN NULL;
         END;
         $$",
        fn = names.after_upd_fn,
    );
    Spi::run(&create_after_upd_fn).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create IVM AFTER UPDATE function: {}", e))
    })?;

    let create_after_upd_trigger = format!(
        "CREATE TRIGGER {trig}
         AFTER UPDATE ON {source_table}
         REFERENCING OLD TABLE AS __pgt_oldtable NEW TABLE AS __pgt_newtable
         FOR EACH STATEMENT
         EXECUTE FUNCTION {fn}()",
        trig = names.after_upd,
        fn = names.after_upd_fn,
    );
    Spi::run(&create_after_upd_trigger).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM AFTER UPDATE trigger on {}: {}",
            source_table, e
        ))
    })?;

    // AFTER DELETE: only OLD table
    let create_after_del_fn = format!(
        "CREATE OR REPLACE FUNCTION {fn}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, public, pg_catalog, pg_temp -- nosemgrep: security-definer-after-trigger-includes-public-for-user-delta-sql
         AS $$
         BEGIN
             CREATE TEMP TABLE __pgt_oldtable_{oid_u32} ON COMMIT DROP AS
                 SELECT * FROM __pgt_oldtable;
             PERFORM pgtrickle.pgt_ivm_apply_delta({pgt_id}, {oid_u32}, false, true);
             DROP TABLE IF EXISTS __pgt_oldtable_{oid_u32};
             RETURN NULL;
         END;
         $$",
        fn = names.after_del_fn,
    );
    Spi::run(&create_after_del_fn).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create IVM AFTER DELETE function: {}", e))
    })?;

    let create_after_del_trigger = format!(
        "CREATE TRIGGER {trig}
         AFTER DELETE ON {source_table}
         REFERENCING OLD TABLE AS __pgt_oldtable
         FOR EACH STATEMENT
         EXECUTE FUNCTION {fn}()",
        trig = names.after_del,
        fn = names.after_del_fn,
    );
    Spi::run(&create_after_del_trigger).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM AFTER DELETE trigger on {}: {}",
            source_table, e
        ))
    })?;

    // AFTER TRUNCATE: no transition tables, full refresh
    let create_after_trunc_fn = format!(
        "CREATE OR REPLACE FUNCTION {fn}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, public, pg_catalog, pg_temp -- nosemgrep: security-definer-after-trigger-includes-public-for-user-delta-sql
         AS $$
         BEGIN
             PERFORM pgtrickle.pgt_ivm_handle_truncate({pgt_id});
             RETURN NULL;
         END;
         $$",
        fn = names.after_trunc_fn,
    );
    Spi::run(&create_after_trunc_fn).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM AFTER TRUNCATE function: {}",
            e
        ))
    })?;

    let create_after_trunc_trigger = format!(
        "CREATE TRIGGER {trig}
         AFTER TRUNCATE ON {source_table}
         FOR EACH STATEMENT
         EXECUTE FUNCTION {fn}()",
        trig = names.after_trunc,
        fn = names.after_trunc_fn,
    );
    Spi::run(&create_after_trunc_trigger).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create IVM AFTER TRUNCATE trigger on {}: {}",
            source_table, e
        ))
    })?;

    pgrx::log!(
        "[pg_trickle] Installed IVM triggers on {} for ST pgt_id={}",
        source_table,
        pgt_id,
    );

    Ok(())
}

/// Remove IVM triggers from a source table for a specific stream table.
///
/// Drops all BEFORE/AFTER triggers and their PL/pgSQL functions that were
/// created by `setup_ivm_triggers`.
pub fn cleanup_ivm_triggers(source_relid: pg_sys::Oid, pgt_id: i64) -> Result<(), PgTrickleError> {
    let oid_u32 = source_relid.to_u32();
    let names = IvmTriggerNames::new(pgt_id, oid_u32);

    // Get the source table name for trigger drop.
    let source_table =
        Spi::get_one_with_args::<String>("SELECT $1::oid::regclass::text", &[source_relid.into()])
            .unwrap_or(None);

    if let Some(ref table) = source_table {
        for trigger in &names.all_triggers() {
            let drop_sql = format!("DROP TRIGGER IF EXISTS {trigger} ON {table}");
            let _ = Spi::run(&drop_sql); // nosemgrep: rust.spi.run.dynamic-format — trigger identifiers come from catalog metadata.
        }
    }

    // Drop the trigger functions (CASCADE to be safe).
    for fn_name in &names.all_functions() {
        let drop_sql = format!("DROP FUNCTION IF EXISTS {fn_name}() CASCADE");
        let _ = Spi::run(&drop_sql); // nosemgrep: rust.spi.run.dynamic-format — function identifiers come from catalog metadata.
    }

    pgrx::log!(
        "[pg_trickle] Cleaned up IVM triggers for source OID {} (pgt_id={})",
        oid_u32,
        pgt_id,
    );

    Ok(())
}

/// EC-01b: cross-cycle phantom-row reconciliation for IMMEDIATE mode.
///
/// Mirrors `cleanup_cross_cycle_phantoms` in the DIFFERENTIAL refresh path.
/// In IMMEDIATE mode, statement-level AFTER triggers compute and apply a
/// delta in the same transaction as the base-table DML, but partial delta
/// application can still leave stale `__pgt_row_id` values in the stream
/// table when the defining query contains a join — for example, a
/// non-monotone `... = (SELECT MAX(...) ...)` predicate over a comma-joined
/// derived table where an UPDATE shifts the MAX but the previous winning
/// row is not part of the current delta.
///
/// Gating mirrors the DIFFERENTIAL path (join-bearing, keyed, non-partitioned)
/// to keep the cost localised to queries that actually need reconciliation.
/// When parsing fails we err on the side of safety and run the cleanup.
/// EC-01b: cross-cycle phantom-row reconciliation for IMMEDIATE mode.
///
/// Mirrors `cleanup_cross_cycle_phantoms` in the DIFFERENTIAL refresh path
/// but with a relaxed gate: in IMMEDIATE mode the trigger-based delta
/// engine can leave stale rows even for queries whose `__pgt_row_id` is
/// derived from `row_to_json(sub)` (because the join output omits one
/// side's PK — TPC-H q07 / q15 are the canonical cases). The full-query
/// reconciliation is still safe in that regime because the hash is
/// deterministic on row content: an ST row whose hash is absent from the
/// current full result is unambiguously stale.
///
/// Partitioned stream tables are excluded because the per-partition
/// reconciliation requires partition-key-aware orphan detection that the
/// shared cleanup helper does not yet implement.
fn run_immediate_phantom_cleanup(
    st: &crate::catalog::StreamTableMeta,
    st_qualified: &str,
) -> Result<i64, PgTrickleError> {
    let query_has_join = crate::dvm::query_has_join(&st.defining_query).unwrap_or(true);
    if !query_has_join || st.st_partition_key.is_some() {
        return Ok(0);
    }
    // Do NOT run the full-query reconciliation for recursive CTEs. The
    // ivm_recursive_max_depth guard intentionally limits how many rows
    // the delta engine materialises.  Running the full query here would
    // bypass the guard and insert the suppressed rows back.
    if crate::dvm::query_has_recursive_cte(&st.defining_query).unwrap_or(false) {
        return Ok(0);
    }

    let cleanup_result = crate::refresh::with_stream_owner(st, || {
        crate::refresh::phd1::cleanup_cross_cycle_phantoms(st, st_qualified, &st.defining_query)
    });
    crate::refresh::drop_owner_temp_table(st, &format!("__pgt_recon_{}", st.pgt_id));
    let phantom_cleanup_count = cleanup_result?;

    // Mark downstream ST consumers for reinit when phantom rows were
    // removed, mirroring the DIFFERENTIAL refresh behaviour so chained
    // stream tables stay consistent with the cleaned-up upstream state.
    if phantom_cleanup_count > 0 {
        for ds_id in crate::catalog::StDependency::get_downstream_pgt_ids(st.pgt_relid)? {
            crate::catalog::StreamTableMeta::mark_for_reinitialize(ds_id)?;
        }
    }

    Ok(phantom_cleanup_count)
}

fn apply_ivm_owner_delta(
    st: &crate::catalog::StreamTableMeta,
    delta_sql: &str,
    user_columns: &[String],
    delta_table: &str,
    is_deduplicated: bool,
    actions: IvmActions,
) -> Result<(i64, Option<i64>), PgTrickleError> {
    let st_qualified = format!(
        "\"{}\".\"{}\"",
        st.pgt_schema.replace('"', "\"\""),
        st.pgt_name.replace('"', "\"\""),
    );
    let capture_columns = if crate::refresh::has_downstream_st_consumers_checked(st.pgt_id)? {
        crate::refresh::get_st_user_columns(st)
    } else {
        Vec::new()
    };
    let capture_col_list = capture_columns
        .iter()
        .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let pre_table = if capture_columns.is_empty() {
        None
    } else {
        let basename = format!("__pgt_pre_{}", st.pgt_id);
        let empty_pre_select =
            format!("SELECT __pgt_row_id, {capture_col_list} FROM {st_qualified} WHERE false");
        crate::refresh::prepare_owner_temp_table(st, &basename, &empty_pre_select)?;
        Some(basename)
    };
    // delta_sql is definition-derived: parse/analyze it under the owner's
    // identity and stored search_path, not this privileged caller's.
    let delta_table_quoted = crate::refresh::with_stream_owner(st, || {
        crate::refresh::prepare_owner_temp_table(st, delta_table, delta_sql)
    })?;

    let result = crate::refresh::with_stream_owner(st, || {
        let stage_sql = format!("INSERT INTO {delta_table_quoted} {delta_sql}");
        let staged =
            Spi::connect_mut(|client| client.update(&stage_sql, None, &[]).map(|rows| rows.len())) // nosemgrep: rust.spi.query.dynamic-format — quoted pg_temp identifier and DVM-generated delta SQL, as in the original staging call.
                .map_err(|e| {
                    PgTrickleError::SpiError(format!("Failed to materialize IVM delta: {e}"))
                })?;
        let delta_count = i64::try_from(staged)
            .map_err(|_| PgTrickleError::InternalError("IVM delta count exceeds i64".into()))?;

        let mut operations = Some(0_i64);
        if delta_count > 0 {
            if let Some(basename) = &pre_table {
                let pre_table = format!("pg_temp.{}", quote_identifier(basename));
                let snapshot_sql = format!(
                    "INSERT INTO {pre_table} \
                     SELECT st.__pgt_row_id, {capture_col_list} FROM {st_qualified} st \
                     WHERE EXISTS (SELECT 1 FROM {delta_table_quoted} delta \
                       WHERE {})",
                    crate::refresh::build_row_id_match("st.__pgt_row_id", "delta.__pgt_row_id")
                );
                Spi::run(&snapshot_sql).map_err(|e| {
                    PgTrickleError::SpiError(format!("Failed to snapshot affected IVM rows: {e}"))
                })?;
            }

            let mut apply = |sql: String, action: &str| -> Result<(), PgTrickleError> {
                let affected = Spi::connect_mut(|client| {
                    client.update(&sql, None, &[]).map(|rows| rows.len())
                })
                .map_err(|e| PgTrickleError::SpiError(format!("IVM delta {action} failed: {e}")))?;
                operations = operations
                    .zip(i64::try_from(affected).ok())
                    .and_then(|(total, count)| total.checked_add(count));
                Ok(())
            };
            let actions = actions.for_target(st, &st_qualified)?;
            if actions != IvmActions::Insert {
                apply(
                    build_ivm_delete_sql(&st_qualified, delta_table, st.has_keyless_source),
                    "DELETE",
                )?;
            }
            if st.has_keyless_source && is_deduplicated {
                apply(
                    build_ivm_update_sql(&st_qualified, delta_table, user_columns),
                    "UPDATE",
                )?;
                apply(
                    build_ivm_insert_sql_no_conflict(&st_qualified, delta_table, user_columns),
                    "INSERT",
                )?;
            } else if actions != IvmActions::Delete {
                apply(
                    build_ivm_insert_sql(
                        &st_qualified,
                        delta_table,
                        user_columns,
                        st.has_keyless_source,
                    ),
                    "INSERT",
                )?;
            }
        }

        Ok((delta_count, operations))
    });
    let result = result.and_then(|(delta_count, operations)| {
        if delta_count > 0 && !capture_columns.is_empty() {
            crate::refresh::capture_incremental_diff_to_st_buffer(st, &capture_columns)?;
        }
        Ok((delta_count, operations))
    });
    if let Some(basename) = pre_table {
        crate::refresh::drop_owner_temp_table(st, &basename);
    }
    crate::refresh::drop_owner_temp_table(st, delta_table);
    result
}

fn prepare_ivm_owner_transition_tables(
    st: &crate::catalog::StreamTableMeta,
    source_oid: u32,
    has_new: bool,
    has_old: bool,
) -> Result<(), PgTrickleError> {
    let owner = quote_identifier(&crate::refresh::stream_owner_name(st)?);
    for (has_table, kind) in [(has_new, "new"), (has_old, "old")] {
        if !has_table {
            continue;
        }
        let name = format!("__pgt_{kind}table_{source_oid}");
        let table = format!("pg_temp.{}", quote_identifier(&name));
        let privileges = if kind == "new" {
            "SELECT, DELETE"
        } else {
            "SELECT"
        };
        Spi::run(&format!("GRANT {privileges} ON TABLE {table} TO {owner}")) // nosemgrep: rust.spi.run.dynamic-format — privilege token is fixed; table and owner are quoted identifiers.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    if has_new {
        let (source_table, hash_columns) =
            crate::refresh::source_visibility_key(pg_sys::Oid::from(source_oid))?;
        let source_hash = crate::refresh::codegen::build_content_hash_expr("s.", &hash_columns);
        let transition_hash = crate::refresh::codegen::build_content_hash_expr("n.", &hash_columns);
        let new_table = format!(
            "pg_temp.{}",
            quote_identifier(&format!("__pgt_newtable_{source_oid}"))
        );
        let filter_sql = format!(
            "DELETE FROM {new_table} n WHERE NOT EXISTS (\
               SELECT 1 FROM {source_table} s WHERE {source_hash} = {transition_hash}\
             )"
        );
        crate::refresh::with_stream_owner(st, || {
            Spi::run(&filter_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))
        })?;
        Spi::run(&format!("REVOKE DELETE ON TABLE {new_table} FROM {owner}")) // nosemgrep: rust.spi.run.dynamic-format — table and owner are quoted identifiers.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    Ok(())
}

fn drop_ivm_transition_copies(source_oid: u32, has_new: bool, has_old: bool) {
    for (has_table, kind) in [(has_new, "new"), (has_old, "old")] {
        if has_table {
            let table = quote_identifier(&format!("__pgt_{kind}table_{source_oid}"));
            let _ = Spi::run(&format!("DROP TABLE IF EXISTS pg_temp.{table}")); // nosemgrep: rust.spi.run.dynamic-format — table is derived from a numeric source OID.
        }
    }
}

/// SQL-callable function: apply IVM delta for a stream table.
///
/// Called from the PL/pgSQL AFTER trigger body after the transition tables
/// have been copied to temp tables (`__pgt_newtable_<oid>` /
/// `__pgt_oldtable_<oid>`).
///
/// This function:
/// 1. Loads the stream table metadata from the catalog.
/// 2. Generates (or retrieves from cache) the delta SQL using the DVM engine.
/// 3. Applies the delta (DELETE + INSERT ON CONFLICT) to the stream table.
///
/// Delta SQL templates are cached per (pgt_id, source_oid, has_new, has_old)
/// to avoid re-parsing the defining query on every trigger invocation.
#[pg_extern(schema = "pgtrickle")]
fn pgt_ivm_apply_delta(
    pgt_id: i64,
    source_oid: i32,
    has_new: bool,
    has_old: bool,
) -> Result<(), PgTrickleError> {
    use crate::catalog::StreamTableMeta;

    // STAB-6 (v0.30.0): Register a per-session subxact-abort callback (once) so
    // that if this trigger function fails mid-statement, the thread-local
    // IVM_DELTA_CACHE is cleared.  Without this, a stale entry can survive
    // a failed apply and be reused in the next statement.
    ensure_ivm_abort_callback_registered();

    // EC-25/EC-26: Set the internal_refresh flag so DML guard triggers
    // allow the IVM delta application to modify the storage table.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let source_oid_u32 = source_oid as u32;

    // Load stream table metadata.
    let st = StreamTableMeta::get_by_id(pgt_id)?.ok_or_else(|| {
        PgTrickleError::NotFound(format!("Stream table with pgt_id={pgt_id} not found"))
    })?;
    // RLS-3: fail closed if row-level security was enabled on the
    // triggering source after this ST was created (admission only checks
    // at CREATE/ALTER time). The transition tables IMMEDIATE mode uses
    // only capture NEW-row visibility, not whether an OLD row image was
    // ever visible to the stream owner, so applying this delta could
    // silently produce a wrong result — refuse instead.
    if let Some(rls_source) = crate::cdc::first_rls_enabled_source(&[source_oid_u32])? {
        return Err(PgTrickleError::UnsupportedOperator(format!(
            "IMMEDIATE-mode stream table {}.{} cannot apply this change: source \"{}\" \
             now has row-level security enabled. Switch the stream table to 'FULL' or \
             'DIFFERENTIAL' mode, or disable row-level security on the source.",
            st.pgt_schema, st.pgt_name, rls_source,
        )));
    }
    if matches!(
        st.status,
        crate::dag::StStatus::Suspended | crate::dag::StStatus::Error
    ) {
        return Ok(());
    }
    ensure_active_immediate_not_hypertable(&st, Some(pg_sys::Oid::from(source_oid_u32)))?;

    // ── Task 5.2: TopK micro-refresh in IMMEDIATE mode ──────────────
    // Instead of delta computation, recompute the top-K rows and diff
    // against the current stream table contents.
    if st.topk_limit.is_some() {
        return apply_topk_micro_refresh(&st);
    }

    prepare_ivm_owner_transition_tables(&st, source_oid_u32, has_new, has_old)?;

    // Try to get cached delta SQL template.
    let (delta_sql, user_columns, is_deduplicated, actions) =
        get_or_compute_ivm_delta(pgt_id, source_oid_u32, has_new, has_old, &st)?;

    let st_qualified = format!(
        "\"{}\".\"{}\"",
        st.pgt_schema.replace('"', "\"\""),
        st.pgt_name.replace('"', "\"\""),
    );

    let delta_table = format!("__pgt_delta_{pgt_id}");
    let (delta_count, operations) = apply_ivm_owner_delta(
        &st,
        &delta_sql,
        &user_columns,
        &delta_table,
        is_deduplicated,
        actions,
    )?;

    // EC-01b: reconcile cross-cycle phantom rows in IMMEDIATE mode.
    // Mirrors the post-DML cleanup in `execute_differential_refresh`.
    // Run unconditionally — even when this trigger invocation produced an
    // empty delta, a prior invocation in the same statement (or a prior
    // statement) may have left orphans for non-monotone predicates.
    let phantom_cleanup_count = run_immediate_phantom_cleanup(&st, &st_qualified)?;

    // Update data_timestamp so downstream stream tables that compare
    // upstream timestamps (ST-on-ST) detect the change.
    if delta_count > 0 || phantom_cleanup_count > 0 {
        let now = Spi::get_one::<pgrx::datum::TimestampWithTimeZone>("SELECT now()")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("now() returned NULL".into()))?;
        let operations = if st.st_partition_key.is_some()
            || !matches!(crate::cdc::has_user_triggers(st.pgt_relid), Ok(false))
        {
            None
        } else {
            operations.and_then(|count| count.checked_add(phantom_cleanup_count))
        };
        StreamTableMeta::update_after_refresh(pgt_id, now, operations)?;
    }

    pgrx::debug1!(
        "[pg_trickle] IVM delta applied for pgt_id={}, source_oid={}, delta_rows={}",
        pgt_id,
        source_oid_u32,
        delta_count,
    );

    Ok(())
}

fn ensure_active_immediate_not_hypertable(
    st: &crate::catalog::StreamTableMeta,
    source_oid: Option<pg_sys::Oid>,
) -> Result<(), PgTrickleError> {
    let ht_source = if let Some(oid) = source_oid
        && crate::cdc::is_timescaledb_hypertable_or_chunk(oid)?
    {
        Some(crate::cdc::format_relation_name(oid))
    } else {
        crate::cdc::first_timescaledb_hypertable_for_st(st.pgt_id)?
    };
    if let Some(source_name) = ht_source {
        return Err(PgTrickleError::InvalidArgument(format!(
            "IMMEDIATE-mode stream table {}.{} cannot apply this change: source \"{}\" \
             is now a TimescaleDB hypertable. Switch refresh_mode to 'DIFFERENTIAL', \
             'FULL', or 'AUTO' using pgtrickle.alter_stream_table('{}.{}', refresh_mode => 'DIFFERENTIAL')",
            st.pgt_schema, st.pgt_name, source_name, st.pgt_schema, st.pgt_name,
        )));
    }
    Ok(())
}

/// Compatibility entry point for trigger functions created with ENR mode.
///
/// PostgreSQL does not expose a PL/pgSQL trigger's transition relations to
/// nested SPI calls in Rust. Existing ENR-backed trigger functions therefore
/// fall back to a protected full refresh; newly created functions use the
/// temp-table delta path directly.
#[pg_extern(schema = "pgtrickle")]
fn pgt_ivm_apply_delta_enr(
    pgt_id: i64,
    source_oid: i32,
    has_new: bool,
    has_old: bool,
) -> Result<(), PgTrickleError> {
    use crate::catalog::StreamTableMeta;

    ensure_ivm_abort_callback_registered();
    let source_oid_u32 = source_oid as u32;
    let st = StreamTableMeta::get_by_id(pgt_id)?.ok_or_else(|| {
        PgTrickleError::NotFound(format!("Stream table with pgt_id={pgt_id} not found"))
    })?;
    // RLS-3: see pgt_ivm_apply_delta — fail closed rather than silently
    // mis-apply a delta once RLS is enabled on the triggering source.
    if let Some(rls_source) = crate::cdc::first_rls_enabled_source(&[source_oid_u32])? {
        return Err(PgTrickleError::UnsupportedOperator(format!(
            "IMMEDIATE-mode stream table {}.{} cannot apply this change: source \"{}\" \
             now has row-level security enabled. Switch the stream table to 'FULL' or \
             'DIFFERENTIAL' mode, or disable row-level security on the source.",
            st.pgt_schema, st.pgt_name, rls_source,
        )));
    }
    if matches!(
        st.status,
        crate::dag::StStatus::Suspended | crate::dag::StStatus::Error
    ) {
        return Ok(());
    }
    ensure_active_immediate_not_hypertable(&st, Some(pg_sys::Oid::from(source_oid_u32)))?;
    let _ = (has_new, has_old);
    let deps = crate::catalog::StDependency::get_for_st(pgt_id)?;
    let source_oids = deps
        .iter()
        .filter(|dep| is_ivm_trigger_source(&dep.source_type) || dep.source_type == "FOREIGN_TABLE")
        .map(|dep| dep.source_relid)
        .collect::<Vec<_>>();
    crate::api::refresh_ops::execute_manual_full_refresh_without_source_locks(
        &st,
        &st.pgt_schema,
        &st.pgt_name,
        &source_oids,
    )?;
    Ok(())
}

/// Task 5.2: TopK micro-refresh for IMMEDIATE mode.
///
/// Instead of delta-based incremental maintenance, recompute the top-K rows
/// using the full defining query (with ORDER BY + LIMIT) and diff against
/// the current stream table contents. This is a "micro-full-refresh" scoped
/// to K rows — fast enough for inline trigger execution when K is small.
fn apply_topk_micro_refresh(st: &crate::catalog::StreamTableMeta) -> Result<(), PgTrickleError> {
    let st_qualified = format!(
        "\"{}\".\"{}\"",
        st.pgt_schema.replace('"', "\"\""),
        st.pgt_name.replace('"', "\"\""),
    );

    let columns = crate::refresh::with_stream_owner(st, || {
        crate::api::helpers::validate_stored_aggregate_admission(st)?;
        crate::dvm::get_defining_query_columns(&st.defining_query)
    })?;
    let capture_columns = if crate::refresh::has_downstream_st_consumers_checked(st.pgt_id)? {
        crate::refresh::get_st_user_columns(st)
    } else {
        Vec::new()
    };
    if !capture_columns.is_empty() {
        let col_list = capture_columns
            .iter()
            .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        let pre_select = format!("SELECT __pgt_row_id, {col_list} FROM {st_qualified}");
        crate::refresh::prepare_owner_temp_table(
            st,
            &format!("__pgt_pre_{}", st.pgt_id),
            &pre_select,
        )?;
        crate::refresh::with_stream_owner(st, || {
            Spi::run(&format!(
                "INSERT INTO pg_temp.{} {pre_select}",
                quote_identifier(&format!("__pgt_pre_{}", st.pgt_id)),
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        })?;
    }

    // Materialize the new top-K into a temp table.
    let new_topk_basename = format!("__pgt_ivm_topk_{}", st.pgt_id);
    let topk_select = crate::refresh::with_stream_owner(st, || {
        Ok(crate::dvm::direct_full_refresh_insert_body(
            &st.defining_query,
            st.materialization_query(),
        ))
    })?;
    // topk_select is definition-derived: parse/analyze it under the owner's
    // identity and stored search_path, not this privileged caller's.
    let new_topk = crate::refresh::with_stream_owner(st, || {
        crate::refresh::prepare_owner_temp_table(st, &new_topk_basename, &topk_select)
    })?;
    let result = crate::refresh::with_stream_owner(st, || {
        Spi::run(&format!("INSERT INTO {new_topk} {topk_select}")) // nosemgrep: rust.spi.run.dynamic-format — table is numeric-ID-derived and topk_select is validated defining SQL.
            .map_err(|e| {
                PgTrickleError::SpiError(format!("TopK micro-refresh materialize failed: {e}"))
            })?;

        // DELETE rows that left the top-K.
        let delete_sql = format!(
            "DELETE FROM {st_qualified} AS t \
         WHERE NOT EXISTS (\
             SELECT 1 FROM {new_topk} AS n \
             WHERE pgtrickle.row_probe_v1(n.__pgt_row_id) = pgtrickle.row_probe_v1(t.__pgt_row_id) \
               AND n.__pgt_row_id = t.__pgt_row_id\
         )"
        );
        Spi::run(&delete_sql).map_err(|e| {
            PgTrickleError::SpiError(format!("TopK micro-refresh DELETE failed: {e}"))
        })?;

        // Build column lists for INSERT.
        let col_list = columns
            .iter()
            .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        let n_col_list = columns
            .iter()
            .map(|c| format!("n.\"{}\"", c.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        // INSERT new rows that entered the top-K (or update changed rows).
        if st.has_keyless_source {
            let update_set = columns
                .iter()
                .map(|c| {
                    let q = format!("\"{}\"", c.replace('"', "\"\""));
                    format!("{q} = n.{q}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            let distinct = columns
                .iter()
                .map(|c| {
                    let q = format!("\"{}\"", c.replace('"', "\"\""));
                    format!("t.{q} IS DISTINCT FROM n.{q}")
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            let row_id_match =
                crate::refresh::codegen::build_row_id_match("t.__pgt_row_id", "n.__pgt_row_id");
            let update_sql = format!(
                "UPDATE {st_qualified} AS t SET {update_set} \
                 FROM {new_topk} AS n \
                 WHERE {row_id_match} AND ({distinct})"
            );
            Spi::run(&update_sql).map_err(|e| {
                PgTrickleError::SpiError(format!("TopK micro-refresh UPDATE failed: {e}"))
            })?;

            let insert_sql = format!(
                "INSERT INTO {st_qualified} (__pgt_row_id, {col_list}) \
                 SELECT n.__pgt_row_id, {n_col_list} \
                 FROM {new_topk} AS n \
                 WHERE NOT EXISTS (\
                     SELECT 1 FROM {st_qualified} AS t \
                     WHERE {row_id_match} \
                 )"
            );
            Spi::run(&insert_sql).map_err(|e| {
                PgTrickleError::SpiError(format!("TopK micro-refresh INSERT failed: {e}"))
            })?;
        } else {
            let update_set = columns
                .iter()
                .map(|c| {
                    let q = format!("\"{}\"", c.replace('"', "\"\""));
                    format!("{q} = EXCLUDED.{q}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            let insert_sql = format!(
                "INSERT INTO {st_qualified} (__pgt_row_id, {col_list}) \
                 SELECT n.__pgt_row_id, {n_col_list} \
                 FROM {new_topk} n \
                 ON CONFLICT (__pgt_row_id) DO UPDATE SET {update_set}"
            );
            Spi::run(&insert_sql).map_err(|e| {
                PgTrickleError::SpiError(format!("TopK micro-refresh INSERT failed: {e}"))
            })?;
        }

        Ok(())
    });
    let result = result.and_then(|()| {
        if !capture_columns.is_empty() {
            crate::refresh::capture_full_refresh_diff_to_st_buffer(st, &capture_columns)?;
        }
        Ok(())
    });
    crate::refresh::drop_owner_temp_table(st, &new_topk_basename);
    if !capture_columns.is_empty() {
        crate::refresh::drop_owner_temp_table(st, &format!("__pgt_pre_{}", st.pgt_id));
    }
    result?;

    crate::catalog::StreamTableMeta::advance_ann_refresh_epoch(st.pgt_id)?;
    pgrx::debug1!(
        "[pg_trickle] TopK micro-refresh applied for pgt_id={}",
        st.pgt_id,
    );

    Ok(())
}

/// Get or compute the IVM delta SQL for a given trigger invocation.
///
/// Uses a thread-local cache to avoid re-parsing and re-differentiating
/// the defining query on every trigger invocation. Cache entries are
/// keyed by (pgt_id, source_oid, has_new, has_old) and invalidated when the
/// defining query changes or the shared cache generation advances.
fn get_or_compute_ivm_delta(
    pgt_id: i64,
    source_oid: u32,
    has_new: bool,
    has_old: bool,
    st: &crate::catalog::StreamTableMeta,
) -> Result<(String, Vec<String>, bool, IvmActions), PgTrickleError> {
    use crate::dvm::diff::{DeltaSource, DiffContext, TransitionTableNames};
    use crate::dvm::parser::parse_defining_query_full;
    use crate::version::Frontier;

    let defining_query = &st.defining_query;
    let query_hash = hash_str(&format!(
        "storage-type-align-v1:ivm-endpoints-v1:sp={}:{defining_query}",
        st.defining_search_path
    ));

    let cache_key = IvmCacheKey {
        pgt_id,
        source_oid,
        has_new,
        has_old,
    };

    // Cross-session invalidation: flush if the shared generation counter
    // has advanced past our local snapshot, or when shared memory is unavailable.
    if !crate::shmem::is_shmem_available() {
        IVM_DELTA_CACHE.with(|cache| cache.borrow_mut().clear());
    } else {
        let shared_gen = crate::shmem::current_cache_generation();
        LOCAL_IVM_CACHE_GEN.with(|local| {
            if local.get() < shared_gen {
                IVM_DELTA_CACHE.with(|cache| cache.borrow_mut().clear());
                local.set(shared_gen);
            }
        });
    }

    // Check the thread-local cache.
    let cached = IVM_DELTA_CACHE.with(|cache| {
        let map = cache.borrow();
        map.get(&cache_key)
            .filter(|entry| entry.defining_query_hash == query_hash)
            .cloned()
    });

    if let Some(entry) = cached {
        let operator_visibility_unchanged = match &entry.builtin_equality_types {
            Some(cached_types) => {
                let mut current_types: Vec<u32> = crate::refresh::with_stream_owner(
                    st,
                    crate::dvm::resolve_builtin_equality_types,
                )?
                .into_iter()
                .collect();
                current_types.sort_unstable();
                &current_types == cached_types
            }
            None => true,
        };
        if operator_visibility_unchanged {
            return Ok((
                entry.delta_sql,
                entry.user_columns,
                entry.is_deduplicated,
                entry.actions,
            ));
        }
    }

    // Cache miss — parse, differentiate, and cache.
    let (result, defining_col_types, full_identity_expr) =
        crate::refresh::with_stream_owner(st, || {
            crate::api::helpers::validate_stored_aggregate_admission(st)?;
            let mut result = parse_defining_query_full(defining_query)?;
            crate::dvm::parser::enrich_vector_aggregates(defining_query, &mut result, false)?;
            let defining_col_types =
                crate::dvm::parser::analyzed_output_column_types(defining_query);
            let full_identity_expr =
                crate::dvm::row_id_expr_for_tree(defining_query, Some(&result.tree));
            Ok((result, defining_col_types, full_identity_expr))
        })
        .map_err(|e| {
            PgTrickleError::InternalError(format!("Failed to parse defining query for IVM: {e}"))
        })?;

    // Collect source OIDs across both main tree and CTE bodies before moving cte_registry.
    let mut source_oids: Vec<u32> = result.tree.source_oids();
    source_oids.extend(result.cte_registry.source_oids());
    source_oids.sort_unstable();
    source_oids.dedup();

    // Build transition table names for the copied trigger transition rows.
    let mut tables = HashMap::new();
    tables.insert(
        source_oid,
        TransitionTableNames {
            new_name: if has_new {
                Some(format!("__pgt_newtable_{source_oid}"))
            } else {
                None
            },
            old_name: if has_old {
                Some(format!("__pgt_oldtable_{source_oid}"))
            } else {
                None
            },
        },
    );

    // Create a DiffContext with transition table source.
    let dummy_frontier = Frontier::default();
    let st_user_cols = result.tree.output_columns();
    let has_pgt_count = result.tree.needs_pgt_count();
    let mut ctx = DiffContext::new(dummy_frontier.clone(), dummy_frontier)
        .with_delta_source(DeltaSource::TransitionTable { tables })
        .with_pgt_name(&st.pgt_schema, &st.pgt_name)
        .with_cte_registry(result.cte_registry.clone())
        .with_defining_query(defining_query);
    ctx.st_user_columns = Some(st_user_cols);
    ctx.st_full_row_identity_expr = Some(full_identity_expr);
    ctx.st_has_pgt_count = has_pgt_count;

    let used_builtin_equality = crate::dvm::initialize_join_safety_metadata(
        &mut ctx,
        &result,
        &source_oids,
        Some(st),
        None,
    )?;
    let cached_builtin_equality_types =
        used_builtin_equality.then(|| ctx.builtin_equality_types_sorted());

    // Differentiate the operator tree and align output columns/types to storage.
    let mut diff_result = ctx.diff_node(&result.tree)?;
    if let Some(actual_st_cols) =
        crate::dvm::resolve_actual_st_output_columns(&st.pgt_schema, &st.pgt_name, Some(st))
    {
        diff_result = crate::dvm::align_diff_result_with_columns(
            &mut ctx,
            diff_result,
            &actual_st_cols,
            &defining_col_types,
        );
    }
    let delta_sql = ctx.build_with_query(&diff_result.cte_name);
    let user_columns = diff_result.columns;
    let is_deduplicated = diff_result.is_deduplicated;
    let actions = IvmActions::for_tree(&result.tree, has_new, has_old);

    // Store in cache.
    // STAB-2 (v0.30.0): Clock-style eviction respecting `template_cache_max_entries`.
    IVM_DELTA_CACHE.with(|cache| {
        let max_entries = crate::config::pg_trickle_template_cache_max_entries();
        let clock = IVM_CACHE_CLOCK.with(|c| {
            let v = c.get().wrapping_add(1);
            c.set(v);
            v
        });
        let mut map = cache.borrow_mut();
        // Evict the oldest entry (smallest `last_used`) when the cache is full.
        if max_entries > 0
            && map.len() >= max_entries as usize
            && let Some(oldest_key) = map
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
        map.insert(
            cache_key,
            CachedIvmDelta {
                defining_query_hash: query_hash,
                delta_sql: delta_sql.clone(),
                user_columns: user_columns.clone(),
                is_deduplicated,
                actions,
                builtin_equality_types: cached_builtin_equality_types,
                last_used: clock,
            },
        );
    });

    Ok((delta_sql, user_columns, is_deduplicated, actions))
}

/// SQL-callable function: handle TRUNCATE on a base table for an
/// IMMEDIATE-mode stream table.
///
/// Truncates the stream table (equivalent to a full refresh with empty
/// base table for simple views).
#[pg_extern(schema = "pgtrickle")]
fn pgt_ivm_handle_truncate(pgt_id: i64) -> Result<(), PgTrickleError> {
    use crate::catalog::StreamTableMeta;

    let st = StreamTableMeta::get_by_id(pgt_id)?.ok_or_else(|| {
        PgTrickleError::NotFound(format!("Stream table with pgt_id={pgt_id} not found"))
    })?;
    if matches!(
        st.status,
        crate::dag::StStatus::Suspended | crate::dag::StStatus::Error
    ) {
        return Ok(());
    }
    ensure_active_immediate_not_hypertable(&st, None)?;

    // EC-25/EC-26: Set the internal_refresh flag so DML guard triggers
    // allow the IVM executor to modify the storage table.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    // For TRUNCATE, we do a full refresh: truncate the ST and re-populate.
    let st_qualified = format!(
        "\"{}\".\"{}\"",
        st.pgt_schema.replace('"', "\"\""),
        st.pgt_name.replace('"', "\"\""),
    );

    let needs_diff_capture = crate::refresh::has_downstream_st_consumers_checked(st.pgt_id)?;
    let user_cols = if needs_diff_capture {
        crate::refresh::get_st_user_columns(&st)
    } else {
        Vec::new()
    };
    if !user_cols.is_empty() {
        let col_list = user_cols
            .iter()
            .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        let pre_select = format!("SELECT __pgt_row_id, {col_list} FROM {st_qualified}");
        crate::refresh::prepare_owner_temp_table(
            &st,
            &format!("__pgt_pre_{}", st.pgt_id),
            &pre_select,
        )?;
        crate::refresh::with_stream_owner(&st, || {
            Spi::run(&format!(
                "INSERT INTO pg_temp.{} SELECT __pgt_row_id, {col_list} FROM {st_qualified}",
                crate::sql_builder::ident(&format!("__pgt_pre_{}", st.pgt_id)),
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        })?;
    }

    // Rebuild every persisted auxiliary column as well as the public result.
    // Aggregate IVM state, for example, stores __pgt_count separately from its
    // visible columns so later deltas can maintain the correct multiplicity.
    let mut effective_query = if crate::dvm::query_needs_pgt_count(&st.defining_query) {
        crate::api::inject_pgt_count(&st.defining_query)
    } else {
        st.defining_query.clone()
    };
    let (avg_aux, nonnull_aux) = crate::refresh::with_stream_owner(&st, || {
        crate::dvm::query_aggregate_aux_columns(&st.defining_query)
    })?;
    if !avg_aux.is_empty() {
        effective_query = crate::api::inject_avg_aux(&effective_query, &avg_aux);
    }
    let sum2_aux = crate::dvm::query_sum2_aux_columns(&st.defining_query);
    if !sum2_aux.is_empty() {
        let types = crate::dvm::query_statistical_aux_types(&st.defining_query);
        let typed = crate::api::typed_statistical_aux_columns(&sum2_aux, &types);
        effective_query = crate::api::inject_sum2_aux_typed(&effective_query, &typed);
    }
    let covar_aux = crate::dvm::query_covar_aux_columns(&st.defining_query);
    if !covar_aux.is_empty() {
        let types = crate::dvm::query_statistical_aux_types(&st.defining_query);
        let typed = crate::api::typed_statistical_aux_columns(&covar_aux, &types);
        effective_query = crate::api::inject_covar_aux_typed(&effective_query, &typed);
    }
    if !nonnull_aux.is_empty() {
        effective_query = crate::api::inject_nonnull_aux(&effective_query, &nonnull_aux);
    }

    let use_union_all_refresh = !crate::dvm::query_needs_pgt_count(&st.defining_query)
        && avg_aux.is_empty()
        && sum2_aux.is_empty()
        && covar_aux.is_empty()
        && nonnull_aux.is_empty();
    let union_all_insert_body = if use_union_all_refresh {
        crate::refresh::with_stream_owner(&st, || {
            Ok(crate::dvm::try_union_all_refresh_sql(&st.defining_query))
        })?
    } else {
        None
    };
    let row_id_expr = if union_all_insert_body.is_none() {
        Some(crate::refresh::with_stream_owner(&st, || {
            Ok(crate::dvm::row_id_expr_for_query(&st.defining_query))
        })?)
    } else {
        None
    };

    crate::refresh::with_stream_owner(&st, || {
        // Truncate the stream table.
        Spi::run(&format!("TRUNCATE {st_qualified}")) // nosemgrep: rust.spi.run.dynamic-format — relation is quote_ident()-escaped.
            .map_err(|e| PgTrickleError::SpiError(format!("IVM TRUNCATE failed: {e}")))?;

        // Re-populate from the defining query (which now reads from the
        // truncated base table — i.e., produces no/fewer rows).
        {
            // Get the user columns from the stream table.
            let col_info = Spi::connect(|client| {
                let query = format!(
                    "SELECT attname::text FROM pg_attribute
                 WHERE attrelid = {}::oid AND attnum > 0
                   AND NOT attisdropped AND attname != '__pgt_row_id'
                 ORDER BY attnum",
                    st.pgt_relid.to_u32(),
                );
                let table = client.select(&query, None, &[])?;
                let mut cols = Vec::new();
                for row in table {
                    if let Some(name) = row.get::<String>(1)? {
                        cols.push(name);
                    }
                }
                Ok::<Vec<String>, pgrx::spi::SpiError>(cols)
            })
            .map_err(|e| PgTrickleError::SpiError(format!("Failed to get ST columns: {e}")))?;

            if !col_info.is_empty() {
                let col_list = col_info
                    .iter()
                    .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(", ");

                let repopulate_sql = if let Some(ref ua_sql) = union_all_insert_body {
                    format!("INSERT INTO {st_qualified} (__pgt_row_id, {col_list}) {ua_sql}")
                } else {
                    let row_id = row_id_expr.as_deref().unwrap_or_default();
                    format!(
                        "INSERT INTO {st_qualified} (__pgt_row_id, {col_list})
                 SELECT {row_id}, {col_list} FROM ({effective_query}) sub"
                    )
                };
                Spi::run(&repopulate_sql).map_err(|e| {
                    PgTrickleError::SpiError(format!("IVM repopulate after TRUNCATE failed: {e}"))
                })?;
            }
        }
        Ok(())
    })?;

    if !user_cols.is_empty() {
        crate::refresh::capture_full_refresh_diff_to_st_buffer(&st, &user_cols).map_err(|e| {
            PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "IMMEDIATE TRUNCATE downstream CDC capture".to_string(),
                reason: e.to_string(),
            }
        })?;
    }

    StreamTableMeta::advance_ann_refresh_epoch(pgt_id)?;
    pgrx::log!("[pg_trickle] IVM TRUNCATE handled for pgt_id={}", pgt_id,);

    Ok(())
}

// ── Extracted SQL Builders (unit-testable) ──────────────────────────────────

/// Build the DELETE SQL for IVM delta application.
///
/// Keyless sources use counted-DELETE (ROW_NUMBER matching) to avoid
/// deleting ALL duplicates when only a subset should be removed.
fn build_ivm_delete_sql(st_qualified: &str, delta_table: &str, has_keyless_source: bool) -> String {
    if has_keyless_source {
        format!(
            "DELETE FROM {st_qualified} \
             WHERE ctid IN (\
               SELECT numbered_st.st_ctid \
               FROM (\
                 SELECT st2.ctid AS st_ctid, \
                        st2.__pgt_row_id, \
                        ROW_NUMBER() OVER (\
                          PARTITION BY st2.__pgt_row_id ORDER BY st2.ctid\
                        ) AS st_rn \
                 FROM {st_qualified} st2 \
                 WHERE EXISTS (\
                   SELECT 1 FROM (\
                     SELECT DISTINCT __pgt_row_id \
                     FROM {delta_table} \
                     WHERE __pgt_action = 'D'\
                   ) d \
                   WHERE pgtrickle.row_probe_v1(st2.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id) \
                     AND st2.__pgt_row_id = d.__pgt_row_id\
                 )\
               ) numbered_st \
               JOIN (\
                 SELECT __pgt_row_id, \
                        COUNT(*)::INT AS del_count \
                 FROM {delta_table} \
                 WHERE __pgt_action = 'D' \
                 GROUP BY __pgt_row_id\
               ) dc ON pgtrickle.row_probe_v1(numbered_st.__pgt_row_id) = pgtrickle.row_probe_v1(dc.__pgt_row_id) \
                         AND numbered_st.__pgt_row_id = dc.__pgt_row_id \
               WHERE numbered_st.st_rn <= dc.del_count\
             )"
        )
    } else {
        format!(
            "DELETE FROM {st_qualified} AS t
                 USING {delta_table} AS d
                 WHERE d.__pgt_action = 'D'
                   AND pgtrickle.row_probe_v1(t.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id)
                   AND t.__pgt_row_id = d.__pgt_row_id"
        )
    }
}

/// Build the INSERT SQL for IVM delta application.
///
/// Keyless sources use plain INSERT (no ON CONFLICT) since duplicate
/// `__pgt_row_id` values are expected.
fn build_ivm_insert_sql(
    st_qualified: &str,
    delta_table: &str,
    user_columns: &[String],
    has_keyless_source: bool,
) -> String {
    let col_list = user_columns
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    let d_col_list = user_columns
        .iter()
        .map(|c| format!("d.\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    if has_keyless_source {
        format!(
            "INSERT INTO {st_qualified} (__pgt_row_id, {col_list})
                 SELECT d.__pgt_row_id, {d_col_list}
                 FROM {delta_table} d
                 WHERE d.__pgt_action = 'I'"
        )
    } else {
        let update_set = user_columns
            .iter()
            .map(|c| {
                let quoted = format!("\"{}\"", c.replace('"', "\"\""));
                format!("{quoted} = EXCLUDED.{quoted}")
            })
            .collect::<Vec<_>>()
            .join(", ");

        format!(
            "INSERT INTO {st_qualified} (__pgt_row_id, {col_list})
                 SELECT d.__pgt_row_id, {d_col_list}
                 FROM {delta_table} d
                 WHERE d.__pgt_action = 'I'
                 ON CONFLICT (__pgt_row_id) DO UPDATE SET {update_set}"
        )
    }
}

/// Update an existing row for a deduplicated delta when the row-id index is
/// non-unique. This is the non-`ON CONFLICT` counterpart used by unbounded
/// identities backed by the probe index.
fn build_ivm_update_sql(st_qualified: &str, delta_table: &str, user_columns: &[String]) -> String {
    let update_set = user_columns
        .iter()
        .map(|column| {
            let quoted = format!("\"{}\"", column.replace('"', "\"\""));
            format!("{quoted} = d.{quoted}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let distinct = user_columns
        .iter()
        .map(|column| {
            let quoted = format!("\"{}\"", column.replace('"', "\"\""));
            format!("st.{quoted} IS DISTINCT FROM d.{quoted}")
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    format!(
        "UPDATE {st_qualified} AS st SET {update_set} \
         FROM {delta_table} AS d \
         WHERE {row_id_match} \
           AND d.__pgt_action = 'I' \
           AND ({distinct})",
        row_id_match =
            crate::refresh::codegen::build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Insert a deduplicated row only when the exact identity is absent. This
/// avoids requiring a unique constraint on an unbounded identity index.
fn build_ivm_insert_sql_no_conflict(
    st_qualified: &str,
    delta_table: &str,
    user_columns: &[String],
) -> String {
    let col_list = user_columns
        .iter()
        .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let d_col_list = user_columns
        .iter()
        .map(|column| format!("d.\"{}\"", column.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO {st_qualified} (__pgt_row_id, {col_list}) \
         SELECT d.__pgt_row_id, {d_col_list} \
         FROM {delta_table} AS d \
         WHERE d.__pgt_action = 'I' \
           AND NOT EXISTS (\
             SELECT 1 FROM {st_qualified} AS st \
             WHERE {row_id_match}\
           )",
        row_id_match =
            crate::refresh::codegen::build_row_id_match("st.__pgt_row_id", "d.__pgt_row_id"),
    )
}

/// Build the three column-list fragments used in IVM delta application:
/// `(col_list, d_col_list, update_set)`.
fn build_column_lists(user_columns: &[String]) -> (String, String, String) {
    let col_list = user_columns
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    let d_col_list = user_columns
        .iter()
        .map(|c| format!("d.\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");

    let update_set = user_columns
        .iter()
        .map(|c| {
            let quoted = format!("\"{}\"", c.replace('"', "\"\""));
            format!("{quoted} = EXCLUDED.{quoted}")
        })
        .collect::<Vec<_>>()
        .join(", ");

    (col_list, d_col_list, update_set)
}

// ── Unit Tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    // ── hash_str tests ──────────────────────────────────────────────

    #[test]
    fn test_hash_str_deterministic() {
        let h1 = hash_str("SELECT * FROM t");
        let h2 = hash_str("SELECT * FROM t");
        assert_eq!(h1, h2);
    }

    #[test]
    fn test_hash_str_different_inputs() {
        let h1 = hash_str("SELECT * FROM t");
        let h2 = hash_str("SELECT * FROM u");
        assert_ne!(h1, h2);
    }

    // ── is_simple_scan_chain tests ──────────────────────────────────

    #[test]
    fn test_scan_is_simple_chain() {
        use crate::dvm::parser::{Column, OpTree};
        let tree = OpTree::Scan {
            table_oid: 1,
            table_name: "t".into(),
            schema: "public".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec!["id".into()],
            alias: "t".into(),
        };
        assert!(IvmLockMode::is_simple_scan_chain(&tree));
        assert_eq!(IvmActions::for_tree(&tree, true, false), IvmActions::Insert);
        assert_eq!(IvmActions::for_tree(&tree, false, true), IvmActions::Delete);
        assert_eq!(IvmActions::for_tree(&tree, true, true), IvmActions::Both);
    }

    #[test]
    fn test_filter_over_scan_is_simple_chain() {
        use crate::dvm::parser::{Column, Expr, OpTree};
        let tree = OpTree::Filter {
            predicate: Expr::Literal("true".into()),
            child: Box::new(OpTree::Scan {
                table_oid: 1,
                table_name: "t".into(),
                schema: "public".into(),
                columns: vec![Column {
                    name: "id".into(),
                    type_oid: 23,
                    is_nullable: false,
                }],
                pk_columns: vec![],
                alias: "t".into(),
            }),
        };
        assert!(IvmLockMode::is_simple_scan_chain(&tree));
        assert_eq!(IvmActions::for_tree(&tree, true, false), IvmActions::Both);
    }

    #[test]
    fn test_project_over_filter_over_scan_is_simple_chain() {
        use crate::dvm::parser::{Column, Expr, OpTree};
        let scan = OpTree::Scan {
            table_oid: 1,
            table_name: "t".into(),
            schema: "public".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec![],
            alias: "t".into(),
        };
        let filter = OpTree::Filter {
            predicate: Expr::Literal("true".into()),
            child: Box::new(scan),
        };
        let project = OpTree::Project {
            expressions: vec![],
            aliases: vec![],
            child: Box::new(filter),
        };
        assert!(IvmLockMode::is_simple_scan_chain(&project));
    }

    #[test]
    fn test_aggregate_is_not_simple_chain() {
        use crate::dvm::parser::{Column, OpTree};
        let scan = OpTree::Scan {
            table_oid: 1,
            table_name: "t".into(),
            schema: "public".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec![],
            alias: "t".into(),
        };
        let agg = OpTree::Aggregate {
            group_by: vec![],
            aggregates: vec![],
            child: Box::new(scan),
        };
        assert!(!IvmLockMode::is_simple_scan_chain(&agg));
    }

    #[test]
    fn test_join_is_not_simple_chain() {
        use crate::dvm::parser::{Column, Expr, OpTree};
        let scan_a = OpTree::Scan {
            table_oid: 1,
            table_name: "a".into(),
            schema: "public".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec![],
            alias: "a".into(),
        };
        let scan_b = OpTree::Scan {
            table_oid: 2,
            table_name: "b".into(),
            schema: "public".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec![],
            alias: "b".into(),
        };
        let join = OpTree::InnerJoin {
            condition: Expr::Literal("true".into()),
            left: Box::new(scan_a),
            right: Box::new(scan_b),
        };
        assert!(!IvmLockMode::is_simple_scan_chain(&join));
    }

    #[test]
    fn test_distinct_is_not_simple_chain() {
        use crate::dvm::parser::{Column, OpTree};
        let scan = OpTree::Scan {
            table_oid: 1,
            table_name: "t".into(),
            schema: "public".into(),
            columns: vec![Column {
                name: "id".into(),
                type_oid: 23,
                is_nullable: false,
            }],
            pk_columns: vec![],
            alias: "t".into(),
        };
        let distinct = OpTree::Distinct {
            child: Box::new(scan),
        };
        assert!(!IvmLockMode::is_simple_scan_chain(&distinct));
    }

    // ── build_ivm_delete_sql tests ──────────────────────────────────

    #[test]
    fn test_keyed_delete_uses_simple_join() {
        let sql = build_ivm_delete_sql(r#""public"."my_st""#, "__delta_1", false);
        assert!(sql.contains("USING"), "keyed DELETE should use USING");
        assert!(
            sql.contains("__pgt_action = 'D'"),
            "should filter on action D"
        );
        assert!(
            !sql.contains("ROW_NUMBER"),
            "keyed DELETE should NOT use ROW_NUMBER"
        );
    }

    #[test]
    fn test_keyless_delete_uses_row_number() {
        let sql = build_ivm_delete_sql(r#""public"."my_st""#, "__delta_1", true);
        assert!(
            sql.contains("ROW_NUMBER"),
            "keyless DELETE should use ROW_NUMBER"
        );
        assert!(
            sql.contains("st_rn <= dc.del_count"),
            "should limit deletes by count"
        );
        assert!(
            sql.contains("__pgt_action = 'D'"),
            "should filter on action D"
        );
    }

    #[test]
    fn test_delete_sql_includes_table_names() {
        let sql = build_ivm_delete_sql(r#""myschema"."orders_st""#, "__delta_42", false);
        assert!(sql.contains(r#""myschema"."orders_st""#));
        assert!(sql.contains("__delta_42"));
    }

    // ── build_ivm_insert_sql tests ──────────────────────────────────

    #[test]
    fn test_keyed_insert_uses_on_conflict() {
        let cols = vec!["id".to_string(), "val".to_string()];
        let sql = build_ivm_insert_sql(r#""public"."st""#, "__delta", &cols, false);
        assert!(
            sql.contains("ON CONFLICT (__pgt_row_id) DO UPDATE SET"),
            "keyed INSERT should use ON CONFLICT"
        );
        assert!(sql.contains(r#""id""#));
        assert!(sql.contains(r#""val""#));
        assert!(sql.contains(r#""id" = EXCLUDED."id""#));
    }

    #[test]
    fn test_keyless_insert_no_on_conflict() {
        let cols = vec!["name".to_string()];
        let sql = build_ivm_insert_sql(r#""public"."st""#, "__delta", &cols, true);
        assert!(
            !sql.contains("ON CONFLICT"),
            "keyless INSERT should NOT have ON CONFLICT"
        );
        assert!(sql.contains("__pgt_action = 'I'"));
    }

    #[test]
    fn test_insert_sql_quotes_special_chars() {
        let cols = vec![r#"col"name"#.to_string()];
        let sql = build_ivm_insert_sql(r#""public"."st""#, "__delta", &cols, false);
        assert!(
            sql.contains(r#""col""name""#),
            "should double-quote embedded quotes: {sql}"
        );
    }

    // ── build_column_lists tests ────────────────────────────────────

    #[test]
    fn test_column_lists_basic() {
        let cols = vec!["id".to_string(), "val".to_string()];
        let (col_list, d_col_list, update_set) = build_column_lists(&cols);
        assert_eq!(col_list, r#""id", "val""#);
        assert_eq!(d_col_list, r#"d."id", d."val""#);
        assert!(update_set.contains(r#""id" = EXCLUDED."id""#));
        assert!(update_set.contains(r#""val" = EXCLUDED."val""#));
    }

    #[test]
    fn test_column_lists_empty() {
        let (col_list, d_col_list, update_set) = build_column_lists(&[]);
        assert_eq!(col_list, "");
        assert_eq!(d_col_list, "");
        assert_eq!(update_set, "");
    }

    #[test]
    fn test_column_lists_special_chars() {
        let cols = vec![r#"my"col"#.to_string()];
        let (col_list, d_col_list, _) = build_column_lists(&cols);
        assert_eq!(col_list, r#""my""col""#);
        assert_eq!(d_col_list, r#"d."my""col""#);
    }

    // ── IvmTriggerNames tests ───────────────────────────────────────

    #[test]
    fn test_trigger_names_before_triggers() {
        let names = IvmTriggerNames::new(42, 12345);
        assert_eq!(names.before_insert, "pgt_ivm_before_insert_42");
        assert_eq!(names.before_update, "pgt_ivm_before_update_42");
        assert_eq!(names.before_delete, "pgt_ivm_before_delete_42");
        assert_eq!(names.before_trunc, "pgt_ivm_before_trunc_42");
    }

    #[test]
    fn test_trigger_names_after_triggers() {
        let names = IvmTriggerNames::new(42, 12345);
        assert_eq!(names.after_ins, "pgt_ivm_after_ins_42");
        assert_eq!(names.after_upd, "pgt_ivm_after_upd_42");
        assert_eq!(names.after_del, "pgt_ivm_after_del_42");
        assert_eq!(names.after_trunc, "pgt_ivm_after_trunc_42");
    }

    #[test]
    fn test_trigger_names_functions_include_both_ids() {
        let names = IvmTriggerNames::new(7, 99999);
        assert_eq!(names.before_fn, "pgtrickle.pgt_ivm_before_fn_7_99999");
        assert_eq!(names.after_ins_fn, "pgtrickle.pgt_ivm_after_ins_fn_7_99999");
        assert_eq!(names.after_upd_fn, "pgtrickle.pgt_ivm_after_upd_fn_7_99999");
        assert_eq!(names.after_del_fn, "pgtrickle.pgt_ivm_after_del_fn_7_99999");
        assert_eq!(
            names.after_trunc_fn,
            "pgtrickle.pgt_ivm_after_trunc_fn_7_99999"
        );
    }

    #[test]
    fn test_trigger_names_all_triggers_returns_8() {
        let names = IvmTriggerNames::new(1, 100);
        let all = names.all_triggers();
        assert_eq!(all.len(), 8);
        // Verify no duplicates
        let set: std::collections::HashSet<&str> = all.iter().copied().collect();
        assert_eq!(set.len(), 8);
    }

    #[test]
    fn test_ivm_trigger_sources_include_tables_and_stream_tables() {
        assert!(is_ivm_trigger_source("TABLE"));
        assert!(is_ivm_trigger_source("STREAM_TABLE"));
        assert!(!is_ivm_trigger_source("VIEW"));
        assert!(!is_ivm_trigger_source("MATVIEW"));
        assert!(!is_ivm_trigger_source("FOREIGN_TABLE"));
    }

    #[test]
    fn test_trigger_names_all_functions_returns_5() {
        let names = IvmTriggerNames::new(1, 100);
        let all = names.all_functions();
        assert_eq!(all.len(), 5);
        let set: std::collections::HashSet<&str> = all.iter().copied().collect();
        assert_eq!(set.len(), 5);
    }

    #[test]
    fn test_trigger_names_different_pgt_ids_differ() {
        let a = IvmTriggerNames::new(1, 100);
        let b = IvmTriggerNames::new(2, 100);
        assert_ne!(a.before_insert, b.before_insert);
        assert_ne!(a.after_ins_fn, b.after_ins_fn);
    }

    #[test]
    fn test_trigger_names_different_oids_differ() {
        let a = IvmTriggerNames::new(1, 100);
        let b = IvmTriggerNames::new(1, 200);
        // Trigger names only depend on pgt_id, so they match
        assert_eq!(a.before_insert, b.before_insert);
        // Function names include both IDs, so they differ
        assert_ne!(a.before_fn, b.before_fn);
    }

    #[test]
    fn test_trigger_names_all_triggers_matches_fields() {
        let names = IvmTriggerNames::new(5, 777);
        let all = names.all_triggers();
        assert!(all.contains(&names.before_insert.as_str()));
        assert!(all.contains(&names.before_update.as_str()));
        assert!(all.contains(&names.before_delete.as_str()));
        assert!(all.contains(&names.before_trunc.as_str()));
        assert!(all.contains(&names.after_ins.as_str()));
        assert!(all.contains(&names.after_upd.as_str()));
        assert!(all.contains(&names.after_del.as_str()));
        assert!(all.contains(&names.after_trunc.as_str()));
    }

    #[test]
    fn test_trigger_names_all_functions_matches_fields() {
        let names = IvmTriggerNames::new(5, 777);
        let all = names.all_functions();
        assert!(all.contains(&names.before_fn.as_str()));
        assert!(all.contains(&names.after_ins_fn.as_str()));
        assert!(all.contains(&names.after_upd_fn.as_str()));
        assert!(all.contains(&names.after_del_fn.as_str()));
        assert!(all.contains(&names.after_trunc_fn.as_str()));
    }
}
