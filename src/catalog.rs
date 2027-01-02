//! Catalog layer — metadata tables and CRUD operations for stream tables.
//!
//! All catalog access goes through PostgreSQL's SPI interface. This module
//! provides typed Rust abstractions over the `pgtrickle.pgt_stream_tables`,
//! `pgtrickle.pgt_dependencies`, and `pgtrickle.pgt_refresh_history` tables.

use pgrx::prelude::*;
use pgrx::spi::{SpiHeapTupleData, SpiTupleTable};
use std::hash::{Hash, Hasher};

use crate::dag::{DiamondConsistency, DiamondSchedulePolicy, RefreshMode, StStatus};
use crate::dvm::parser::WindowStrategyPlan;
use crate::error::PgTrickleError;
use crate::version::Frontier;

/// Probe the live catalog because an ALTER EXTENSION in this transaction can roll back.
fn catalog_column_exists(table: &str, column: &str) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute \
         WHERE attrelid = $1::regclass AND attname = $2::name AND attnum > 0 AND NOT attisdropped)",
        &[table.into(), column.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::InternalError(format!("column lookup for {table}.{column} returned NULL"))
    })
}

pub(crate) fn history_has_contract_generation() -> Result<bool, PgTrickleError> {
    catalog_column_exists("pgtrickle.pgt_refresh_history", "contract_generation")
}

fn ann_epoch_assignment() -> Result<&'static str, PgTrickleError> {
    let exists = catalog_column_exists("pgtrickle.pgt_stream_tables", "ann_refresh_epoch")?;
    Ok(if exists {
        "ann_refresh_epoch = CASE WHEN ann_refresh_epoch < 9223372036854775807 \
         THEN ann_refresh_epoch + 1 ELSE NULL END, "
    } else {
        ""
    })
}

// Unknown work starts a new generation; a successful rebuild can establish a
// new baseline without attributing that work to a later claim.
const ANN_CHURN_UNKNOWN: &str = "ann_churn_generation = CASE \
    WHEN ann_churn_generation < 9223372036854775807 THEN ann_churn_generation + 1 ELSE NULL END, \
    ann_churn_operations = 0, ";
const ANN_CHURN_ADD: &str = "ann_churn_operations = CASE WHEN $3::bigint < 0 THEN NULL \
    WHEN ann_churn_operations <= 9223372036854775807 - $3::bigint \
    THEN ann_churn_operations + $3::bigint ELSE NULL END, ";

// ---------------------------------------------------------------------------
// CODE-003 (v0.75.0): Typed domain wrappers for stream-table identifiers.
//
// `PgtId` and `StreamTableOid` represent two different identifier domains:
//
//   PgtId          — the internal sequence-based `pgt_id` column in
//                    `pgtrickle.pgt_stream_tables`.  This value is NOT a
//                    PostgreSQL relation OID and MUST NOT be stored in columns
//                    typed as `oid` or joined to `pg_class.oid`.
//
//   StreamTableOid — the PostgreSQL relation OID (`pgt_relid`) of the storage
//                    table.  This IS a valid `pg_class.oid` and can be passed
//                    to `::regclass`, joined to catalog views, etc.
//
// Use these wrappers in new code so that cross-domain casts become a visible
// `.into()` call rather than an invisible `as` cast.
// ---------------------------------------------------------------------------

/// Internal sequence-based identifier for a stream table row in
/// `pgtrickle.pgt_stream_tables`.
///
/// **Not** a PostgreSQL relation OID.  Do not store in `oid`-typed columns or
/// join against `pg_class`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PgtId(pub i64);

impl From<i64> for PgtId {
    fn from(v: i64) -> Self {
        PgtId(v)
    }
}

impl From<PgtId> for i64 {
    fn from(p: PgtId) -> Self {
        p.0
    }
}

/// PostgreSQL relation OID for a stream table's storage table.
///
/// This is the `pgt_relid` column value — a real `pg_class.oid`.  It can be
/// cast to `::regclass`, joined to catalog views, and stored in `oid`-typed
/// columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamTableOid(pub pg_sys::Oid);

impl From<pg_sys::Oid> for StreamTableOid {
    fn from(v: pg_sys::Oid) -> Self {
        StreamTableOid(v)
    }
}

impl From<StreamTableOid> for pg_sys::Oid {
    fn from(s: StreamTableOid) -> Self {
        s.0
    }
}

#[cfg(test)]
mod domain_type_tests {
    use super::{PgtId, StreamTableOid};

    // CODE-003: verify that PgtId and StreamTableOid cannot be assigned to each
    // other without an explicit conversion — different types, different domains.
    #[test]
    fn test_pgt_id_roundtrip() {
        let id = PgtId(42);
        let raw: i64 = id.into();
        assert_eq!(raw, 42);
        let back = PgtId::from(raw);
        assert_eq!(back, id);
    }

    #[test]
    fn test_stream_table_oid_roundtrip() {
        use pgrx::pg_sys::Oid;
        let raw_oid = Oid::from(16384u32);
        let wrapped = StreamTableOid(raw_oid);
        let unwrapped: Oid = wrapped.into();
        assert_eq!(unwrapped, raw_oid);
    }
}

///
/// Uses `DefaultHasher` (same algorithm used historically in codegen.rs) so
/// that values stored in the catalog are consistent with those computed at
/// refresh time.  The result is cast to `i64` for the BIGINT catalog column.
pub fn compute_defining_query_hash(query: &str) -> i64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    query.hash(&mut hasher);
    hasher.finish() as i64
}

/// Metadata for a stream table, mirrors `pgtrickle.pgt_stream_tables`.
#[derive(Debug, Clone)]
pub struct StreamTableMeta {
    pub pgt_id: i64,
    pub pgt_relid: pg_sys::Oid,
    pub pgt_name: String,
    pub pgt_schema: String,
    pub defining_query: String,
    pub original_query: Option<String>,
    pub schedule: Option<String>,
    pub refresh_mode: RefreshMode,
    pub status: StStatus,
    pub is_populated: bool,
    pub data_timestamp: Option<TimestampWithTimeZone>,
    pub consecutive_errors: i32,
    pub needs_reinit: bool,
    /// Per-ST adaptive fallback threshold. None means use global GUC.
    pub auto_threshold: Option<f64>,
    /// Last observed FULL refresh execution time in milliseconds.
    pub last_full_ms: Option<f64>,
    /// Function/operator names referenced in the defining query (G8.2).
    /// Used by DDL hooks to detect `CREATE OR REPLACE FUNCTION` / `DROP FUNCTION`
    /// that may change the semantics of this stream table.
    pub functions_used: Option<Vec<String>>,
    /// Serialized frontier (JSONB). None means never refreshed.
    pub frontier: Option<Frontier>,
    /// TopK LIMIT value. None means this is not a TopK stream table.
    pub topk_limit: Option<i32>,
    /// TopK ORDER BY clause SQL. None means this is not a TopK stream table.
    pub topk_order_by: Option<String>,
    /// TopK OFFSET value. None means no OFFSET.
    pub topk_offset: Option<i32>,
    /// Diamond consistency mode for this ST ('none' or 'atomic').
    pub diamond_consistency: DiamondConsistency,
    /// Diamond schedule policy for this convergence node ('fastest' or 'slowest').
    pub diamond_schedule_policy: DiamondSchedulePolicy,
    /// Whether any source table lacks a PRIMARY KEY (EC-06).
    /// When true, the storage table uses a non-unique index on __pgt_row_id
    /// and the apply logic uses counted DELETE instead of MERGE.
    pub has_keyless_source: bool,
    /// Serialized JSON map of function-name → SHA-256 hash for EC-16 polling.
    /// None means no hashes have been recorded yet (baseline will be taken on
    /// the next differential refresh).
    pub function_hashes: Option<String>,
    /// User-requested CDC mode override for this stream table.
    /// None means "follow the global pg_trickle.cdc_mode GUC".
    pub requested_cdc_mode: Option<String>,
    /// Whether this stream table uses the append-only INSERT fast path.
    /// When true, differential refresh uses INSERT instead of MERGE,
    /// bypassing DELETE and UPDATE handling for better throughput.
    /// Automatically reverted to false if a DELETE/UPDATE is detected.
    pub is_append_only: bool,
    /// SCC (Strongly Connected Component) identifier for circular dependencies.
    /// `None` means this stream table is not part of a cyclic SCC.
    /// When set, all members of the same cycle share the same `scc_id`.
    pub scc_id: Option<i32>,
    /// Number of fixpoint iterations in the last SCC convergence (CYC-5).
    /// `None` for non-cyclic stream tables or if never iterated.
    pub last_fixpoint_iterations: Option<i32>,
    /// PB2: When true, the refresh engine skips `PREPARE`/`EXECUTE` for this
    /// stream table and suppresses `NOTIFY` emissions, enabling compatibility
    /// with PgBouncer transaction-mode pooling.
    pub pooler_compatibility_mode: bool,
    /// G-7: Refresh tier for tiered scheduling (hot/warm/cold/frozen).
    /// Controls the effective schedule multiplier when
    /// `pg_trickle.tiered_scheduling` is enabled.
    pub refresh_tier: String,
    /// FUSE-1: Fuse circuit breaker mode ('off', 'on', 'auto').
    /// 'off' = disabled, 'on' = always active, 'auto' = inherit from global GUC.
    pub fuse_mode: String,
    /// FUSE-1: Current fuse state ('armed', 'blown', 'disabled').
    pub fuse_state: String,
    /// FUSE-1: Per-ST change count threshold that triggers the fuse.
    /// None means use the global `pg_trickle.fuse_default_ceiling` GUC.
    pub fuse_ceiling: Option<i64>,
    /// FUSE-1: Sensitivity — number of consecutive over-ceiling observations
    /// required before the fuse actually blows. None means 1 (immediate).
    pub fuse_sensitivity: Option<i32>,
    /// FUSE-1: Timestamp when the fuse was blown. None if never blown.
    pub blown_at: Option<TimestampWithTimeZone>,
    /// FUSE-1: Human-readable reason the fuse was blown.
    pub blow_reason: Option<String>,
    /// A1-1: Partition key column for partitioned stream tables.
    /// `None` means not partitioned. When set, the stream table storage is
    /// created as a declaratively partitioned table (RANGE on this column),
    /// and the refresh path will inject a partition-key range predicate (A1-3).
    pub st_partition_key: Option<String>,
    /// DI-7: Maximum number of join scans allowed for DIFFERENTIAL mode.
    /// When the defining query has more Scan nodes in its join tree than
    /// this threshold, the scheduler automatically falls back to FULL refresh.
    /// `None` means no limit (use DIFFERENTIAL regardless of join count).
    pub max_differential_joins: Option<i32>,
    /// DI-7: Maximum delta fraction (0.0–1.0) for DIFFERENTIAL mode.
    /// When the change buffer row count exceeds this fraction of the
    /// estimated base table size, the scheduler falls back to FULL refresh.
    /// `None` means no limit.
    pub max_delta_fraction: Option<f64>,
    /// ERR-1: Last error message from a permanent refresh failure.
    /// `None` means no error has occurred (or it was cleared).
    pub last_error_message: Option<String>,
    /// ERR-1: Timestamp of the last permanent refresh failure.
    /// `None` means no error has occurred (or it was cleared).
    pub last_error_at: Option<TimestampWithTimeZone>,
    /// CDC-PUB-1: Name of the downstream logical replication publication.
    /// `None` means no publication has been created for this stream table.
    pub downstream_publication_name: Option<String>,
    /// SLA-1: Freshness deadline in milliseconds, derived from the user-supplied SLA interval.
    /// `None` means no SLA has been set for this stream table.
    pub freshness_deadline_ms: Option<i64>,
    /// CIT-1: Citus placement of the output storage table.
    /// 'local' = coordinator-local (default), 'distributed' = Citus distributed table,
    /// 'reference' = Citus reference table.
    pub st_placement: String,
    /// CORR-1 (v0.36.0): Whether this stream table uses temporal IVM (SCD Type 2).
    /// When true, the storage table has `__pgt_valid_from` and `__pgt_valid_to`
    /// columns, and the frontier model is two-dimensional `(frontier_lsn, valid_from_ts)`.
    pub temporal_mode: bool,
    /// CORR-2 (v0.36.0): Storage backend for the stream table output.
    /// 'heap' = standard PostgreSQL heap (default).
    /// 'citus' = Citus columnar extension.
    pub storage_backend: String,
    /// VP-1 (v0.47.0): Action to run after a successful refresh commit.
    /// 'none' = no action (default), 'analyze' = run ANALYZE,
    /// 'reindex' = always REINDEX, 'reindex_if_drift' = REINDEX only when
    /// rows_changed_since_last_reindex exceeds reindex_drift_threshold.
    pub post_refresh_action: String,
    /// VP-2 (v0.47.0): Fraction (0.0–1.0) of rows in the storage table that
    /// must change since the last REINDEX before a drift-triggered REINDEX
    /// fires. Only used when post_refresh_action = 'reindex_if_drift'.
    /// None means use the global pg_trickle.reindex_drift_threshold GUC.
    pub reindex_drift_threshold: Option<f64>,
    /// VP-2 (v0.47.0): Number of rows changed since the last REINDEX.
    /// Reset to 0 after each REINDEX completes.
    pub rows_changed_since_last_reindex: i64,
    /// VP-2 (v0.47.0): Timestamp of the last REINDEX on this stream table.
    /// None means the stream table has never been REINDEXed.
    pub last_reindex_at: Option<TimestampWithTimeZone>,
    /// PERF-2 (v0.59.0): Hash of the defining query, computed at CREATE/ALTER
    /// and stored in the catalog.  Avoids recomputing DefaultHasher over the
    /// full query string on every differential refresh.
    /// 0 means not yet computed (triggers one-time cache rebuild).
    pub defining_query_hash: i64,
    /// HOT-1 (v0.73.0): fillfactor for the storage heap table.
    /// `None` means use PostgreSQL's default (100 — pages packed full).
    /// Set to 70–90 on update-heavy differential workloads so that in-place
    /// HOT updates are possible, eliminating index tuple churn and extra WAL.
    pub storage_fillfactor: Option<i32>,
    /// P-2 (v0.78.0): Complexity class of the defining query, computed via
    /// OpTree scan-count analysis at CREATE/ALTER time and stored in the
    /// catalog.  `None` means not yet computed (back-filled on next refresh).
    /// Used by the scheduler to log per-class cost estimates without
    /// re-running the OpTree analysis on every tick.
    pub query_complexity_class: Option<String>,
    /// v0.83.0: Composite row-identity encoding used by this stream table.
    /// NULL is treated as an unknown pre-upgrade value and fails closed on
    /// incremental paths.
    pub row_identity_version: Option<i16>,
    /// v0.87.16: bounded identity probe encoding version.
    /// NULL is treated as unknown and fails closed on incremental paths.
    pub row_probe_version: Option<i16>,
    /// v0.89.0: analyzed incremental-window strategy. Unknown versions fail
    /// closed when the catalog row is loaded.
    pub window_strategy: Option<WindowStrategyPlan>,
    pub self_heal_work_mem_percent: i16,
    pub self_heal_lock_backoff_exponent: i16,
    pub self_heal_success_streak: i16,
    pub last_error_code: Option<String>,
    pub last_error_retryable: Option<bool>,
    /// LSEC-3 (v0.87.7): the exact `search_path` under which the defining
    /// query was authored, with a bare `$user` element already expanded to
    /// the authoring caller's quoted role name. Set at CREATE and on any
    /// ALTER that changes the query; preserved by configuration-only ALTERs
    /// and by storage ownership transfer. Legacy rows are backfilled from
    /// their storage relation's owner at the current storage owner and
    /// `public` on upgrade.
    pub defining_search_path: String,
    /// v0.93.0: durable owner of refresh orchestration.
    pub orchestration_mode: String,
    /// v0.93.0: generation of the result-affecting execution contract.
    pub contract_generation: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshRuntimeTuning {
    pub merge_work_mem_mb: i32,
    pub delta_work_mem_mb: i32,
    pub delta_work_mem_cap_mb: i32,
    pub lock_backoff_exponent: i16,
}

impl StreamTableMeta {
    /// TopK strips ranking clauses from its DVM base query. Let PostgreSQL
    /// execute the submitted definition whenever we materialize its rows.
    pub(crate) fn materialization_query(&self) -> &str {
        if self.topk_limit.is_some()
            && let Some(original) = &self.original_query
        {
            return original;
        }
        &self.defining_query
    }

    /// Return the SQL query to emit when exporting or recreating this stream table.
    ///
    /// Prefers `original_query` so TopK ranking clauses (`ORDER BY … LIMIT …`)
    /// and pre-rewrite SQL are preserved verbatim. If a TopK catalog row has
    /// no `original_query`, reconstructs the ranking clauses from the stored
    /// TopK metadata.
    pub(crate) fn export_query(&self) -> std::borrow::Cow<'_, str> {
        if let Some(original) = &self.original_query {
            return std::borrow::Cow::Borrowed(original.as_str());
        }
        if let Some(limit) = self.topk_limit
            && let Some(order_by) = &self.topk_order_by
        {
            let base = self.defining_query.trim().trim_end_matches(';').trim();
            return match self.topk_offset {
                Some(offset) if offset > 0 => std::borrow::Cow::Owned(format!(
                    "{base} ORDER BY {order_by} LIMIT {limit} OFFSET {offset}"
                )),
                _ => std::borrow::Cow::Owned(format!("{base} ORDER BY {order_by} LIMIT {limit}")),
            };
        }
        std::borrow::Cow::Borrowed(self.defining_query.as_str())
    }

    /// Record a storage rewrite without changing refresh timestamps.
    pub fn advance_ann_refresh_epoch(pgt_id: i64) -> Result<(), PgTrickleError> {
        let epoch = ann_epoch_assignment()?;
        if epoch.is_empty() {
            return Ok(());
        }
        Spi::run_with_args(
            &format!(
                "UPDATE pgtrickle.pgt_stream_tables SET {epoch} {} WHERE pgt_id = $1",
                ANN_CHURN_UNKNOWN.trim_end_matches(", ")
            ),
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }
    pub fn runtime_tuning(&self) -> RefreshRuntimeTuning {
        let percent = i32::from(self.self_heal_work_mem_percent.clamp(25, 100));
        let scale = |value: i32| {
            if value <= 0 {
                0
            } else {
                ((value * percent) / 100).max(1)
            }
        };
        RefreshRuntimeTuning {
            merge_work_mem_mb: scale(crate::config::pg_trickle_merge_work_mem_mb()),
            delta_work_mem_mb: scale(crate::config::pg_trickle_delta_work_mem()),
            delta_work_mem_cap_mb: crate::config::pg_trickle_delta_work_mem_cap_mb(),
            lock_backoff_exponent: self.self_heal_lock_backoff_exponent.clamp(0, 6),
        }
    }
}

/// CDC mode for a source dependency — tracks whether change capture uses
/// row-level triggers, WAL-based logical replication, or is transitioning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcMode {
    /// Row-level AFTER trigger writes to buffer table (default).
    Trigger,
    /// Both trigger and WAL decoder are active; decoder is catching up.
    Transitioning,
    /// Only the WAL decoder populates the buffer table; trigger dropped.
    Wal,
}

impl CdcMode {
    /// Serialize to the SQL CHECK constraint value.
    pub fn as_str(&self) -> &'static str {
        match self {
            CdcMode::Trigger => "TRIGGER",
            CdcMode::Transitioning => "TRANSITIONING",
            CdcMode::Wal => "WAL",
        }
    }

    /// Deserialize from SQL string. Falls back to `Trigger` for unknown values.
    pub fn from_str(s: &str) -> Self {
        match s.to_uppercase().as_str() {
            "TRIGGER" => CdcMode::Trigger,
            "TRANSITIONING" => CdcMode::Transitioning,
            "WAL" => CdcMode::Wal,
            _ => CdcMode::Trigger,
        }
    }
}

impl std::fmt::Display for CdcMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// A dependency edge from a stream table to one of its upstream sources.
#[derive(Debug, Clone)]
pub struct StDependency {
    pub pgt_id: i64,
    pub source_relid: pg_sys::Oid,
    pub source_type: String,
    pub columns_used: Option<Vec<String>>,
    /// JSONB snapshot of source columns at creation time.
    pub column_snapshot: Option<serde_json::Value>,
    /// SHA-256 fingerprint of the serialized column snapshot for fast equality checks.
    pub schema_fingerprint: Option<String>,
    /// Current CDC mechanism for this source.
    pub cdc_mode: CdcMode,
    /// Name of the replication slot (NULL when using triggers).
    pub slot_name: Option<String>,
    /// Last LSN confirmed by the WAL decoder.
    pub decoder_confirmed_lsn: Option<String>,
    /// When the transition from triggers to WAL started (for timeout detection).
    pub transition_started_at: Option<String>,
    /// v0.82.0: Exact CDC cutover target and handoff LSN.
    pub cutover_target: Option<String>,
    pub cutover_lsn: Option<String>,
    /// CITUS-4: Stable name (hash of schema+table) for this source.
    pub source_stable_name: Option<String>,
    /// CITUS-4: Citus placement type: 'local', 'distributed', or 'reference'.
    pub source_placement: String,
}

/// A refresh history record.
#[derive(Debug, Clone)]
pub struct RefreshRecord {
    pub refresh_id: i64,
    pub pgt_id: i64,
    pub data_timestamp: TimestampWithTimeZone,
    pub start_time: TimestampWithTimeZone,
    pub end_time: Option<TimestampWithTimeZone>,
    pub action: String,
    pub rows_inserted: i64,
    pub rows_updated: i64,
    pub rows_deleted: i64,
    pub error_message: Option<String>,
    pub status: String,
    /// What triggered this refresh: SCHEDULER, MANUAL, or INITIAL.
    pub initiated_by: Option<String>,
    /// SLA deadline at the time of refresh (duration-based schedules only).
    pub freshness_deadline: Option<TimestampWithTimeZone>,
    /// CSS1: WAL LSN watermark captured at scheduler tick start (NULL when feature disabled).
    pub tick_watermark_lsn: Option<String>,
    /// CYC-3: Iteration of the fixed-point loop that produced this refresh.
    /// `None` for non-cyclic refreshes.
    pub fixpoint_iteration: Option<i32>,
    pub error_code: Option<String>,
    pub error_sqlstate: Option<String>,
    pub retryable: Option<bool>,
    pub duration_ms: Option<f64>,
    pub source_commit_at: Option<TimestampWithTimeZone>,
    pub visibility_xid: Option<pg_sys::TransactionId>,
    pub visible_at: Option<TimestampWithTimeZone>,
    pub commit_to_visible_ms: Option<f64>,
    pub plan_identity: Option<i64>,
}

/// Narrow catalog projection containing only the columns required for
/// scheduler eligibility, tiering, load-shedding, group policy, and backoff
/// checks (#1681). Avoids loading/decoding `defining_query`, `frontier`,
/// `window_strategy`, and avoids per-row `to_jsonb(st)` serialization.
#[derive(Debug, Clone)]
pub struct StreamTableEligibility {
    pub pgt_id: i64,
    pub status: StStatus,
    pub schedule: Option<String>,
    pub refresh_mode: RefreshMode,
    pub is_populated: bool,
    pub needs_reinit: bool,
    pub orchestration_mode: String,
    pub refresh_tier: String,
    pub target_freshness_mode: Option<String>,
    pub last_refresh_epoch_secs: Option<f64>,
    pub last_refresh_age_secs: Option<f64>,
    pub since_last_or_created_secs: Option<f64>,
    pub diamond_consistency: DiamondConsistency,
    pub diamond_schedule_policy: DiamondSchedulePolicy,
    pub freshness_deadline_ms: Option<i64>,
    pub in_shadow_build: bool,
    pub pooler_compatibility_mode: bool,
}

const STREAM_TABLE_ELIGIBILITY_SELECT: &str = "SELECT pgt_id, status, schedule, refresh_mode, \
                     is_populated, needs_reinit, \
                     COALESCE(orchestration_mode, 'MANAGED') AS orchestration_mode, \
                     COALESCE(refresh_tier, 'hot') AS refresh_tier, \
                     target_freshness_mode, \
                     EXTRACT(EPOCH FROM last_refresh_at)::double precision AS last_refresh_epoch_secs, \
                     EXTRACT(EPOCH FROM (now() - last_refresh_at))::double precision AS last_refresh_age_secs, \
                     EXTRACT(EPOCH FROM (now() - COALESCE(last_refresh_at, created_at)))::double precision AS since_last_or_created_secs, \
                     COALESCE(diamond_consistency, 'atomic') AS diamond_consistency, \
                     COALESCE(diamond_schedule_policy, 'fastest') AS diamond_schedule_policy, \
                     freshness_deadline_ms, \
                     COALESCE(in_shadow_build, FALSE) AS in_shadow_build, \
                     COALESCE(pooler_compatibility_mode, FALSE) AS pooler_compatibility_mode \
                     FROM pgtrickle.pgt_stream_tables";

impl StreamTableEligibility {
    /// Load lightweight eligibility projections for active stream tables among `pgt_ids`.
    ///
    /// Uses a single `WHERE pgt_id = ANY($1) AND status = 'ACTIVE'` query so each
    /// scheduler sweep performs O(1) SPI round-trips and O(N) narrow row fetches
    /// instead of per-ID full `StreamTableMeta` loads and decodes.
    ///
    /// Never cached persistently across ticks; callers discard the returned map
    /// at the end of the scheduler tick and always reload authoritative
    /// `StreamTableMeta` before execution and after acquiring locks.
    pub fn get_active_by_ids(
        pgt_ids: &[i64],
    ) -> Result<std::collections::HashMap<i64, Self>, PgTrickleError> {
        let mut results = std::collections::HashMap::with_capacity(pgt_ids.len());
        if pgt_ids.is_empty() {
            return Ok(results);
        }

        Spi::connect(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — fixed SQL and bound array parameter; no identifier interpolation.
            let table = client
                .select(
                    &format!("{STREAM_TABLE_ELIGIBILITY_SELECT} WHERE pgt_id = ANY($1) AND status = 'ACTIVE'"),
                    None,
                    &[pgt_ids.to_vec().into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            for row in table {
                match Self::from_spi_heap_tuple(&row) {
                    Ok(meta) => {
                        results.insert(meta.pgt_id, meta);
                    }
                    Err(e) => {
                        pgrx::warning!(
                            "Skipping corrupted ST eligibility row in get_active_by_ids: {}",
                            e
                        );
                    }
                }
            }
            Ok(results)
        })
    }

    fn from_spi_heap_tuple(row: &SpiHeapTupleData<'_>) -> Result<Self, PgTrickleError> {
        let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());

        let pgt_id = row
            .get::<i64>(1)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("pgt_id is NULL".into()))?;
        let status_str = row
            .get::<String>(2)
            .map_err(map_spi)?
            .unwrap_or_else(|| "INITIALIZING".into());
        let status = StStatus::from_str(&status_str)?;
        let schedule = row.get::<String>(3).map_err(map_spi)?;
        let refresh_mode_str = row
            .get::<String>(4)
            .map_err(map_spi)?
            .unwrap_or_else(|| "DIFFERENTIAL".into());
        let refresh_mode = RefreshMode::from_str(&refresh_mode_str)?;
        let is_populated = row.get::<bool>(5).map_err(map_spi)?.unwrap_or(false);
        let needs_reinit = row.get::<bool>(6).map_err(map_spi)?.unwrap_or(false);
        let orchestration_mode = row
            .get::<String>(7)
            .map_err(map_spi)?
            .unwrap_or_else(|| "MANAGED".into());
        let refresh_tier = row
            .get::<String>(8)
            .map_err(map_spi)?
            .unwrap_or_else(|| "hot".into());
        let target_freshness_mode = row.get::<String>(9).map_err(map_spi)?;
        let last_refresh_epoch_secs = row.get::<f64>(10).map_err(map_spi)?;
        let last_refresh_age_secs = row.get::<f64>(11).map_err(map_spi)?;
        let since_last_or_created_secs = row.get::<f64>(12).map_err(map_spi)?;
        let diamond_consistency_str = row
            .get::<String>(13)
            .map_err(map_spi)?
            .unwrap_or_else(|| "atomic".into());
        let diamond_consistency = DiamondConsistency::from_sql_str(&diamond_consistency_str);
        let diamond_schedule_policy_str = row
            .get::<String>(14)
            .map_err(map_spi)?
            .unwrap_or_else(|| "fastest".into());
        let diamond_schedule_policy =
            DiamondSchedulePolicy::from_sql_str(&diamond_schedule_policy_str).unwrap_or_default();
        let freshness_deadline_ms = row.get::<i64>(15).map_err(map_spi)?;
        let in_shadow_build = row.get::<bool>(16).map_err(map_spi)?.unwrap_or(false);
        let pooler_compatibility_mode = row.get::<bool>(17).map_err(map_spi)?.unwrap_or(false);

        Ok(Self {
            pgt_id,
            status,
            schedule,
            refresh_mode,
            is_populated,
            needs_reinit,
            orchestration_mode,
            refresh_tier,
            target_freshness_mode,
            last_refresh_epoch_secs,
            last_refresh_age_secs,
            since_last_or_created_secs,
            diamond_consistency,
            diamond_schedule_policy,
            freshness_deadline_ms,
            in_shadow_build,
            pooler_compatibility_mode,
        })
    }
}

const STREAM_TABLE_SELECT: &str = "SELECT pgt_id, pgt_relid, pgt_name, pgt_schema, defining_query, \
                     original_query, schedule, refresh_mode, status, is_populated, \
                     data_timestamp, consecutive_errors, needs_reinit, frontier, \
                     auto_threshold, last_full_ms, functions_used, topk_limit, topk_order_by, \
                     topk_offset, diamond_consistency, diamond_schedule_policy, \
                     has_keyless_source, function_hashes, requested_cdc_mode, is_append_only, \
                     scc_id, last_fixpoint_iterations, pooler_compatibility_mode, \
                     COALESCE(refresh_tier, 'hot') AS refresh_tier, \
                     COALESCE(fuse_mode, 'off') AS fuse_mode, \
                     COALESCE(fuse_state, 'armed') AS fuse_state, \
                     fuse_ceiling, fuse_sensitivity, blown_at, blow_reason, \
                     st_partition_key, max_differential_joins, max_delta_fraction, \
                     last_error_message, last_error_at, downstream_publication_name, freshness_deadline_ms, \
                     COALESCE(st_placement, 'local') AS st_placement, \
                     COALESCE(temporal_mode, FALSE) AS temporal_mode, \
                     COALESCE(storage_backend, 'heap') AS storage_backend, \
                     COALESCE(post_refresh_action, 'none') AS post_refresh_action, \
                     reindex_drift_threshold, \
                     COALESCE(rows_changed_since_last_reindex, 0) AS rows_changed_since_last_reindex, \
                     last_reindex_at, \
                     COALESCE(defining_query_hash, 0) AS defining_query_hash, \
                     storage_fillfactor, \
                     query_complexity_class, row_identity_version, \
                     NULLIF(to_jsonb(st)->>'row_probe_version', '')::smallint AS row_probe_version, \
                     COALESCE(self_heal_work_mem_percent, 100::smallint), \
                     COALESCE(self_heal_lock_backoff_exponent, 0::smallint), \
                     COALESCE(self_heal_success_streak, 0::smallint), \
                     last_error_code, last_error_retryable, defining_search_path, \
                     NULLIF(to_jsonb(st)->'window_strategy', 'null'::jsonb) AS window_strategy, \
                     COALESCE(to_jsonb(st)->>'contract_generation', '1')::bigint AS contract_generation, \
                     COALESCE(to_jsonb(st)->>'orchestration_mode', 'MANAGED') AS orchestration_mode \
                     FROM pgtrickle.pgt_stream_tables st";

// ── StreamTableMeta CRUD ──────────────────────────────────────────────────

impl StreamTableMeta {
    /// Insert a new stream table record. Returns the assigned `pgt_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        pgt_relid: pg_sys::Oid,
        pgt_name: &str,
        pgt_schema: &str,
        defining_query: &str,
        original_query: Option<&str>,
        schedule: Option<String>,
        refresh_mode: RefreshMode,
        functions_used: Option<Vec<String>>,
        topk_limit: Option<i32>,
        topk_order_by: Option<&str>,
        topk_offset: Option<i32>,
        diamond_consistency: DiamondConsistency,
        diamond_schedule_policy: DiamondSchedulePolicy,
        has_keyless_source: bool,
        requested_cdc_mode: Option<&str>,
        is_append_only: bool,
        pooler_compatibility_mode: bool,
        st_partition_key: Option<&str>,
        max_differential_joins: Option<i32>,
        max_delta_fraction: Option<f64>,
        // CORR-1/UX-1 (v0.36.0): temporal IVM mode
        temporal_mode: bool,
        // CORR-2/UX-3 (v0.36.0): columnar storage backend ("heap", "citus", "pg_mooncake")
        storage_backend: &str,
        // HOT-1 (v0.73.0): heap fillfactor for HOT-friendly differential updates
        storage_fillfactor: Option<i32>,
        // LSEC-3 (v0.87.7): the caller's search_path used to resolve `defining_query`
        defining_search_path: &str,
        orchestration_mode: &str,
    ) -> Result<i64, PgTrickleError> {
        // PERF-2: Compute hash of the defining query at INSERT time so that
        // the refresh engine can skip the per-refresh DefaultHasher computation.
        let query_hash = compute_defining_query_hash(defining_query);

        Spi::connect_mut(|client| {
            let row = client
                .update(
                    "INSERT INTO pgtrickle.pgt_stream_tables \
                     (pgt_relid, pgt_name, pgt_schema, defining_query, original_query, schedule, \
                      refresh_mode, functions_used, topk_limit, topk_order_by, topk_offset, \
                      diamond_consistency, diamond_schedule_policy, has_keyless_source, \
                      requested_cdc_mode, is_append_only, pooler_compatibility_mode, \
                      st_partition_key, max_differential_joins, max_delta_fraction, \
                      temporal_mode, storage_backend, defining_query_hash, \
                      storage_fillfactor, row_identity_version, row_probe_version, defining_search_path, \
                      orchestration_mode) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                             $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28) \
                     RETURNING pgt_id",
                    None,
                    &[
                        pgt_relid.into(),
                        pgt_name.into(),
                        pgt_schema.into(),
                        defining_query.into(),
                        original_query.into(),
                        schedule.into(),
                        refresh_mode.as_str().into(),
                        functions_used.into(),
                        topk_limit.into(),
                        topk_order_by.into(),
                        topk_offset.into(),
                        diamond_consistency.as_str().into(),
                        diamond_schedule_policy.as_str().into(),
                        has_keyless_source.into(),
                        requested_cdc_mode.into(),
                        is_append_only.into(),
                        pooler_compatibility_mode.into(),
                        st_partition_key.into(),
                        max_differential_joins.into(),
                        max_delta_fraction.into(),
                        temporal_mode.into(),
                        storage_backend.into(),
                        query_hash.into(),
                        storage_fillfactor.into(),
                        crate::hash::CURRENT_ROW_IDENTITY_VERSION.into(),
                        (crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16).into(),
                        defining_search_path.into(),
                        orchestration_mode.into(),
                    ],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
                .first();

            row.get_one::<i64>()
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::InternalError("INSERT did not return pgt_id".into()))
        })
    }

    /// Look up a stream table by schema-qualified name.
    pub fn get_by_name(schema: &str, name: &str) -> Result<Self, PgTrickleError> {
        Spi::connect(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — fixed SQL and bound values; no identifier interpolation.
            let table = client
                .select(
                    &format!("{STREAM_TABLE_SELECT} WHERE pgt_schema = $1 AND pgt_name = $2"),
                    None,
                    &[schema.into(), name.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            if table.is_empty() {
                return Err(PgTrickleError::NotFound(format!("{}.{}", schema, name)));
            }

            Self::from_spi_table(table)
        })
    }

    /// Look up a stream table by its storage table OID.
    pub fn get_by_relid(relid: pg_sys::Oid) -> Result<Self, PgTrickleError> {
        Spi::connect(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — fixed SQL and bound values; no identifier interpolation.
            let table = client
                .select(
                    &format!("{STREAM_TABLE_SELECT} WHERE pgt_relid = $1"),
                    None,
                    &[relid.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            if table.is_empty() {
                return Err(PgTrickleError::NotFound(format!(
                    "relid={}",
                    relid.to_u32()
                )));
            }

            Self::from_spi_table(table)
        })
    }

    /// Load one graph traversal frontier without filtering by status or mode.
    pub(crate) fn get_by_relids(
        relids: &[u32],
    ) -> Result<std::collections::BTreeMap<u32, Self>, PgTrickleError> {
        let ids = relids.iter().copied().map(i64::from).collect::<Vec<_>>();
        Spi::connect(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — fixed projection and bound array.
            let table = client
                .select(
                    &format!("{STREAM_TABLE_SELECT} WHERE pgt_relid = ANY($1::oid[])"),
                    None,
                    &[ids.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let mut members = std::collections::BTreeMap::new();
            for row in table {
                let meta = Self::from_spi_heap_tuple(&row)?;
                members.insert(meta.pgt_relid.to_u32(), meta);
            }
            Ok(members)
        })
    }

    /// Look up a stream table by its catalog `pgt_id`.
    ///
    /// Returns `Ok(Some(meta))` if found, `Ok(None)` if the row doesn't exist.
    pub fn get_by_id(pgt_id: i64) -> Result<Option<Self>, PgTrickleError> {
        Spi::connect(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — fixed SQL and bound values; no identifier interpolation.
            let table = client
                .select(
                    &format!("{STREAM_TABLE_SELECT} WHERE pgt_id = $1"),
                    None,
                    &[pgt_id.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            if table.is_empty() {
                return Ok(None);
            }

            Self::from_spi_table(table).map(Some)
        })
    }

    /// Get all stream tables (including paused/broken).
    pub fn get_all() -> Result<Vec<Self>, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(STREAM_TABLE_SELECT, None, &[])
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut results = Vec::new();
            for row in table {
                match Self::from_spi_heap_tuple(&row) {
                    Ok(meta) => results.push(meta),
                    Err(e) => {
                        pgrx::warning!("Skipping corrupted ST catalog row in get_all: {}", e);
                    }
                }
            }
            Ok(results)
        })
    }

    /// Get all active stream tables.
    pub fn get_all_active() -> Result<Vec<Self>, PgTrickleError> {
        Spi::connect(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — fixed SQL and bound values; no identifier interpolation.
            let table = client
                .select(
                    &format!("{STREAM_TABLE_SELECT} WHERE status = 'ACTIVE'"),
                    None,
                    &[],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut result = Vec::new();
            for row in table {
                match Self::from_spi_heap_tuple(&row) {
                    Ok(meta) => result.push(meta),
                    Err(e) => {
                        pgrx::warning!("Skipping corrupted ST catalog row: {}", e);
                    }
                }
            }
            Ok(result)
        })
    }

    /// Look up a stream table's `pgt_id` by its storage table OID.
    ///
    /// Lightweight alternative to `get_by_relid` when only the ID is needed.
    pub fn pgt_id_for_relid(relid: pg_sys::Oid) -> Option<i64> {
        Spi::get_one_with_args::<i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = $1",
            &[relid.into()],
        )
        .unwrap_or(None)
    }

    /// Classify a complete set of storage OIDs in one snapshot. An absent row
    /// can mean a base relation, but a failed lookup must never mean that.
    pub(crate) fn pgt_ids_for_relids(
        relids: &[u32],
    ) -> Result<std::collections::HashMap<u32, i64>, PgTrickleError> {
        let mut result = std::collections::HashMap::new();
        if relids.is_empty() {
            return Ok(result);
        }
        let ids = relids.iter().copied().map(i64::from).collect::<Vec<_>>();
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT pgt_relid, pgt_id FROM pgtrickle.pgt_stream_tables \
                     WHERE pgt_relid = ANY($1::oid[])",
                    None,
                    &[ids.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            for row in table {
                let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
                let oid = row.get::<pg_sys::Oid>(1).map_err(map_spi)?;
                let id = row.get::<i64>(2).map_err(map_spi)?;
                let (Some(oid), Some(id)) = (oid, id) else {
                    return Err(PgTrickleError::InternalError(
                        "NULL stream identity in pgt_stream_tables".into(),
                    ));
                };
                result.insert(oid.to_u32(), id);
            }
            Ok(result)
        })
    }

    /// A registered stream edge must resolve even on a no-change refresh.
    pub(crate) fn upstream_ids(
        &self,
        dependencies: &[StDependency],
    ) -> Result<std::collections::HashMap<u32, i64>, PgTrickleError> {
        let oids = dependencies
            .iter()
            .filter(|dep| dep.source_type == "STREAM_TABLE")
            .map(|dep| dep.source_relid.to_u32())
            .collect::<Vec<_>>();
        let ids = Self::pgt_ids_for_relids(&oids)?;
        for oid in oids {
            if !ids.contains_key(&oid) {
                return Err(PgTrickleError::CdcStateInvalid {
                    pgt_id: self.pgt_id,
                    source_name: format!("OID {oid}"),
                    buffer: "stream-table dependency".to_string(),
                    reason: "upstream stream table metadata is missing".to_string(),
                });
            }
        }
        Ok(ids)
    }

    /// Find pgt_ids of stream tables whose `functions_used` array contains
    /// the given function name (case-insensitive match via `@>`).
    /// Used by DDL hooks to detect which STs are affected when a function
    /// is CREATEd OR REPLACEd / ALTERed / DROPped.
    pub fn find_by_function_name(func_name: &str) -> Result<Vec<i64>, PgTrickleError> {
        let lower = func_name.to_lowercase();
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                     WHERE functions_used @> ARRAY[$1]::text[]",
                    None,
                    &[lower.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut ids = Vec::new();
            for row in table {
                if let Ok(Some(id)) = row.get::<i64>(1) {
                    ids.push(id);
                }
            }
            Ok(ids)
        })
    }

    /// Update the status of a stream table.
    pub fn update_status(pgt_id: i64, status: StStatus) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET status = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[status.as_str().into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Mark a ST as populated with a data timestamp after refresh.
    pub fn update_after_refresh(
        pgt_id: i64,
        data_ts: TimestampWithTimeZone,
        rows_affected: Option<i64>,
    ) -> Result<(), PgTrickleError> {
        let epoch = ann_epoch_assignment()?;
        let churn = if epoch.is_empty() {
            ""
        } else if rows_affected.is_some() {
            ANN_CHURN_ADD
        } else {
            ANN_CHURN_UNKNOWN
        };
        // nosemgrep: rust.spi.run_with_args.dynamic-format -- epoch and churn are static SQL fragments; values are bound.
        Spi::run_with_args(
            &format!(
                "UPDATE pgtrickle.pgt_stream_tables \
             SET data_timestamp = $1, is_populated = true, \
             last_refresh_at = now(), consecutive_errors = 0, \
             {epoch} {churn} \
             status = 'ACTIVE', needs_reinit = false, \
             last_error_message = NULL, last_error_at = NULL, \
             updated_at = now() \
             WHERE pgt_id = $2"
            ),
            &[data_ts.into(), pgt_id.into(), rows_affected.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Record a "no data" refresh cycle — the table was verified up-to-date but
    /// no rows were written.  Updates `last_refresh_at` so staleness calculations
    /// see the check, but intentionally preserves `data_timestamp` so that
    /// downstream stream tables (which compare `upstream.data_timestamp > us.data_timestamp`
    /// to detect when a full refresh is needed) do not see a spurious "upstream
    /// changed" signal after a pure no-data verification pass.
    pub fn update_after_no_data_refresh(
        pgt_id: i64,
        storage_rewritten: bool,
    ) -> Result<(), PgTrickleError> {
        // NOTE: intentionally does NOT clear needs_reinit.  A no-data refresh
        // means no rows were written — it must not overwrite a needs_reinit=true
        // flag set by EC-16 function-body-change detection or DDL hooks.  The
        // flag is cleared only by update_after_refresh / store_frontier_and_complete_refresh
        // after an actual full reinitialization succeeds.
        let epoch = if storage_rewritten {
            ann_epoch_assignment()?
        } else {
            ""
        };
        let churn = if epoch.is_empty() {
            ""
        } else {
            ANN_CHURN_UNKNOWN
        };
        // nosemgrep: rust.spi.run_with_args.dynamic-format -- epoch and churn are static SQL fragments; values are bound.
        Spi::run_with_args(
            &format!(
                "UPDATE pgtrickle.pgt_stream_tables \
             SET is_populated = true, \
             last_refresh_at = now(), consecutive_errors = 0, \
             {epoch} {churn} \
             status = 'ACTIVE', \
             last_error_message = NULL, last_error_at = NULL, \
             updated_at = now() \
             WHERE pgt_id = $1"
            ),
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Mark a ST as populated with a data timestamp and store frontier after refresh.
    pub fn update_after_refresh_with_frontier(
        pgt_id: i64,
        data_ts: TimestampWithTimeZone,
        _rows_affected: i64,
        frontier: &Frontier,
    ) -> Result<(), PgTrickleError> {
        let frontier_json = serde_json::to_value(frontier).map_err(|e| {
            PgTrickleError::InternalError(format!("Failed to serialize frontier: {}", e))
        })?;

        let epoch = ann_epoch_assignment()?;
        let churn = if epoch.is_empty() {
            ""
        } else {
            ANN_CHURN_UNKNOWN
        };
        // nosemgrep: rust.spi.run_with_args.dynamic-format -- epoch and churn are static SQL fragments; values are bound.
        Spi::run_with_args(
            &format!(
                "UPDATE pgtrickle.pgt_stream_tables \
             SET data_timestamp = $1, is_populated = true, \
             last_refresh_at = now(), consecutive_errors = 0, \
             {epoch} {churn} \
             status = 'ACTIVE', needs_reinit = false, \
             frontier = $3, updated_at = now() \
             WHERE pgt_id = $2"
            ),
            &[
                data_ts.into(),
                pgt_id.into(),
                pgrx::JsonB(frontier_json).into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Store frontier + mark refresh complete in a single SPI call (S3 optimization).
    ///
    /// Combines `store_frontier()` + `SELECT now()` + `update_after_refresh()`
    /// into one UPDATE ... RETURNING, saving 2 SPI round-trips.
    pub fn store_frontier_and_complete_refresh(
        pgt_id: i64,
        frontier: &Frontier,
        rows_affected: i64,
        finalized_later: bool,
    ) -> Result<TimestampWithTimeZone, PgTrickleError> {
        let frontier_json = serde_json::to_value(frontier).map_err(|e| {
            PgTrickleError::InternalError(format!("Failed to serialize frontier: {}", e))
        })?;

        let epoch = ann_epoch_assignment()?;
        let churn = if epoch.is_empty() || finalized_later {
            ""
        } else {
            ANN_CHURN_UNKNOWN
        };
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format -- epoch and churn are static SQL fragments; values are bound.
        Spi::get_one_with_args::<TimestampWithTimeZone>(
            &format!(
                "UPDATE pgtrickle.pgt_stream_tables \
             SET data_timestamp = now(), is_populated = true, \
             last_refresh_at = now(), consecutive_errors = 0, \
             {epoch} {churn} \
             status = 'ACTIVE', needs_reinit = false, \
             last_error_message = NULL, last_error_at = NULL, \
             frontier = $3, updated_at = now() \
             WHERE pgt_id = $1 \
             RETURNING data_timestamp"
            ),
            &[
                pgt_id.into(),
                rows_affected.into(),
                pgrx::JsonB(frontier_json).into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::NotFound(format!("pgt_id={}", pgt_id)))
    }

    /// Store a frontier for a stream table.
    pub fn store_frontier(pgt_id: i64, frontier: &Frontier) -> Result<(), PgTrickleError> {
        let frontier_json = serde_json::to_value(frontier).map_err(|e| {
            PgTrickleError::InternalError(format!("Failed to serialize frontier: {}", e))
        })?;

        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET frontier = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[pgrx::JsonB(frontier_json).into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Load the frontier for a stream table. Returns None if not yet set.
    pub fn get_frontier(pgt_id: i64) -> Result<Option<Frontier>, PgTrickleError> {
        let json_opt = Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

        match json_opt {
            Some(jsonb) => {
                let frontier: Frontier = serde_json::from_value(jsonb.0).map_err(|e| {
                    PgTrickleError::InternalError(format!("Failed to deserialize frontier: {}", e))
                })?;
                Ok(Some(frontier))
            }
            None => Ok(None),
        }
    }

    // ── COR-001/REL-001 (v0.72.0): Frontier durability design ────────────
    //
    // Decision (ADR-009): Use the canonical single-phase `store_frontier` /
    // `store_frontier_and_complete_refresh` path as the sole frontier
    // persistence mechanism. All refresh paths treat frontier-store failure as
    // refresh failure (the transaction is aborted, rolling back the data change
    // as well).
    //
    // The DUR-1 tentative-frontier design (prepare_frontier /
    // finalize_frontier_and_complete_refresh / reconcile_tentative_frontiers)
    // was removed in v0.72.0 because:
    //
    //   1. No call sites existed — the design was dead code from the start.
    //   2. The recovery query contained invalid SQL (table-name concatenation
    //      `{change_schema}.changes_ || s.pgt_relid::text` is not valid SQL).
    //   3. The schema column `tentative_frontier` still exists for operator
    //      visibility but is never written after v0.72.0.
    //
    // See plans/adrs/ADR-009-frontier-durability.md for the full rationale.

    /// Increment the consecutive error count. Returns the new count.
    pub fn increment_errors(pgt_id: i64) -> Result<i32, PgTrickleError> {
        Spi::get_one_with_args::<i32>(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET consecutive_errors = consecutive_errors + 1, updated_at = now() \
             WHERE pgt_id = $1 \
             RETURNING consecutive_errors",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::NotFound(format!("pgt_id={}", pgt_id)))
    }

    pub fn record_scheduled_failure(
        pgt_id: i64,
        error_code: &str,
        error_message: &str,
        retryable: bool,
        reduce_memory: bool,
        increase_lock_backoff: bool,
    ) -> Result<i32, PgTrickleError> {
        let count = Self::increment_errors(pgt_id)?;
        Spi::get_one_with_args::<i16>(
            "UPDATE pgtrickle.pgt_stream_tables
             SET self_heal_work_mem_percent = CASE WHEN $2 THEN
                     GREATEST(25, FLOOR(self_heal_work_mem_percent * 0.75)::smallint)
                 ELSE self_heal_work_mem_percent END,
                 self_heal_lock_backoff_exponent = CASE WHEN $3 THEN
                     LEAST(6, self_heal_lock_backoff_exponent + 1)
                 ELSE self_heal_lock_backoff_exponent END,
                 self_heal_success_streak = 0,
                 last_error_code = $4,
                 last_error_retryable = $5,
                 last_error_message = $6,
                 last_error_at = now(),
                 updated_at = now()
             WHERE pgt_id = $1
             RETURNING self_heal_work_mem_percent",
            &[
                pgt_id.into(),
                reduce_memory.into(),
                increase_lock_backoff.into(),
                error_code.into(),
                retryable.into(),
                error_message.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::NotFound(format!("pgt_id={pgt_id}")))?;
        Ok(count)
    }

    pub fn record_scheduled_success(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables
             SET consecutive_errors = 0,
                 self_heal_success_streak = CASE
                     WHEN self_heal_work_mem_percent < 100
                       OR self_heal_lock_backoff_exponent > 0
                     THEN LEAST(3, self_heal_success_streak + 1)
                     ELSE 0 END,
                 self_heal_work_mem_percent = CASE
                     WHEN self_heal_success_streak >= 2 THEN 100
                     ELSE self_heal_work_mem_percent END,
                 self_heal_lock_backoff_exponent = CASE
                     WHEN self_heal_success_streak >= 2 THEN 0
                     ELSE self_heal_lock_backoff_exponent END,
                 last_error_code = NULL,
                 last_error_retryable = NULL,
                 last_error_message = NULL,
                 last_error_at = NULL,
                 updated_at = now()
             WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// ERR-1b: Set status to ERROR with an error message and timestamp.
    /// Used for permanent failures that should not be retried.
    pub fn set_error_state(pgt_id: i64, error_message: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET status = 'ERROR', last_error_message = $1, last_error_at = now(), \
             updated_at = now() \
             WHERE pgt_id = $2",
            &[error_message.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// A failed job may only modify the recovery generation present at enqueue.
    /// PostgreSQL rechecks this predicate if a concurrent resume touched the row.
    pub fn set_error_state_if_generation(
        pgt_id: i64,
        error_message: &str,
        recovery_generation: i64,
    ) -> Result<bool, PgTrickleError> {
        Spi::get_one_with_args::<bool>(
            r#"WITH updated AS (
                 UPDATE pgtrickle.pgt_stream_tables
                 SET status = 'ERROR', last_error_message = $1, last_error_at = now(),
                     updated_at = now()
                 WHERE pgt_id = $2 AND recovery_generation = $3
                   AND status IN ('ACTIVE', 'INITIALIZING')
                 RETURNING pgt_id
             )
             SELECT EXISTS (SELECT 1 FROM updated)"#,
            &[
                error_message.into(),
                pgt_id.into(),
                recovery_generation.into(),
            ],
        )
        .map(|updated| updated.unwrap_or(false))
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// The worker performs several bookkeeping SPI writes. Keep the row locked
    /// in the same transaction through all of them, so resume cannot interleave.
    pub fn lock_for_scheduled_failure(
        pgt_id: i64,
        recovery_generation: i64,
    ) -> Result<bool, PgTrickleError> {
        Spi::get_one_with_args::<bool>(
            r#"SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_stream_tables
                 WHERE pgt_id = $1 AND recovery_generation = $2
                   AND status IN ('ACTIVE', 'INITIALIZING')
                 FOR UPDATE
             )"#,
            &[pgt_id.into(), recovery_generation.into()],
        )
        .map(|locked| locked.unwrap_or(false))
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    pub fn set_typed_error(
        pgt_id: i64,
        error_message: &str,
        error_code: &str,
        retryable: bool,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables
             SET status = CASE WHEN $3 THEN status ELSE 'ERROR' END,
                 last_error_message = $1, last_error_at = now(),
                 last_error_code = $2, last_error_retryable = $3,
                 updated_at = now()
             WHERE pgt_id = $4",
            &[
                error_message.into(),
                error_code.into(),
                retryable.into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// ERR-1c: Clear error state (null out last_error_message and last_error_at).
    /// Called when a pipeline-regenerating API call succeeds.
    pub fn clear_error_state(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET last_error_message = NULL, last_error_at = NULL, updated_at = now() \
             WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Delete a stream table record from the catalog.
    pub fn delete(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "DELETE FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Mark a ST for reinitialization (e.g., due to upstream DDL change).
    pub fn mark_for_reinitialize(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET needs_reinit = true,
                 refresh_reason = 'SCHEMA_CHANGED',
                 refresh_reason_detail = 'A catalog or source-definition change requires a FULL rebuild.',
                 updated_at = now() \
             WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    pub fn set_refresh_reason(
        pgt_id: i64,
        reason: &crate::refresh::FullRefreshReason,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables
                SET refresh_reason = $1, refresh_reason_detail = $2, updated_at = now()
              WHERE pgt_id = $3",
            &[
                reason.code.as_str().into(),
                reason.detail.as_str().into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Mark a successfully rebuilt stream table as using the current row
    /// identity encoding.
    pub fn mark_row_identity_reinitialized(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET row_identity_version = $1, row_probe_version = $2, updated_at = now() \
             WHERE pgt_id = $3",
            &[
                crate::hash::CURRENT_ROW_IDENTITY_VERSION.into(),
                (crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16).into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Persist the function source hashes for a stream table (EC-16).
    ///
    /// `hashes_json` is a JSON text string mapping `{ "func_name": "md5hex", ... }`.
    /// Pass `None` to clear (reset) stored hashes (e.g., after a full rebase).
    pub fn update_function_hashes(
        pgt_id: i64,
        hashes_json: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET function_hashes = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[hashes_json.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the per-stream-table requested CDC mode override.
    pub fn update_requested_cdc_mode(
        pgt_id: i64,
        requested_cdc_mode: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET requested_cdc_mode = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[requested_cdc_mode.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// v0.93.0: Persist the durable refresh orchestration owner.
    pub fn update_orchestration_mode(pgt_id: i64, mode: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET orchestration_mode = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[mode.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Bump the semantic contract generation after an upstream DDL change.
    pub fn bump_contract_generation(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET contract_generation = contract_generation + 1, updated_at = now() \
             WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// G12-ERM-1: Record the effective refresh mode used in the most recent refresh.
    ///
    /// `mode` — one of `"FULL"`, `"DIFFERENTIAL"`, `"APPEND_ONLY"`, `"TOP_K"`,
    /// `"NO_DATA"`.  Populated by the scheduler after every completed refresh so
    /// operators can see which mode was actually executed (useful when AUTO
    /// downgrades DIFFERENTIAL → FULL due to adaptive thresholds, CTEs, etc.).
    pub fn update_effective_refresh_mode(pgt_id: i64, mode: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET effective_refresh_mode = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[mode.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Store the query complexity class for a stream table.
    ///
    /// P-2 (v0.78.0): Called at CREATE/ALTER time (and lazily on first refresh
    /// for back-compat) to persist the OpTree-derived complexity label.
    pub fn update_query_complexity_class(pgt_id: i64, class: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET query_complexity_class = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[class.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the append-only flag for a stream table.
    ///
    /// Called by the CDC heuristic fallback when a DELETE or UPDATE is
    /// detected on an append-only stream table, reverting it to MERGE.
    pub fn update_append_only(pgt_id: i64, is_append_only: bool) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET is_append_only = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[is_append_only.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// PB2: Update the pooler compatibility mode flag for a stream table.
    pub fn update_pooler_compatibility_mode(
        pgt_id: i64,
        enabled: bool,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET pooler_compatibility_mode = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[enabled.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// G-7: Update the refresh tier for a stream table.
    pub fn update_refresh_tier(pgt_id: i64, tier: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET refresh_tier = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[tier.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// A1-1c: Update the partition key for a stream table.
    /// Pass `None` to remove partitioning.
    pub fn update_partition_key(
        pgt_id: i64,
        partition_key: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET st_partition_key = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[partition_key.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the SCC identifier for a stream table (CYC-3).
    ///
    /// `scc_id` — the SCC group identifier, or `None` to clear (no cycle).
    pub fn update_scc_id(pgt_id: i64, scc_id: Option<i32>) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET scc_id = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[scc_id.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the last fixpoint iteration count for a stream table (CYC-5).
    ///
    /// Recorded after a successful fixpoint convergence so monitoring can
    /// track how many iterations each SCC member required.
    pub fn update_last_fixpoint_iterations(
        pgt_id: i64,
        iterations: i32,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET last_fixpoint_iterations = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[iterations.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the per-ST adaptive fallback threshold and last FULL refresh time.
    ///
    /// Called after each differential or adaptive-fallback refresh to track
    /// performance and auto-tune the change ratio threshold.
    ///
    /// `auto_threshold` — the new threshold (0.0–1.0), or None to reset to GUC default.
    /// `last_full_ms` — the last observed FULL refresh execution time, or None to keep existing.
    pub fn update_adaptive_threshold(
        pgt_id: i64,
        auto_threshold: Option<f64>,
        last_full_ms: Option<f64>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET auto_threshold = $1, \
                 last_full_ms = COALESCE($2, last_full_ms), \
                 updated_at = now() \
             WHERE pgt_id = $3",
            &[auto_threshold.into(), last_full_ms.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Get the diamond consistency mode for a stream table by pgt_id.
    pub fn get_diamond_consistency(pgt_id: i64) -> Result<DiamondConsistency, PgTrickleError> {
        let val = Spi::get_one_with_args::<String>(
            "SELECT diamond_consistency FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_else(|| "none".into());
        Ok(DiamondConsistency::from_sql_str(&val))
    }

    /// Set the diamond consistency mode for a stream table.
    pub fn set_diamond_consistency(
        pgt_id: i64,
        mode: DiamondConsistency,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET diamond_consistency = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[mode.as_str().into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Get the diamond schedule policy for a stream table by pgt_id.
    pub fn get_diamond_schedule_policy(
        pgt_id: i64,
    ) -> Result<DiamondSchedulePolicy, PgTrickleError> {
        let val = Spi::get_one_with_args::<String>(
            "SELECT diamond_schedule_policy FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_else(|| "fastest".into());
        Ok(DiamondSchedulePolicy::from_sql_str(&val).unwrap_or_default())
    }

    /// Set the diamond schedule policy for a stream table.
    pub fn set_diamond_schedule_policy(
        pgt_id: i64,
        policy: DiamondSchedulePolicy,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET diamond_schedule_policy = $1, updated_at = now() \
             WHERE pgt_id = $2",
            &[policy.as_str().into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    // ── Fuse circuit breaker CRUD ──────────────────────────────────────

    /// FUSE-1: Update fuse configuration for a stream table.
    pub fn update_fuse_config(
        pgt_id: i64,
        fuse_mode: &str,
        fuse_ceiling: Option<i64>,
        fuse_sensitivity: Option<i32>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET fuse_mode = $1, fuse_ceiling = $2, fuse_sensitivity = $3, fuse_over_ceiling_cycles = 0, updated_at = now() \
             WHERE pgt_id = $4",
            &[
                fuse_mode.into(),
                fuse_ceiling.into(),
                fuse_sensitivity.into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// FUSE-5: Blow the fuse for a stream table.
    pub fn blow_fuse(pgt_id: i64, reason: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET fuse_state = 'blown', blown_at = now(), blow_reason = $1, \
             status = 'SUSPENDED', updated_at = now() \
             WHERE pgt_id = $2",
            &[reason.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// FUSE-3: Reset the fuse (re-arm) for a stream table.
    pub fn reset_fuse(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET fuse_state = 'armed', blown_at = NULL, blow_reason = NULL, fuse_over_ceiling_cycles = 0, \
             status = 'ACTIVE', consecutive_errors = 0, updated_at = now() \
             WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// VP-1/VP-2 (v0.47.0): Update post_refresh_action and reindex_drift_threshold.
    pub fn update_post_refresh_options(
        pgt_id: i64,
        post_refresh_action: &str,
        reindex_drift_threshold: Option<f64>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET post_refresh_action = $1, reindex_drift_threshold = $2, updated_at = now() \
             WHERE pgt_id = $3",
            &[
                post_refresh_action.into(),
                reindex_drift_threshold.into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// VP-2 (v0.47.0): Increment rows_changed_since_last_reindex by delta.
    pub fn increment_rows_changed_for_reindex(
        pgt_id: i64,
        delta: i64,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET rows_changed_since_last_reindex = \
               COALESCE(rows_changed_since_last_reindex, 0) + $1, \
             updated_at = now() \
             WHERE pgt_id = $2",
            &[delta.into(), pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// VP-2 (v0.47.0): Reset rows_changed_since_last_reindex to 0 and set last_reindex_at.
    pub fn reset_reindex_drift_counter(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables \
             SET rows_changed_since_last_reindex = 0, \
             last_reindex_at = now(), updated_at = now() \
             WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    // ── Private helpers ────────────────────────────────────────────────

    fn from_spi_table(table: SpiTupleTable<'_>) -> Result<Self, PgTrickleError> {
        let row = table
            .first()
            .get_heap_tuple()
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("SPI query returned no row".into()))?;
        Self::from_spi_heap_tuple(&row)
    }

    /// Extract a StreamTableMeta from an SpiHeapTupleData (from iteration).
    fn from_spi_heap_tuple(row: &SpiHeapTupleData<'_>) -> Result<Self, PgTrickleError> {
        let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());

        let pgt_id = row
            .get::<i64>(1)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("pgt_id is NULL".into()))?;

        let pgt_relid = row
            .get::<pg_sys::Oid>(2)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("pgt_relid is NULL".into()))?;

        let pgt_name = row
            .get::<String>(3)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("pgt_name is NULL".into()))?;

        let pgt_schema = row
            .get::<String>(4)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("pgt_schema is NULL".into()))?;

        let defining_query = row
            .get::<String>(5)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("defining_query is NULL".into()))?;

        let original_query = row.get::<String>(6).map_err(map_spi)?;

        let schedule = row.get::<String>(7).map_err(map_spi)?;

        let refresh_mode_str = row
            .get::<String>(8)
            .map_err(map_spi)?
            .unwrap_or_else(|| "DIFFERENTIAL".into());
        let refresh_mode = RefreshMode::from_str(&refresh_mode_str)?;

        let status_str = row
            .get::<String>(9)
            .map_err(map_spi)?
            .unwrap_or_else(|| "INITIALIZING".into());
        let status = StStatus::from_str(&status_str)?;

        let is_populated = row.get::<bool>(10).map_err(map_spi)?.unwrap_or(false);

        let data_timestamp = row.get::<TimestampWithTimeZone>(11).map_err(map_spi)?;

        let consecutive_errors = row.get::<i32>(12).map_err(map_spi)?.unwrap_or(0);

        let needs_reinit = row.get::<bool>(13).map_err(map_spi)?.unwrap_or(false);

        let frontier_json = row.get::<pgrx::JsonB>(14).map_err(map_spi)?;
        let frontier = frontier_json.and_then(|j| serde_json::from_value(j.0).ok());

        let auto_threshold = row.get::<f64>(15).map_err(map_spi)?;
        let last_full_ms = row.get::<f64>(16).map_err(map_spi)?;
        let functions_used = row.get::<Vec<String>>(17).map_err(map_spi)?;
        let topk_limit = row.get::<i32>(18).map_err(map_spi)?;
        let topk_order_by = row.get::<String>(19).map_err(map_spi)?;
        let topk_offset = row.get::<i32>(20).map_err(map_spi)?;

        let diamond_consistency_str = row
            .get::<String>(21)
            .map_err(map_spi)?
            .unwrap_or_else(|| "none".into());
        let diamond_consistency = DiamondConsistency::from_sql_str(&diamond_consistency_str);

        let diamond_schedule_policy_str = row
            .get::<String>(22)
            .map_err(map_spi)?
            .unwrap_or_else(|| "fastest".into());
        let diamond_schedule_policy =
            DiamondSchedulePolicy::from_sql_str(&diamond_schedule_policy_str).unwrap_or_default();

        let has_keyless_source = row.get::<bool>(23).map_err(map_spi)?.unwrap_or(false);
        let function_hashes = row.get::<String>(24).map_err(map_spi)?;
        let requested_cdc_mode = row.get::<String>(25).map_err(map_spi)?;
        let is_append_only = row.get::<bool>(26).map_err(map_spi)?.unwrap_or(false);
        let scc_id = row.get::<i32>(27).map_err(map_spi)?;
        let last_fixpoint_iterations = row.get::<i32>(28).map_err(map_spi)?;
        let pooler_compatibility_mode = row.get::<bool>(29).map_err(map_spi)?.unwrap_or(false);
        let refresh_tier = row
            .get::<String>(30)
            .map_err(map_spi)?
            .unwrap_or_else(|| "hot".into());
        let fuse_mode = row
            .get::<String>(31)
            .map_err(map_spi)?
            .unwrap_or_else(|| "off".into());
        let fuse_state = row
            .get::<String>(32)
            .map_err(map_spi)?
            .unwrap_or_else(|| "armed".into());
        let fuse_ceiling = row.get::<i64>(33).map_err(map_spi)?;
        let fuse_sensitivity = row.get::<i32>(34).map_err(map_spi)?;
        let blown_at = row.get::<TimestampWithTimeZone>(35).map_err(map_spi)?;
        let blow_reason = row.get::<String>(36).map_err(map_spi)?;
        let st_partition_key = row.get::<String>(37).map_err(map_spi)?;
        let max_differential_joins = row.get::<i32>(38).map_err(map_spi)?;
        let max_delta_fraction = row.get::<f64>(39).map_err(map_spi)?;
        let last_error_message = row.get::<String>(40).map_err(map_spi)?;
        let last_error_at = row.get::<TimestampWithTimeZone>(41).map_err(map_spi)?;
        let downstream_publication_name = row.get::<String>(42).map_err(map_spi)?;
        let freshness_deadline_ms = row.get::<i64>(43).map_err(map_spi)?;
        let st_placement = row
            .get::<String>(44)
            .map_err(map_spi)?
            .unwrap_or_else(|| "local".into());
        let temporal_mode = row.get::<bool>(45).map_err(map_spi)?.unwrap_or(false);
        let storage_backend = row
            .get::<String>(46)
            .map_err(map_spi)?
            .unwrap_or_else(|| "heap".into());
        let post_refresh_action = row
            .get::<String>(47)
            .map_err(map_spi)?
            .unwrap_or_else(|| "none".into());
        let reindex_drift_threshold = row.get::<f64>(48).map_err(map_spi)?;
        let rows_changed_since_last_reindex = row.get::<i64>(49).map_err(map_spi)?.unwrap_or(0);
        let last_reindex_at = row.get::<TimestampWithTimeZone>(50).map_err(map_spi)?;
        let defining_query_hash = row.get::<i64>(51).map_err(map_spi)?.unwrap_or(0);
        let storage_fillfactor = row.get::<i32>(52).map_err(map_spi)?;
        let query_complexity_class = row.get::<String>(53).map_err(map_spi)?;
        let row_identity_version = row.get::<i16>(54).map_err(map_spi)?;
        let row_probe_version = row.get::<i16>(55).map_err(map_spi)?;
        let self_heal_work_mem_percent = row.get::<i16>(56).map_err(map_spi)?.unwrap_or(100);
        let self_heal_lock_backoff_exponent = row.get::<i16>(57).map_err(map_spi)?.unwrap_or(0);
        let self_heal_success_streak = row.get::<i16>(58).map_err(map_spi)?.unwrap_or(0);
        let last_error_code = row.get::<String>(59).map_err(map_spi)?;
        let last_error_retryable = row.get::<bool>(60).map_err(map_spi)?;
        let defining_search_path = row
            .get::<String>(61)
            .map_err(map_spi)?
            .ok_or_else(|| PgTrickleError::InternalError("defining_search_path is NULL".into()))?;
        let window_strategy = row
            .get::<pgrx::JsonB>(62)
            .map_err(map_spi)?
            .map(|json| WindowStrategyPlan::from_json(json.0))
            .transpose()
            .map_err(|reason| PgTrickleError::WindowStateInvalid {
                pgt_id,
                node_ordinal: -1,
                spec_ordinal: -1,
                reason,
            })?;
        let contract_generation = row.get::<i64>(63).map_err(map_spi)?.unwrap_or(1);
        let orchestration_mode = row
            .get::<String>(64)
            .map_err(map_spi)?
            .unwrap_or_else(|| "MANAGED".to_string());

        Ok(StreamTableMeta {
            pgt_id,
            pgt_relid,
            pgt_name,
            pgt_schema,
            defining_query,
            original_query,
            schedule,
            refresh_mode,
            status,
            is_populated,
            data_timestamp,
            consecutive_errors,
            needs_reinit,
            auto_threshold,
            last_full_ms,
            functions_used,
            frontier,
            topk_limit,
            topk_order_by,
            topk_offset,
            diamond_consistency,
            diamond_schedule_policy,
            has_keyless_source,
            function_hashes,
            requested_cdc_mode,
            is_append_only,
            scc_id,
            last_fixpoint_iterations,
            pooler_compatibility_mode,
            refresh_tier,
            fuse_mode,
            fuse_state,
            fuse_ceiling,
            fuse_sensitivity,
            blown_at,
            blow_reason,
            st_partition_key,
            max_differential_joins,
            max_delta_fraction,
            last_error_message,
            last_error_at,
            downstream_publication_name,
            freshness_deadline_ms,
            st_placement,
            temporal_mode,
            storage_backend,
            post_refresh_action,
            reindex_drift_threshold,
            rows_changed_since_last_reindex,
            last_reindex_at,
            defining_query_hash,
            storage_fillfactor,
            query_complexity_class,
            row_identity_version,
            row_probe_version,
            self_heal_work_mem_percent,
            self_heal_lock_backoff_exponent,
            self_heal_success_streak,
            last_error_code,
            last_error_retryable,
            defining_search_path,
            window_strategy,
            orchestration_mode,
            contract_generation,
        })
    }
}

// ── Dependency CRUD ────────────────────────────────────────────────────────

impl StDependency {
    /// Insert a dependency edge.
    pub fn insert(
        pgt_id: i64,
        source_relid: pg_sys::Oid,
        source_type: &str,
        columns_used: Option<Vec<String>>,
    ) -> Result<(), PgTrickleError> {
        Self::insert_with_snapshot(pgt_id, source_relid, source_type, columns_used, None, None)
    }

    /// Delete all dependency edges for a stream table.
    pub fn delete_for_st(pgt_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "DELETE FROM pgtrickle.pgt_dependencies WHERE pgt_id = $1",
            &[pgt_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Lock every upstream stream-table catalog row before changing dependency
    /// edges, in `pgt_id` order so cutover and topology changes share an order.
    pub fn lock_stream_table_sources(
        sources: &[(pg_sys::Oid, String)],
    ) -> Result<(), PgTrickleError> {
        Self::lock_stream_table_topology(&[], sources)
    }

    /// Lock an existing consumer and all stream-table sources in the same
    /// `pgt_id` order used by shadow cutover.
    pub fn lock_stream_table_consumer(
        consumer: (i64, pg_sys::Oid),
        sources: &[(pg_sys::Oid, String)],
    ) -> Result<(), PgTrickleError> {
        Self::lock_stream_table_topology(&[consumer], sources)
    }

    /// Lock a full drop plan together so a node never upgrades from a source
    /// share lock to a consumer update lock after destructive DDL begins.
    pub fn lock_stream_table_consumers(
        consumers: &[(i64, pg_sys::Oid)],
        sources: &[(pg_sys::Oid, String)],
    ) -> Result<(), PgTrickleError> {
        Self::lock_stream_table_topology(consumers, sources)
    }

    fn lock_stream_table_topology(
        consumers: &[(i64, pg_sys::Oid)],
        sources: &[(pg_sys::Oid, String)],
    ) -> Result<(), PgTrickleError> {
        let mut participants = std::collections::BTreeMap::new();
        for (relid, source_type) in sources {
            if source_type != "STREAM_TABLE" {
                continue;
            }
            let pgt_id = StreamTableMeta::pgt_id_for_relid(*relid).ok_or_else(|| {
                PgTrickleError::InvalidArgument(format!(
                    "stream-table source OID {} changed while updating dependencies",
                    relid.to_u32()
                ))
            })?;
            if let Some((old_relid, _)) = participants.get(&pgt_id) {
                if *old_relid != *relid {
                    return Err(PgTrickleError::InternalError(format!(
                        "multiple storage OIDs resolved to stream table pgt_id={pgt_id}"
                    )));
                }
            } else {
                participants.insert(pgt_id, (*relid, false));
            }
        }

        for &(consumer_id, consumer_relid) in consumers {
            if let Some((old_relid, is_consumer)) = participants.get_mut(&consumer_id) {
                if *old_relid != consumer_relid {
                    return Err(PgTrickleError::InternalError(format!(
                        "consumer pgt_id={consumer_id} is also listed with another storage OID"
                    )));
                }
                *is_consumer = true;
            } else {
                participants.insert(consumer_id, (consumer_relid, true));
            }
        }

        for pgt_id in participants.keys() {
            Spi::run_with_args(
                "SELECT pg_catalog.pg_advisory_xact_lock($1)",
                &[(*pgt_id).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        for (pgt_id, (expected_relid, is_consumer)) in participants {
            let lock = if is_consumer { "UPDATE" } else { "SHARE" };
            let sql = format!(
                "SELECT pgt_relid FROM pgtrickle.pgt_stream_tables \
                 WHERE pgt_id = $1 FOR {lock}"
            );
            let actual_relid = Spi::get_one_with_args::<pg_sys::Oid>(&sql, &[pgt_id.into()])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if actual_relid != Some(expected_relid) {
                return Err(PgTrickleError::InvalidArgument(format!(
                    "stream-table topology participant pgt_id={pgt_id} changed storage while updating dependencies"
                )));
            }
        }
        Ok(())
    }

    /// Insert a dependency edge with column snapshot and schema fingerprint.
    pub fn insert_with_snapshot(
        pgt_id: i64,
        source_relid: pg_sys::Oid,
        source_type: &str,
        columns_used: Option<Vec<String>>,
        column_snapshot: Option<pgrx::JsonB>,
        schema_fingerprint: Option<String>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "INSERT INTO pgtrickle.pgt_dependencies \
             (pgt_id, source_relid, source_type, cdc_mode, columns_used, \
              column_snapshot, schema_fingerprint, source_stable_name) \
             VALUES ($1, $2, $3, 'TRIGGER', $4, $5, $6, \
                     pgtrickle.source_stable_name($2)) \
             ON CONFLICT DO NOTHING",
            &[
                pgt_id.into(),
                source_relid.into(),
                source_type.into(),
                columns_used.into(),
                column_snapshot.into(),
                schema_fingerprint.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the CDC mode and related fields for a dependency.
    pub fn update_cdc_mode(
        pgt_id: i64,
        source_relid: pg_sys::Oid,
        cdc_mode: CdcMode,
        slot_name: Option<&str>,
        decoder_confirmed_lsn: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_dependencies \
             SET cdc_mode = $1, slot_name = $2, decoder_confirmed_lsn = $3::pg_lsn, \
                 transition_started_at = CASE WHEN $1 = 'TRANSITIONING' THEN now() ELSE NULL END \
             WHERE pgt_id = $4 AND source_relid = $5",
            &[
                cdc_mode.as_str().into(),
                slot_name.into(),
                decoder_confirmed_lsn.into(),
                pgt_id.into(),
                source_relid.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Update the CDC mode and related fields for all dependencies of a source.
    pub fn update_cdc_mode_for_source(
        source_relid: pg_sys::Oid,
        cdc_mode: CdcMode,
        slot_name: Option<&str>,
        decoder_confirmed_lsn: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_dependencies \
             SET cdc_mode = $1, slot_name = $2, decoder_confirmed_lsn = $3::pg_lsn, \
                 transition_started_at = CASE WHEN $1 = 'TRANSITIONING' THEN now() ELSE NULL END \
             WHERE source_relid = $4",
            &[
                cdc_mode.as_str().into(),
                slot_name.into(),
                decoder_confirmed_lsn.into(),
                source_relid.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Store or clear the exact WAL handoff proof for a source.
    pub fn set_cutover_for_source(
        source_relid: pg_sys::Oid,
        target: Option<&str>,
        lsn: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_dependencies \
             SET cutover_target = $1, cutover_lsn = $2::pg_lsn \
             WHERE source_relid = $3",
            &[target.into(), lsn.into(), source_relid.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Resolve the requested CDC mode for a source across all deferred STs.
    ///
    /// A trigger request wins for shared sources because WAL transition drops
    /// the source trigger. Otherwise preserve an explicit `wal` request, then
    /// `auto`, so the scheduler can use receipt-backed logical decoding.
    /// Returns `None` when no deferred TABLE dependencies exist.
    pub fn effective_requested_mode_for_source(
        source_relid: pg_sys::Oid,
    ) -> Result<Option<String>, PgTrickleError> {
        Spi::get_one_with_args::<String>(
            "SELECT CASE \
                    WHEN bool_or(lower(COALESCE(st.requested_cdc_mode, current_setting('pg_trickle.cdc_mode'))) = 'trigger') THEN 'trigger' \
                    WHEN bool_or(lower(COALESCE(st.requested_cdc_mode, current_setting('pg_trickle.cdc_mode'))) = 'wal') THEN 'wal' \
                    WHEN bool_or(lower(COALESCE(st.requested_cdc_mode, current_setting('pg_trickle.cdc_mode'))) = 'auto') THEN 'auto' \
                    ELSE NULL \
                END \
             FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id \
             WHERE d.source_relid = $1 \
               AND d.source_type = 'TABLE' \
               AND st.refresh_mode <> 'IMMEDIATE'",
            &[source_relid.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Resolve the active CDC mode for a source across all deferred STs.
    ///
    /// A source is considered trigger-based only when every deferred TABLE
    /// dependency currently uses triggers. Mixed or transitioning states stay
    /// conservative for DDL handling.
    /// Returns `None` when no deferred TABLE dependencies exist.
    pub fn effective_cdc_mode_for_source(
        source_relid: pg_sys::Oid,
    ) -> Result<Option<String>, PgTrickleError> {
        Spi::get_one_with_args::<String>(
            "SELECT CASE \
                    WHEN count(*) = 0 THEN NULL \
                    WHEN bool_and(d.cdc_mode = 'TRIGGER') THEN 'trigger' \
                    WHEN bool_or(d.cdc_mode = 'WAL') THEN 'wal' \
                    ELSE 'transitioning' \
                END \
             FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id \
             WHERE d.source_relid = $1 \
               AND d.source_type = 'TABLE' \
               AND st.refresh_mode <> 'IMMEDIATE'",
            &[source_relid.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Get all dependencies for a stream table.
    pub fn get_for_st(pgt_id: i64) -> Result<Vec<Self>, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT pgt_id, source_relid, source_type, columns_used, \
                            cdc_mode, slot_name, decoder_confirmed_lsn::text, \
                            transition_started_at::text, cutover_target, cutover_lsn::text, \
                            column_snapshot, schema_fingerprint, source_stable_name, \
                            COALESCE(source_placement, 'local') AS source_placement \
                     FROM pgtrickle.pgt_dependencies WHERE pgt_id = $1",
                    None,
                    &[pgt_id.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut result = Vec::new();
            for row in table {
                let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
                let pgt_id = row.get::<i64>(1).map_err(map_spi)?.unwrap_or(0);
                let source_relid = row
                    .get::<pg_sys::Oid>(2)
                    .map_err(map_spi)?
                    .unwrap_or(pg_sys::InvalidOid);
                let source_type = row.get::<String>(3).map_err(map_spi)?.unwrap_or_default();
                let columns_used = row.get::<Vec<String>>(4).map_err(map_spi)?;
                let cdc_mode_str = row.get::<String>(5).map_err(map_spi)?.unwrap_or_default();
                let slot_name = row.get::<String>(6).map_err(map_spi)?;
                let decoder_confirmed_lsn = row.get::<String>(7).map_err(map_spi)?;
                let transition_started_at = row.get::<String>(8).map_err(map_spi)?;
                let cutover_target = row.get::<String>(9).map_err(map_spi)?;
                let cutover_lsn = row.get::<String>(10).map_err(map_spi)?;
                let column_snapshot = row.get::<pgrx::JsonB>(11).map_err(map_spi)?.map(|jb| jb.0);
                let schema_fingerprint = row.get::<String>(12).map_err(map_spi)?;
                let source_stable_name = row.get::<String>(13).map_err(map_spi)?;
                let source_placement = row
                    .get::<String>(14)
                    .map_err(map_spi)?
                    .unwrap_or_else(|| "local".to_string());
                result.push(StDependency {
                    pgt_id,
                    source_relid,
                    source_type,
                    columns_used,
                    column_snapshot,
                    schema_fingerprint,
                    cdc_mode: CdcMode::from_str(&cdc_mode_str),
                    slot_name,
                    decoder_confirmed_lsn,
                    transition_started_at,
                    cutover_target,
                    cutover_lsn,
                    source_stable_name,
                    source_placement,
                });
            }
            Ok(result)
        })
    }

    /// PERF-002 (v0.70.0): Batch-load dependencies for multiple stream tables
    /// in a single SPI round-trip. Returns a `HashMap<pgt_id, Vec<StDependency>>`.
    ///
    /// Used by the fused eligibility checker to preload all dependency rows
    /// before the eligibility loop, eliminating the O(N) per-node SPI fan-out.
    pub fn get_for_sts(
        pgt_ids: &[i64],
    ) -> Result<std::collections::HashMap<i64, Vec<Self>>, PgTrickleError> {
        if pgt_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        // Build a VALUES list to avoid binding an array parameter.
        let id_list = pgt_ids
            .iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(",");
        // nosemgrep: rust.spi.query.dynamic-format — pgt_ids are i64 (not user input).
        let sql = format!(
            "SELECT pgt_id, source_relid, source_type, columns_used, \
                    cdc_mode, slot_name, decoder_confirmed_lsn::text, \
                    transition_started_at::text, cutover_target, cutover_lsn::text, \
                    column_snapshot, schema_fingerprint, source_stable_name, \
                    COALESCE(source_placement, 'local') AS source_placement \
             FROM pgtrickle.pgt_dependencies WHERE pgt_id IN ({id_list})"
        );
        Spi::connect(|client| {
            let table = client
                .select(&sql, None, &[])
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut map: std::collections::HashMap<i64, Vec<Self>> =
                std::collections::HashMap::new();
            for row in table {
                let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
                let pgt_id = row.get::<i64>(1).map_err(map_spi)?.unwrap_or(0);
                let source_relid = row
                    .get::<pg_sys::Oid>(2)
                    .map_err(map_spi)?
                    .unwrap_or(pg_sys::InvalidOid);
                let source_type = row.get::<String>(3).map_err(map_spi)?.unwrap_or_default();
                let columns_used = row.get::<Vec<String>>(4).map_err(map_spi)?;
                let cdc_mode_str = row.get::<String>(5).map_err(map_spi)?.unwrap_or_default();
                let slot_name = row.get::<String>(6).map_err(map_spi)?;
                let decoder_confirmed_lsn = row.get::<String>(7).map_err(map_spi)?;
                let transition_started_at = row.get::<String>(8).map_err(map_spi)?;
                let cutover_target = row.get::<String>(9).map_err(map_spi)?;
                let cutover_lsn = row.get::<String>(10).map_err(map_spi)?;
                let column_snapshot = row.get::<pgrx::JsonB>(11).map_err(map_spi)?.map(|jb| jb.0);
                let schema_fingerprint = row.get::<String>(12).map_err(map_spi)?;
                let source_stable_name = row.get::<String>(13).map_err(map_spi)?;
                let source_placement = row
                    .get::<String>(14)
                    .map_err(map_spi)?
                    .unwrap_or_else(|| "local".to_string());
                map.entry(pgt_id).or_default().push(StDependency {
                    pgt_id,
                    source_relid,
                    source_type,
                    columns_used,
                    column_snapshot,
                    schema_fingerprint,
                    cdc_mode: CdcMode::from_str(&cdc_mode_str),
                    slot_name,
                    decoder_confirmed_lsn,
                    transition_started_at,
                    cutover_target,
                    cutover_lsn,
                    source_stable_name,
                    source_placement,
                });
            }
            Ok(map)
        })
    }

    /// Get all dependencies across all STs (for building the full DAG).
    pub fn get_all() -> Result<Vec<Self>, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT pgt_id, source_relid, source_type, columns_used, \
                            cdc_mode, slot_name, decoder_confirmed_lsn::text, \
                            transition_started_at::text, cutover_target, cutover_lsn::text, \
                            column_snapshot, schema_fingerprint, source_stable_name, \
                            COALESCE(source_placement, 'local') AS source_placement \
                     FROM pgtrickle.pgt_dependencies",
                    None,
                    &[],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut result = Vec::new();
            for row in table {
                let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
                let pgt_id = row.get::<i64>(1).map_err(map_spi)?.unwrap_or(0);
                let source_relid = row
                    .get::<pg_sys::Oid>(2)
                    .map_err(map_spi)?
                    .unwrap_or(pg_sys::InvalidOid);
                let source_type = row.get::<String>(3).map_err(map_spi)?.unwrap_or_default();
                let columns_used = row.get::<Vec<String>>(4).map_err(map_spi)?;
                let cdc_mode_str = row.get::<String>(5).map_err(map_spi)?.unwrap_or_default();
                let slot_name = row.get::<String>(6).map_err(map_spi)?;
                let decoder_confirmed_lsn = row.get::<String>(7).map_err(map_spi)?;
                let transition_started_at = row.get::<String>(8).map_err(map_spi)?;
                let cutover_target = row.get::<String>(9).map_err(map_spi)?;
                let cutover_lsn = row.get::<String>(10).map_err(map_spi)?;
                let column_snapshot = row.get::<pgrx::JsonB>(11).map_err(map_spi)?.map(|jb| jb.0);
                let schema_fingerprint = row.get::<String>(12).map_err(map_spi)?;
                let source_stable_name = row.get::<String>(13).map_err(map_spi)?;
                let source_placement = row
                    .get::<String>(14)
                    .map_err(map_spi)?
                    .unwrap_or_else(|| "local".to_string());
                result.push(StDependency {
                    pgt_id,
                    source_relid,
                    source_type,
                    columns_used,
                    column_snapshot,
                    schema_fingerprint,
                    cdc_mode: CdcMode::from_str(&cdc_mode_str),
                    slot_name,
                    decoder_confirmed_lsn,
                    transition_started_at,
                    cutover_target,
                    cutover_lsn,
                    source_stable_name,
                    source_placement,
                });
            }
            Ok(result)
        })
    }

    /// Return the `pgt_id`s of all stream tables that depend on the given
    /// `source_relid` as a `STREAM_TABLE` source.
    ///
    /// Used by `drop_stream_table` to implement CASCADE: dropping a stream
    /// table also drops every stream table downstream of it.
    pub fn get_downstream_pgt_ids(source_relid: pg_sys::Oid) -> Result<Vec<i64>, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT DISTINCT pgt_id \
                     FROM pgtrickle.pgt_dependencies \
                     WHERE source_relid = $1 AND source_type = 'STREAM_TABLE'",
                    None,
                    &[source_relid.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            let mut result = Vec::new();
            for row in table {
                let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
                if let Some(id) = row.get::<i64>(1).map_err(map_spi)? {
                    result.push(id);
                }
            }
            Ok(result)
        })
    }

    /// Return the **union** of `columns_used` recorded across all stream tables
    /// that depend on `source_oid` as a base-table source.
    ///
    /// This is the catalog read for F15 (Selective CDC Column Capture). When
    /// every downstream ST has a non-NULL `columns_used`, the result is the
    /// minimal set of columns that must be present in the CDC change buffer.
    ///
    /// Returns `None` when *any* dependency has `columns_used = NULL` (meaning
    /// "all columns are needed" — the ST was created without AST column
    /// tracking, e.g. `SELECT *`). Callers must treat `None` as "track
    /// everything".
    pub fn union_referenced_columns_for_source(
        source_oid: pg_sys::Oid,
    ) -> Result<Option<Vec<String>>, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT d.columns_used \
                     FROM pgtrickle.pgt_dependencies d \
                     JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id \
                     WHERE d.source_relid = $1 \
                       AND d.source_type IN ('TABLE', 'FOREIGN_TABLE') \
                       AND st.status IN ('ACTIVE', 'INITIALIZING')",
                    None,
                    &[source_oid.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            let mut union: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
            let mut found_any = false;

            for row in table {
                found_any = true;
                let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
                match row.get::<Vec<String>>(1).map_err(map_spi)? {
                    // NULL columns_used → ST needs all columns; bail out early.
                    None => return Ok(None),
                    Some(cols) => {
                        for c in cols {
                            union.insert(c);
                        }
                    }
                }
            }

            if !found_any {
                // No dependencies yet (called before the ST insert) — return None
                // so the caller falls back to full column tracking.
                return Ok(None);
            }

            Ok(Some(union.into_iter().collect()))
        })
    }
}

// ── Column snapshot helpers ────────────────────────────────────────────────

/// Build a JSONB column snapshot and SHA-256 fingerprint for a source table.
///
/// Queries `pg_attribute` for the current column set (name, type OID, ordinal
/// position) and returns `(snapshot_jsonb, sha256_hex)`.
///
/// F49: Generated (STORED/VIRTUAL) columns are excluded to align with
/// `resolve_source_column_defs()` which also filters `attgenerated != ''`.
/// This ensures the snapshot matches the columns tracked in the change
/// buffer table, preventing false schema-change alerts.
///
/// The snapshot is a JSON object containing column metadata, RLS state,
/// partition child count, and the ancestry and bounds of partition descendants.
/// The descendant metadata is deliberately excluded from the schema fingerprint:
/// it is a pre-DROP lookup and does not change the existing fingerprint contract.
///
/// Used at creation time to record the source schema in `pgt_dependencies`
/// so `detect_schema_change_kind()` can compare against the current catalog.
#[cfg(not(test))]
pub fn build_column_snapshot(
    source_oid: pg_sys::Oid,
) -> Result<(pgrx::JsonB, String), PgTrickleError> {
    use sha2::{Digest, Sha256};

    let sql = format!(
        "SELECT attname::text, atttypid::int, attnum::int \
         FROM pg_attribute \
         WHERE attrelid = {} AND attnum > 0 AND NOT attisdropped \
           AND attgenerated = '' \
         ORDER BY attnum",
        source_oid.to_u32(),
    );

    let entries: Vec<serde_json::Value> = Spi::connect(|client| {
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut out = Vec::new();
        for row in result {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let type_oid: i32 = row
                .get(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0);
            let ordinal: i32 = row
                .get(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0);
            out.push(serde_json::json!({
                "name": name,
                "type_oid": type_oid,
                "ordinal": ordinal,
            }));
        }
        Ok(out)
    })?;

    // Include RLS state so the fingerprint changes when RLS is toggled.
    let (rls_enabled, rls_forced) = query_rls_flags(source_oid)?;

    // PT2: Include partition child count so the fingerprint changes when
    // ATTACH/DETACH PARTITION modifies the partition structure.
    let partition_child_count = query_partition_child_count(source_oid)?;
    let owner = query_source_owner(source_oid)?;

    let mut snapshot_obj = serde_json::json!({
        "columns": entries,
        "rls_enabled": rls_enabled,
        "rls_forced": rls_forced,
        "partition_child_count": partition_child_count,
        "owner": owner,
    });

    // Keep the schema fingerprint byte-for-byte compatible with prior
    // releases. Descendant OIDs are checked separately by the DDL tracker.
    let json_str = serde_json::to_string(&snapshot_obj)
        .map_err(|e| PgTrickleError::InternalError(format!("JSON serialization failed: {e}")))?;

    let mut hasher = Sha256::new();
    hasher.update(json_str.as_bytes());
    let hash = hasher.finalize();
    let fingerprint = hash.iter().fold(String::with_capacity(64), |mut s, b| {
        use std::fmt::Write;
        let _ = write!(s, "{b:02x}");
        s
    });

    // PostgreSQL has already deleted pg_inherits rows by sql_drop. Preserve
    // the bound node as well as ancestry before that DDL, without deparsing
    // timestamp bounds using the session's time zone or DateStyle.
    let is_hypertable = crate::cdc::is_timescaledb_hypertable(source_oid)?;
    let source_kind = source_kind_from_relkind(
        Spi::get_one_with_args::<String>(
            "SELECT relkind::text FROM pg_catalog.pg_class WHERE oid = $1",
            &[source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .as_deref(),
        is_hypertable,
    );
    let (oids, descendants) =
        query_partition_snapshot(source_oid, source_kind == SourceKind::TimescaleHypertable)?;
    snapshot_obj["partition_descendant_oids"] = oids;
    snapshot_obj["partition_descendants"] = descendants;
    snapshot_obj["is_hypertable"] = serde_json::json!(is_hypertable);
    snapshot_obj["source_kind"] = serde_json::json!(source_kind.as_str());
    if source_kind == SourceKind::TimescaleHypertable {
        snapshot_obj["hypertable_capture_version"] = serde_json::json!(2);
    }
    let snapshot = pgrx::JsonB(snapshot_obj);
    Ok((snapshot, fingerprint))
}

#[cfg(not(test))]
fn query_partition_snapshot(
    source_oid: pg_sys::Oid,
    is_hypertable: bool,
) -> Result<(serde_json::Value, serde_json::Value), PgTrickleError> {
    Spi::connect(|client| {
        let mut rows = client
            .select(
                "WITH RECURSIVE descendants(relid, parent_oid) AS ( \
                   SELECT inhrelid, inhparent FROM pg_catalog.pg_inherits WHERE inhparent = $1 \
                   UNION ALL \
                   SELECT i.inhrelid, i.inhparent FROM pg_catalog.pg_inherits i \
                   JOIN descendants d ON i.inhparent = d.relid \
                 ) \
                 SELECT COALESCE(jsonb_agg(DISTINCT d.relid::bigint ORDER BY d.relid::bigint), '[]'::jsonb), \
                        COALESCE(jsonb_agg(jsonb_build_object( \
                          'oid', d.relid::bigint, 'parent_oid', d.parent_oid::bigint, \
                          'bound_node', c.relpartbound::text, 'relkind', c.relkind::text \
                        ) ORDER BY d.relid, d.parent_oid), '[]'::jsonb) \
                 FROM descendants d JOIN pg_catalog.pg_class c ON c.oid = d.relid",
                None,
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let row = rows.next().ok_or_else(|| {
            PgTrickleError::InternalError("partition snapshot query returned no row".into())
        })?;
        let oids = row
            .get::<pgrx::JsonB>(1)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing partition OIDs".into()))?;
        let mut descendants = row
            .get::<pgrx::JsonB>(2)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing partition bounds".into()))?;
        let entries = descendants.0.as_array_mut().ok_or_else(|| {
            PgTrickleError::InternalError("invalid partition snapshot array".into())
        })?;
        for entry in entries {
            let range = entry
                .get("bound_node")
                .and_then(serde_json::Value::as_str)
                .and_then(crate::dvm::retention::decode_catalog_range)
                .unwrap_or(serde_json::Value::Null);
            entry["range"] = range;
        }
        let mut descendants = descendants.0;
        if is_hypertable {
            let logical_chunks = query_timescaledb_logical_chunks(source_oid)?;
            let entries = descendants.as_array_mut().ok_or_else(|| {
                PgTrickleError::InternalError("invalid partition snapshot array".into())
            })?;
            let mut by_oid = std::collections::BTreeMap::new();
            for chunk in logical_chunks {
                let oid = chunk
                    .get("oid")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| {
                        PgTrickleError::InternalError(
                            "TimescaleDB chunk metadata has an invalid relation OID".into(),
                        )
                    })?;
                if chunk
                    .get("chunk_creation_time")
                    .is_none_or(serde_json::Value::is_null)
                    || chunk
                        .get("is_compressed")
                        .and_then(serde_json::Value::as_bool)
                        .is_none()
                {
                    return Err(PgTrickleError::InternalError(format!(
                        "TimescaleDB chunk {oid} has incomplete logical metadata"
                    )));
                }
                if by_oid.insert(oid, chunk).is_some() {
                    return Err(PgTrickleError::InternalError(format!(
                        "TimescaleDB reports duplicate logical chunk {oid}"
                    )));
                }
            }
            if by_oid.len() != entries.len() {
                return Err(PgTrickleError::InternalError(format!(
                    "TimescaleDB logical chunk metadata disagrees with inheritance topology for source {}",
                    source_oid.to_u32()
                )));
            }
            for entry in entries {
                let oid = entry
                    .get("oid")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| {
                        PgTrickleError::InternalError(
                            "partition snapshot has an invalid relation OID".into(),
                        )
                    })?;
                let chunk = by_oid.remove(&oid).ok_or_else(|| {
                    PgTrickleError::InternalError(format!(
                        "inheritance descendant {oid} is absent from TimescaleDB logical chunk metadata"
                    ))
                })?;
                if entry.get("parent_oid") != chunk.get("parent_oid") {
                    return Err(PgTrickleError::InternalError(format!(
                        "TimescaleDB chunk {oid} has contradictory parent metadata"
                    )));
                }
                for key in [
                    "chunk_creation_time",
                    "is_compressed",
                    "storage_identity",
                    "range_start",
                    "range_end",
                    "primary_dimension",
                ] {
                    entry[key] = chunk.get(key).cloned().unwrap_or(serde_json::Value::Null);
                }
            }
        }
        Ok((oids.0, descendants))
    })
}

/// Return the current logical hypertable members from the topology provider
/// used by CDC reconciliation. This is an observation, not a protected cut.
#[cfg(not(test))]
pub(crate) fn current_hypertable_chunk_oids(
    source_oid: pg_sys::Oid,
) -> Result<Vec<u32>, PgTrickleError> {
    if !crate::cdc::is_timescaledb_hypertable(source_oid)? {
        return Err(PgTrickleError::InvalidArgument(
            "retention source is not an authentic TimescaleDB hypertable".into(),
        ));
    }
    let (oids, _) = query_partition_snapshot(source_oid, true)?;
    let values = oids.as_array().ok_or_else(|| {
        PgTrickleError::InternalError("invalid logical hypertable member list".into())
    })?;
    let mut seen = std::collections::HashSet::with_capacity(values.len());
    values
        .iter()
        .map(|value| {
            let oid = value
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .filter(|oid| *oid != 0)
                .ok_or_else(|| {
                    PgTrickleError::InternalError("invalid logical hypertable member OID".into())
                })?;
            if !seen.insert(oid) {
                return Err(PgTrickleError::InternalError(format!(
                    "duplicate logical hypertable member OID {oid}"
                )));
            }
            Ok(oid)
        })
        .collect()
}

#[cfg(not(test))]
fn query_timescaledb_logical_chunks(
    source_oid: pg_sys::Oid,
) -> Result<Vec<serde_json::Value>, PgTrickleError> {
    if !crate::cdc::trusted_timescaledb_chunks_available()? {
        return Err(PgTrickleError::InternalError(
            "trusted TimescaleDB logical chunk metadata is unavailable".into(),
        ));
    }
    let rows = Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'oid', c.oid::bigint, 'parent_oid', i.inhparent::bigint, \
             'chunk_creation_time', extract(epoch FROM ch.chunk_creation_time)::text, \
             'is_compressed', ch.is_compressed, \
             'storage_identity', pg_catalog.pg_relation_filenode(c.oid)::bigint, \
             'range_start', ch.range_start, 'range_end', ch.range_end, \
             'primary_dimension', ch.primary_dimension::text \
         ) ORDER BY c.oid), '[]'::jsonb) \
         FROM timescaledb_information.chunks ch \
         JOIN pg_catalog.pg_class ht ON ht.oid = $1 \
         JOIN pg_catalog.pg_namespace hn ON hn.oid = ht.relnamespace \
         JOIN pg_catalog.pg_class c ON c.relname::text = ch.chunk_name::text \
         JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace \
                                          AND cn.nspname::text = ch.chunk_schema::text \
         JOIN pg_catalog.pg_inherits i ON i.inhrelid = c.oid \
         WHERE ch.hypertable_schema::text = hn.nspname::text \
           AND ch.hypertable_name::text = ht.relname::text",
        &[source_oid.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "TimescaleDB logical chunk metadata for source {}: {e}",
            source_oid.to_u32()
        ))
    })?
    .ok_or_else(|| PgTrickleError::InternalError("missing TimescaleDB chunk metadata".into()))?;
    rows.0.as_array().cloned().ok_or_else(|| {
        PgTrickleError::InternalError("TimescaleDB chunk metadata is not an array".into())
    })
}

/// Return the owner OID of a source relation.
#[cfg(not(test))]
pub fn query_source_owner(source_oid: pg_sys::Oid) -> Result<u32, PgTrickleError> {
    Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT relowner FROM pg_class WHERE oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .map(|owner| owner.to_u32())
    .ok_or_else(|| PgTrickleError::InternalError(format!("source {source_oid:?} has no owner")))
}

#[cfg(test)]
pub fn query_source_owner(_source_oid: pg_sys::Oid) -> Result<u32, PgTrickleError> {
    Ok(0)
}

/// Query the current RLS state of a table from `pg_class`.
///
/// Returns `(relrowsecurity, relforcerowsecurity)`.
#[cfg(not(test))]
pub fn query_rls_flags(source_oid: pg_sys::Oid) -> Result<(bool, bool), PgTrickleError> {
    Spi::connect(|client| {
        let sql = format!(
            "SELECT relrowsecurity, relforcerowsecurity \
             FROM pg_class WHERE oid = {}",
            source_oid.to_u32(),
        );
        let mut result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if let Some(row) = result.next() {
            let rls: bool = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(false);
            let force: bool = row
                .get(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(false);
            return Ok((rls, force));
        }
        Ok((false, false))
    })
}

/// Test-only stub: SPI is unavailable in unit tests.
#[cfg(test)]
pub fn build_column_snapshot(
    _source_oid: pg_sys::Oid,
) -> Result<(pgrx::JsonB, String), PgTrickleError> {
    let obj = serde_json::json!({
        "columns": [],
        "rls_enabled": false,
        "rls_forced": false,
    });
    Ok((pgrx::JsonB(obj), String::new()))
}

/// Test-only stub for `query_rls_flags`.
#[cfg(test)]
pub fn query_rls_flags(_source_oid: pg_sys::Oid) -> Result<(bool, bool), PgTrickleError> {
    Ok((false, false))
}

/// Query the number of child partitions of a table.
///
/// Returns 0 for non-partitioned tables. For partitioned tables (`relkind = 'p'`),
/// returns the count of rows in `pg_inherits` where this table is the parent.
#[cfg(not(test))]
pub fn query_partition_child_count(source_oid: pg_sys::Oid) -> Result<i64, PgTrickleError> {
    Spi::get_one_with_args::<i64>(
        "SELECT count(*)::bigint FROM pg_inherits WHERE inhparent = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|opt| opt.unwrap_or(0))
}

/// Test-only stub for `query_partition_child_count`.
#[cfg(test)]
pub fn query_partition_child_count(_source_oid: pg_sys::Oid) -> Result<i64, PgTrickleError> {
    Ok(0)
}

/// Return all inherited descendants, including subpartitions, ordered by OID.
///
/// This must be captured before child relations disappear: sql_drop fires
/// after PostgreSQL removes the relevant pg_inherits rows.
#[cfg(not(test))]
pub fn query_partition_descendant_oids(
    source_oid: pg_sys::Oid,
) -> Result<Vec<i64>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(
                "WITH RECURSIVE descendants(relid) AS (                      SELECT inhrelid FROM pg_catalog.pg_inherits WHERE inhparent = $1                      UNION ALL                      SELECT i.inhrelid FROM pg_catalog.pg_inherits i                      JOIN descendants d ON i.inhparent = d.relid                  ) SELECT DISTINCT relid::bigint FROM descendants ORDER BY 1",
                None,
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut oids = Vec::new();
        for row in rows {
            if let Some(oid) = row
                .get::<i64>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            {
                oids.push(oid);
            }
        }
        Ok(oids)
    })
}

#[cfg(test)]
pub fn query_partition_descendant_oids(
    _source_oid: pg_sys::Oid,
) -> Result<Vec<i64>, PgTrickleError> {
    Ok(Vec::new())
}

/// The source representation relevant to topology and CDC reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceKind {
    Heap,
    NativePartitioned,
    TimescaleHypertable,
    Unknown,
}

impl SourceKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Heap => "heap",
            Self::NativePartitioned => "native_partitioned",
            Self::TimescaleHypertable => "timescale_hypertable",
            Self::Unknown => "unknown",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "heap" => Some(Self::Heap),
            "native_partitioned" => Some(Self::NativePartitioned),
            "timescale_hypertable" => Some(Self::TimescaleHypertable),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

fn source_kind_from_relkind(relkind: Option<&str>, is_hypertable: bool) -> SourceKind {
    match (relkind, is_hypertable) {
        (Some("r"), true) => SourceKind::TimescaleHypertable,
        (Some("r"), false) => SourceKind::Heap,
        (Some("p"), false) => SourceKind::NativePartitioned,
        _ => SourceKind::Unknown,
    }
}

fn descendant_metadata_changed(
    saved_metadata: &serde_json::Value,
    live_metadata: &serde_json::Value,
    source_kind: SourceKind,
    removed_oids: &[u32],
    added_oids: &[u32],
) -> Result<bool, PgTrickleError> {
    let normalize = |value: &serde_json::Value| -> Result<
        std::collections::BTreeMap<String, serde_json::Value>,
        PgTrickleError,
    > {
        let entries = value.as_array().ok_or_else(|| {
            PgTrickleError::InternalError("malformed partition_descendants array".into())
        })?;
        let mut map = std::collections::BTreeMap::new();
        for entry in entries {
            let object = entry.as_object().ok_or_else(|| {
                PgTrickleError::InternalError("malformed partition_descendants object".into())
            })?;
            let oid_key = object
                .get("oid")
                .and_then(serde_json::Value::as_i64)
                .map(|n| n.to_string())
                .ok_or_else(|| {
                    PgTrickleError::InternalError("missing oid in partition_descendants".into())
                })?;
            let mut metadata = object.clone();
            metadata.remove("oid");
            metadata.remove("range");
            if map
                .insert(oid_key.clone(), serde_json::Value::Object(metadata))
                .is_some()
            {
                return Err(PgTrickleError::InternalError(format!(
                    "duplicate descendant metadata for relation {oid_key}"
                )));
            }
        }
        Ok(map)
    };

    let mut saved = normalize(saved_metadata)?;
    let mut live = normalize(live_metadata)?;
    if source_kind == SourceKind::TimescaleHypertable {
        // Compression status is physical; a changed storage identity stays unproven.
        for metadata in saved.values_mut().chain(live.values_mut()) {
            if let Some(object) = metadata.as_object_mut() {
                object.remove("is_compressed");
            }
        }
    }
    for oid in removed_oids.iter().chain(added_oids) {
        saved.remove(&oid.to_string());
        live.remove(&oid.to_string());
    }
    Ok(saved != live)
}

#[derive(Debug, Clone)]
struct SourceTopologyObservation {
    saved_kind: SourceKind,
    current_kind: SourceKind,
    live_oids: Vec<u32>,
    removed_oids: Vec<u32>,
    added_oids: Vec<u32>,
    metadata_changed: bool,
}

/// Outcome of classifying a single tracked `TABLE` dependency's descendant topology.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DescendantTopologyStatus {
    Unchanged,
    ChunkAdditionsOnly {
        added_oids: Vec<u32>,
    },
    Invalidated {
        removed_oids: Vec<u32>,
        needs_cdc_rebuild: bool,
    },
}

/// Outcome of reconciling source descendant topology for a stream table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DescendantReconcileOutcome {
    NoActionNeeded,
    RequiresReinitialize,
    Suspended(String),
}

/// Compute `(removed_oids, added_oids)` between saved and live sorted descendant OID lists.
pub(crate) fn diff_descendant_oids(saved: &[u32], live: &[u32]) -> (Vec<u32>, Vec<u32>) {
    use std::collections::BTreeSet;
    let saved_set: BTreeSet<u32> = saved.iter().copied().collect();
    let live_set: BTreeSet<u32> = live.iter().copied().collect();
    let removed = saved_set.difference(&live_set).copied().collect();
    let added = live_set.difference(&saved_set).copied().collect();
    (removed, added)
}

/// Pure decision for a topology observation plus independent CDC continuity evidence.
pub(crate) fn classify_descendant_topology(
    saved_kind: SourceKind,
    current_kind: SourceKind,
    removed_oids: Vec<u32>,
    added_oids: &[u32],
    metadata_changed: bool,
    continuity_proven: bool,
    rebuild_capture: bool,
) -> DescendantTopologyStatus {
    if saved_kind == SourceKind::Unknown || current_kind == SourceKind::Unknown {
        return DescendantTopologyStatus::Invalidated {
            removed_oids,
            needs_cdc_rebuild: true,
        };
    }
    if saved_kind != current_kind {
        return DescendantTopologyStatus::Invalidated {
            removed_oids,
            needs_cdc_rebuild: rebuild_capture,
        };
    }
    if !removed_oids.is_empty() || metadata_changed {
        return DescendantTopologyStatus::Invalidated {
            removed_oids,
            needs_cdc_rebuild: rebuild_capture,
        };
    }
    if (current_kind == SourceKind::TimescaleHypertable || rebuild_capture) && !continuity_proven {
        return DescendantTopologyStatus::Invalidated {
            removed_oids: Vec::new(),
            needs_cdc_rebuild: rebuild_capture,
        };
    }
    if !added_oids.is_empty() {
        if current_kind == SourceKind::TimescaleHypertable && continuity_proven {
            return DescendantTopologyStatus::ChunkAdditionsOnly {
                added_oids: added_oids.to_vec(),
            };
        }
        return DescendantTopologyStatus::Invalidated {
            removed_oids: Vec::new(),
            needs_cdc_rebuild: rebuild_capture,
        };
    }
    DescendantTopologyStatus::Unchanged
}

#[cfg(not(test))]
fn inspect_source_dependency_topology(
    source_relid: pg_sys::Oid,
    saved_snapshot: Option<&serde_json::Value>,
) -> Result<SourceTopologyObservation, PgTrickleError> {
    let relkind = Spi::get_one_with_args::<String>(
        "SELECT c.relkind::text FROM pg_catalog.pg_class c WHERE c.oid = $1",
        &[source_relid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::NotFound(format!(
            "source relation OID {} missing from pg_class",
            source_relid.to_u32()
        ))
    })?;
    let is_hypertable = crate::cdc::is_timescaledb_hypertable(source_relid)?;
    let current_kind = source_kind_from_relkind(Some(&relkind), is_hypertable);

    let saved_oids: Vec<u32> =
        match saved_snapshot.and_then(|snap| snap.get("partition_descendant_oids")) {
            None => Vec::new(),
            Some(val) => {
                let arr = val.as_array().ok_or_else(|| {
                    PgTrickleError::InternalError(format!(
                        "malformed partition_descendant_oids snapshot for source {}",
                        source_relid.to_u32()
                    ))
                })?;
                let mut parsed = Vec::with_capacity(arr.len());
                for elem in arr {
                    let raw = elem.as_u64().ok_or_else(|| {
                        PgTrickleError::InternalError(format!(
                            "non-OID element in partition_descendant_oids for source {}",
                            source_relid.to_u32()
                        ))
                    })?;
                    let oid_u32 = u32::try_from(raw).map_err(|_| {
                        PgTrickleError::InternalError(format!(
                            "out-of-range OID in partition_descendant_oids for source {}",
                            source_relid.to_u32()
                        ))
                    })?;
                    parsed.push(oid_u32);
                }
                parsed
            }
        };

    let explicit_saved_kind = saved_snapshot.and_then(|snap| snap.get("source_kind"));
    let saved_kind = if let Some(value) = explicit_saved_kind {
        value
            .as_str()
            .and_then(SourceKind::parse)
            .filter(|kind| {
                saved_snapshot
                    .and_then(|snapshot| snapshot.get("is_hypertable"))
                    .and_then(serde_json::Value::as_bool)
                    .is_none_or(|was_hypertable| {
                        was_hypertable == (*kind == SourceKind::TimescaleHypertable)
                    })
            })
            .unwrap_or(SourceKind::Unknown)
    } else {
        saved_snapshot
            .and_then(|snap| snap.get("is_hypertable"))
            .and_then(serde_json::Value::as_bool)
            .map(|was_hypertable| {
                if was_hypertable {
                    SourceKind::TimescaleHypertable
                } else if !saved_oids.is_empty() {
                    SourceKind::NativePartitioned
                } else if current_kind == SourceKind::Heap {
                    SourceKind::Heap
                } else {
                    SourceKind::Unknown
                }
            })
            .unwrap_or(SourceKind::Unknown)
    };

    let (live_oids, live_descendants) = query_partition_snapshot(
        source_relid,
        current_kind == SourceKind::TimescaleHypertable,
    )?;
    let live_oid_vec: Vec<u32> = live_oids
        .as_array()
        .ok_or_else(|| PgTrickleError::InternalError("invalid live descendant OIDs".into()))?
        .iter()
        .map(|v| {
            v.as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| PgTrickleError::InternalError("invalid live descendant OID".into()))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let (removed_oids, added_oids) = diff_descendant_oids(&saved_oids, &live_oid_vec);

    let metadata_changed = if current_kind == SourceKind::NativePartitioned
        || current_kind == SourceKind::TimescaleHypertable
    {
        let Some(saved_meta_val) = saved_snapshot.and_then(|s| s.get("partition_descendants"))
        else {
            return Ok(SourceTopologyObservation {
                saved_kind,
                current_kind,
                live_oids: live_oid_vec,
                removed_oids,
                added_oids,
                metadata_changed: true,
            });
        };
        descendant_metadata_changed(
            saved_meta_val,
            &live_descendants,
            current_kind,
            &removed_oids,
            &added_oids,
        )?
    } else {
        false
    };
    let capture_version_missing = current_kind == SourceKind::TimescaleHypertable
        && saved_snapshot
            .and_then(|snapshot| snapshot.get("hypertable_capture_version"))
            .and_then(serde_json::Value::as_u64)
            != Some(2);

    Ok(SourceTopologyObservation {
        saved_kind,
        current_kind,
        live_oids: live_oid_vec,
        removed_oids,
        added_oids,
        metadata_changed: metadata_changed || capture_version_missing,
    })
}

#[cfg(not(test))]
fn has_pending_hypertable_discontinuity(
    source_relid: pg_sys::Oid,
    base_lsn: &str,
) -> Result<bool, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = crate::cdc::buffer_qualified_name_for_oid(&change_schema, source_relid);
    // nosemgrep: rust.spi.get_one_with_args.dynamic-format — the qualified buffer name is built from the configured schema and source OID; values stay bound.
    Spi::get_one_with_args::<bool>(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} \
             WHERE action = 'T' AND capture_relid = $1 AND lsn > $2::pg_catalog.pg_lsn)"
        ),
        &[source_relid.into(), base_lsn.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|pending| pending.unwrap_or(false))
}

/// Detect pending CDC writes captured from a chunk that was already removed
/// before this consumer ever recorded it in `column_snapshot`, or whose
/// `capture_relid` is missing and therefore uncertified.
///
/// Reuses `live_oids` already fetched by `inspect_source_dependency_topology`
/// so checking for transient removed chunks does not issue a duplicate
/// `query_partition_snapshot` round-trip.
#[cfg(not(test))]
fn has_pending_removed_hypertable_capture(
    source_relid: pg_sys::Oid,
    live_chunk_oids: &[u32],
    base_lsn: &str,
) -> Result<bool, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = crate::cdc::buffer_qualified_name_for_oid(&change_schema, source_relid);
    let mut allowed_oids = live_chunk_oids.to_vec();
    allowed_oids.push(source_relid.to_u32());
    allowed_oids.sort_unstable();
    allowed_oids.dedup();
    let allowed_oids: Vec<i64> = allowed_oids.into_iter().map(i64::from).collect();
    // nosemgrep: rust.spi.get_one_with_args.dynamic-format — the qualified buffer name is built from the configured schema and source OID; values stay bound.
    Spi::get_one_with_args::<bool>(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} \
             WHERE lsn > $1::pg_catalog.pg_lsn \
               AND action IN ('I', 'U', 'D') \
               AND (capture_relid IS NULL OR NOT (capture_relid = ANY($2::oid[]))))"
        ),
        &[base_lsn.into(), allowed_oids.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|pending| pending.unwrap_or(false))
}

#[cfg(not(test))]
fn added_hypertable_chunks_match_capture(
    source_relid: pg_sys::Oid,
    added_oids: &[u32],
    base_lsn: &str,
) -> Result<bool, PgTrickleError> {
    if added_oids.is_empty() {
        return Ok(true);
    }
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = crate::cdc::buffer_qualified_name_for_oid(&change_schema, source_relid);
    let row_id = crate::cdc::source_row_id_expr(source_relid, "s")?;
    for child_oid in added_oids {
        let child = crate::cdc::format_relation_name(pg_sys::Oid::from(*child_oid));
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer/child names are quoted from catalog relation identities and row_id uses quoted catalog columns; values stay bound.
        let matches = Spi::get_one_with_args::<bool>(
            &format!(
                "WITH expected AS ( \
                     SELECT {row_id} AS row_id, count(*)::bigint AS n \
                     FROM {child} s GROUP BY 1 \
                 ), captured AS ( \
                     SELECT __pgt_row_id AS row_id, \
                            sum(CASE action WHEN 'I' THEN 1 ELSE -1 END)::bigint AS n \
                     FROM {buffer} \
                     WHERE capture_relid = $1 AND lsn > $2::pg_catalog.pg_lsn \
                       AND action IN ('I','D') \
                     GROUP BY __pgt_row_id \
                 ) \
                 SELECT NOT EXISTS ( \
                     SELECT 1 FROM expected e FULL JOIN captured c USING (row_id) \
                     WHERE COALESCE(e.n, 0) <> COALESCE(c.n, 0) \
                 )"
            ),
            &[pg_sys::Oid::from(*child_oid).into(), base_lsn.into()],
        )
        .map_err(|e| {
            PgTrickleError::SpiError(format!(
                "CDC continuity check for TimescaleDB chunk {child_oid}: {e}"
            ))
        })?
        .unwrap_or(false);
        if !matches {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Level-triggered partition and hypertable chunk topology check.
///
/// Inspects every `TABLE` dependency with declarative partitions, TimescaleDB
/// hypertable status, or inherited descendants. Never swallows inspection errors.
#[cfg(not(test))]
pub(crate) fn partition_snapshot_changed(pgt_id: i64) -> Result<bool, PgTrickleError> {
    let deps = StDependency::get_for_st(pgt_id)?;
    let st = StreamTableMeta::get_by_id(pgt_id)?;
    let frontier = st.as_ref().and_then(|st| st.frontier.clone());
    let immediate = st.as_ref().is_some_and(|st| st.refresh_mode.is_immediate());
    for dep in deps.iter().filter(|d| d.source_type == "TABLE") {
        let observation =
            inspect_source_dependency_topology(dep.source_relid, dep.column_snapshot.as_ref())?;
        if observation.saved_kind != observation.current_kind
            || observation.saved_kind == SourceKind::Unknown
            || observation.current_kind == SourceKind::Unknown
            || !observation.removed_oids.is_empty()
            || !observation.added_oids.is_empty()
            || observation.metadata_changed
        {
            return Ok(true);
        }
        if observation.current_kind == SourceKind::TimescaleHypertable {
            let base_lsn = frontier
                .as_ref()
                .map(|f| f.get_base_lsn(dep.source_relid.to_u32()))
                .unwrap_or_else(|| "0/0".into());
            if !crate::cdc::hypertable_capture_triggers_healthy(dep.source_relid)?
                || has_pending_hypertable_discontinuity(dep.source_relid, &base_lsn)?
                || has_pending_removed_hypertable_capture(
                    dep.source_relid,
                    &observation.live_oids,
                    &base_lsn,
                )?
            {
                return Ok(true);
            }
        } else if !immediate
            && dep.cdc_mode == CdcMode::Trigger
            && !crate::cdc::source_capture_triggers_healthy(dep.source_relid)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
pub(crate) fn partition_snapshot_changed(_pgt_id: i64) -> Result<bool, PgTrickleError> {
    Ok(false)
}

/// Reconcile source topology and CDC continuity before any refresh certification.
#[cfg(not(test))]
pub(crate) fn reconcile_source_descendants(
    pgt_id: i64,
) -> Result<DescendantReconcileOutcome, PgTrickleError> {
    let deps = StDependency::get_for_st(pgt_id)?;
    let st = StreamTableMeta::get_by_id(pgt_id)?
        .ok_or_else(|| PgTrickleError::NotFound(format!("stream table {pgt_id}")))?;

    // Pin only the source root before classification. LOCK TABLE without ONLY
    // also locks inherited children, which can deadlock against TimescaleDB's
    // root-first detach when the later topology fence waits on the root.
    let mut table_sources: Vec<pg_sys::Oid> = deps
        .iter()
        .filter(|dep| dep.source_type == "TABLE")
        .map(|dep| dep.source_relid)
        .collect();
    table_sources.sort_by_key(|oid| oid.to_u32());
    table_sources.dedup();
    // A competing recovery must fail before taking even a compatible root
    // lock: the active rebuild may need ACCESS EXCLUSIVE for trigger DDL.
    if !st.refresh_mode.is_immediate() {
        for source_relid in &table_sources {
            let uses_trigger_capture = deps.iter().any(|dep| {
                dep.source_type == "TABLE"
                    && dep.source_relid == *source_relid
                    && dep.cdc_mode == CdcMode::Trigger
            });
            let uses_nontrigger_capture = deps.iter().any(|dep| {
                dep.source_type == "TABLE"
                    && dep.source_relid == *source_relid
                    && dep.cdc_mode != CdcMode::Trigger
            });
            let trigger_capture_unhealthy = uses_trigger_capture
                && !crate::cdc::source_capture_triggers_healthy(*source_relid)?;
            if trigger_capture_unhealthy
                || (uses_nontrigger_capture
                    && crate::cdc::is_timescaledb_hypertable(*source_relid)?)
            {
                crate::cdc::rebuild::try_lock_cdc_trigger_rebuild(*source_relid)?;
            }
        }
    }
    let mut topology_sources = Vec::new();
    for source_relid in &table_sources {
        let table = crate::cdc::format_relation_name(*source_relid);
        if table.starts_with("OID ") {
            return Err(PgTrickleError::NotFound(format!(
                "source relation {} disappeared before topology reconciliation",
                source_relid.to_u32()
            )));
        }
        // nosemgrep: rust.spi.run.dynamic-format — table is the quoted name resolved from this source relation OID.
        Spi::run(&format!("LOCK TABLE ONLY {table} IN ACCESS SHARE MODE")).map_err(|e| {
            PgTrickleError::LockTimeout(format!("could not pin source relation {table}: {e}"))
        })?;
        // Native partition DDL serializes through its transactional event hook;
        // a second SHARE UPDATE EXCLUSIVE lock would conflict with ordinary VACUUM.
        let is_hypertable = crate::cdc::is_timescaledb_hypertable(*source_relid)?;
        if is_hypertable {
            topology_sources.push(*source_relid);
            let uses_trigger_capture = deps.iter().any(|dep| {
                dep.source_type == "TABLE"
                    && dep.source_relid == *source_relid
                    && dep.cdc_mode == CdcMode::Trigger
            });
            if !st.refresh_mode.is_immediate()
                && uses_trigger_capture
                && !crate::cdc::hypertable_capture_triggers_healthy(*source_relid)?
            {
                // Capture may have changed while this root lock waited behind
                // DDL; reserve recovery before waiting on topology locks.
                crate::cdc::rebuild::try_lock_cdc_trigger_rebuild(*source_relid)?;
            }
        }
    }
    crate::cdc::lock_source_topology(&topology_sources)?;
    // The first pass may have waited behind ATTACH/DETACH. With each root now
    // locked, this pass includes any descendants committed while it waited.
    crate::cdc::lock_source_topology(&topology_sources)?;
    if !st.refresh_mode.is_immediate() {
        for source_relid in table_sources.iter().filter(|source_relid| {
            deps.iter().any(|dep| {
                dep.source_type == "TABLE"
                    && dep.source_relid == **source_relid
                    && dep.cdc_mode == CdcMode::Trigger
            })
        }) {
            // Keep function replacement behind this refresh's authoritative
            // capture check; relation and topology locks are acquired first.
            crate::cdc::lock_capture_trigger_functions(*source_relid)?;
        }
    }

    let mut invalidated: Vec<(pg_sys::Oid, Vec<u32>, bool, bool)> = Vec::new();
    let mut chunk_additions_only: Vec<pg_sys::Oid> = Vec::new();

    for dep in deps.iter().filter(|d| d.source_type == "TABLE") {
        let snap_val = dep.column_snapshot.as_ref();
        let observation = inspect_source_dependency_topology(dep.source_relid, snap_val)?;
        let wal_on_hypertable = matches!(dep.cdc_mode, CdcMode::Wal | CdcMode::Transitioning)
            && observation.current_kind == SourceKind::TimescaleHypertable;
        let mut continuity_proven = !(observation.current_kind == SourceKind::TimescaleHypertable
            && st.refresh_mode.is_immediate());
        let mut rebuild_capture = false;
        if observation.current_kind == SourceKind::TimescaleHypertable
            && !st.refresh_mode.is_immediate()
        {
            let base_lsn = st
                .frontier
                .as_ref()
                .map(|f| f.get_base_lsn(dep.source_relid.to_u32()))
                .unwrap_or_else(|| "0/0".into());
            let capture_version_ready = snap_val
                .and_then(|snapshot| snapshot.get("hypertable_capture_version"))
                .and_then(serde_json::Value::as_u64)
                == Some(2);
            let triggers_healthy =
                crate::cdc::hypertable_capture_triggers_healthy(dep.source_relid)?;
            rebuild_capture = !triggers_healthy;
            let pending_removed_chunk = triggers_healthy
                && has_pending_removed_hypertable_capture(
                    dep.source_relid,
                    &observation.live_oids,
                    &base_lsn,
                )?;
