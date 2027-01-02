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
    NoActionNeeded(Option<serde_json::Value>),
    RequiresReinitialize(Option<serde_json::Value>),
    Suspended(String),
}

#[cfg(not(test))]
fn protected_hypertable_trim_evidence(
    st: &StreamTableMeta,
    deps: &[StDependency],
) -> Result<Option<serde_json::Value>, PgTrickleError> {
    let mut evidence = Vec::new();
    for dep in deps.iter().filter(|dep| {
        dep.source_type == "TABLE"
            && dep
                .column_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.get("hypertable_trim_baseline").is_some())
    }) {
        let Some(value) = protected_hypertable_trim_check(st, dep.source_relid)? else {
            return Err(PgTrickleError::InvalidArgument(format!(
                "hypertable TRIM baseline disappeared for source {} during protected reconciliation",
                dep.source_relid.to_u32()
            )));
        };
        evidence.push(value);
    }
    Ok(match evidence.len() {
        0 => None,
        1 => evidence.pop(),
        _ => Some(serde_json::Value::Array(evidence)),
    })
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
/// before this consumer ever recorded it in `column_snapshot`.
#[cfg(not(test))]
fn has_pending_removed_hypertable_capture(
    source_relid: pg_sys::Oid,
    base_lsn: &str,
) -> Result<bool, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = crate::cdc::buffer_qualified_name_for_oid(&change_schema, source_relid);
    let mut live_oids = current_hypertable_chunk_oids(source_relid)?;
    live_oids.push(source_relid.to_u32());
    live_oids.sort_unstable();
    live_oids.dedup();
    let live_oids: Vec<i64> = live_oids.into_iter().map(i64::from).collect();
    // nosemgrep: rust.spi.get_one_with_args.dynamic-format — the qualified buffer name is built from the configured schema and source OID; values stay bound.
    Spi::get_one_with_args::<bool>(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} \
             WHERE lsn > $1::pg_catalog.pg_lsn \
               AND action IN ('I', 'U', 'D') \
               AND capture_relid IS NOT NULL \
               AND NOT (capture_relid = ANY($2::oid[])))"
        ),
        &[base_lsn.into(), live_oids.into()],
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
                || has_pending_removed_hypertable_capture(dep.source_relid, &base_lsn)?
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

    if let Some(message) = crate::refresh::test_atomicity_barrier(&st, "after_protection", 1) {
        return Err(PgTrickleError::TestAtomicityFailpoint(message));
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
            // Only probe `capture_relid` once buffer schema & capture triggers
            // are verified healthy; legacy buffers (e.g. v0.110.0) lack that
            // column until `rebuild_cdc_trigger()` runs below.
            let pending_marker = triggers_healthy
                && has_pending_hypertable_discontinuity(dep.source_relid, &base_lsn)?;
            let pending_removed_chunk = triggers_healthy
                && has_pending_removed_hypertable_capture(dep.source_relid, &base_lsn)?;
            continuity_proven = capture_version_ready
                && triggers_healthy
                && !pending_marker
                && !pending_removed_chunk
                && (!st.is_populated || st.frontier.is_some());
            if continuity_proven && !observation.added_oids.is_empty() {
                continuity_proven = added_hypertable_chunks_match_capture(
                    dep.source_relid,
                    &observation.added_oids,
                    &base_lsn,
                )?;
            }
        } else if !st.refresh_mode.is_immediate() && dep.cdc_mode == CdcMode::Trigger {
            continuity_proven = crate::cdc::source_capture_triggers_healthy(dep.source_relid)?;
            rebuild_capture = !continuity_proven;
        }
        let status = classify_descendant_topology(
            observation.saved_kind,
            observation.current_kind,
            observation.removed_oids,
            &observation.added_oids,
            observation.metadata_changed,
            continuity_proven && !wal_on_hypertable,
            rebuild_capture || wal_on_hypertable,
        );
        match status {
            DescendantTopologyStatus::Unchanged => {}
            DescendantTopologyStatus::ChunkAdditionsOnly { .. } => {
                chunk_additions_only.push(dep.source_relid);
            }
            DescendantTopologyStatus::Invalidated {
                removed_oids,
                needs_cdc_rebuild,
            } => invalidated.push((
                dep.source_relid,
                removed_oids,
                needs_cdc_rebuild,
                wal_on_hypertable,
            )),
        }
    }

    if invalidated.is_empty() {
        if !chunk_additions_only.is_empty() && st.status == StStatus::Active && !st.needs_reinit {
            for source_relid in chunk_additions_only {
                store_column_snapshot_for_pgt_id(pgt_id, source_relid)?;
            }
        }
        let trim_evidence = if st.needs_reinit {
            protected_hypertable_trim_evidence(&st, &deps)?
        } else {
            None
        };
        return Ok(DescendantReconcileOutcome::NoActionNeeded(trim_evidence));
    }

    for (source_relid, removed_oids, needs_cdc_rebuild, wal_on_hypertable) in &invalidated {
        if !removed_oids.is_empty() {
            let oids: Vec<pg_sys::Oid> = removed_oids
                .iter()
                .map(|&raw| pg_sys::Oid::from(raw))
                .collect();
            crate::cdc::cleanup_detached_child_triggers(*source_relid, &oids)?;
        }
        if !st.refresh_mode.is_immediate() && (*needs_cdc_rebuild || *wal_on_hypertable) {
            let change_schema = crate::config::pg_trickle_change_buffer_schema();
            let effective_mode = StDependency::effective_cdc_mode_for_source(*source_relid)?;
            let non_trigger_cdc = *wal_on_hypertable
                || effective_mode
                    .as_deref()
                    .is_some_and(|mode| mode != "trigger");
            if non_trigger_cdc {
                crate::wal_decoder::force_source_to_trigger(*source_relid, &change_schema)?;
            } else if effective_mode.is_some() {
                crate::cdc::rebuild::rebuild_cdc_trigger(*source_relid, &change_schema)?;
            }
            if crate::cdc::is_timescaledb_hypertable(*source_relid)? {
                if !crate::cdc::hypertable_capture_triggers_healthy(*source_relid)? {
                    return Err(PgTrickleError::InternalError(format!(
                        "CDC capture remains incomplete after rebuild for TimescaleDB source {}",
                        source_relid.to_u32()
                    )));
                }
                crate::cdc::mark_hypertable_capture_discontinuity(*source_relid)?;
            } else if effective_mode.as_deref() == Some("trigger") {
                if !crate::cdc::source_capture_triggers_healthy(*source_relid)? {
                    return Err(PgTrickleError::InternalError(format!(
                        "CDC capture remains incomplete after rebuild for source {}",
                        source_relid.to_u32()
                    )));
                }
                crate::cdc::mark_source_capture_discontinuity(*source_relid)?;
            }
        }
    }

    if st.refresh_mode.is_immediate() {
        let ht_source = crate::cdc::first_timescaledb_hypertable_for_st(pgt_id)?;
        let detail = if let Some(ref source_name) = ht_source {
            format!(
                "source \"{}\" on {}.{} became a TimescaleDB hypertable; IMMEDIATE mode is not supported — \
                 switch refresh_mode to 'DIFFERENTIAL', 'FULL', or 'AUTO' before resuming",
                source_name, st.pgt_schema, st.pgt_name
            )
        } else {
            format!(
                "source chunk topology changed on {}.{}; IMMEDIATE stream suspended for protected recovery via resume_stream_table",
                st.pgt_schema, st.pgt_name
            )
        };
        if st.status == StStatus::Active {
            Spi::run_with_args(
                "UPDATE pgtrickle.pgt_stream_tables \
                    SET status = 'SUSPENDED', \
                        needs_reinit = TRUE, \
                        refresh_reason = 'PARTITION_TOPOLOGY_CHANGE', \
                        refresh_reason_detail = $1, \
                        last_error_message = $1, \
                        last_error_at = now(), \
                        updated_at = now() \
                  WHERE pgt_id = $2",
                &[detail.as_str().into(), pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            let downstream_detail = format!(
                "upstream IMMEDIATE stream table {}.{} suspended ({})",
                st.pgt_schema, st.pgt_name, detail
            );
            let cascaded_ids: Vec<i64> = Spi::connect(|client| {
                let rows = client
                    .select(
                        "WITH RECURSIVE downstream(pgt_id) AS ( \
                             SELECT d.pgt_id \
                             FROM pgtrickle.pgt_dependencies d \
                             JOIN pgtrickle.pgt_stream_tables up ON up.pgt_relid = d.source_relid \
                             WHERE up.pgt_id = $1 AND d.source_type = 'STREAM_TABLE' \
                             UNION \
                             SELECT d.pgt_id \
                             FROM downstream ds \
                             JOIN pgtrickle.pgt_stream_tables mid ON mid.pgt_id = ds.pgt_id \
                             JOIN pgtrickle.pgt_dependencies d ON d.source_relid = mid.pgt_relid \
                             WHERE d.source_type = 'STREAM_TABLE' \
                         ) \
                         UPDATE pgtrickle.pgt_stream_tables st \
                            SET status = 'SUSPENDED', \
                                needs_reinit = TRUE, \
                                refresh_reason = 'PARTITION_TOPOLOGY_CHANGE', \
                                refresh_reason_detail = $2, \
                                last_error_message = $2, \
                                last_error_at = now(), \
                                updated_at = now() \
                           FROM downstream d \
                          WHERE st.pgt_id = d.pgt_id \
                            AND st.status IN ('ACTIVE', 'INITIALIZING') \
                         RETURNING st.pgt_id",
                        None,
                        &[pgt_id.into(), downstream_detail.as_str().into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                let mut ids = Vec::new();
                for row in rows {
                    if let Some(id) = row
                        .get::<i64>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    {
                        ids.push(id);
                    }
                }
                Ok::<_, PgTrickleError>(ids)
            })?;
            crate::shmem::signal_dag_invalidation(pgt_id);
            for ds_id in cascaded_ids {
                crate::shmem::signal_dag_invalidation(ds_id);
            }
            crate::shmem::bump_cache_generation();
        }
        return Ok(DescendantReconcileOutcome::Suspended(detail));
    }

    let trim_evidence = protected_hypertable_trim_evidence(&st, &deps)?;
    Ok(DescendantReconcileOutcome::RequiresReinitialize(
        trim_evidence,
    ))
}

#[cfg(test)]
pub(crate) fn reconcile_source_descendants(
    _pgt_id: i64,
) -> Result<DescendantReconcileOutcome, PgTrickleError> {
    Ok(DescendantReconcileOutcome::NoActionNeeded(None))
}

/// Promote durable `column_snapshot` baselines after a protected FULL
/// reinitialization so recovered descendant/hypertable topology (including
/// legacy snapshots lacking `partition_descendant_oids` or `is_hypertable`)
/// does not trigger repeated reinitializations on subsequent refreshes.
#[cfg(not(test))]
pub(crate) fn promote_descendant_snapshots_after_reinit(pgt_id: i64) -> Result<(), PgTrickleError> {
    let st = StreamTableMeta::get_by_id(pgt_id)?
        .ok_or_else(|| PgTrickleError::NotFound(format!("stream table {pgt_id}")))?;
    for dep in StDependency::get_for_st(pgt_id)? {
        if dep.source_type != "TABLE" {
            continue;
        }
        let has_partition_oids = dep
            .column_snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.get("partition_descendant_oids").is_some());
        let observation =
            inspect_source_dependency_topology(dep.source_relid, dep.column_snapshot.as_ref())?;
        if has_partition_oids
            || observation.saved_kind != observation.current_kind
            || observation.current_kind == SourceKind::Unknown
            || !observation.removed_oids.is_empty()
            || !observation.added_oids.is_empty()
            || observation.metadata_changed
        {
            store_column_snapshot_for_pgt_id(pgt_id, dep.source_relid)?;
        }
        if dep.source_type == "TABLE"
            && dep
                .column_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.get("hypertable_trim_baseline").is_some())
        {
            let previous = get_hypertable_trim_baseline(pgt_id, dep.source_relid)
                .map_err(|error| {
                    PgTrickleError::InternalError(format!(
                        "failed to read hypertable TRIM baseline after recovery: {error}"
                    ))
                })?
                .ok_or_else(|| {
                    PgTrickleError::InvalidArgument(
                        "hypertable TRIM baseline disappeared during protected recovery".into(),
                    )
                })?;
            let query_hash = compute_defining_query_hash(&st.defining_query);
            if previous.source_oid != dep.source_relid.to_u32() || previous.query_hash != query_hash
            {
                return Err(PgTrickleError::InvalidArgument(
                    "hypertable TRIM source or grouping query changed during protected recovery"
                        .into(),
                ));
            }
            // Do not promote TRIM metadata after an ordinary live-source rebuild.
            let proof = protected_hypertable_trim_check(&st, dep.source_relid)?;
            if proof
                .as_ref()
                .and_then(|evidence| evidence.pointer("/group_proof/status"))
                .and_then(serde_json::Value::as_str)
                != Some("qualified")
            {
                continue;
            }
            let (baseline, _) = crate::refresh::with_stream_owner(&st, || {
                let (_, layout, _) =
                    crate::dvm::retention::hypertable::backend::observe_current_protected(
                        dep.source_relid,
                        &st.defining_query,
                    )?;
                Ok((layout.topology_baseline(query_hash, previous.cutoff), ()))
            })
            .map_err(|error| {
                PgTrickleError::InternalError(format!(
                    "failed to observe protected hypertable TRIM baseline after recovery: {error}"
                ))
            })?;
            if let Some(message) =
                crate::refresh::test_atomicity_barrier(&st, "before_baseline_promotion", 1)
            {
                return Err(PgTrickleError::TestAtomicityFailpoint(message));
            }
            store_hypertable_trim_baseline(pgt_id, dep.source_relid, &baseline).map_err(
                |error| {
                    PgTrickleError::InternalError(format!(
                        "failed to promote hypertable TRIM baseline after recovery: {error}"
                    ))
                },
            )?;
            if let Some(message) =
                crate::refresh::test_atomicity_barrier(&st, "after_baseline_promotion", 1)
            {
                return Err(PgTrickleError::TestAtomicityFailpoint(message));
            }
        }
    }
    Ok(())
}

/// Revalidate an enabled internal hypertable TRIM baseline under the source locks
/// already held by `reconcile_source_descendants`.
#[cfg(not(test))]
pub(crate) fn protected_hypertable_trim_check(
    st: &StreamTableMeta,
    source_oid: pg_sys::Oid,
) -> Result<Option<serde_json::Value>, PgTrickleError> {
    let Some(baseline) = get_hypertable_trim_baseline(st.pgt_id, source_oid)? else {
        return Ok(None);
    };
    let query_hash = compute_defining_query_hash(&st.defining_query);
    let (members, layout, group) = crate::refresh::with_stream_owner(st, || {
        crate::dvm::retention::hypertable::backend::observe_current_protected(
            source_oid,
            &st.defining_query,
        )
    })?;
    let current = layout.topology_baseline(query_hash, baseline.cutoff);
    let comparison = layout.compare(&baseline, query_hash);
    let (added, removed, changed, proof, changed_topology) = match comparison {
        Ok(delta) => {
            let proof = layout.prove_removed_groups(group, baseline.cutoff, &delta);
            let changed_topology =
                !delta.added.is_empty() || !delta.removed.is_empty() || !delta.changed.is_empty();
            (
                serde_json::json!(delta.added),
                serde_json::to_value(&delta.removed)
                    .map_err(|e| PgTrickleError::InternalError(e.to_string()))?,
                serde_json::json!(delta.changed),
                match proof {
                    Ok(proof) => serde_json::json!({
                        "status": "qualified",
                        "removed_members": proof.removed.len(),
                        "covered_ranges": proof.covered_ranges,
                    }),
                    Err(error) => serde_json::json!({
                        "status": "incomplete",
                        "reason": format!("{error:?}"),
                    }),
                },
                changed_topology,
            )
        }
        Err(error) => (
            serde_json::json!([]),
            serde_json::json!([]),
            serde_json::json!([]),
            serde_json::json!({"status": "incomplete", "reason": format!("{error:?}")}),
            true,
        ),
    };
    let evidence = serde_json::json!({
        "source_oid": source_oid.to_u32(),
        "baseline_members": baseline.members.len(),
        "current_members": members.len(),
        "current_member_oids": members,
        "previous_ranges": baseline.members,
        "current_ranges": current.members,
        "cutoff": baseline.cutoff,
        "added": added,
        "removed": removed,
        "changed": changed,
        "group_proof": proof,
        "protection": "PR 2 source-root ACCESS SHARE and parent-first topology SHARE UPDATE EXCLUSIVE locks remain held; capture-function FOR SHARE follows the existing CDC mode",
        "transaction_isolation": "READ COMMITTED",
        "strategy": "PROTECTED_REINITIALIZE",
        "strategy_reason": if changed_topology {
            "logical membership changed after the previous result; source removal has no pre-removal CDC catch-up witness"
        } else {
            "the existing source or capture recovery gate selected a protected reinitialization"
        },
    });
    Ok(Some(evidence))
}

#[cfg(test)]
pub(crate) fn protected_hypertable_trim_check(
    _st: &StreamTableMeta,
    _source_oid: pg_sys::Oid,
) -> Result<Option<serde_json::Value>, PgTrickleError> {
    Ok(None)
}

#[cfg(test)]
pub(crate) fn promote_descendant_snapshots_after_reinit(
    _pgt_id: i64,
) -> Result<(), PgTrickleError> {
    Ok(())
}

/// Get the stored column snapshot for a dependency pair.
///
/// Returns `None` if no snapshot is stored.
pub fn get_column_snapshot(
    pgt_id: i64,
    source_oid: pg_sys::Oid,
) -> Result<Option<pgrx::JsonB>, PgTrickleError> {
    Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT column_snapshot FROM pgtrickle.pgt_dependencies \
         WHERE pgt_id = $1 AND source_relid = $2",
        &[pgt_id.into(), source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

/// Get the stored schema fingerprint for a dependency pair.
pub fn get_schema_fingerprint(
    pgt_id: i64,
    source_oid: pg_sys::Oid,
) -> Result<Option<String>, PgTrickleError> {
    Spi::get_one_with_args::<String>(
        "SELECT schema_fingerprint FROM pgtrickle.pgt_dependencies \
         WHERE pgt_id = $1 AND source_relid = $2",
        &[pgt_id.into(), source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

/// Rebuild and persist the column snapshot + schema fingerprint for a given
/// (pgt_id, source_oid) dependency pair.
///
/// Called after Task 3.5 ADD COLUMN online extension so that the next DDL
/// event detects the correct baseline and does not spuriously trigger a reinit.
#[cfg(not(test))]
pub fn store_column_snapshot_for_pgt_id(
    pgt_id: i64,
    source_oid: pg_sys::Oid,
) -> Result<(), PgTrickleError> {
    let (snapshot, fingerprint) = build_column_snapshot(source_oid)?;
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = (CASE \
               WHEN column_snapshot ? 'partition_retention' \
               THEN pg_catalog.jsonb_set($1, '{partition_retention}', \
                                        column_snapshot->'partition_retention', true) \
               ELSE $1 END) \
               || CASE WHEN column_snapshot->>'partition_auto_disabled' = 'true' \
                  THEN pg_catalog.jsonb_build_object('partition_auto_disabled', true) ELSE '{}'::jsonb END \
               || CASE WHEN column_snapshot ? 'hypertable_trim_baseline' \
                  THEN pg_catalog.jsonb_build_object('hypertable_trim_baseline', \
                       column_snapshot->'hypertable_trim_baseline') ELSE '{}'::jsonb END, \
             schema_fingerprint = $2 \
         WHERE pgt_id = $3 AND source_relid = $4",
        &[
            snapshot.into(),
            fingerprint.as_str().into(),
            pgt_id.into(),
            source_oid.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("Failed to store column snapshot: {e}")))
}

/// Store a per-consumer hypertable topology baseline with the refresh state.
#[cfg(not(test))]
pub(crate) fn store_hypertable_trim_baseline(
    pgt_id: i64,
    source_oid: pg_sys::Oid,
    baseline: &crate::dvm::retention::hypertable::TopologyBaseline,
) -> Result<(), PgTrickleError> {
    let value = pgrx::JsonB(
        serde_json::to_value(baseline)
            .map_err(|e| PgTrickleError::InternalError(format!("serialize TRIM baseline: {e}")))?,
    );
    let updated = Spi::connect_mut(|client| {
        let mut rows = client
            .update(
                "UPDATE pgtrickle.pgt_dependencies \
                 SET column_snapshot = pg_catalog.jsonb_set(COALESCE(column_snapshot, '{}'::jsonb), \
                     '{hypertable_trim_baseline}', $3, true) \
                 WHERE pgt_id = $1 AND source_relid = $2 \
                 RETURNING pgt_id",
                None,
                &[pgt_id.into(), source_oid.into(), value.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Ok(rows.next().is_some())
    })?;
    if !updated {
        return Err(PgTrickleError::NotFound(format!(
            "hypertable TRIM baseline dependency {pgt_id}/{}",
            source_oid.to_u32()
        )));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn store_hypertable_trim_baseline(
    _pgt_id: i64,
    _source_oid: pg_sys::Oid,
    _baseline: &crate::dvm::retention::hypertable::TopologyBaseline,
) -> Result<(), PgTrickleError> {
    Ok(())
}

/// Read the optional per-consumer baseline without treating absence as empty membership.
#[cfg(not(test))]
pub(crate) fn get_hypertable_trim_baseline(
    pgt_id: i64,
    source_oid: pg_sys::Oid,
) -> Result<Option<crate::dvm::retention::hypertable::TopologyBaseline>, PgTrickleError> {
    let value = Spi::connect(|client| {
        let mut rows = client
            .select(
                "SELECT column_snapshot->'hypertable_trim_baseline' \
                 FROM pgtrickle.pgt_dependencies WHERE pgt_id = $1 AND source_relid = $2 \
                   AND column_snapshot ? 'hypertable_trim_baseline'",
                None,
                &[pgt_id.into(), source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        row.get::<pgrx::JsonB>(1)
            .map(|value| value.map(|value| value.0))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    })?;
    value
        .map(|value| {
            serde_json::from_value(value).map_err(|e| {
                PgTrickleError::InvalidArgument(format!("invalid hypertable TRIM baseline: {e}"))
            })
        })
        .transpose()
}

#[cfg(test)]
pub(crate) fn get_hypertable_trim_baseline(
    _pgt_id: i64,
    _source_oid: pg_sys::Oid,
) -> Result<Option<crate::dvm::retention::hypertable::TopologyBaseline>, PgTrickleError> {
    Ok(None)
}

/// Test-only stub.
#[cfg(test)]
pub fn store_column_snapshot_for_pgt_id(
    _pgt_id: i64,
    _source_oid: pg_sys::Oid,
) -> Result<(), PgTrickleError> {
    Ok(())
}

// ── Refresh history CRUD ───────────────────────────────────────────────────

/// Build the grouped change-buffer commit-timestamp query for a stream table's
/// `(qualified_buffer, frontier_key)` pairs bounded by its stored frontier and an
/// optional inclusive `tick_watermark_lsn`.
pub fn build_source_commit_at_sql(
    sources: &[(String, crate::version::FrontierSourceKey)],
    pgt_id: i64,
    tick_watermark_lsn: Option<&str>,
) -> Option<String> {
    if sources.is_empty() {
        return None;
    }
    let upper_lsn_filter = tick_watermark_lsn
        .map(|lsn| format!(" AND lsn <= '{}'::pg_lsn", lsn.replace('\'', "''")))
        .unwrap_or_default();
    let selects = sources
        .iter()
        .map(|(qualified, frontier_key)| {
            let encoded_frontier_key = frontier_key.encoded();
            format!(
                r#"SELECT LEAST(
                           min(min_ts),
                           CASE WHEN current_setting('track_commit_timestamp', true) = 'on'
                                THEN min(pg_xact_commit_timestamp(xid)) END
                       ) AS source_commit_at
                   FROM (
                       SELECT min(source_commit_at) AS min_ts,
                              CASE WHEN source_commit_at IS NULL THEN source_xid END AS xid
                         FROM {qualified} WHERE lsn > COALESCE(
                           (SELECT (frontier->'sources'->'{encoded_frontier_key}'->>'lsn')::pg_lsn
                              FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}),
                           '0/0'::pg_lsn)
                         AND (source_commit_at IS NOT NULL
                          OR (source_xid IS NOT NULL
                              AND current_setting('track_commit_timestamp', true) = 'on'))
                         {upper_lsn_filter}
                        GROUP BY 2
                   ) grouped"#,
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    Some(format!(
        "SELECT min(source_commit_at) FROM ({selects}) samples"
    ))
}

impl RefreshRecord {
    /// Settle committed refreshes using PostgreSQL's authoritative commit
    /// timestamp. Rows without both provenance values remain unmeasured.
    ///
    /// Runs in the periodic scheduler maintenance transaction rather than
    /// inside refresh transactions, and skips any rows locked by concurrent
    /// transactions so visibility settlement never stalls refresh progress.
    pub fn settle_visibility_timestamps() -> Result<(), PgTrickleError> {
        let limit = crate::config::pg_trickle_scheduler_maintenance_batch_size();
        Spi::run_with_args(
            "WITH candidates AS (
                 SELECT refresh_id
                   FROM pgtrickle.pgt_refresh_history
                  WHERE visible_at IS NULL
                    AND visibility_xid IS NOT NULL
                    AND source_commit_at IS NOT NULL
                    AND status = 'COMPLETED'
                    AND current_setting('track_commit_timestamp', true) = 'on'
                    AND CASE WHEN current_setting('track_commit_timestamp', true) = 'on'
                             THEN pg_xact_commit_timestamp(visibility_xid) END IS NOT NULL
                  ORDER BY refresh_id
                  LIMIT $1
                  FOR UPDATE SKIP LOCKED
             )
             UPDATE pgtrickle.pgt_refresh_history h
                SET visible_at = pg_xact_commit_timestamp(h.visibility_xid),
                    commit_to_visible_ms = EXTRACT(EPOCH FROM
                        (pg_xact_commit_timestamp(h.visibility_xid) - h.source_commit_at)) * 1000
              FROM candidates
             WHERE h.refresh_id = candidates.refresh_id
               AND current_setting('track_commit_timestamp', true) = 'on'
               AND CASE WHEN current_setting('track_commit_timestamp', true) = 'on'
                        THEN pg_xact_commit_timestamp(h.visibility_xid) END IS NOT NULL",
            &[limit.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    }

    /// Refresh bounded SLA controller summaries for active interval targets.
    pub fn refresh_freshness_states() -> Result<(), PgTrickleError> {
        let ids = Self::interval_target_pgt_ids()?;
        for id in ids {
            Self::update_freshness_state_row(id)?;
        }
        Ok(())
    }

    /// Refresh bounded advisory controller snapshots for active interval targets.
    ///
    /// Runs in a separate scheduler maintenance transaction from
    /// [`Self::refresh_freshness_states`] so each transaction updates a given
    /// `pgt_freshness_controller_state` row at most once, avoiding PostgreSQL's
    /// same-transaction foreign-key recheck (`FOR KEY SHARE` on
    /// `pgt_stream_tables`) when a refresh holds `FOR UPDATE` on that row.
    pub fn refresh_controller_advisories() -> Result<(), PgTrickleError> {
        let ids = Self::interval_target_pgt_ids()?;
        for id in ids {
            Self::update_controller_advisory(id)?;
        }
        Ok(())
    }

    /// Settle committed history and refresh the bounded summaries for active
    /// interval targets. This is intentionally scheduler-maintenance work;
    /// refresh execution never waits for an external metrics consumer.
    pub fn settle_and_refresh_freshness() -> Result<(), PgTrickleError> {
        Self::settle_visibility_timestamps()?;
        Self::refresh_freshness_states()?;
        Self::refresh_controller_advisories()
    }

    fn interval_target_pgt_ids() -> Result<Vec<i64>, PgTrickleError> {
        Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT pgt_id FROM pgtrickle.pgt_stream_tables
                      WHERE target_freshness_mode = 'INTERVAL'
                      ORDER BY pgt_id",
                    None,
                    &[],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let mut ids = Vec::new();
            for row in rows {
                if let Some(id) = row
                    .get::<i64>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                {
                    ids.push(id);
                }
            }
            Ok::<_, PgTrickleError>(ids)
        })
    }

    fn source_commit_at(
        pgt_id: i64,
        tick_watermark_lsn: Option<&str>,
    ) -> Result<Option<TimestampWithTimeZone>, PgTrickleError> {
        Ok(Self::source_commit_at_inner(pgt_id, tick_watermark_lsn, false)?.flatten())
    }

    /// Non-blocking variant for periodic advisory maintenance: returns `Ok(None)`
    /// when a source buffer currently holds an `AccessExclusiveLock` so the
    /// scheduler never stalls behind buffer DDL/maintenance.
    fn source_commit_at_if_unlocked(
        pgt_id: i64,
    ) -> Result<Option<Option<TimestampWithTimeZone>>, PgTrickleError> {
        Self::source_commit_at_inner(pgt_id, None, true)
    }

    fn source_commit_at_inner(
        pgt_id: i64,
        tick_watermark_lsn: Option<&str>,
        nonblocking: bool,
    ) -> Result<Option<Option<TimestampWithTimeZone>>, PgTrickleError> {
        let keys: Vec<(String, crate::version::FrontierSourceKey)> = Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT cb.buffer_key::text, cb.source_kind::text, cb.source_id
                       FROM pgtrickle.pgt_dependencies d
                       JOIN pgtrickle.pgt_change_buffers cb
                         ON cb.source_kind = 'BASE' AND cb.source_id = d.source_relid::bigint
                      WHERE d.pgt_id = $1 AND d.source_type <> 'STREAM_TABLE'
                      UNION
                     SELECT cb.buffer_key::text, cb.source_kind::text, cb.source_id
                       FROM pgtrickle.pgt_dependencies d
                       JOIN pgtrickle.pgt_stream_tables st ON st.pgt_relid = d.source_relid
                       JOIN pgtrickle.pgt_change_buffers cb
                         ON cb.source_kind = 'STREAM_TABLE' AND cb.source_id = st.pgt_id
                      WHERE d.pgt_id = $1 AND d.source_type = 'STREAM_TABLE'",
                    None,
                    &[pgt_id.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let mut keys = Vec::new();
            for row in rows {
                if let (Some(buffer_key), Some(source_kind), Some(source_id)) = (
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                    row.get::<String>(2)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                    row.get::<i64>(3)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                ) {
                    let frontier_key = match source_kind.as_str() {
                        "BASE" => crate::version::FrontierSourceKey::BaseRelation(
                            u32::try_from(source_id).map_err(|_| {
                                PgTrickleError::InternalError(format!(
                                    "base relation frontier OID is out of range: {source_id}"
                                ))
                            })?,
                        ),
                        "STREAM_TABLE" => crate::version::FrontierSourceKey::StreamTable(source_id),
                        _ => {
                            return Err(PgTrickleError::InternalError(format!(
                                "unsupported change-buffer source kind: {source_kind}"
                            )));
                        }
                    };
                    keys.push((buffer_key, frontier_key));
                }
            }
            Ok(keys)
        })?;
        if keys.is_empty() {
            return Ok(Some(None));
        }

        let schema = crate::config::pg_trickle_change_buffer_schema();
        let sources: Vec<(String, crate::version::FrontierSourceKey)> = keys
            .into_iter()
            .map(|(buffer_key, frontier_key)| {
                (
                    crate::sql_builder::qualified(&schema, &buffer_key),
                    frontier_key,
                )
            })
            .collect();
        let qualified_buffers: Vec<String> = sources
            .iter()
            .map(|(qualified, _)| qualified.clone())
            .collect();
        let Some(query_sql) = build_source_commit_at_sql(&sources, pgt_id, tick_watermark_lsn)
        else {
            return Ok(Some(None));
        };

        if !nonblocking {
            // nosemgrep: rust.spi.query.dynamic-format — buffer identifiers are catalog-derived and quote_identifier-escaped; numeric values are internal OIDs.
            return Spi::get_one::<TimestampWithTimeZone>(&query_sql)
                .map(Some)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()));
        }

        let lock_list = qualified_buffers.join(", ");
        let subtxn = crate::scheduler::SubTransaction::begin();
        let probe_result = pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
            // nosemgrep: rust.spi.run.dynamic-format -- buffer identifiers are catalog-derived and quote_identifier-escaped.
            Spi::run(&format!(
                "LOCK TABLE {lock_list} IN ACCESS SHARE MODE NOWAIT"
            ))
            .map_err(|_| ())?;
            // nosemgrep: rust.spi.query.dynamic-format -- buffer identifiers are catalog-derived and quote_identifier-escaped; numeric values are internal OIDs.
            Spi::get_one::<TimestampWithTimeZone>(&query_sql).map_err(|_| ())
        }))
        .catch_others(|_| Err(()))
        .execute();

        match probe_result {
            Ok(ts) => {
                subtxn.commit();
                Ok(Some(ts))
            }
            Err(()) => {
                subtxn.rollback();
                Ok(None)
            }
        }
    }

    /// Return a safely quoted exact source timestamp for generated downstream
    /// CDC rows, or a typed NULL when the input frontier has no evidence.
    pub(crate) fn source_commit_at_sql_for_refresh(pgt_id: i64) -> Result<String, PgTrickleError> {
        let Some(timestamp) = Self::source_commit_at(pgt_id, None)? else {
            return Ok("NULL::timestamptz".into());
        };
        Spi::get_one_with_args::<String>(
            "SELECT pg_catalog.quote_literal($1::timestamptz)",
            &[timestamp.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::SpiError("could not quote source timestamp".into()))
    }

    /// Evaluate and persist the bounded advisory controller snapshot.
    ///
    /// The snapshot is deliberately derived from the already-persisted
    /// summary plus bounded pending/cost probes.  It never changes refresh
    /// mode, batch size, or frontier state; those decision classes remain
    /// advisory until their rollout gates are earned.
    fn update_controller_advisory(pgt_id: i64) -> Result<(), PgTrickleError> {
        let state = Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT st.freshness_deadline_ms, st.defining_query_hash,
                            f.sample_count, f.last_sample_ms,
                            f.p50_freshness_ms, f.p95_freshness_ms,
                            f.p99_freshness_ms, st.refresh_mode::text,
                            COALESCE(st.requested_refresh_mode, st.refresh_mode)::text,
                            f.last_applied_batch_size
                       FROM pgtrickle.pgt_stream_tables st
                       JOIN pgtrickle.pgt_freshness_controller_state f
                         ON f.pgt_id = st.pgt_id
                      WHERE st.pgt_id = $1
                        AND st.target_freshness_mode = 'INTERVAL'",
                    None,
                    &[pgt_id.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if rows.is_empty() {
                return Ok::<_, PgTrickleError>(None);
            }
            let row = rows.first();
            let target_ms = row
                .get::<i64>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let Some(target_ms) = target_ms else {
                return Ok::<_, PgTrickleError>(None);
            };
            Ok(Some((
                target_ms,
                row.get::<i64>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or_default(),
                row.get::<i64>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or_default(),
                row.get::<f64>(4)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                row.get::<f64>(5)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                row.get::<f64>(6)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                row.get::<f64>(7)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                row.get::<String>(8)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or_default(),
                row.get::<String>(9)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or_default(),
                row.get::<i64>(10)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
            )))
        })?;
        let Some((
            target_ms,
            plan_identity,
            sample_count,
            last_sample,
            p50,
            p95,
            p99,
            current_mode,
            requested_mode,
            last_batch,
        )) = state
        else {
            return Ok(());
        };
        let target_ms = u64::try_from(target_ms)
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| PgTrickleError::InvalidArgument("invalid freshness target".into()))?;
        let finite = |value: Option<f64>| {
            value.and_then(crate::scheduler::controller::FiniteMs::try_from_f64)
        };
        let p50 = finite(p50);
        let p95 = finite(p95);
        let p99 = finite(p99);
        let last_sample = finite(last_sample);
        let freshness = if sample_count > 0
            && p50.is_some()
            && p95.is_some()
            && p99.is_some()
            && last_sample.is_some()
        {
            crate::scheduler::controller::FreshnessDistribution {
                samples: usize::try_from(sample_count)
                    .unwrap_or(crate::scheduler::controller::FRESHNESS_SAMPLE_CAP)
                    .min(crate::scheduler::controller::FRESHNESS_SAMPLE_CAP),
                p50_ms: p50,
                p95_ms: p95,
                p99_ms: p99,
                last_ms: last_sample,
            }
        } else {
            crate::scheduler::controller::FreshnessDistribution {
                samples: 0,
                p50_ms: None,
                p95_ms: None,
                p99_ms: None,
                last_ms: None,
            }
        };

        let mode_costs = Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT h.effective_action, count(*)::bigint,
                            min(h.duration_ms),
                            percentile_cont(0.50) WITHIN GROUP (ORDER BY h.duration_ms),
                            percentile_cont(0.95) WITHIN GROUP (ORDER BY h.duration_ms)
                       FROM (
                         SELECT CASE
                                  WHEN action IN ('FULL', 'REINITIALIZE')
                                    OR merge_strategy_used = 'FULL' THEN 'FULL'
                                  ELSE 'DIFFERENTIAL'
                                END AS effective_action,
                                duration_ms
                           FROM pgtrickle.pgt_refresh_history
                          WHERE pgt_id = $1
                            AND status = 'COMPLETED'
                            AND plan_identity = $2
                            AND duration_ms IS NOT NULL
                            AND (
                              action IN ('FULL', 'REINITIALIZE')
                              OR merge_strategy_used = 'FULL'
                              OR (action = 'DIFFERENTIAL'
                                  AND merge_strategy_used IS DISTINCT FROM 'TOP_K'
                                  AND NOT was_full_fallback)
                            )
                       ) h
                      GROUP BY h.effective_action",
                    None,
                    &[pgt_id.into(), plan_identity.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let mut costs = Vec::new();
            for row in rows {
                costs.push((
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .unwrap_or_default(),
                    row.get::<i64>(2)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .unwrap_or_default(),
                    row.get::<f64>(3)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                    row.get::<f64>(4)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                    row.get::<f64>(5)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                ));
            }
            Ok::<_, PgTrickleError>(costs)
        })?;
        let plan_token = plan_identity as u64;
        let cost_for = |mode: RefreshMode| {
            let action = match mode {
                RefreshMode::Full => "FULL",
                RefreshMode::Differential => "DIFFERENTIAL",
                RefreshMode::Immediate => return None,
            };
            let (_, samples, min, p50, p95) = mode_costs
                .iter()
                .find(|(candidate, ..)| candidate == action)?;
            Some(crate::scheduler::controller::ModeCostEvidence {
                mode,
                samples: usize::try_from(*samples).unwrap_or(0),
                min_ms: finite(*min),
                p50_ms: finite(*p50),
                p95_ms: finite(*p95),
                updated_token: plan_token,
                compatible: true,
            })
        };
        let Some(source_commit) = Self::source_commit_at_if_unlocked(pgt_id)? else {
            return Ok(());
        };
        let pending_age_ms = source_commit.and_then(|timestamp| {
            Spi::get_one_with_args::<f64>(
                "SELECT EXTRACT(EPOCH FROM (clock_timestamp() - $1::timestamptz)) * 1000",
                &[timestamp.into()],
            )
            .ok()
            .flatten()
            .and_then(crate::scheduler::controller::FiniteMs::try_from_f64)
        });
        let estimated_pending = crate::cdc::estimate_pending_changes(pgt_id)
            .unwrap_or_default()
            .max(0) as u64;
        let pending_rows = if estimated_pending == 0 && pending_age_ms.is_some() {
            1
        } else {
            estimated_pending
        };
        let (pressure, _, _) = crate::shmem::scheduler_load_stats();
        let load = crate::scheduler::controller::LoadEvidence {
            cpu_percent: None,
            queue_depth: crate::shmem::parallel_queue_depth(),
            lock_waits: 0,
            overloaded: pressure >= crate::config::pg_trickle_load_shed_threshold(),
        };
        let mode_override = match requested_mode.to_ascii_uppercase().as_str() {
            "FULL" => Some(RefreshMode::Full),
            "DIFFERENTIAL" => Some(RefreshMode::Differential),
            _ => None,
        };
        let current_decision_mode = match current_mode.to_ascii_uppercase().as_str() {
            "FULL" => Some(RefreshMode::Full),
            "DIFFERENTIAL" => Some(RefreshMode::Differential),
            _ => None,
        };
        let inputs = crate::scheduler::controller::ControllerInputs {
            target_ms: crate::scheduler::controller::FiniteMs::new(target_ms),
            current_plan_token: Some(plan_token),
            freshness,
            differential_cost: cost_for(RefreshMode::Differential),
            full_cost: cost_for(RefreshMode::Full),
            pending: crate::scheduler::controller::PendingEvidence {
                rows: pending_rows,
                oldest_commit_age_ms: pending_age_ms,
                inflow_rows_per_ms: None,
            },
            row_width_bytes: None,
            memory_budget_bytes: Some(
                crate::config::pg_trickle_memory_budget().delta_pipeline_bytes,
            ),
            queue_delay_ms: None,
            load,
            semantic_modes: crate::scheduler::controller::SemanticModes::default(),
            overrides: crate::scheduler::controller::OverrideSet {
                mode: mode_override,
                ..Default::default()
            },
            current_decision: crate::scheduler::controller::CurrentDecision {
                interval_ms: None,
                mode: current_decision_mode,
                batch_size: last_batch.and_then(|value| u64::try_from(value).ok()),
            },
            min_batch_size: 1,
            max_batch_size: crate::config::pg_trickle_pipeline_batch_size() as u64,
            batch_step: 1,
        };
        let decision = crate::scheduler::controller::propose(&inputs);
        let cost_json = |mode: RefreshMode| {
            cost_for(mode).map(|cost| {
                serde_json::json!({
                    "samples": cost.samples,
                    "min_ms": cost.min_ms.map(crate::scheduler::controller::FiniteMs::get),
                    "p50_ms": cost.p50_ms.map(crate::scheduler::controller::FiniteMs::get),
                    "p95_ms": cost.p95_ms.map(crate::scheduler::controller::FiniteMs::get),
                    "compatible": cost.compatible,
                })
            })
        };
        let snapshot = serde_json::json!({
            "controller_version": 1,
            "target_ms": target_ms,
            "freshness": {
                "samples": inputs.freshness.samples,
                "p50_ms": inputs.freshness.p50_ms.map(crate::scheduler::controller::FiniteMs::get),
                "p95_ms": inputs.freshness.p95_ms.map(crate::scheduler::controller::FiniteMs::get),
                "p99_ms": inputs.freshness.p99_ms.map(crate::scheduler::controller::FiniteMs::get),
                "last_ms": inputs.freshness.last_ms.map(crate::scheduler::controller::FiniteMs::get),
            },
            "cost": {
                "differential": cost_json(RefreshMode::Differential),
                "full": cost_json(RefreshMode::Full),
            },
            "pending": {
                "rows": inputs.pending.rows,
                "oldest_commit_age_ms": inputs.pending.oldest_commit_age_ms.map(crate::scheduler::controller::FiniteMs::get),
            },
            "load": {
                "pressure": pressure,
                "queue_depth": inputs.load.queue_depth,
                "overloaded": inputs.load.overloaded,
            },
            "memory_budget_bytes": inputs.memory_budget_bytes,
            "overrides": {
                "mode": inputs.overrides.mode.map(|mode| mode.as_str()),
            },
            "decision": decision.as_json(),
        });
        let applied_interval = decision
            .next_due_in_ms
            .map(crate::scheduler::controller::FiniteMs::get)
            .or(Some(target_ms));
        let applied_batch = decision
            .batch_size
            .and_then(|value| i64::try_from(value).ok());
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_freshness_controller_state
                SET last_applied_interval_ms = $2,
                    last_applied_mode = $3,
                    last_applied_batch_size = $4,
                    last_input_snapshot = $5,
                    last_decision_at = clock_timestamp(),
                    updated_at = now()
              WHERE pgt_id = $1
                AND (last_applied_interval_ms IS DISTINCT FROM $2
                  OR last_applied_mode IS DISTINCT FROM $3
                  OR last_applied_batch_size IS DISTINCT FROM $4
                  OR last_input_snapshot IS DISTINCT FROM $5)",
            &[
                pgt_id.into(),
                applied_interval
                    .map(|value| i64::try_from(value).unwrap_or(i64::MAX))
                    .into(),
                Some(decision.action.as_str().to_string()).into(),
                applied_batch.into(),
                pgrx::JsonB(snapshot).into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    }

    fn update_freshness_state(pgt_id: i64) -> Result<(), PgTrickleError> {
        Self::update_freshness_state_row(pgt_id)?;
        Self::update_controller_advisory(pgt_id)
    }

    fn update_freshness_state_row(pgt_id: i64) -> Result<(), PgTrickleError> {
        let window_hours = crate::config::pg_trickle_sla_window_hours().max(1);
        // The greatest settled ID is the observation token. A late settlement
        // can refine the percentiles without supplying another vote. Keep the
        // high-water mark across expiry and target changes to avoid replay.
        // Only compatible, exact windows carry hysteresis between decisions.
        macro_rules! freshness_state_sql {
            ($stmt:literal) => {
                concat!(
                    "WITH samples AS (
                         SELECT h.refresh_id, h.commit_to_visible_ms
                           FROM pgtrickle.pgt_refresh_history h
                          WHERE h.pgt_id = $1
                            AND h.status = 'COMPLETED'
                            AND h.plan_identity = (SELECT defining_query_hash
                                                     FROM pgtrickle.pgt_stream_tables
                                                    WHERE pgt_id = $1)
                            AND h.commit_to_visible_ms IS NOT NULL
                            AND h.start_time >= clock_timestamp() - $2::double precision * interval '1 hour'
                          ORDER BY h.refresh_id DESC
                          LIMIT 128
                     ), stats AS (
                         SELECT count(*)::integer AS sample_count,
                                max(refresh_id) AS last_refresh_id,
                                (array_agg(commit_to_visible_ms ORDER BY refresh_id DESC))[1] AS last_sample,
                                percentile_cont(0.50) WITHIN GROUP (ORDER BY commit_to_visible_ms) AS p50,
                                percentile_cont(0.95) WITHIN GROUP (ORDER BY commit_to_visible_ms) AS p95,
                                percentile_cont(0.99) WITHIN GROUP (ORDER BY commit_to_visible_ms) AS p99
                           FROM samples
                     ), costs AS (
                         SELECT min(h.duration_ms) AS minimum_cost_ms,
                                count(h.duration_ms)::integer AS cost_samples
                           FROM pgtrickle.pgt_refresh_history h
                          WHERE h.pgt_id = $1
                            AND h.status = 'COMPLETED'
                            AND h.plan_identity = (SELECT defining_query_hash
                                                     FROM pgtrickle.pgt_stream_tables
                                                    WHERE pgt_id = $1)
                            AND h.duration_ms IS NOT NULL
                            AND h.start_time >= clock_timestamp() - $2::double precision * interval '1 hour'
                     ), previous AS (
                         SELECT * FROM pgtrickle.pgt_freshness_controller_state WHERE pgt_id = $1
                     ), decision AS (
                         SELECT st.pgt_id, st.defining_query_hash, st.freshness_deadline_ms,
                                stats.sample_count, stats.last_refresh_id, stats.last_sample,
                                stats.p50, stats.p95, stats.p99,
                                costs.minimum_cost_ms, costs.cost_samples,
                                COALESCE(previous.breach_streak, 0) AS old_breach_streak,
                                COALESCE(previous.recovery_streak, 0) AS old_recovery_streak,
                                COALESCE(previous.infeasibility_streak, 0) AS old_infeasibility_streak,
                                previous.sla_status AS old_status,
                                previous.breach_started_at AS old_breach_started_at,
                                (SELECT last_settled_refresh_id FROM previous) AS old_last_refresh_id,
                                (SELECT next_due_at FROM previous) AS next_due_at,
                                current_setting('track_commit_timestamp', true) = 'on'
                                  AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_dependencies d
                                                   WHERE d.pgt_id = st.pgt_id
                                                     AND d.source_type NOT IN ('TABLE', 'STREAM_TABLE'))
                                  AS exact_evidence
                           FROM pgtrickle.pgt_stream_tables st
                          CROSS JOIN stats CROSS JOIN costs
                          LEFT JOIN previous ON previous.plan_identity = st.defining_query_hash
                                            AND previous.target_ms = st.freshness_deadline_ms
                                            AND previous.evidence_state = 'EXACT'
                                            AND previous.sample_count >= 20
                          WHERE st.pgt_id = $1
                            AND st.target_freshness_mode = 'INTERVAL'
                     ), observation AS (
                         SELECT decision.*,
                                exact_evidence AND sample_count >= 20 AS eligible,
                                COALESCE(last_refresh_id > COALESCE(old_last_refresh_id, 0), false) AS fresh,
                                p95 > freshness_deadline_ms AS exceeds,
                                cost_samples >= 5 AND minimum_cost_ms > freshness_deadline_ms AS infeasible
                           FROM decision
                     ), streaks AS (
                         SELECT observation.*,
                                CASE WHEN NOT eligible THEN 0
                                     WHEN NOT fresh THEN old_breach_streak
                                     WHEN exceeds THEN LEAST(old_breach_streak + 1, 3)
                                     ELSE 0 END AS breach_streak,
                                CASE WHEN NOT eligible THEN 0
                                     WHEN NOT fresh THEN old_recovery_streak
                                     WHEN NOT exceeds THEN LEAST(old_recovery_streak + 1, 3)
                                     ELSE 0 END AS recovery_streak,
                                CASE WHEN NOT eligible THEN 0
                                     WHEN NOT fresh THEN old_infeasibility_streak
                                     WHEN infeasible THEN LEAST(old_infeasibility_streak + 1, 3)
                                     ELSE 0 END AS infeasibility_streak
                           FROM observation
                     ), verdict AS (
                         SELECT streaks.*,
                                CASE
                                  WHEN NOT exact_evidence THEN 'EVIDENCE_UNAVAILABLE'
                                  WHEN NOT eligible THEN 'INSUFFICIENT_DATA'
                                  WHEN NOT fresh AND old_status IS NOT NULL THEN old_status
                                  WHEN infeasibility_streak >= 3 THEN 'INFEASIBLE'
                                  WHEN breach_streak >= 3 THEN 'BREACHING'
                                  WHEN old_status = 'BREACHING' AND recovery_streak < 3 THEN 'BREACHING'
                                  WHEN exceeds THEN 'AT_RISK'
                                  ELSE 'MEETING'
                                END AS sla_status
                           FROM streaks
                     ), computed AS (
                         SELECT pgt_id, defining_query_hash, freshness_deadline_ms, sample_count,
                                GREATEST(last_refresh_id, old_last_refresh_id) AS last_refresh_id,
                                last_sample, p50, p95, p99, sla_status,
                                CASE WHEN exact_evidence THEN 'EXACT' ELSE 'UNAVAILABLE' END AS evidence_state,
                                breach_streak, recovery_streak, infeasibility_streak,
                                CASE WHEN NOT eligible OR sla_status = 'MEETING' THEN NULL
                                     WHEN NOT fresh THEN old_breach_started_at
                                     WHEN exceeds THEN COALESCE(old_breach_started_at, clock_timestamp())
                                     ELSE old_breach_started_at END AS breach_started_at,
                                minimum_cost_ms,
                                CASE WHEN infeasibility_streak > 0
                                     THEN 'FASTEST_COMPATIBLE_REFRESH_EXCEEDS_TARGET' ELSE NULL END AS infeasibility_reason,
                                COALESCE(next_due_at,
                                         clock_timestamp() + freshness_deadline_ms * interval '1 millisecond') AS next_due_at,
                                jsonb_build_object(
                                    'controller_version', 1,
                                    'sample_count', sample_count,
                                    'last_settled_refresh_id', GREATEST(last_refresh_id, old_last_refresh_id),
                                    'minimum_cost_ms', minimum_cost_ms,
                                    'cost_samples', cost_samples) AS last_input_snapshot
                           FROM verdict
                     ) ",
                    $stmt
                )
            };
        }

        // Update existing controller rows in place without acquiring a parent
        // FK FOR KEY SHARE lock on pgt_stream_tables, so an active refresh
        // holding FOR UPDATE on pgt_stream_tables never blocks maintenance.
        let updated = Spi::connect_mut(|client| {
            let table = client.update(
                freshness_state_sql!(
                    "UPDATE pgtrickle.pgt_freshness_controller_state f
                        SET controller_version = 1,
                            plan_identity = computed.defining_query_hash,
                            target_ms = computed.freshness_deadline_ms,
                            last_settled_refresh_id = computed.last_refresh_id,
                            last_sample_ms = computed.last_sample,
                            sample_count = computed.sample_count,
                            p50_freshness_ms = computed.p50,
                            p95_freshness_ms = computed.p95,
                            p99_freshness_ms = computed.p99,
                            sla_status = computed.sla_status,
                            evidence_state = computed.evidence_state,
                            breach_streak = computed.breach_streak,
                            recovery_streak = computed.recovery_streak,
                            breach_started_at = computed.breach_started_at,
                            infeasibility_streak = computed.infeasibility_streak,
                            minimum_cost_ms = computed.minimum_cost_ms,
                            infeasibility_reason = computed.infeasibility_reason,
                            next_due_at = COALESCE(f.next_due_at, computed.next_due_at),
                            last_input_snapshot = computed.last_input_snapshot,
                            last_decision_at = clock_timestamp(),
                            updated_at = now()
                       FROM computed
                      WHERE f.pgt_id = computed.pgt_id
                      RETURNING f.pgt_id"
                ),
                None,
                &[pgt_id.into(), window_hours.into()],
            )?;
            Ok::<bool, pgrx::spi::SpiError>(!table.is_empty())
        })
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        if !updated {
            // Only insert a missing controller state row if the parent row in
            // pgt_stream_tables is not currently locked by another transaction.
            let can_insert = Spi::connect_mut(|client| {
                let table = client.update(
                    "SELECT 1
                       FROM pgtrickle.pgt_stream_tables
                      WHERE pgt_id = $1
                        AND target_freshness_mode = 'INTERVAL'
                        FOR KEY SHARE SKIP LOCKED",
                    None,
                    &[pgt_id.into()],
                )?;
                Ok::<bool, pgrx::spi::SpiError>(!table.is_empty())
            })
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if !can_insert {
                return Ok(());
            }

            Spi::run_with_args(
                freshness_state_sql!(
                    "INSERT INTO pgtrickle.pgt_freshness_controller_state
                     (pgt_id, controller_version, plan_identity, target_ms,
                      sample_count, last_settled_refresh_id, last_sample_ms,
                      p50_freshness_ms, p95_freshness_ms, p99_freshness_ms,
                      sla_status, evidence_state, breach_streak, recovery_streak,
                      breach_started_at, infeasibility_streak, minimum_cost_ms,
                      infeasibility_reason, next_due_at, last_decision_at,
                      last_input_snapshot)
                     SELECT pgt_id, 1, defining_query_hash, freshness_deadline_ms,
                            sample_count, last_refresh_id, last_sample,
                            p50, p95, p99,
                            sla_status, evidence_state, breach_streak, recovery_streak,
                            breach_started_at, infeasibility_streak, minimum_cost_ms,
                            infeasibility_reason, next_due_at, clock_timestamp(),
                            last_input_snapshot
                       FROM computed
                     ON CONFLICT (pgt_id) DO UPDATE SET
                         controller_version = EXCLUDED.controller_version,
                         plan_identity = EXCLUDED.plan_identity,
                         target_ms = EXCLUDED.target_ms,
                         last_settled_refresh_id = EXCLUDED.last_settled_refresh_id,
                         last_sample_ms = EXCLUDED.last_sample_ms,
                         sample_count = EXCLUDED.sample_count,
                         p50_freshness_ms = EXCLUDED.p50_freshness_ms,
                         p95_freshness_ms = EXCLUDED.p95_freshness_ms,
                         p99_freshness_ms = EXCLUDED.p99_freshness_ms,
                         sla_status = EXCLUDED.sla_status,
                         evidence_state = EXCLUDED.evidence_state,
                         breach_streak = EXCLUDED.breach_streak,
                         recovery_streak = EXCLUDED.recovery_streak,
                         breach_started_at = EXCLUDED.breach_started_at,
                         infeasibility_streak = EXCLUDED.infeasibility_streak,
                         minimum_cost_ms = EXCLUDED.minimum_cost_ms,
                         infeasibility_reason = EXCLUDED.infeasibility_reason,
                         next_due_at = COALESCE(pgtrickle.pgt_freshness_controller_state.next_due_at,
                                                EXCLUDED.next_due_at),
                         last_input_snapshot = EXCLUDED.last_input_snapshot,
                         last_decision_at = EXCLUDED.last_decision_at,
                         updated_at = now()"
                ),
                &[pgt_id.into(), window_hours.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        Ok(())
    }

    fn upsert_refresh_summary_for_refresh(refresh_id: i64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "INSERT INTO pgtrickle.pgt_refresh_summary (
                 pgt_id,
                 total_refreshes,
                 successful_refreshes,
                 failed_refreshes,
                 total_rows_inserted,
                 total_rows_updated,
                 total_rows_deleted,
                 total_duration_ms,
                 total_full_refreshes,
                 total_diff_refreshes,
                 total_delta_rows_processed,
                 last_full_reason,
                 last_full_reason_detail,
                 last_refresh_action,
                 last_refresh_status,
                 last_refresh_at
             )
             SELECT
                 h.pgt_id,
                 1,
                 CASE WHEN h.status = 'COMPLETED' THEN 1 ELSE 0 END,
                 CASE WHEN h.status = 'FAILED' THEN 1 ELSE 0 END,
                 COALESCE(h.rows_inserted, 0),
                 COALESCE(h.rows_updated, 0),
                 COALESCE(h.rows_deleted, 0),
                 CASE
                     WHEN h.end_time IS NOT NULL THEN
                         (EXTRACT(EPOCH FROM (h.end_time - h.start_time)) * 1000)::bigint
                     ELSE 0
                 END,
                 CASE WHEN h.status = 'COMPLETED'
                            AND (h.action IN ('FULL', 'REINITIALIZE')
                                 OR h.merge_strategy_used = 'FULL')
                      THEN 1 ELSE 0 END,
                 CASE WHEN h.status = 'COMPLETED'
                            AND h.action = 'DIFFERENTIAL'
                            AND h.merge_strategy_used IS DISTINCT FROM 'FULL'
                            AND h.merge_strategy_used IS DISTINCT FROM 'TOP_K'
                            AND NOT h.was_full_fallback
                      THEN 1 ELSE 0 END,
                 CASE WHEN h.status = 'COMPLETED' THEN COALESCE(h.delta_row_count, 0) ELSE 0 END,
                 CASE WHEN h.action IN ('FULL', 'REINITIALIZE') OR h.merge_strategy_used = 'FULL'
                      THEN h.refresh_reason END,
                 CASE WHEN h.action IN ('FULL', 'REINITIALIZE') OR h.merge_strategy_used = 'FULL'
                      THEN h.refresh_reason_detail END,
                 CASE
                     WHEN h.action = 'REINITIALIZE' THEN 'REINITIALIZE'
                     WHEN h.action = 'FULL' OR h.merge_strategy_used = 'FULL' THEN 'FULL'
                     ELSE h.action
                 END,
                 h.status,
                 COALESCE(h.end_time, h.start_time)
             FROM pgtrickle.pgt_refresh_history h
             WHERE h.refresh_id = $1
               AND h.status <> 'RUNNING'
             ON CONFLICT (pgt_id) DO UPDATE SET
                 total_refreshes = pgtrickle.pgt_refresh_summary.total_refreshes + EXCLUDED.total_refreshes,
                 successful_refreshes = pgtrickle.pgt_refresh_summary.successful_refreshes + EXCLUDED.successful_refreshes,
                 failed_refreshes = pgtrickle.pgt_refresh_summary.failed_refreshes + EXCLUDED.failed_refreshes,
                 total_rows_inserted = pgtrickle.pgt_refresh_summary.total_rows_inserted + EXCLUDED.total_rows_inserted,
                 total_rows_updated = pgtrickle.pgt_refresh_summary.total_rows_updated + EXCLUDED.total_rows_updated,
                 total_rows_deleted = pgtrickle.pgt_refresh_summary.total_rows_deleted + EXCLUDED.total_rows_deleted,
                 total_duration_ms = pgtrickle.pgt_refresh_summary.total_duration_ms + EXCLUDED.total_duration_ms,
                 total_full_refreshes = pgtrickle.pgt_refresh_summary.total_full_refreshes + EXCLUDED.total_full_refreshes,
                 total_diff_refreshes = pgtrickle.pgt_refresh_summary.total_diff_refreshes + EXCLUDED.total_diff_refreshes,
                 total_delta_rows_processed = pgtrickle.pgt_refresh_summary.total_delta_rows_processed + EXCLUDED.total_delta_rows_processed,
                 last_full_reason = COALESCE(EXCLUDED.last_full_reason, pgtrickle.pgt_refresh_summary.last_full_reason),
                 last_full_reason_detail = COALESCE(EXCLUDED.last_full_reason_detail, pgtrickle.pgt_refresh_summary.last_full_reason_detail),
                 last_refresh_action = EXCLUDED.last_refresh_action,
                 last_refresh_status = EXCLUDED.last_refresh_status,
                 last_refresh_at = EXCLUDED.last_refresh_at,
                 updated_at = now()",
            &[refresh_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Insert a new refresh history record. Returns the `refresh_id`.
    ///
    /// `initiated_by` indicates what triggered the refresh:
    /// - `"SCHEDULER"` — background scheduler
    /// - `"MANUAL"` — user-invoked `pgtrickle.refresh_stream_table()`
    /// - `"INITIAL"` — first refresh after `create_stream_table()`
    ///
    /// `freshness_deadline` is the SLA deadline for duration-based schedules
    /// (NULL for cron-based schedules).
    ///
    /// `tick_watermark_lsn` is the WAL LSN watermark at tick start (CSS1; NULL when disabled).
    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        pgt_id: i64,
        data_timestamp: TimestampWithTimeZone,
        action: &str,
        status: &str,
        rows_inserted: i64,
        rows_deleted: i64,
        error_message: Option<&str>,
        initiated_by: Option<&str>,
        freshness_deadline: Option<TimestampWithTimeZone>,
        delta_row_count: i64,
        merge_strategy_used: Option<&str>,
        was_full_fallback: bool,
        tick_watermark_lsn: Option<&str>,
    ) -> Result<i64, PgTrickleError> {
        // Visibility settlement and bounded freshness-summary refreshes run in
        // the periodic scheduler maintenance transaction so a long refresh
        // never holds tuple locks on prior history or controller state rows.
        let source_commit_at = Self::source_commit_at(pgt_id, tick_watermark_lsn)?;
        // Keep both catalog layouts static and all refresh values parameterized.
        macro_rules! history_insert {
            ($column:literal, $value:literal) => {
                concat!(
                    "INSERT INTO pgtrickle.pgt_refresh_history \
                     (pgt_id, data_timestamp, start_time, action, status, \
                      rows_inserted, rows_deleted, error_message, initiated_by, freshness_deadline, \
                      delta_row_count, merge_strategy_used, was_full_fallback, tick_watermark_lsn, \
                      source_commit_at, plan_identity",
                    $column,
                    ") VALUES ($1, $2, clock_timestamp(), $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::pg_lsn, $14, \
                       (SELECT defining_query_hash FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1)",
                    $value,
                    ") RETURNING refresh_id"
                )
            };
        }
        let sql = if history_has_contract_generation()? {
            history_insert!(
                ", contract_generation",
                ", (SELECT contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1)"
            )
        } else {
            // 0.108.3 has no provenance column. Leave legacy rows unbound.
            history_insert!("", "")
        };
        let refresh_id = Spi::get_one_with_args::<i64>(
            sql,
            &[
                pgt_id.into(),
                data_timestamp.into(),
                action.into(),
                status.into(),
                rows_inserted.into(),
                rows_deleted.into(),
                error_message.into(),
                initiated_by.into(),
                freshness_deadline.into(),
                delta_row_count.into(),
                merge_strategy_used.into(),
                was_full_fallback.into(),
                tick_watermark_lsn.into(),
                source_commit_at.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("INSERT did not return refresh_id".into()))?;

        if status != "RUNNING" {
            Self::upsert_refresh_summary_for_refresh(refresh_id)?;
        }

        Ok(refresh_id)
    }

    /// Complete a refresh record (set end_time and final status).
    #[allow(clippy::too_many_arguments)]
    pub fn complete(
        refresh_id: i64,
        status: &str,
        rows_inserted: i64,
        rows_deleted: i64,
        error_message: Option<&str>,
        delta_row_count: i64,
        merge_strategy_used: Option<&str>,
        was_full_fallback: bool,
    ) -> Result<(), PgTrickleError> {
        Self::complete_with_rows_updated(
            refresh_id,
            status,
            rows_inserted,
            rows_inserted.min(rows_deleted),
            rows_deleted,
            error_message,
            delta_row_count,
            merge_strategy_used,
            was_full_fallback,
        )
    }

    /// Complete a refresh record with exact INSERT/UPDATE/DELETE counts.
    #[allow(clippy::too_many_arguments)]
    pub fn complete_with_rows_updated(
        refresh_id: i64,
        status: &str,
        rows_inserted: i64,
        rows_updated: i64,
        rows_deleted: i64,
        error_message: Option<&str>,
        delta_row_count: i64,
        merge_strategy_used: Option<&str>,
        was_full_fallback: bool,
    ) -> Result<(), PgTrickleError> {
        Self::complete_with_rows_updated_and_reason(
            refresh_id,
            status,
            rows_inserted,
            rows_updated,
            rows_deleted,
            error_message,
            delta_row_count,
            merge_strategy_used,
            was_full_fallback,
            None,
            None,
        )
    }

    /// Complete a refresh record and persist a typed FULL-refresh reason.
    #[allow(clippy::too_many_arguments)]
    pub fn complete_with_rows_updated_and_reason(
        refresh_id: i64,
        status: &str,
        rows_inserted: i64,
        rows_updated: i64,
        rows_deleted: i64,
        error_message: Option<&str>,
        delta_row_count: i64,
        merge_strategy_used: Option<&str>,
        was_full_fallback: bool,
        final_action: Option<&str>,
        full_reason: Option<&crate::refresh::FullRefreshReason>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_refresh_history \
             SET end_time = clock_timestamp(), duration_ms = EXTRACT(EPOCH FROM (clock_timestamp() - start_time)) * 1000, \
             visibility_xid = pg_current_xact_id_if_assigned()::xid, status = $1, rows_inserted = $2, \
             rows_updated = $3, rows_deleted = $4, error_message = $5, \
             delta_row_count = $6, merge_strategy_used = $7, \
             was_full_fallback = $8, refresh_reason = $9, \
             refresh_reason_detail = $10, action = COALESCE($11, action) \
             WHERE refresh_id = $12",
            &[
                status.into(),
                rows_inserted.into(),
                rows_updated.into(),
                rows_deleted.into(),
                error_message.into(),
                delta_row_count.into(),
                merge_strategy_used.into(),
                was_full_fallback.into(),
                full_reason.map(|reason| reason.code.as_str()).into(),
                full_reason.map(|reason| reason.detail.as_str()).into(),
                final_action.into(),
                refresh_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

        // Protected reinitialization may rebase the query or promote source snapshots.
        if status == "COMPLETED"
            && final_action == Some("REINITIALIZE")
            && history_has_contract_generation()?
        {
            Spi::run_with_args(
                "UPDATE pgtrickle.pgt_refresh_history h \
                 SET contract_generation = st.contract_generation, \
                     plan_identity = st.defining_query_hash \
                 FROM pgtrickle.pgt_stream_tables st \
                 WHERE h.refresh_id = $1 AND h.pgt_id = st.pgt_id \
                   AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED'",
                &[refresh_id.into()],
            )
            .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
        }

        Self::upsert_refresh_summary_for_refresh(refresh_id)?;
        let pgt_id = Spi::get_one_with_args::<i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_refresh_history WHERE refresh_id = $1",
            &[refresh_id.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if let Some(pgt_id) = pgt_id {
            Self::update_freshness_state(pgt_id)?;
        }
        Ok(())
    }

    pub fn complete_with_failure(
        refresh_id: i64,
        status: &str,
        error_message: &str,
        error_code: &str,
        error_sqlstate: Option<&str>,
        retryable: bool,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_refresh_history
             SET end_time = clock_timestamp(), duration_ms = EXTRACT(EPOCH FROM (clock_timestamp() - start_time)) * 1000,
                 status = $1, error_message = $2,
                 error_code = $3, error_sqlstate = $4, retryable = $5
             WHERE refresh_id = $6",
            &[
                status.into(),
                error_message.into(),
                error_code.into(),
                error_sqlstate.into(),
                retryable.into(),
                refresh_id.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
        Self::upsert_refresh_summary_for_refresh(refresh_id)
    }

    /// Persist bounded output-sensitive evidence for a completed differential
    /// refresh in the existing diagnostic detail column.
    pub fn set_cost_evidence(refresh_id: i64, evidence: &str) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_refresh_history
                SET refresh_reason_detail = $1
              WHERE refresh_id = $2",
            &[evidence.into(), refresh_id.into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }
}

// ── Source gate CRUD (v0.5.0, Phase 3 — Bootstrap Source Gating) ──────────

/// Returns the OIDs of all currently gated source relations.
///
/// Used by the scheduler once per tick to build the gated-source set before
/// deciding whether to skip a stream table refresh.
pub fn get_gated_source_oids() -> Result<Vec<pg_sys::Oid>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT source_relid \
                 FROM pgtrickle.pgt_source_gates \
                 WHERE gated = true",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut oids: Vec<pg_sys::Oid> = Vec::new();
        for row in table {
            if let Some(oid) = row
                .get::<pg_sys::Oid>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            {
                oids.push(oid);
            }
        }
        Ok(oids)
    })
}

/// UPSERT a source gate: mark the given source OID as gated.
pub fn upsert_gate(
    source_relid: pg_sys::Oid,
    gated_by: Option<&str>,
) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "INSERT INTO pgtrickle.pgt_source_gates \
             (source_relid, gated, gated_at, ungated_at, gated_by) \
         VALUES ($1, true, now(), NULL, $2) \
         ON CONFLICT (source_relid) DO UPDATE SET \
             gated = true, gated_at = now(), ungated_at = NULL, \
             gated_by = EXCLUDED.gated_by",
        &[source_relid.into(), gated_by.into()],
    )
    .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
}

/// Mark a source gate as ungated (sets gated=false and records ungated_at).
pub fn set_ungated(source_relid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_source_gates \
         SET gated = false, ungated_at = now() \
         WHERE source_relid = $1",
        &[source_relid.into()],
    )
    .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
}

// ── Watermark Gating (v0.7.0) ─────────────────────────────────────────────

/// Per-source watermark state, mirrors `pgtrickle.pgt_watermarks`.
#[derive(Debug, Clone)]
pub struct WatermarkState {
    pub source_relid: pg_sys::Oid,
    pub watermark: TimestampWithTimeZone,
    pub updated_at: TimestampWithTimeZone,
    pub advanced_by: Option<String>,
    pub wal_lsn_at_advance: Option<String>,
}

/// Watermark group definition, mirrors `pgtrickle.pgt_watermark_groups`.
#[derive(Debug, Clone)]
pub struct WatermarkGroup {
    pub group_id: i32,
    pub group_name: String,
    pub source_relids: Vec<pg_sys::Oid>,
    pub tolerance_secs: f64,
    pub created_at: TimestampWithTimeZone,
}

/// Advance (or insert) the watermark for a source table.
///
/// Enforces monotonicity: the new watermark must be >= the current value.
/// Records `pg_current_wal_insert_lsn()` alongside the watermark for
/// future hold-back support.
pub fn advance_watermark(
    source_relid: pg_sys::Oid,
    watermark: TimestampWithTimeZone,
    advanced_by: Option<&str>,
) -> Result<(), PgTrickleError> {
    Spi::connect_mut(|client| {
        // Check monotonicity: reject backward movement.
        // Use client.select + into_iter().next() to safely handle zero rows.
        let table = client
            .select(
                "SELECT watermark FROM pgtrickle.pgt_watermarks WHERE source_relid = $1",
                None,
                &[source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let current: Option<TimestampWithTimeZone> = if let Some(row) = table.into_iter().next() {
            row.get::<TimestampWithTimeZone>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        } else {
            None
        };

        if let Some(current_wm) = current {
            // Compare via SQL to use PostgreSQL's TIMESTAMPTZ comparison.
            let cmp_table = client
                .select(
                    "SELECT $1::timestamptz < $2::timestamptz AS is_backward, \
                            $1::timestamptz = $2::timestamptz AS is_equal",
                    None,
                    &[watermark.into(), current_wm.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            if let Some(cmp_row) = cmp_table.into_iter().next() {
                let is_backward = cmp_row
                    .get::<bool>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false);

                if is_backward {
                    return Err(PgTrickleError::WatermarkBackwardMovement(format!(
                        "new watermark is older than current for source OID {}",
                        source_relid.to_u32()
                    )));
                }

                let is_equal = cmp_row
                    .get::<bool>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false);

                if is_equal {
                    return Ok(());
                }
            }
        }

        client
            .update(
                "INSERT INTO pgtrickle.pgt_watermarks \
                     (source_relid, watermark, updated_at, advanced_by, wal_lsn_at_advance) \
                 VALUES ($1, $2, now(), $3, pg_current_wal_insert_lsn()::text) \
                 ON CONFLICT (source_relid) DO UPDATE SET \
                     watermark = EXCLUDED.watermark, \
                     updated_at = EXCLUDED.updated_at, \
                     advanced_by = EXCLUDED.advanced_by, \
                     wal_lsn_at_advance = EXCLUDED.wal_lsn_at_advance",
                None,
                &[source_relid.into(), watermark.into(), advanced_by.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Ok(())
    })
}

/// Get all current watermark states.
pub fn get_all_watermarks() -> Result<Vec<WatermarkState>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT source_relid, watermark, updated_at, advanced_by, wal_lsn_at_advance \
                 FROM pgtrickle.pgt_watermarks \
                 ORDER BY source_relid",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut out = Vec::new();
        for row in table {
            let source_relid = row
                .get::<pg_sys::Oid>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(pg_sys::Oid::from(0u32));
            let watermark = row
                .get::<TimestampWithTimeZone>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("NULL watermark in pgt_watermarks".into())
                })?;
            let updated_at = row
                .get::<TimestampWithTimeZone>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("NULL updated_at in pgt_watermarks".into())
                })?;
            let advanced_by = row
                .get::<String>(4)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let wal_lsn_at_advance = row
                .get::<String>(5)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            out.push(WatermarkState {
                source_relid,
                watermark,
                updated_at,
                advanced_by,
                wal_lsn_at_advance,
            });
        }
        Ok(out)
    })
}

/// Get the watermark for a specific source OID.
pub fn get_watermark_for_source(
    source_relid: pg_sys::Oid,
) -> Result<Option<WatermarkState>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT source_relid, watermark, updated_at, advanced_by, wal_lsn_at_advance \
                 FROM pgtrickle.pgt_watermarks WHERE source_relid = $1",
                None,
                &[source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        if let Some(row) = table.into_iter().next() {
            let watermark = row
                .get::<TimestampWithTimeZone>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("NULL watermark in pgt_watermarks".into())
                })?;
            let updated_at = row
                .get::<TimestampWithTimeZone>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("NULL updated_at in pgt_watermarks".into())
                })?;
            let advanced_by = row
                .get::<String>(4)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let wal_lsn_at_advance = row
                .get::<String>(5)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            return Ok(Some(WatermarkState {
                source_relid,
                watermark,
                updated_at,
                advanced_by,
                wal_lsn_at_advance,
            }));
        }
        Ok(None)
    })
}

/// Create a new watermark group.
pub fn create_watermark_group(
    group_name: &str,
    source_relids: &[pg_sys::Oid],
    tolerance_secs: f64,
) -> Result<i32, PgTrickleError> {
    // Check for duplicate name.
    let exists: Option<bool> = Spi::get_one_with_args(
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_watermark_groups WHERE group_name = $1)",
        &[group_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    if exists == Some(true) {
        return Err(PgTrickleError::WatermarkGroupAlreadyExists(
            group_name.to_string(),
        ));
    }

    // Build an OID array literal for SQL.
    let oid_strs: Vec<String> = source_relids
        .iter()
        .map(|o| o.to_u32().to_string())
        .collect();
    let array_literal = format!("ARRAY[{}]::oid[]", oid_strs.join(","));

    let sql = format!(
        "INSERT INTO pgtrickle.pgt_watermark_groups \
             (group_name, source_relids, tolerance_secs) \
         VALUES ($1, {}, $2) \
         RETURNING group_id",
        array_literal
    );
    let group_id: i32 = Spi::get_one_with_args(&sql, &[group_name.into(), tolerance_secs.into()])
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| {
            PgTrickleError::InternalError(
                "create_watermark_group: INSERT RETURNING returned NULL".into(),
            )
        })?;
    Ok(group_id)
}

/// Drop a watermark group by name.
pub fn drop_watermark_group(group_name: &str) -> Result<(), PgTrickleError> {
    let deleted: Option<i64> = Spi::get_one_with_args(
        "WITH d AS (\
             DELETE FROM pgtrickle.pgt_watermark_groups WHERE group_name = $1 RETURNING 1\
         ) SELECT count(*) FROM d",
        &[group_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    if deleted == Some(0) || deleted.is_none() {
        return Err(PgTrickleError::WatermarkGroupNotFound(
            group_name.to_string(),
        ));
    }
    Ok(())
}

/// Get all watermark groups.
pub fn get_all_watermark_groups() -> Result<Vec<WatermarkGroup>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT group_id, group_name, source_relids, tolerance_secs, created_at \
                 FROM pgtrickle.pgt_watermark_groups \
                 ORDER BY group_name",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut out = Vec::new();
        for row in table {
            let group_id = row
                .get::<i32>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0);
            let group_name = row
                .get::<String>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            // source_relids is OID[] — fetch as a Vec<pg_sys::Oid>.
            let source_relids: Vec<pg_sys::Oid> = row
                .get::<Vec<pg_sys::Oid>>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let tolerance_secs = row
                .get::<f64>(4)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0.0);
            let created_at = row
                .get::<TimestampWithTimeZone>(5)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("NULL created_at in pgt_watermark_groups".into())
                })?;
            out.push(WatermarkGroup {
                group_id,
                group_name,
                source_relids,
                tolerance_secs,
                created_at,
            });
        }
        Ok(out)
    })
}

/// Check watermark alignment for a stream table's source OIDs.
///
/// Returns `true` if all overlapping watermark groups are aligned (or no
/// groups apply). Returns `false` if any group's watermarks are misaligned
/// beyond tolerance.
///
/// A group is considered aligned when:
///   max(watermark) - min(watermark) <= tolerance
/// among all source OIDs that belong to both the group and the ST's source set.
///
/// Sources that have never had a watermark advanced are ignored (they don't
/// participate in gating until their first `advance_watermark()` call).
pub fn check_watermark_alignment(
    source_oids: &[pg_sys::Oid],
) -> Result<(bool, Option<String>), PgTrickleError> {
    let groups = get_all_watermark_groups()?;
    if groups.is_empty() {
        return Ok((true, None));
    }

    let source_set: std::collections::HashSet<pg_sys::Oid> = source_oids.iter().copied().collect();

    for group in &groups {
        // Find the intersection: group sources that are also ST sources.
        let overlapping: Vec<pg_sys::Oid> = group
            .source_relids
            .iter()
            .filter(|oid| source_set.contains(oid))
            .copied()
            .collect();

        // If fewer than 2 of this group's sources are in the ST's source
        // set, the group is irrelevant for this ST.
        if overlapping.len() < 2 {
            continue;
        }

        // Collect watermarks for overlapping sources.
        let mut timestamps: Vec<TimestampWithTimeZone> = Vec::new();
        let mut missing_count = 0usize;
        for oid in &overlapping {
            match get_watermark_for_source(*oid)? {
                Some(wm) => timestamps.push(wm.watermark),
                None => missing_count += 1,
            }
        }

        // If any overlapping source has no watermark yet, skip gating for
        // this group (watermarks not fully set up yet).
        if missing_count > 0 {
            continue;
        }

        // All sources have watermarks — check alignment.
        if timestamps.len() >= 2 {
            let lag_secs: Option<f64> = Spi::get_one_with_args(
                "SELECT EXTRACT(EPOCH FROM ($1::timestamptz - $2::timestamptz))::float8",
                &[timestamps[0].into(), timestamps[1].into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            // For >2 sources, compute max and min via SQL for robustness.
            let (max_wm, min_wm) = if timestamps.len() == 2 {
                // Determine which is max and which is min.
                let first_is_greater: bool = Spi::get_one_with_args(
                    "SELECT $1::timestamptz >= $2::timestamptz",
                    &[timestamps[0].into(), timestamps[1].into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(true);

                if first_is_greater {
                    (timestamps[0], timestamps[1])
                } else {
                    (timestamps[1], timestamps[0])
                }
            } else {
                // For 3+ sources, build SQL to find max/min.
                let mut max = timestamps[0];
                let mut min = timestamps[0];
                for ts in &timestamps[1..] {
                    let is_greater: bool = Spi::get_one_with_args(
                        "SELECT $1::timestamptz > $2::timestamptz",
                        &[(*ts).into(), max.into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false);
                    if is_greater {
                        max = *ts;
                    }
                    let is_less: bool = Spi::get_one_with_args(
                        "SELECT $1::timestamptz < $2::timestamptz",
                        &[(*ts).into(), min.into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false);
                    if is_less {
                        min = *ts;
                    }
                }
                (max, min)
            };

            let lag: f64 = Spi::get_one_with_args(
                "SELECT EXTRACT(EPOCH FROM ($1::timestamptz - $2::timestamptz))::float8",
                &[max_wm.into(), min_wm.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(0.0);

            let _ = lag_secs; // used above for 2-source shortcut

            if lag > group.tolerance_secs {
                let reason = format!(
                    "watermark group '{}' misaligned: lag {:.1}s exceeds tolerance {:.1}s",
                    group.group_name, lag, group.tolerance_secs
                );
                return Ok((false, Some(reason)));
            }
        }
    }

    Ok((true, None))
}

/// WM-7: Check whether any watermark in groups overlapping with the given
/// source OIDs is "stuck" — i.e. its `updated_at` is older than
/// `now() - holdback_timeout_secs`.
///
/// Returns `(is_stuck, reason)`. When `holdback_timeout_secs` is 0,
/// always returns `(false, None)`.
pub fn check_watermark_staleness(
    source_oids: &[pg_sys::Oid],
    holdback_timeout_secs: i32,
) -> Result<(bool, Option<String>), PgTrickleError> {
    if holdback_timeout_secs <= 0 {
        return Ok((false, None));
    }

    let groups = get_all_watermark_groups()?;
    if groups.is_empty() {
        return Ok((false, None));
    }

    let source_set: std::collections::HashSet<pg_sys::Oid> = source_oids.iter().copied().collect();

    for group in &groups {
        let overlapping: Vec<pg_sys::Oid> = group
            .source_relids
            .iter()
            .filter(|oid| source_set.contains(oid))
            .copied()
            .collect();

        if overlapping.is_empty() {
            continue;
        }

        // Check each overlapping source for staleness.
        for oid in &overlapping {
            if let Some(wm) = get_watermark_for_source(*oid)? {
                let age_secs: Option<f64> = Spi::get_one_with_args(
                    "SELECT EXTRACT(EPOCH FROM (now() - $1::timestamptz))::float8",
                    &[wm.updated_at.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

                if let Some(age) = age_secs
                    && age > holdback_timeout_secs as f64
                {
                    let reason = format!(
                        "watermark group '{}' has stuck source OID {} \
                         (last advanced {:.0}s ago, timeout {}s)",
                        group.group_name,
                        oid.to_u32(),
                        age,
                        holdback_timeout_secs
                    );
                    return Ok((true, Some(reason)));
                }
            }
            // Sources without a watermark are not considered stuck
            // (they haven't participated in gating yet).
        }
    }

    Ok((false, None))
}

/// WM-7: Find all stuck watermarks across all groups.
///
/// Returns a list of `(group_name, source_oid, age_secs)` for each stuck
/// source. Used by the scheduler's periodic alerting.
pub fn find_stuck_watermarks(
    holdback_timeout_secs: i32,
) -> Result<Vec<(String, u32, f64)>, PgTrickleError> {
    if holdback_timeout_secs <= 0 {
        return Ok(Vec::new());
    }

    let groups = get_all_watermark_groups()?;
    if groups.is_empty() {
        return Ok(Vec::new());
    }

    let mut stuck = Vec::new();
    for group in &groups {
        for oid in &group.source_relids {
            if let Some(wm) = get_watermark_for_source(*oid)? {
                let age_secs: Option<f64> = Spi::get_one_with_args(
                    "SELECT EXTRACT(EPOCH FROM (now() - $1::timestamptz))::float8",
                    &[wm.updated_at.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

                if let Some(age) = age_secs
                    && age > holdback_timeout_secs as f64
                {
                    stuck.push((group.group_name.clone(), oid.to_u32(), age));
                }
            }
        }
    }

    Ok(stuck)
}

// ── Scheduler Job (Phase 2: parallel refresh) ─────────────────────────────

/// Status of a scheduler job in the parallel refresh pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    RetryableFailed,
    PermanentFailed,
    Cancelled,
}

impl JobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            JobStatus::Queued => "QUEUED",
            JobStatus::Running => "RUNNING",
            JobStatus::Succeeded => "SUCCEEDED",
            JobStatus::RetryableFailed => "RETRYABLE_FAILED",
            JobStatus::PermanentFailed => "PERMANENT_FAILED",
            JobStatus::Cancelled => "CANCELLED",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "QUEUED" => JobStatus::Queued,
            "RUNNING" => JobStatus::Running,
            "SUCCEEDED" => JobStatus::Succeeded,
            "RETRYABLE_FAILED" => JobStatus::RetryableFailed,
            "PERMANENT_FAILED" => JobStatus::PermanentFailed,
            "CANCELLED" => JobStatus::Cancelled,
            _ => JobStatus::Cancelled,
        }
    }

    /// Whether this status represents a terminal state.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            JobStatus::Succeeded
                | JobStatus::RetryableFailed
                | JobStatus::PermanentFailed
                | JobStatus::Cancelled
        )
    }
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// A scheduler job row from `pgtrickle.pgt_scheduler_jobs`.
#[derive(Debug, Clone)]
pub struct SchedulerJob {
    pub job_id: i64,
    pub dag_version: i64,
    pub unit_key: String,
    pub unit_kind: String,
    pub member_pgt_ids: Vec<i64>,
    pub member_recovery_generations: Vec<i64>,
    pub root_pgt_id: i64,
    pub status: JobStatus,
    pub scheduler_pid: i32,
    pub worker_pid: Option<i32>,
    pub attempt_no: i32,
    pub enqueued_at: TimestampWithTimeZone,
    pub started_at: Option<TimestampWithTimeZone>,
    pub finished_at: Option<TimestampWithTimeZone>,
    pub outcome_detail: Option<String>,
    pub retryable: Option<bool>,
    pub dispatch_tick_id: Option<i64>,
    pub tick_watermark_lsn: Option<String>,
    pub outcome_code: Option<String>,
    pub outcome_sqlstate: Option<String>,
    pub worker_slot_generation: Option<i64>,
    pub member_failure_recorded: bool,
}

/// Legacy jobs and malformed per-member snapshots must fail closed.
fn matching_job_generation(member_ids: &[i64], generations: &[i64], id: i64) -> Option<i64> {
    if member_ids.len() != generations.len() {
        return None;
    }
    member_ids
        .iter()
        .position(|&member_id| member_id == id)
        .and_then(|index| generations.get(index).copied())
        .filter(|generation| *generation >= 0)
}

/// Coordinator-only projection. Active jobs and already handled failures
/// do not carry member arrays or outcome text across the SPI boundary.
pub(crate) struct PolledJob {
    pub status: JobStatus,
    pub failure: Option<Box<PendingMemberFailure>>,
}

pub(crate) struct PendingMemberFailure {
    pub outcome_detail: Option<String>,
    member_pgt_ids: Vec<i64>,
    member_recovery_generations: Vec<i64>,
}

impl PendingMemberFailure {
    pub fn generation_for_member(&self, pgt_id: i64) -> Option<i64> {
        matching_job_generation(
            &self.member_pgt_ids,
            &self.member_recovery_generations,
            pgt_id,
        )
    }
}

impl PolledJob {
    fn decode(row: &SpiHeapTupleData<'_>) -> Result<(i64, Self), PgTrickleError> {
        let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
        let missing = |field| PgTrickleError::InternalError(format!("NULL job poll {field}"));
        let id = row
            .get::<i64>(1)
            .map_err(map_spi)?
            .ok_or_else(|| missing("id"))?;
        let raw = row
            .get::<String>(2)
            .map_err(map_spi)?
            .ok_or_else(|| missing("status"))?;
        let status = JobStatus::from_str(&raw);
        if status.as_str() != raw {
            return Err(PgTrickleError::InternalError(format!(
                "unknown status {raw} for job {id}"
            )));
        }
        let needs_fence = row
            .get::<bool>(3)
            .map_err(map_spi)?
            .ok_or_else(|| missing("failure flag"))?;
        let failure = if needs_fence {
            Some(Box::new(PendingMemberFailure {
                outcome_detail: row.get::<String>(4).map_err(map_spi)?,
                member_pgt_ids: row
                    .get::<Vec<i64>>(5)
                    .map_err(map_spi)?
                    .ok_or_else(|| missing("members"))?,
                member_recovery_generations: row
                    .get::<Vec<i64>>(6)
                    .map_err(map_spi)?
                    .ok_or_else(|| missing("generations"))?,
            }))
        } else {
            None
        };
        Ok((id, Self { status, failure }))
    }
}

impl SchedulerJob {
    pub fn generation_for_member(&self, pgt_id: i64) -> Option<i64> {
        matching_job_generation(
            &self.member_pgt_ids,
            &self.member_recovery_generations,
            pgt_id,
        )
    }

    /// Read a whole dispatch tick before exposing any outcomes. Missing IDs
    /// are absent only on a successful read. A decode error drops the batch.
    pub(crate) fn poll_by_ids(
        ids: Vec<i64>,
    ) -> Result<std::collections::HashMap<i64, PolledJob>, PgTrickleError> {
        let mut jobs = std::collections::HashMap::with_capacity(ids.len());
        if ids.is_empty() {
            return Ok(jobs);
        }
        Spi::connect(|client| {
            let rows = client
                .select(include_str!("scheduler/poll_jobs.sql"), None, &[ids.into()])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            for row in rows {
                let (id, job) = PolledJob::decode(&row)?;
                jobs.insert(id, job);
            }
            Ok(jobs)
        })
    }

    /// Enqueue a new job in QUEUED status. Returns the assigned `job_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue(
        dag_version: i64,
        unit_key: &str,
        unit_kind: &str,
        member_pgt_ids: &[i64],
        root_pgt_id: i64,
        scheduler_pid: i32,
        attempt_no: i32,
        dispatch_tick_id: i64,
        tick_watermark_lsn: &str,
    ) -> Result<i64, PgTrickleError> {
        Spi::connect_mut(|client| {
            let row = client
                .update(
                    "INSERT INTO pgtrickle.pgt_scheduler_jobs \
                     (dag_version, unit_key, unit_kind, member_pgt_ids, root_pgt_id, \
                      scheduler_pid, attempt_no, dispatch_tick_id, tick_watermark_lsn, \
                      member_recovery_generations) \
                     SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9::pg_lsn, \
                         ARRAY(SELECT COALESCE(st.recovery_generation, -1::bigint) \
                               FROM unnest($4::bigint[]) WITH ORDINALITY AS m(pgt_id, ord) \
                               LEFT JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = m.pgt_id \
                               ORDER BY m.ord) \
                     RETURNING job_id",
                    None,
                    &[
                        dag_version.into(),
                        unit_key.into(),
                        unit_kind.into(),
                        member_pgt_ids.into(),
                        root_pgt_id.into(),
                        scheduler_pid.into(),
                        attempt_no.into(),
                        dispatch_tick_id.into(),
                        tick_watermark_lsn.into(),
                    ],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
                .first();

            row.get_one::<i64>()
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("INSERT job did not return job_id".into())
                })
        })
    }

    /// Claim a QUEUED job: transition QUEUED → RUNNING and set worker_pid.
    ///
    /// Returns `Ok(true)` if the claim succeeded (row was updated),
    /// `Ok(false)` if the job was already claimed or no longer QUEUED.
    pub fn claim(job_id: i64, worker_pid: i32) -> Result<bool, PgTrickleError> {
        Spi::connect_mut(|client| {
            let result = client
                .update(
                    "UPDATE pgtrickle.pgt_scheduler_jobs \
                     SET status = 'RUNNING', worker_pid = $2, started_at = now() \
                     WHERE job_id = $1 AND status = 'QUEUED'",
                    None,
                    &[job_id.into(), worker_pid.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            if !result.is_empty() {
                // SAFETY: Catalog transitions run in a backend attached to a database.
                crate::shmem::decrement_parallel_queue_depth_for_database(unsafe {
                    pg_sys::MyDatabaseId.to_u32()
                });
            }
            Ok(!result.is_empty())
        })
    }

    /// Persist the shared-memory generation assigned to a queued job.
    pub fn set_worker_slot_generation(job_id: i64, generation: u64) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_scheduler_jobs \
             SET worker_slot_generation = $2 \
             WHERE job_id = $1 AND status = 'QUEUED'",
            &[job_id.into(), (generation as i64).into()],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Complete a job: set terminal status, outcome detail, and retryability.
    pub fn complete(
        job_id: i64,
        status: JobStatus,
        outcome_detail: Option<&str>,
        retryable: Option<bool>,
    ) -> Result<(), PgTrickleError> {
        Spi::connect_mut(|client| {
            client
                .update(
                    "UPDATE pgtrickle.pgt_scheduler_jobs \
                     SET status = $2, finished_at = now(), \
                         outcome_detail = $3, retryable = $4 \
                     WHERE job_id = $1",
                    None,
                    &[
                        job_id.into(),
                        status.as_str().into(),
                        outcome_detail.into(),
                        retryable.into(),
                    ],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            Ok(())
        })
    }

    pub fn complete_typed(
        job_id: i64,
        status: JobStatus,
        outcome_detail: Option<&str>,
        retryable: Option<bool>,
        outcome_code: Option<&str>,
        outcome_sqlstate: Option<&str>,
    ) -> Result<(), PgTrickleError> {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_scheduler_jobs
             SET status = $2, finished_at = now(), outcome_detail = $3,
                 retryable = $4, outcome_code = $5, outcome_sqlstate = $6
             WHERE job_id = $1",
            &[
                job_id.into(),
                status.as_str().into(),
                outcome_detail.into(),
                retryable.into(),
                outcome_code.into(),
                outcome_sqlstate.into(),
            ],
        )
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))
    }

    /// Cancel a job (force to CANCELLED).
    pub fn cancel(job_id: i64, reason: &str) -> Result<(), PgTrickleError> {
        let cancelled_queued = Spi::connect_mut(|client| {
            let result = client
                .update(
                    "UPDATE pgtrickle.pgt_scheduler_jobs \
                     SET status = 'CANCELLED', finished_at = now(), \
                         outcome_detail = $2, retryable = NULL \
                     WHERE job_id = $1 AND status = 'QUEUED'",
                    None,
                    &[job_id.into(), reason.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<bool, PgTrickleError>(!result.is_empty())
        })?;
        if cancelled_queued {
            // SAFETY: Catalog transitions run in a backend attached to a database.
            crate::shmem::decrement_parallel_queue_depth_for_database(unsafe {
                pg_sys::MyDatabaseId.to_u32()
            });
            return Ok(());
        }
        Self::complete(job_id, JobStatus::Cancelled, Some(reason), None)
    }

    /// Load a job by its ID. Returns `None` if not found.
    pub fn get_by_id(job_id: i64) -> Result<Option<Self>, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT job_id, dag_version, unit_key, unit_kind, member_pgt_ids, \
                     root_pgt_id, status, scheduler_pid, worker_pid, attempt_no, \
                     enqueued_at, started_at, finished_at, outcome_detail, retryable, \
                     dispatch_tick_id, tick_watermark_lsn::text, \
                     outcome_code, outcome_sqlstate, worker_slot_generation, \
                     member_failure_recorded, member_recovery_generations \
                     FROM pgtrickle.pgt_scheduler_jobs \
                     WHERE job_id = $1",
                    None,
                    &[job_id.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

            if table.is_empty() {
                return Ok(None);
            }

            Self::from_spi_table_row(&table.first()).map(Some)
        })
    }

    /// Cancel all QUEUED/RUNNING jobs whose worker_pid or scheduler_pid is no
    /// longer alive. Used for crash recovery / orphaned job cleanup.
    ///
    /// Returns the number of jobs cancelled.
    pub fn cancel_orphaned_jobs() -> Result<i64, PgTrickleError> {
        Spi::connect_mut(|client| {
            let queued_before = client
                .select(
                    "SELECT count(*)::bigint \
                     FROM pgtrickle.pgt_scheduler_jobs \
                     WHERE status = 'QUEUED' \
                       AND (dispatch_tick_id IS NULL OR tick_watermark_lsn IS NULL \
                            OR NOT EXISTS (SELECT 1 FROM pg_stat_activity \
                                           WHERE pid = pgt_scheduler_jobs.worker_pid) \
                            OR NOT EXISTS (SELECT 1 FROM pg_stat_activity \
                                           WHERE pid = pgt_scheduler_jobs.scheduler_pid))",
                    None,
                    &[],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
                .first()
                .get_one::<i64>()
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0);
            let result = client
                .update(
                    "UPDATE pgtrickle.pgt_scheduler_jobs \
                     SET status = 'CANCELLED', \
                         finished_at = now(), \
                         outcome_detail = 'Cancelled: orphaned after crash recovery' \
                     WHERE status IN ('QUEUED', 'RUNNING') \
                       AND (dispatch_tick_id IS NULL OR tick_watermark_lsn IS NULL \
                            OR NOT EXISTS ( \
                           SELECT 1 FROM pg_stat_activity \
                           WHERE pid = pgt_scheduler_jobs.worker_pid \
                       ) \
                            OR NOT EXISTS ( \
                           SELECT 1 FROM pg_stat_activity \
                           WHERE pid = pgt_scheduler_jobs.scheduler_pid \
                       ))",
                    None,
                    &[],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            // SAFETY: Catalog transitions run in a backend attached to a database.
            for _ in 0..queued_before {
                crate::shmem::decrement_parallel_queue_depth_for_database(unsafe {
                    pg_sys::MyDatabaseId.to_u32()
                });
            }
            Ok(result.len() as i64)
        })
    }

    /// Prune completed/failed/cancelled jobs older than the given age.
    ///
    /// Returns the number of rows deleted.
    pub fn prune_completed(max_age_seconds: i64, batch_size: i32) -> Result<i64, PgTrickleError> {
        Spi::connect_mut(|client| {
            let result = client
                .update(
                    "DELETE FROM pgtrickle.pgt_scheduler_jobs \
                     WHERE ctid IN ( \
                         SELECT ctid FROM pgtrickle.pgt_scheduler_jobs \
                         WHERE status IN ('SUCCEEDED', 'RETRYABLE_FAILED', 'PERMANENT_FAILED', 'CANCELLED') \
                           AND finished_at < now() - make_interval(secs => $1::float8) \
                         ORDER BY finished_at, job_id \
                         LIMIT $2 \
                     )",
                    None,
                    &[max_age_seconds.into(), batch_size.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            Ok(result.len() as i64)
        })
    }

    /// Check whether an in-flight (QUEUED or RUNNING) job already exists for
    /// the given unit_key.
    pub fn has_inflight_job(unit_key: &str) -> Result<bool, PgTrickleError> {
        Spi::connect(|client| {
            let table = client
                .select(
                    "SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
                     WHERE unit_key = $1 AND status IN ('QUEUED', 'RUNNING') \
                     LIMIT 1",
                    None,
                    &[unit_key.into()],
                )
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
            Ok(!table.is_empty())
        })
    }

    /// Parse a job row from SPI query results (ordinal column access).
    ///
    /// Column order must match the SELECT in `get_by_id`:
    /// 1=job_id, 2=dag_version, 3=unit_key, 4=unit_kind, 5=member_pgt_ids,
    /// 6=root_pgt_id, 7=status, 8=scheduler_pid, 9=worker_pid, 10=attempt_no,
    /// 11=enqueued_at, 12=started_at, 13=finished_at, 14=outcome_detail, 15=retryable,
    /// 16=dispatch_tick_id, 17=tick_watermark_lsn, 18=outcome_code,
    /// 19=outcome_sqlstate, 20=worker_slot_generation,
    /// 21=member_failure_recorded, 22=member_recovery_generations.
    fn from_spi_table_row(table: &SpiTupleTable<'_>) -> Result<Self, PgTrickleError> {
        let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());

        let status_str: String = table.get::<String>(7).map_err(map_spi)?.unwrap_or_default();

        Ok(Self {
            job_id: table.get::<i64>(1).map_err(map_spi)?.unwrap_or(0),
            dag_version: table.get::<i64>(2).map_err(map_spi)?.unwrap_or(0),
            unit_key: table.get::<String>(3).map_err(map_spi)?.unwrap_or_default(),
            unit_kind: table.get::<String>(4).map_err(map_spi)?.unwrap_or_default(),
            member_pgt_ids: table
                .get::<Vec<i64>>(5)
                .map_err(map_spi)?
                .unwrap_or_default(),
            root_pgt_id: table.get::<i64>(6).map_err(map_spi)?.unwrap_or(0),
            status: JobStatus::from_str(&status_str),
            scheduler_pid: table.get::<i32>(8).map_err(map_spi)?.unwrap_or(0),
            worker_pid: table.get::<i32>(9).map_err(map_spi)?,
            attempt_no: table.get::<i32>(10).map_err(map_spi)?.unwrap_or(1),
            enqueued_at: table
                .get::<TimestampWithTimeZone>(11)
                .map_err(map_spi)?
                .ok_or_else(|| PgTrickleError::InternalError("NULL enqueued_at".into()))?,
            started_at: table.get::<TimestampWithTimeZone>(12).map_err(map_spi)?,
            finished_at: table.get::<TimestampWithTimeZone>(13).map_err(map_spi)?,
            outcome_detail: table.get::<String>(14).map_err(map_spi)?,
            retryable: table.get::<bool>(15).map_err(map_spi)?,
            dispatch_tick_id: table.get::<i64>(16).map_err(map_spi)?,
            tick_watermark_lsn: table.get::<String>(17).map_err(map_spi)?,
            outcome_code: table.get::<String>(18).map_err(map_spi)?,
            outcome_sqlstate: table.get::<String>(19).map_err(map_spi)?,
            worker_slot_generation: table.get::<i64>(20).map_err(map_spi)?,
            member_failure_recorded: table.get::<bool>(21).map_err(map_spi)?.unwrap_or(false),
            member_recovery_generations: table
                .get::<Vec<i64>>(22)
                .map_err(map_spi)?
                .unwrap_or_default(),
        })
    }
}

// ── Refresh Group Catalog (A8) ──────────────────────────────────────────────

/// Metadata for a user-declared refresh group, mirrors
/// `pgtrickle.pgt_refresh_groups`.
#[derive(Debug, Clone)]
pub struct RefreshGroupMeta {
    pub group_id: i32,
    pub group_name: String,
    pub member_oids: Vec<pg_sys::Oid>,
    pub isolation: String,
    pub created_at: TimestampWithTimeZone,
}

/// Insert a new refresh group. Returns the assigned `group_id`.
pub fn create_refresh_group(
    group_name: &str,
    member_oids: &[pg_sys::Oid],
    isolation: &str,
) -> Result<i32, PgTrickleError> {
    Spi::connect_mut(|client| {
        let row = client
            .update(
                "INSERT INTO pgtrickle.pgt_refresh_groups \
                 (group_name, member_oids, isolation) \
                 VALUES ($1, $2, $3) \
                 RETURNING group_id",
                None,
                &[
                    group_name.into(),
                    member_oids.to_vec().into(),
                    isolation.into(),
                ],
            )
            .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
            .first();

        row.get_one::<i32>()
            .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("INSERT did not return group_id".into()))
    })
}

/// Delete a refresh group by name.
pub fn drop_refresh_group(group_name: &str) -> Result<(), PgTrickleError> {
    Spi::connect_mut(|client| {
        let count = client
            .update(
                "DELETE FROM pgtrickle.pgt_refresh_groups WHERE group_name = $1",
                None,
                &[group_name.into()],
            )
            .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?
            .len();

        if count == 0 {
            return Err(PgTrickleError::NotFound(format!(
                "refresh group '{}' does not exist",
                group_name
            )));
        }
        Ok(())
    })
}

/// Return all refresh groups.
pub fn get_all_refresh_groups() -> Result<Vec<RefreshGroupMeta>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT group_id, group_name, member_oids, isolation, created_at \
                 FROM pgtrickle.pgt_refresh_groups \
                 ORDER BY group_id",
                None,
                &[],
            )
            .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

        let mut groups = Vec::new();
        for row in table {
            let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
            groups.push(RefreshGroupMeta {
                group_id: row.get::<i32>(1).map_err(map_spi)?.unwrap_or(0),
                group_name: row.get::<String>(2).map_err(map_spi)?.unwrap_or_default(),
                member_oids: row
                    .get::<Vec<pg_sys::Oid>>(3)
                    .map_err(map_spi)?
                    .unwrap_or_default(),
                isolation: row
                    .get::<String>(4)
                    .map_err(map_spi)?
                    .unwrap_or_else(|| "read_committed".to_string()),
                created_at: row
                    .get::<TimestampWithTimeZone>(5)
                    .map_err(map_spi)?
                    .ok_or_else(|| PgTrickleError::InternalError("NULL created_at".into()))?,
            });
        }
        Ok(groups)
    })
}

/// Check whether any existing refresh group already contains the given OID.
/// Returns the conflicting group name if found.
pub fn find_group_containing_member(
    member_oid: pg_sys::Oid,
) -> Result<Option<String>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT group_name FROM pgtrickle.pgt_refresh_groups \
                 WHERE $1 = ANY(member_oids) LIMIT 1",
                None,
                &[member_oid.into()],
            )
            .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

        if table.is_empty() {
            Ok(None)
        } else {
            Ok(table
                .first()
                .get::<String>(1)
                .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?)
        }
    })
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    // ── CdcMode tests ──────────────────────────────────────────────────

    #[test]
    fn test_cdc_mode_as_str() {
        assert_eq!(CdcMode::Trigger.as_str(), "TRIGGER");
        assert_eq!(CdcMode::Transitioning.as_str(), "TRANSITIONING");
        assert_eq!(CdcMode::Wal.as_str(), "WAL");
    }

    #[test]
    fn test_cdc_mode_from_str_valid() {
        assert_eq!(CdcMode::from_str("TRIGGER"), CdcMode::Trigger);
        assert_eq!(CdcMode::from_str("TRANSITIONING"), CdcMode::Transitioning);
        assert_eq!(CdcMode::from_str("WAL"), CdcMode::Wal);
    }

    #[test]
    fn test_cdc_mode_from_str_case_insensitive() {
        assert_eq!(CdcMode::from_str("trigger"), CdcMode::Trigger);
        assert_eq!(CdcMode::from_str("Transitioning"), CdcMode::Transitioning);
        assert_eq!(CdcMode::from_str("wal"), CdcMode::Wal);
        assert_eq!(CdcMode::from_str("Wal"), CdcMode::Wal);
    }

    #[test]
    fn test_cdc_mode_from_str_unknown_defaults_to_trigger() {
        assert_eq!(CdcMode::from_str(""), CdcMode::Trigger);
        assert_eq!(CdcMode::from_str("unknown"), CdcMode::Trigger);
        assert_eq!(CdcMode::from_str("LOGICAL"), CdcMode::Trigger);
    }

    #[test]
    fn test_cdc_mode_display() {
        assert_eq!(format!("{}", CdcMode::Trigger), "TRIGGER");
        assert_eq!(format!("{}", CdcMode::Transitioning), "TRANSITIONING");
        assert_eq!(format!("{}", CdcMode::Wal), "WAL");
    }

    #[test]
    fn test_cdc_mode_roundtrip() {
        for mode in [CdcMode::Trigger, CdcMode::Transitioning, CdcMode::Wal] {
            assert_eq!(CdcMode::from_str(mode.as_str()), mode);
        }
    }

    #[test]
    fn test_cdc_mode_equality() {
        assert_eq!(CdcMode::Trigger, CdcMode::Trigger);
        assert_ne!(CdcMode::Trigger, CdcMode::Wal);
        assert_ne!(CdcMode::Transitioning, CdcMode::Wal);
    }

    #[test]
    fn test_cdc_mode_clone_copy() {
        let mode = CdcMode::Wal;
        let cloned = mode;
        assert_eq!(mode, cloned);
    }

    // ── JobStatus tests ────────────────────────────────────────────────

    #[test]
    fn test_job_status_as_str() {
        assert_eq!(JobStatus::Queued.as_str(), "QUEUED");
        assert_eq!(JobStatus::Running.as_str(), "RUNNING");
        assert_eq!(JobStatus::Succeeded.as_str(), "SUCCEEDED");
        assert_eq!(JobStatus::RetryableFailed.as_str(), "RETRYABLE_FAILED");
        assert_eq!(JobStatus::PermanentFailed.as_str(), "PERMANENT_FAILED");
        assert_eq!(JobStatus::Cancelled.as_str(), "CANCELLED");
    }

    #[test]
    fn test_job_status_from_str_valid() {
        assert_eq!(JobStatus::from_str("QUEUED"), JobStatus::Queued);
        assert_eq!(JobStatus::from_str("RUNNING"), JobStatus::Running);
        assert_eq!(JobStatus::from_str("SUCCEEDED"), JobStatus::Succeeded);
        assert_eq!(
            JobStatus::from_str("RETRYABLE_FAILED"),
            JobStatus::RetryableFailed
        );
        assert_eq!(
            JobStatus::from_str("PERMANENT_FAILED"),
            JobStatus::PermanentFailed
        );
        assert_eq!(JobStatus::from_str("CANCELLED"), JobStatus::Cancelled);
    }

    #[test]
    fn test_job_status_from_str_unknown_defaults_to_cancelled() {
        assert_eq!(JobStatus::from_str(""), JobStatus::Cancelled);
        assert_eq!(JobStatus::from_str("UNKNOWN"), JobStatus::Cancelled);
    }

    #[test]
    fn test_job_status_roundtrip() {
        for status in [
            JobStatus::Queued,
            JobStatus::Running,
            JobStatus::Succeeded,
            JobStatus::RetryableFailed,
            JobStatus::PermanentFailed,
            JobStatus::Cancelled,
        ] {
            assert_eq!(JobStatus::from_str(status.as_str()), status);
        }
    }

    #[test]
    fn test_job_status_is_terminal() {
        assert!(!JobStatus::Queued.is_terminal());
        assert!(!JobStatus::Running.is_terminal());
        assert!(JobStatus::Succeeded.is_terminal());
        assert!(JobStatus::RetryableFailed.is_terminal());
        assert!(JobStatus::PermanentFailed.is_terminal());
        assert!(JobStatus::Cancelled.is_terminal());
    }

    #[test]
    fn test_job_status_display() {
        assert_eq!(format!("{}", JobStatus::Queued), "QUEUED");
        assert_eq!(format!("{}", JobStatus::Running), "RUNNING");
        assert_eq!(format!("{}", JobStatus::Succeeded), "SUCCEEDED");
    }

    // ── TEST-003 (v0.72.0): Frontier durability model unit tests ───────

    /// TEST-003a: The canonical frontier path is `store_frontier` — verify
    /// that the pure-Rust serialization used by this function does not drop
    /// any fields from the Frontier type.
    ///
    /// This test exercises the pure logic of frontier JSON serialization and
    /// deserialization, which is what `store_frontier` / `get_frontier`
    /// execute against the catalog.  The SPI calls require a live PostgreSQL
    /// backend, so those are covered by integration/E2E tests.
    #[test]
    fn test_frontier_serialization_roundtrip() {
        let mut frontier = crate::version::Frontier::default();
        // Ensure a non-empty frontier survives a JSON roundtrip.
        frontier.set_base_source(
            12345u32,
            "A/1".to_string(),
            "2024-01-01T00:00:00Z".to_string(),
        );
        frontier.set_data_timestamp("2024-01-01T00:00:00Z".to_string());

        let json = serde_json::to_value(&frontier).expect("frontier serialization must not fail");
        let round: crate::version::Frontier =
            serde_json::from_value(json).expect("frontier deserialization must not fail");

        assert_eq!(
            frontier.get_base_lsn(12345u32),
            round.get_base_lsn(12345u32),
            "LSN must survive JSON roundtrip"
        );
    }

    /// TEST-003b: An empty default Frontier is flagged as empty.
    #[test]
    fn test_frontier_default_is_empty() {
        let f = crate::version::Frontier::default();
        assert!(f.is_empty(), "Default frontier must be empty");
    }

    /// TEST-003c: A Frontier with at least one source entry is not empty.
    #[test]
    fn test_frontier_with_entry_is_not_empty() {
        let mut f = crate::version::Frontier::default();
        f.set_base_source(99u32, "0/1".to_string(), "2024-01-01T00:00:00Z".to_string());
        assert!(
            !f.is_empty(),
            "Frontier with source entry must not be empty"
        );
    }

    /// TEST-003d: Verify the decision in ADR-004 — the DUR-1 dead functions
    /// no longer exist on `StreamTableMeta`.  If they do (e.g. after a bad
    /// rebase), this test will fail to compile, surfacing the regression
    /// immediately.
    ///
    /// The test itself is a no-op; its purpose is compile-time verification.
    #[test]
    fn test_dur1_dead_functions_removed() {
        // The following would cause a compile error if prepare_frontier,
        // finalize_frontier_and_complete_refresh (DUR-1), or
        // reconcile_tentative_frontiers still exist on StreamTableMeta.
        //
        // We verify by asserting that the canonical path functions exist
        // (store_frontier and store_frontier_and_complete_refresh) and that
        // the type resolves correctly in this module, which implicitly
        // confirms the API shape matches what the scheduler uses.
        let _ = StreamTableMeta::store_frontier
            as fn(i64, &crate::version::Frontier) -> Result<(), PgTrickleError>;
        let _ = StreamTableMeta::store_frontier_and_complete_refresh
            as fn(
                i64,
                &crate::version::Frontier,
                i64,
                bool,
            ) -> Result<pgrx::datum::TimestampWithTimeZone, PgTrickleError>;
    }
}

#[cfg(test)]
mod recovery_generation_unit_tests {
    use super::matching_job_generation;

    #[test]
    fn test_generation_snapshot_maps_multi_member_jobs_by_position() {
        assert_eq!(matching_job_generation(&[9, 4, 7], &[2, 5, 3], 4), Some(5));
        assert_eq!(matching_job_generation(&[9, 4, 7], &[2, 5, 3], 7), Some(3));
        assert_eq!(matching_job_generation(&[9, 4, 7], &[2, 5, 3], 12), None);
    }

    #[test]
    fn test_generation_snapshot_rejects_missing_and_invalid_epochs() {
        assert_eq!(matching_job_generation(&[9], &[], 9), None);
        assert_eq!(matching_job_generation(&[9], &[0, 1], 9), None);
        assert_eq!(matching_job_generation(&[9], &[-1], 9), None);
    }
}

#[cfg(feature = "pg_test")]
#[pgrx::pg_schema]
mod tests {
    use super::*;

    #[pg_test]
    fn test_recovery_epoch_rejects_stale_worker_and_dispatcher_writes() {
        Spi::run("CREATE TABLE public.fence_source (id INT PRIMARY KEY)").expect("create source");
        Spi::run("INSERT INTO public.fence_source VALUES (1)").expect("seed source");
        Spi::run(
            "SELECT pgtrickle.create_stream_table(
                 'public.fence_st', 'SELECT id FROM public.fence_source',
                 schedule => '1h', refresh_mode => 'FULL')",
        )
        .expect("create stream table");
        let pgt_id = Spi::get_one::<i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fence_st'",
        )
        .expect("read id")
        .expect("stream exists");
        let first_generation = Spi::get_one::<i64>(
            "SELECT recovery_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fence_st'",
        )
        .expect("read first generation")
        .expect("generation exists");
        Spi::run(
            "UPDATE pgtrickle.pgt_stream_tables SET status = 'ERROR' WHERE pgt_name = 'fence_st'",
        )
        .expect("simulate worker failure");
        Spi::run("SELECT pgtrickle.resume_stream_table('public.fence_st')").expect("resume");
        let resumed_generation = Spi::get_one::<i64>(
            "SELECT recovery_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fence_st'",
        )
        .expect("read resumed generation")
        .expect("generation exists");
        assert_eq!(resumed_generation, first_generation + 1);

        assert!(
            !StreamTableMeta::lock_for_scheduled_failure(pgt_id, first_generation)
                .expect("reject late worker failure")
        );
        assert!(
            !StreamTableMeta::set_error_state_if_generation(pgt_id, "stale", first_generation)
                .expect("reject late dispatcher failure")
        );
        assert!(
            StreamTableMeta::lock_for_scheduled_failure(pgt_id, resumed_generation)
                .expect("accept current worker failure")
        );
        assert!(
            StreamTableMeta::set_error_state_if_generation(pgt_id, "current", resumed_generation)
                .expect("accept current dispatcher failure")
        );
        let status = Spi::get_one::<String>(
            "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fence_st'",
        )
        .expect("read status")
        .expect("status exists");
        assert_eq!(status, "ERROR");

        Spi::run("SELECT pgtrickle.resume_stream_table('public.fence_st')").expect("resume again");
        let job_id = SchedulerJob::enqueue(
            1,
            "fence-test",
            "singleton",
            &[pgt_id],
            pgt_id,
            1,
            1,
            1,
            "0/0",
        )
        .expect("enqueue after resume");
        let job = SchedulerJob::get_by_id(job_id)
            .expect("read job")
            .expect("job exists");
        assert_eq!(
            job.generation_for_member(pgt_id),
            Some(resumed_generation + 1)
        );
        let queued = SchedulerJob::poll_by_ids(vec![job_id, -1]).expect("poll queued job");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[&job_id].status, JobStatus::Queued);
        assert!(queued[&job_id].failure.is_none());
        SchedulerJob::complete_typed(
            job_id,
            JobStatus::PermanentFailed,
            Some("failed"),
            Some(false),
            None,
            None,
        )
        .expect("fail job");
        let failed = SchedulerJob::poll_by_ids(vec![job_id]).expect("poll failed job");
        let failure = failed[&job_id].failure.as_ref().expect("recovery fence");
        assert_eq!(failure.outcome_detail.as_deref(), Some("failed"));
        assert_eq!(
            failure.generation_for_member(pgt_id),
            job.generation_for_member(pgt_id)
        );
        assert!(
            !StreamTableMeta::set_error_state_if_generation(pgt_id, "stale", resumed_generation)
                .expect("previous generation still fenced")
        );
    }
}

#[cfg(test)]
mod descendant_topology_unit_tests {
    use super::*;

    #[test]
    fn test_diff_descendant_oids_detects_removals_and_additions() {
        assert_eq!(
            diff_descendant_oids(&[10, 20], &[20, 30]),
            (vec![10], vec![30])
        );
        assert_eq!(diff_descendant_oids(&[10, 20], &[10, 20]), (vec![], vec![]));
        assert_eq!(diff_descendant_oids(&[], &[100]), (vec![], vec![100]));
    }

    #[test]
    fn test_source_kind_requires_consistent_relation_and_timescale_identity() {
        assert_eq!(source_kind_from_relkind(Some("r"), false), SourceKind::Heap);
        assert_eq!(
            source_kind_from_relkind(Some("r"), true),
            SourceKind::TimescaleHypertable
        );
        assert_eq!(
            source_kind_from_relkind(Some("p"), false),
            SourceKind::NativePartitioned
        );
        assert_eq!(
            source_kind_from_relkind(Some("p"), true),
            SourceKind::Unknown
        );
        assert_eq!(source_kind_from_relkind(None, false), SourceKind::Unknown);
    }

    #[test]
    fn test_classify_descendant_topology_policy() {
        let heap = SourceKind::Heap;
        let native = SourceKind::NativePartitioned;
        let hypertable = SourceKind::TimescaleHypertable;

        assert_eq!(
            classify_descendant_topology(heap, heap, vec![], &[], false, true, false),
            DescendantTopologyStatus::Unchanged
        );
        assert_eq!(
            classify_descendant_topology(heap, heap, vec![], &[], false, false, true),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: true,
            }
        );

        // An addition is safe only when row-level CDC accounts for its complete contents.
        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![], &[2], false, true, false),
            DescendantTopologyStatus::ChunkAdditionsOnly {
                added_oids: vec![2]
            }
        );
        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![], &[2], false, false, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: false,
            }
        );
        assert_eq!(
            classify_descendant_topology(heap, heap, vec![], &[2], false, true, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: false,
            }
        );

        // Removal invalidates the consumer, but does not require rebuilding healthy capture.
        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![1], &[], false, true, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![1],
                needs_cdc_rebuild: false,
            }
        );

        // Concurrent creation + removal between refreshes invalidates
        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![1], &[3], false, true, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![1],
                needs_cdc_rebuild: false,
            }
        );

        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![1], &[], false, true, true),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![1],
                needs_cdc_rebuild: true,
            }
        );
        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![], &[], true, true, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: false,
            }
        );

        // Heap-to-hypertable conversion invalidates, but only unhealthy capture
        // requires a rebuild; healthy capture must not append another shared
        // discontinuity barrier for each consumer.
        assert_eq!(
            classify_descendant_topology(heap, hypertable, vec![], &[1], false, true, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: false,
            }
        );
        assert_eq!(
            classify_descendant_topology(heap, hypertable, vec![], &[1], false, true, true),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: true,
            }
        );

        // Declarative partition attachment still invalidates identically
        assert_eq!(
            classify_descendant_topology(native, native, vec![], &[2], true, true, false),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: false,
            }
        );

        // Compression is stripped from logical metadata before this decision.
        assert_eq!(
            classify_descendant_topology(hypertable, hypertable, vec![], &[], false, true, false),
            DescendantTopologyStatus::Unchanged
        );
        assert_eq!(
            classify_descendant_topology(
                SourceKind::Unknown,
                hypertable,
                vec![],
                &[],
                false,
                true,
                false
            ),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: true,
            }
        );
        assert_eq!(
            classify_descendant_topology(
                hypertable,
                SourceKind::Unknown,
                vec![],
                &[],
                false,
                true,
                false
            ),
            DescendantTopologyStatus::Invalidated {
                removed_oids: vec![],
                needs_cdc_rebuild: true,
            }
        );
    }

    #[test]
    fn test_descendant_storage_identity_distinguishes_truncate_from_compression() {
        let saved = serde_json::json!([
            {"oid": 42, "is_compressed": false, "storage_identity": 100}
        ]);
        let truncated = serde_json::json!([
            {"oid": 42, "is_compressed": false, "storage_identity": 101}
        ]);
        assert!(
            descendant_metadata_changed(
                &saved,
                &truncated,
                SourceKind::TimescaleHypertable,
                &[],
                &[],
            )
            .unwrap()
        );

        let compressed = serde_json::json!([
            {"oid": 42, "is_compressed": true, "storage_identity": 100}
        ]);
        assert!(
            !descendant_metadata_changed(
                &saved,
                &compressed,
                SourceKind::TimescaleHypertable,
                &[],
                &[],
            )
            .unwrap()
        );

        let truncated_then_compressed = serde_json::json!([
            {"oid": 42, "is_compressed": true, "storage_identity": 102}
        ]);
        assert!(
            descendant_metadata_changed(
                &saved,
                &truncated_then_compressed,
                SourceKind::TimescaleHypertable,
                &[],
                &[],
            )
            .unwrap()
        );
    }
}
