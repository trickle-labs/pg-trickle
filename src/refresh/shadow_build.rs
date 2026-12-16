//! Phase 0 (`PREPARING`), Phase 1 (`SNAPSHOT_FENCING` two-BGW handoff),
//! Phase 2a (`BUILDING` under imported `Snap_0`), and Phase 2b (`INDEXING`)
//! for availability-preserving shadow FULL refresh (#1519 Phase 2).

use crate::api::helpers::{
    ColumnDef, ensure_differential_storage_auxiliary_columns, quote_identifier,
};
use crate::catalog::StreamTableMeta;
use crate::dag::RefreshMode;
use crate::error::PgTrickleError;
use crate::refresh::FullRefreshReason;
use crate::refresh::shadow_eligibility::{
    ClonedUserIndex, ShadowEligibility, check_shadow_eligibility, compute_storage_fingerprint,
};
use crate::refresh::shadow_lifecycle::{
    FrozenExecutionContract, FrozenSourceEntry, ShadowBuildState, ShadowTriggerKind,
    acquire_retention_locks_ordered, acquire_shadow_build_owner_lock,
    release_shadow_build_owner_lock, shadow_build_owner_lock_key, transition_shadow_build_state,
};
use crate::shmem::{self, ShadowHandoffState};
use crate::version::{Frontier, lsn_to_u64};
use pgrx::bgworkers::{BackgroundWorker, BackgroundWorkerBuilder};
use pgrx::prelude::*;
use std::collections::BTreeSet;
use std::ffi::CString;
use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

/// In-memory build context passed across Phase 0 -> Phase 1/2 -> Phase 3 -> Phase 4.
#[derive(Debug, Clone)]
pub(crate) struct ShadowBuildContext {
    pub build_id: i64,
    pub pgt_id: i64,
    pub pgt_schema: String,
    pub pgt_name: String,
    pub generation: i64,
    pub owner_lock_key: i64,
    pub live_relid: pg_sys::Oid,
    pub shadow_relid: pg_sys::Oid,
    pub shadow_table_name: String,
    pub start_contract_gen: i64,
    pub start_semantic_gen: i64,
    pub start_storage_gen: i64,
    pub start_cost_model_gen: i64,
    pub frozen_contract: FrozenExecutionContract,
    pub storage_fingerprint: Vec<u8>,
    pub shadow_fingerprint: Vec<u8>,
    pub frozen_sources: Vec<FrozenSourceEntry>,
    pub cloned_user_indexes: Vec<ClonedUserIndex>,
    pub baseline_frontier: Frontier,
    pub shadow_frontier: Frontier,
    pub initial_live_frontier: Option<Frontier>,
    pub trigger_kind: ShadowTriggerKind,
    pub full_reason: FullRefreshReason,
    pub started_at: Instant,
    pub snapshot_queue_ms: i64,
    pub snapshot_hold_ms: i64,
    pub bulk_build_ms: i64,
    pub index_build_ms: i64,
    pub catchup_total_ms: i64,
    pub rows_inserted_initial: i64,
    pub last_catchup_rows: i64,
}

impl ShadowBuildContext {
    pub fn frozen_source_oids_u32(&self) -> Vec<u32> {
        self.frozen_sources.iter().map(|s| s.source_oid).collect()
    }

    pub fn fenced_relation_oids_u32(&self) -> Vec<u32> {
        let mut set = BTreeSet::new();
        for s in &self.frozen_sources {
            set.insert(s.source_oid);
            if let Some(buf) = s.buffer_oid {
                set.insert(buf);
            }
        }
        set.into_iter().collect()
    }

    /// Project the frozen execution contract onto `live_st` so Phases 2a/2b/3
    /// evaluate identical query semantics regardless of concurrent DDL/reinit.
    pub fn build_st(&self, live_st: &StreamTableMeta) -> StreamTableMeta {
        let mut st = live_st.clone();
        if !self.frozen_contract.defining_query.is_empty() {
            st.defining_query = self.frozen_contract.defining_query.clone();
            st.defining_query_hash = self.frozen_contract.defining_query_hash;
            st.has_keyless_source = self.frozen_contract.has_keyless_source;
            st.functions_used = Some(self.frozen_contract.functions_used.clone());
            st.function_hashes = self.frozen_contract.function_hashes.clone();
        }
        st.needs_reinit = false;
        st
    }
}

/// Start a backend transaction without taking an implicit snapshot so the
/// caller can run `ImportSnapshot()` before its first SPI query.
pub(crate) fn start_transaction_without_snapshot() {
    // SAFETY: Called only by a registered background worker in idle transaction
    // state before executing any SPI query.
    unsafe { pg_sys::StartTransactionCommand() };
}

/// Push the current transaction snapshot around one SPI call block.
pub(crate) fn with_transaction_snapshot<T>(body: impl FnOnce() -> T) -> T {
    // SAFETY: Caller has an active PostgreSQL transaction started by
    // `start_transaction_without_snapshot()`.
    let snapshot = unsafe { pg_sys::GetTransactionSnapshot() };
    // SAFETY: `snapshot` is a valid transaction snapshot returned above.
    unsafe { pg_sys::PushActiveSnapshot(snapshot) };
    let result = body();
    // SAFETY: Normal return pairs with `PushActiveSnapshot` above.
    unsafe { pg_sys::PopActiveSnapshot() };
    result
}

/// pgrx 0.18 commits any normal return, including Err. Keep PostgreSQL
/// exceptions on the worker's existing unwind path and preserve Rust errors.
pub(crate) fn shadow_transaction<T>(
    body: impl FnOnce() -> Result<T, PgTrickleError>
    + std::panic::UnwindSafe
    + std::panic::RefUnwindSafe,
) -> Result<T, PgTrickleError> {
    // SAFETY: Called at a transaction boundary by a connected shadow worker.
    unsafe { pg_sys::SetCurrentStatementStartTimestamp() };
    start_transaction_without_snapshot();
    let result = with_transaction_snapshot(|| pgrx::PgTryBuilder::new(body).execute());
    if result.is_ok() {
        commit_transaction_without_snapshot();
    } else {
        abort_current_transaction_cleanly();
    }
    result
}

/// Import an exported snapshot string before the first SPI command in a transaction.
pub(crate) fn import_snapshot_without_query(snapshot: &str) -> Result<(), PgTrickleError> {
    let c_snap = CString::new(snapshot).map_err(|_| {
        PgTrickleError::InternalError("exported snapshot ID contains NUL byte".into())
    })?;
    // SAFETY: Called immediately after `StartTransactionCommand()` in
    // `REPEATABLE READ` before any SPI query calls `GetTransactionSnapshot()`.
    unsafe { pg_sys::ImportSnapshot(c_snap.as_ptr()) };
    Ok(())
}

/// Commit a transaction started with `start_transaction_without_snapshot()`.
pub(crate) fn commit_transaction_without_snapshot() {
    // SAFETY: Matches `StartTransactionCommand()` with all snapshots popped.
    unsafe { pg_sys::CommitTransactionCommand() };
}

/// Cleanly abort the current PostgreSQL transaction after a caught error/panic.
pub(crate) fn abort_current_transaction_cleanly() {
    // SAFETY: Only used for standalone worker commands (TBLOCK_STARTED).
    unsafe { pg_sys::AbortCurrentTransaction() };
}

pub(crate) fn is_retryable_lock_or_deadlock(sqlstate: Option<&str>, message: &str) -> bool {
    if matches!(sqlstate, Some("55P03") | Some("40P01")) {
        return true;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("lock timeout")
        || lower.contains("lock not available")
        || lower.contains("could not obtain lock")
        || lower.contains("deadlock detected")
}

pub(crate) fn is_shadow_build_statement_timeout(
    sqlstate: Option<&str>,
    message: &str,
    elapsed: Duration,
    max_duration_s: i32,
) -> bool {
    sqlstate == Some("57014")
        && message.to_ascii_lowercase().contains("statement timeout")
        && max_duration_s > 0
        && elapsed >= Duration::from_secs(u64::try_from(max_duration_s).unwrap_or_default())
}

pub(crate) fn shadow_build_timeout_error(phase: &str, detail: impl Into<String>) -> PgTrickleError {
    PgTrickleError::ShadowBuildAborted {
        code: "SHADOW_BUILD_TIMEOUT".to_string(),
        detail: format!(
            "{phase} exceeded shadow_max_build_duration_s: {}",
            detail.into()
        ),
    }
}

pub(crate) fn reload_pending_guc_config() {
    // SAFETY: Reading ConfigReloadPending and invoking ProcessConfigFile(PGC_SIGHUP)
    // follows PostgreSQL's background-worker SIGHUP reload protocol so dynamic
    // shadow workers observe ALTER SYSTEM + pg_reload_conf() changes mid-build.
    unsafe {
        if pg_sys::ConfigReloadPending != 0 {
            pg_sys::ConfigReloadPending = 0;
            pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
        }
    }
}

pub(crate) fn check_remaining_build_duration_ms(
    ctx: &ShadowBuildContext,
    phase: &str,
) -> Result<Option<i64>, PgTrickleError> {
    reload_pending_guc_config();
    let max_duration_s = crate::config::pg_trickle_shadow_max_build_duration_s();
    if max_duration_s <= 0 {
        return Ok(None);
    }
    let max_ms = i128::from(max_duration_s) * 1_000;
    let elapsed_ms = ctx.started_at.elapsed().as_millis() as i128;
    if elapsed_ms >= max_ms {
        return Err(shadow_build_timeout_error(
            phase,
            format!("elapsed {}ms >= limit {}ms", elapsed_ms, max_ms),
        ));
    }
    let remaining = (max_ms - elapsed_ms).clamp(1, i128::from(i32::MAX)) as i64;
    Ok(Some(remaining))
}

pub(crate) fn set_shadow_build_statement_timeout(
    ctx: &ShadowBuildContext,
    phase: &str,
) -> Result<(), PgTrickleError> {
    if let Some(remaining_ms) = check_remaining_build_duration_ms(ctx, phase)? {
        // nosemgrep: rust.spi.run.dynamic-format — remaining_ms is clamped positive integer milliseconds.
        Spi::run(&format!("SET LOCAL statement_timeout = '{remaining_ms}ms'"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    Ok(())
}

pub(crate) fn measure_pinned_buffer_bytes(
    frozen_sources: &[FrozenSourceEntry],
) -> Result<u64, PgTrickleError> {
    let buffer_oids_i64: Vec<i64> = frozen_sources
        .iter()
        .filter_map(|s| s.buffer_oid.map(i64::from))
        .collect();
    if buffer_oids_i64.is_empty() {
        return Ok(0);
    }
    let pinned_bytes = Spi::get_one_with_args::<i64>(
        "SELECT COALESCE(SUM(pg_catalog.pg_total_relation_size(o::oid)), 0)::bigint
           FROM unnest($1::bigint[]) AS o",
        &[buffer_oids_i64.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(0)
    .max(0) as u64;
    Ok(pinned_bytes)
}

pub(crate) fn check_pin_buffer_budget(
    frozen_sources: &[FrozenSourceEntry],
    phase: &str,
) -> Result<u64, PgTrickleError> {
    reload_pending_guc_config();
    let pinned_bytes = measure_pinned_buffer_bytes(frozen_sources)?;
    let max_pin_bytes = crate::config::pg_trickle_shadow_max_pin_buffer_bytes();
    if max_pin_bytes > 0 && pinned_bytes > max_pin_bytes {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_PIN_BUFFER_EXCEEDED".to_string(),
            detail: format!(
                "{phase}: pinned change buffers ({pinned_bytes} bytes) exceeded shadow_max_pin_buffer_bytes ({max_pin_bytes} bytes)"
            ),
        });
    }
    Ok(pinned_bytes)
}

pub(crate) fn extract_panic_error(
    payload: &Box<dyn std::any::Any + Send>,
) -> (String, Option<String>) {
    crate::scheduler::dispatch::extract_panic_details(payload)
}

fn current_database_name() -> Result<String, PgTrickleError> {
    Spi::get_one::<String>("SELECT pg_catalog.current_database()::text")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("current_database() returned NULL".into()))
}

pub(crate) fn data_ts_frontier_now() -> String {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format!("{now_secs}Z")
}

pub(crate) fn build_uniform_frontier(
    frozen_sources: &[FrozenSourceEntry],
    lsn: &str,
    data_ts: &str,
) -> Frontier {
    let mut f = Frontier::new();
    for entry in frozen_sources {
        f.set_source(entry.source_oid, lsn.to_string(), data_ts.to_string());
    }
    f.set_data_timestamp(data_ts.to_string());
    f
}

/// Pure helper checking `F_0 >= F_old` across all frozen sources.
pub(crate) fn frontier_is_ge(
    f0_lsn: &str,
    live_frontier: Option<&Frontier>,
    frozen: &[FrozenSourceEntry],
) -> Result<bool, PgTrickleError> {
    let f0_u64 = lsn_to_u64(f0_lsn)
        .map_err(|e| PgTrickleError::InternalError(format!("invalid F_0 LSN {f0_lsn:?}: {e}")))?;
    let Some(live) = live_frontier else {
        return Ok(true);
    };
    for entry in frozen {
        let prev = live.get_lsn(entry.source_oid);
        let prev_u64 = lsn_to_u64(&prev).map_err(|e| {
            PgTrickleError::InternalError(format!("invalid live frontier LSN {prev:?}: {e}"))
        })?;
        if f0_u64 < prev_u64 {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Pure helper transforming a `pg_get_indexdef` string for `live` into an index
/// DDL statement targeting `shadow_table_name`.
pub(crate) fn rewrite_user_index_def_for_shadow(
    index_def: &str,
    schema: &str,
    live_table_name: &str,
    live_index_name: &str,
    shadow_table_name: &str,
    shadow_index_name: &str,
) -> Result<String, PgTrickleError> {
    let q_schema = quote_identifier(schema);
    let q_live_tbl = quote_identifier(live_table_name);
    let q_live_idx = quote_identifier(live_index_name);
    let q_shadow_tbl = quote_identifier(shadow_table_name);
    let q_shadow_idx = quote_identifier(shadow_index_name);

    // PostgreSQL's `pg_get_indexdef()` only quotes identifiers when required,
    // whereas `quote_identifier()` always adds double quotes. Try exact combinations
    // of quoted and raw PostgreSQL identifier forms.
    let mut rest: Option<&str> = None;
    let idx_forms = [q_live_idx.as_str(), live_index_name];
    let schema_forms = [q_schema.as_str(), schema];
    let tbl_forms = [q_live_tbl.as_str(), live_table_name];
    'outer: for idx_f in idx_forms {
        for tbl_f in tbl_forms {
            for sch_f in schema_forms {
                let prefix = format!("CREATE INDEX {idx_f} ON {sch_f}.{tbl_f} ");
                if let Some(s) = index_def.strip_prefix(&prefix) {
                    rest = Some(s);
                    break 'outer;
                }
            }
            let unq_prefix = format!("CREATE INDEX {idx_f} ON {tbl_f} ");
            if let Some(s) = index_def.strip_prefix(&unq_prefix) {
                rest = Some(s);
                break 'outer;
            }
        }
    }
    let rest = rest.ok_or_else(|| {
        PgTrickleError::InternalError(format!(
            "unexpected pg_get_indexdef format for {schema}.{live_index_name}: {index_def}"
        ))
    })?;

    Ok(format!(
        "CREATE INDEX {q_shadow_idx} ON {q_schema}.{q_shadow_tbl} {rest}"
    ))
}

/// Phase 0 (`PREPARING`): preflight eligibility, allocate build row, acquire
/// worker-lifetime session lock, mark `in_shadow_build = TRUE`, and create
/// extension-owned unindexed `__pgt_shadow_<id>_<gen>` with DML guard + stripped grants.
pub(crate) fn prepare_shadow_build(
    pgt_id: i64,
    trigger_kind: ShadowTriggerKind,
    full_reason: FullRefreshReason,
    is_in_tx_block: bool,
    reserved_build_id: Option<i64>,
) -> Result<Result<ShadowBuildContext, ShadowEligibility>, PgTrickleError> {
    if crate::config::shadow_full_execution_contained() {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_FULL_CONTAINED".to_string(),
            detail: "shadow FULL execution is disabled in v0.109.0 release packages (#1519)"
                .to_string(),
        });
    }
    let started_at = Instant::now();
    shadow_transaction(AssertUnwindSafe(
        || -> Result<Result<ShadowBuildContext, ShadowEligibility>, PgTrickleError> {
            // Serialize Phase 0 admission so concurrent requests cannot all
            // pass the per-database active-build limit before inserting rows.
            Spi::run("SELECT pg_catalog.pg_advisory_xact_lock(1346841682, 1519)")
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Spi::run_with_args(
                "SELECT pg_catalog.pg_advisory_xact_lock($1)",
                &[pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            let locked = Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1 FOR UPDATE SKIP LOCKED",
                    None,
                    &[pgt_id.into()],
                )?;
                Ok(rows.next().is_some())
            })
            .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;
            if !locked {
                return Err(PgTrickleError::RefreshSkipped(format!(
                    "pgt_id={pgt_id} catalog row locked by another session"
                )));
            }

            let st = StreamTableMeta::get_by_id(pgt_id)?.ok_or_else(|| {
                PgTrickleError::NotFound(format!("stream table pgt_id={pgt_id} not found"))
            })?;

            let in_shadow = Spi::get_one_with_args::<bool>(
                "SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
                &[pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
            if in_shadow {
                return Err(PgTrickleError::RefreshSkipped(format!(
                    "{}.{} already has an active shadow build",
                    st.pgt_schema, st.pgt_name
                )));
            }

            let preflight = match check_shadow_eligibility(&st, is_in_tx_block)? {
                ShadowEligibility::Eligible(info) => info,
                inelig @ ShadowEligibility::Ineligible { .. } => return Ok(Err(inelig)),
            };

            let generation = Spi::get_one_with_args::<i64>(
                "SELECT COALESCE(MAX(generation), 0) + 1 FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = $1",
                &[pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(1);

            let shadow_table_name = format!("__pgt_shadow_{pgt_id}_{generation}");
            let frozen_json = serde_json::to_string(&preflight.frozen_sources).map_err(|e| {
                PgTrickleError::InternalError(format!("serialize frozen_sources: {e}"))
            })?;
            let contract_json = serde_json::to_string(&preflight.frozen_contract).map_err(|e| {
                PgTrickleError::InternalError(format!("serialize frozen_contract: {e}"))
            })?;
            // SAFETY: MyProcPid is valid inside a connected backend/BGW.
            let worker_pid = unsafe { pg_sys::MyProcPid };

            let build_id = Spi::get_one_with_args::<i64>(
                "INSERT INTO pgtrickle.pgt_shadow_builds (
                     build_id, pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
                     owner_lock_key, worker_pid, live_relid, shadow_table_name,
                     start_contract_gen, start_semantic_gen, start_storage_gen, start_cost_model_gen,
                     storage_fingerprint, frozen_sources, frozen_contract
                 ) VALUES (
                     COALESCE($16::bigint, nextval(pg_catalog.pg_get_serial_sequence(
                         'pgtrickle.pgt_shadow_builds', 'build_id')::regclass)),
                     $1, $2, $3, $4, 'PREPARING', $5,
                     0, $6, $7, $8,
                     $9, $10, $11, $12,
                     $13, $14::jsonb, $15::jsonb
                 )
                 RETURNING build_id",
                &[
                    pgt_id.into(),
                    st.pgt_schema.as_str().into(),
                    st.pgt_name.as_str().into(),
                    generation.into(),
                    trigger_kind.as_str().into(),
                    worker_pid.into(),
                    st.pgt_relid.into(),
                    shadow_table_name.as_str().into(),
                    st.contract_generation.into(),
                    st.semantic_generation.into(),
                    st.storage_generation.into(),
                    st.cost_model_generation.into(),
                    preflight.storage_fingerprint.as_slice().into(),
                    frozen_json.as_str().into(),
                    contract_json.as_str().into(),
                    reserved_build_id.into(),
                ],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::InternalError("INSERT INTO pgt_shadow_builds returned NULL".into())
            })?;

            let owner_lock_key = shadow_build_owner_lock_key(build_id);
            let shadow_relid = crate::api::setup_shadow_storage_relation(&st, &shadow_table_name)?;
            if st.refresh_mode == RefreshMode::Differential
                && !preflight.frozen_contract.aux_columns.is_empty()
            {
                let frozen_def = preflight.frozen_contract.defining_query.as_str();
                crate::refresh::with_stream_owner(&st, || {
                    ensure_differential_storage_auxiliary_columns(
                        &st.pgt_schema,
                        &shadow_table_name,
                        frozen_def,
                    )
                })?;
            }
            let qualified_shadow = format!(
                "{}.{}",
                quote_identifier(&st.pgt_schema),
                quote_identifier(&shadow_table_name),
            );
            // Tag private shadow relation with generation & OID attestation so
            // OID-locked cleanup can reject concurrent DDL replacements (#1644).
            // Cleared under ACCESS EXCLUSIVE immediately before rename at cutover.
            // nosemgrep: rust.spi.run.dynamic-format — qualified_shadow is quoted and tag values are numeric IDs.
            Spi::run(&format!(
                "COMMENT ON TABLE {qualified_shadow} IS 'pg_trickle:shadow:{build_id}:{generation}:{}'",
                shadow_relid.to_u32()
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            let registered = Spi::get_one_with_args::<bool>(
                "WITH inventory AS (
                    UPDATE pgtrickle.pgt_shadow_builds
                       SET owner_lock_key = $1, shadow_relid = $2, updated_at = now()
                     WHERE build_id = $3 AND state = 'PREPARING'
                     RETURNING pgt_id, shadow_table_name
                 ), flagged AS (
                    UPDATE pgtrickle.pgt_stream_tables st
                       SET in_shadow_build = TRUE, shadow_table_name = i.shadow_table_name, updated_at = now()
                      FROM inventory i WHERE st.pgt_id = i.pgt_id AND st.pgt_id = $4
                    RETURNING 1
                 ) SELECT EXISTS (SELECT FROM flagged)",
                &[owner_lock_key.into(), shadow_relid.into(), build_id.into(), pgt_id.into()],
            ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if registered != Some(true) {
                return Err(PgTrickleError::InternalError(format!(
                    "failed to register shadow inventory for build_id={build_id}"
                )));
            }

            crate::refresh::shadow_test_barrier(st.pgt_id, &st.pgt_name, "shadow_preparing");

            // Session locks survive abort. Acquire only after all fallible setup.
            if !acquire_shadow_build_owner_lock(owner_lock_key)? {
                return Err(PgTrickleError::InternalError(format!(
                    "failed to acquire worker-lifetime owner lock for build_id={build_id}"
                )));
            }

            Ok(Ok(ShadowBuildContext {
                build_id,
                pgt_id,
                pgt_schema: st.pgt_schema.clone(),
                pgt_name: st.pgt_name.clone(),
                generation,
                owner_lock_key,
                live_relid: st.pgt_relid,
                shadow_relid,
                shadow_table_name,
                start_contract_gen: st.contract_generation,
                start_semantic_gen: st.semantic_generation,
                start_storage_gen: st.storage_generation,
                start_cost_model_gen: st.cost_model_generation,
                frozen_contract: preflight.frozen_contract,
                storage_fingerprint: preflight.storage_fingerprint,
                shadow_fingerprint: Vec::new(),
                frozen_sources: preflight.frozen_sources,
                cloned_user_indexes: preflight.cloned_user_indexes,
                baseline_frontier: Frontier::new(),
                shadow_frontier: Frontier::new(),
                initial_live_frontier: st.frontier.clone(),
                trigger_kind,
                full_reason,
                started_at,
                snapshot_queue_ms: 0,
                snapshot_hold_ms: 0,
                bulk_build_ms: 0,
                index_build_ms: 0,
                catchup_total_ms: 0,
                rows_inserted_initial: 0,
                last_catchup_rows: 0,
            }))
        },
    ))
}

/// Phase 1 (`SNAPSHOT_FENCING`) + Phase 2a (`BUILDING`) executed by the Builder BGW.
pub(crate) fn execute_snapshot_fencing_and_bulk_build(
    ctx: &mut ShadowBuildContext,
    st: &StreamTableMeta,
) -> Result<(), PgTrickleError> {
    if crate::config::shadow_full_execution_contained() {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_FULL_CONTAINED".to_string(),
            detail: "shadow FULL execution is disabled in v0.109.0 release packages (#1519)"
                .to_string(),
        });
    }
    // Txn 0b: Transition PREPARING -> SNAPSHOT_FENCING and look up db_name.
    let (db_name, database_oid) = shadow_transaction(AssertUnwindSafe(
        || -> Result<(String, u32), PgTrickleError> {
            let transitioned = transition_shadow_build_state(
                ctx.build_id,
                ctx.generation,
                ShadowBuildState::Preparing,
                ShadowBuildState::SnapshotFencing,
                None,
                None,
            )?;
            if !transitioned {
                return Err(PgTrickleError::ShadowBuildAborted {
                    code: "SHADOW_CANCELLED".to_string(),
                    detail: "shadow build was cancelled before snapshot fencing".to_string(),
                });
            }
            let db_name = current_database_name()?;
            // SAFETY: MyDatabaseId is valid in a connected background worker.
            let db_oid = unsafe { pg_sys::MyDatabaseId.to_u32() };
            Ok((db_name, db_oid))
        },
    ))?;

    // SAFETY: MyProcPid is valid inside a connected background worker.
    let builder_pid = unsafe { pg_sys::MyProcPid };
    if !shmem::allocate_shadow_handoff_slot(ctx.build_id, ctx.generation, database_oid, builder_pid)
    {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_HANDOFF_CAPACITY".to_string(),
            detail: "no free shared-memory ShadowHandoffSlot available".to_string(),
        });
    }

    // Ensure Builder cleanup of shmem slot and READ COMMITTED session isolation.
    struct HandoffCleanup {
        build_id: i64,
        generation: i64,
    }
    impl Drop for HandoffCleanup {
        fn drop(&mut self) {
            shmem::release_shadow_handoff_slot(self.build_id, self.generation);
        }
    }
    let _handoff_guard = HandoffCleanup {
        build_id: ctx.build_id,
        generation: ctx.generation,
    };

    // Set session isolation to REPEATABLE READ for Txn 2 before spawning Helper.
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::run("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    }))?;

    let res = execute_fencing_and_bulk_inner(ctx, st, &db_name);

    // Always restore session isolation to READ COMMITTED for Phase 2b+.
    let _ = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::run("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED")
    }));

    res
}

fn execute_fencing_and_bulk_inner(
    ctx: &mut ShadowBuildContext,
    st: &StreamTableMeta,
    db_name: &str,
) -> Result<(), PgTrickleError> {
    let extra = format!("{db_name}|{}|{}", ctx.build_id, ctx.generation);
    if extra.len() > 128 {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_HELPER_EXTRA_TOO_LONG".to_string(),
            detail: format!("bgw_extra length {} > 128", extra.len()),
        });
    }

    BackgroundWorkerBuilder::new("pg_trickle shadow fence helper")
        .set_type("pg_trickle shadow fence helper")
        .set_function("pg_trickle_shadow_helper_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_extra(&extra)
        .set_restart_time(None)
        .load_dynamic()
        .map_err(|_| PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_HELPER_SPAWN_FAILED".to_string(),
            detail: "failed to register transient shadow fence helper BGW (max_worker_processes exhausted?)".to_string(),
        })?;

    let snapshot_deadline_ms =
        u64::try_from(crate::config::pg_trickle_shadow_snapshot_deadline_ms()).unwrap_or(5_000);
    // Allow brief BGW process launch headroom beyond the Helper's lock deadline.
    let wait_deadline =
        Instant::now() + Duration::from_millis(snapshot_deadline_ms.saturating_add(5_000));

    // Wait for Helper to export Snap_0 + L_0.
    let exported = wait_for_handoff(
        ctx.build_id,
        ctx.generation,
        wait_deadline,
        |snap| snap.state == ShadowHandoffState::Exported,
        |snap| snap.helper_pid,
    )?;

    // Start Builder Txn 2 in REPEATABLE READ and import Snap_0 BEFORE any query.
    start_transaction_without_snapshot();
    if let Err(e) = import_snapshot_without_query(&exported.snapshot_id) {
        abort_current_transaction_cleanly();
        shmem::abort_shadow_handoff(ctx.build_id, ctx.generation, "SHADOW_IMPORT_FAILED");
        return Err(e);
    }

    // Acquire AccessShareLock NOWAIT on every frozen source relation BEFORE Imported.
    let source_oids = ctx.frozen_source_oids_u32();
    let lock_res = std::panic::catch_unwind(AssertUnwindSafe(|| -> Result<(), PgTrickleError> {
        with_transaction_snapshot(|| {
            for oid_u32 in source_oids {
                let relname = Spi::get_one_with_args::<String>(
                    "SELECT (
                         SELECT pg_catalog.format('%I.%I', n.nspname, c.relname)
                           FROM pg_catalog.pg_class c
                           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                          WHERE c.oid = $1
                     )",
                    &[pg_sys::Oid::from(oid_u32).into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::ShadowBuildAborted {
                    code: "SHADOW_SOURCE_MISSING".to_string(),
                    detail: format!(
                        "frozen source OID {oid_u32} disappeared during snapshot handoff"
                    ),
                })?;
                // nosemgrep: rust.spi.run.dynamic-format — relname is formatted via PostgreSQL format('%I.%I').
                Spi::run(&format!("LOCK TABLE {relname} IN ACCESS SHARE MODE NOWAIT"))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            }
            Ok(())
        })
    }));
    match lock_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            abort_current_transaction_cleanly();
            shmem::abort_shadow_handoff(ctx.build_id, ctx.generation, "SHADOW_HANDOFF_LOCK_FAILED");
            return Err(e);
        }
        Err(payload) => {
            abort_current_transaction_cleanly();
            let (msg, sqlstate) = extract_panic_error(&payload);
            let code = if is_retryable_lock_or_deadlock(sqlstate.as_deref(), &msg) {
                "SHADOW_HANDOFF_QUEUED_DDL"
            } else {
                "SHADOW_HANDOFF_LOCK_ERROR"
            };
            shmem::abort_shadow_handoff(ctx.build_id, ctx.generation, code);
            return Err(PgTrickleError::ShadowBuildAborted {
                code: code.to_string(),
                detail: msg,
            });
        }
    }

    if !shmem::mark_shadow_handoff_imported(ctx.build_id, ctx.generation) {
        abort_current_transaction_cleanly();
        shmem::abort_shadow_handoff(ctx.build_id, ctx.generation, "SHADOW_HANDOFF_RACE");
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_HANDOFF_RACE".to_string(),
            detail: "failed to transition handoff slot to Imported".to_string(),
        });
    }

    // Wait for Helper to commit WAL-logged pin_frontier = F_0 and release SHARE.
    let committed = match wait_for_handoff(
        ctx.build_id,
        ctx.generation,
        wait_deadline,
        |snap| snap.state == ShadowHandoffState::PinCommitted,
        |snap| snap.helper_pid,
    ) {
        Ok(snap) => snap,
        Err(e) => {
            abort_current_transaction_cleanly();
            return Err(e);
        }
    };

    ctx.snapshot_queue_ms = committed.snapshot_queue_ms;
    ctx.snapshot_hold_ms = committed.snapshot_hold_ms;
    let data_ts = data_ts_frontier_now();
    ctx.baseline_frontier =
        build_uniform_frontier(&ctx.frozen_sources, &committed.baseline_lsn, &data_ts);
    ctx.shadow_frontier = ctx.baseline_frontier.clone();

    // Phase 2a (`BUILDING`): execute bulk INSERT under Snap_0 in REPEATABLE READ.
    let bulk_start = Instant::now();
    let bulk_res = std::panic::catch_unwind(AssertUnwindSafe(|| -> Result<i64, PgTrickleError> {
        with_transaction_snapshot(|| {
            set_shadow_build_statement_timeout(ctx, "Phase 2a bulk build")?;
            execute_bulk_insert_under_snap0(ctx, st)
        })
    }));
    match bulk_res {
        Ok(Ok(rows)) => {
            ctx.rows_inserted_initial = rows;
            ctx.bulk_build_ms = bulk_start.elapsed().as_millis() as i64;
            commit_transaction_without_snapshot();
            Ok(())
        }
        Ok(Err(e)) => {
            abort_current_transaction_cleanly();
            Err(e)
        }
        Err(payload) => {
            abort_current_transaction_cleanly();
            let (msg, sqlstate) = extract_panic_error(&payload);
            if is_shadow_build_statement_timeout(
                sqlstate.as_deref(),
                &msg,
                ctx.started_at.elapsed(),
                crate::config::pg_trickle_shadow_max_build_duration_s(),
            ) {
                return Err(shadow_build_timeout_error("Phase 2a bulk build", msg));
            }
            Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_BULK_BUILD_FAILED".to_string(),
                detail: msg,
            })
        }
    }
}

fn execute_bulk_insert_under_snap0(
    ctx: &ShadowBuildContext,
    st: &StreamTableMeta,
) -> Result<i64, PgTrickleError> {
    crate::refresh::shadow_test_barrier(st.pgt_id, &st.pgt_name, "shadow_building");

    let build_st = ctx.build_st(st);
    let effective_query =
        crate::api::refresh_ops::build_effective_materialization_query(&build_st)?;
    let insert_body =
        crate::api::refresh_ops::build_standard_insert_body(&build_st, &effective_query)?;

    let mut target_columns = vec!["__pgt_row_id".to_string()];
    target_columns.extend(
        crate::cdc::resolve_st_output_columns(ctx.live_relid)?
            .into_iter()
            .map(|(name, _)| name),
    );
    if build_st.refresh_mode == RefreshMode::Differential {
        for (aux_name, _) in &ctx.frozen_contract.aux_columns {
            target_columns.push(aux_name.clone());
        }
    }
    let target_cols_sql = target_columns
        .iter()
        .map(|col| quote_identifier(col).to_string())
        .collect::<Vec<_>>()
        .join(", ");

    let qualified_shadow = format!(
        "{}.{}",
        quote_identifier(&ctx.pgt_schema),
        quote_identifier(&ctx.shadow_table_name),
    );
    let insert_sql = format!("INSERT INTO {qualified_shadow} ({target_cols_sql}) {insert_body}");

    // Grant transaction-scoped INSERT privilege only if stream owner differs from
    // current_user, and immediately REVOKE before committing Txn 2 so
    // original_owner never holds any grant on __pgt_shadow_*.
    let owner_name = crate::refresh::stream_owner_name(&build_st)?;
    let current_user = Spi::get_one::<String>("SELECT current_user::text")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_default();
    let needs_temp_grant = owner_name != current_user;

    if needs_temp_grant {
        let q_owner = quote_identifier(&owner_name);
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "GRANT INSERT ON TABLE {qualified_shadow} TO {q_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Spi::run("SET LOCAL row_security = off") // nosemgrep: sql.row-security.disabled — privileged refresh bookkeeping; with_stream_owner restores row_security=on for owner.
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let rows_res = crate::refresh::with_stream_owner(&build_st, || {
        Spi::connect_mut(|client| {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — target is quoted shadow table and query is owner-validated defining query.
            let result = client
                .update(&insert_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<i64, PgTrickleError>(result.len() as i64)
        })
    });

    if needs_temp_grant {
        let q_owner = quote_identifier(&owner_name);
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "REVOKE ALL ON TABLE {qualified_shadow} FROM {q_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    rows_res
}

fn wait_for_handoff(
    build_id: i64,
    generation: i64,
    deadline: Instant,
    ready: impl Fn(&shmem::ShadowHandoffSnapshot) -> bool,
    peer_pid: impl Fn(&shmem::ShadowHandoffSnapshot) -> i32,
) -> Result<shmem::ShadowHandoffSnapshot, PgTrickleError> {
    loop {
        let Some(snap) = shmem::read_shadow_handoff(build_id, generation) else {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_HANDOFF_MISSING".to_string(),
                detail: "shared-memory ShadowHandoffSlot disappeared".to_string(),
            });
        };
        if snap.state == ShadowHandoffState::Aborted {
            let code = if snap.abort_code.is_empty() {
                "SHADOW_HANDOFF_ABORTED".to_string()
            } else {
                snap.abort_code
            };
            return Err(PgTrickleError::ShadowBuildAborted {
                code,
                detail: "shadow snapshot handoff aborted".to_string(),
            });
        }
        if ready(&snap) {
            return Ok(snap);
        }
        let peer = peer_pid(&snap);
        if peer > 0 && !shmem::backend_pid_is_live(peer) {
            shmem::abort_shadow_handoff(build_id, generation, "SHADOW_HANDOFF_PEER_EXITED");
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_HANDOFF_PEER_EXITED".to_string(),
                detail: format!("snapshot handoff peer PID {peer} exited unexpectedly"),
            });
        }
        if Instant::now() >= deadline {
            shmem::abort_shadow_handoff(build_id, generation, "SHADOW_SNAPSHOT_DEADLINE");
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_SNAPSHOT_DEADLINE".to_string(),
                detail: "shadow snapshot handoff exceeded phase deadline".to_string(),
            });
        }
        if !BackgroundWorker::wait_latch(Some(Duration::from_millis(25))) {
            shmem::abort_shadow_handoff(build_id, generation, "SHADOW_INTERRUPTED");
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_INTERRUPTED".to_string(),
                detail: "shadow worker received shutdown/cancel interrupt".to_string(),
            });
        }
    }
}

/// Phase 2b (`INDEXING`): create `__pgt_row_id` index, clone eligible user
/// B-tree indexes, set `REPLICA IDENTITY`, `ANALYZE`, and record `shadow_fingerprint`.
pub(crate) fn execute_shadow_indexing(
    ctx: &mut ShadowBuildContext,
    st: &StreamTableMeta,
) -> Result<(), PgTrickleError> {
    let idx_start = Instant::now();
    shadow_transaction(AssertUnwindSafe(|| -> Result<(), PgTrickleError> {
        set_shadow_build_statement_timeout(ctx, "Phase 2b indexing")?;
        check_pin_buffer_budget(&ctx.frozen_sources, "Phase 2b indexing")?;
        let transitioned = transition_shadow_build_state(
            ctx.build_id,
            ctx.generation,
            ShadowBuildState::Building,
            ShadowBuildState::Indexing,
            None,
            None,
        )?;
        if !transitioned {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_CANCELLED".to_string(),
                detail: "shadow build cancelled before indexing".to_string(),
            });
        }

        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_shadow_builds
                SET bulk_build_ms = $1,
                    snapshot_hold_ms = COALESCE(snapshot_hold_ms, $2),
                    updated_at = now()
              WHERE build_id = $3 AND generation = $4",
            &[
                ctx.bulk_build_ms.into(),
                ctx.snapshot_hold_ms.into(),
                ctx.build_id.into(),
                ctx.generation.into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        // Build ColumnDefs + parsed_tree to match setup_storage_table's exact
        // __pgt_row_id index & REPLICA IDENTITY logic using user columns only.
        let build_st = ctx.build_st(st);
        let columns: Vec<ColumnDef> = Spi::connect(|client| {
            let rows = client.select(
                "SELECT a.attname::text, a.atttypid, a.atttypmod
                   FROM pg_catalog.pg_attribute a
                  WHERE a.attrelid = $1
                    AND a.attnum > 0
                    AND NOT a.attisdropped
                    AND NOT pg_catalog.starts_with(a.attname::text, '__pgt_')
                  ORDER BY a.attnum",
                None,
                &[ctx.live_relid.into()],
            )?;
            let mut out = Vec::new();
            for row in rows {
                let name = row.get::<String>(1)?.unwrap_or_default();
                let type_oid = row.get::<pg_sys::Oid>(2)?.unwrap_or(pg_sys::InvalidOid);
                let typmod = row.get::<i32>(3)?.unwrap_or(-1);
                out.push(ColumnDef {
                    name,
                    type_oid: pgrx::PgOid::from(type_oid),
                    typmod,
                });
            }
            Ok(out)
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

        let parsed = crate::refresh::with_stream_owner(&build_st, || {
            crate::dvm::parse_defining_query_full(&build_st.defining_query)
        })?;
        let auto_index = crate::config::pg_trickle_auto_index();
        crate::api::create_storage_row_id_index_and_replica_identity(
            &ctx.pgt_schema,
            &ctx.shadow_table_name,
            &columns,
            build_st.has_keyless_source,
            false,
            Some(&parsed),
            auto_index,
        )?;

        // Clone eligible user B-tree indexes.
        for (ord, idx) in ctx.cloned_user_indexes.iter().enumerate() {
            let shadow_idx_name = format!("__pgt_si_{}_{}_{}", ctx.pgt_id, ctx.generation, ord);
            let create_sql = rewrite_user_index_def_for_shadow(
                &idx.index_def_sql,
                &ctx.pgt_schema,
                &ctx.pgt_name,
                &idx.live_index_name,
                &ctx.shadow_table_name,
                &shadow_idx_name,
            )?;
            // nosemgrep: rust.spi.run.dynamic-format — derived from catalog pg_get_indexdef and quote_identifier names.
            Spi::run(&create_sql).map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "failed to clone index '{}' onto shadow: {e}",
                    idx.live_index_name
                ))
            })?;
        }

        let qualified_shadow = format!(
            "{}.{}",
            quote_identifier(&ctx.pgt_schema),
            quote_identifier(&ctx.shadow_table_name),
        );
        // nosemgrep: rust.spi.run.dynamic-format — qualified_shadow uses quote_identifier.
        Spi::run(&format!("ANALYZE {qualified_shadow}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        ctx.shadow_fingerprint = compute_storage_fingerprint(ctx.shadow_relid)?;
        ctx.index_build_ms = idx_start.elapsed().as_millis() as i64;

        crate::refresh::shadow_test_barrier(st.pgt_id, &st.pgt_name, "shadow_indexing");

        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_shadow_builds
                SET shadow_fingerprint = $1,
                    index_build_ms = $2,
                    updated_at = now()
              WHERE build_id = $3 AND generation = $4",
            &[
                ctx.shadow_fingerprint.as_slice().into(),
                ctx.index_build_ms.into(),
                ctx.build_id.into(),
                ctx.generation.into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        if !transition_shadow_build_state(
            ctx.build_id,
            ctx.generation,
            ShadowBuildState::Indexing,
            ShadowBuildState::CatchingUp,
            None,
            None,
        )? {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_CANCELLED".to_string(),
                detail: "shadow build cancelled before catch-up".to_string(),
            });
        }

        Ok(())
    }))
}

/// Cleanly abort a pre-cutover shadow build, dropping private relations with
/// OID+name verification, clearing `in_shadow_build`, and releasing locks.
/// Returns the effective abort `error_code` recorded on the build row (preserving
/// an earlier `ABORTING` code such as `SHADOW_CANCELLED` if already set).
pub(crate) fn abort_shadow_build_cleanly(
    ctx: &ShadowBuildContext,
    error_code: &str,
    error_detail: &str,
    mark_failed: bool,
) -> String {
    let mut effective_code = error_code.to_string();
    // Unlike publication, cleanup may commit ABORTING and its original reason
    // on a returned error. The reaper owns any remaining private inventory.
    let _ = BackgroundWorker::transaction(AssertUnwindSafe(|| -> Result<(), PgTrickleError> {
        let existing: Option<(String, Option<String>)> = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT state, error_code
                   FROM pgtrickle.pgt_shadow_builds
                  WHERE build_id = $1 AND generation = $2",
                None,
                &[ctx.build_id.into(), ctx.generation.into()],
            )?;
            if let Some(row) = rows.next() {
                Ok(Some((
                    row.get::<String>(1)?.unwrap_or_default(),
                    row.get::<String>(2)?,
                )))
            } else {
                Ok(None)
            }
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

        let mut preserve_existing_reason = false;
        if let Some((raw, existing_code)) = existing
            && let Some(state) = ShadowBuildState::parse(&raw)
        {
            if state == ShadowBuildState::RetiredPendingDrop || state.is_terminal() {
                if let Some(code) = existing_code {
                    effective_code = code;
                }
                return Ok(());
            }
            if state == ShadowBuildState::Aborting {
                if let Some(code) = existing_code {
                    effective_code = code;
                    preserve_existing_reason = true;
                }
            } else {
                let transitioned = transition_shadow_build_state(
                    ctx.build_id,
                    ctx.generation,
                    state,
                    ShadowBuildState::Aborting,
                    Some(error_code),
                    Some(error_detail),
                )?;
                if !transitioned {
                    let latest: Option<(String, Option<String>)> = Spi::connect(|client| {
                        let mut rows = client.select(
                            "SELECT state, error_code
                               FROM pgtrickle.pgt_shadow_builds
                              WHERE build_id = $1 AND generation = $2",
                            None,
                            &[ctx.build_id.into(), ctx.generation.into()],
                        )?;
                        if let Some(row) = rows.next() {
                            Ok(Some((
                                row.get::<String>(1)?.unwrap_or_default(),
                                row.get::<String>(2)?,
                            )))
                        } else {
                            Ok(None)
                        }
                    })
                    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

                    if let Some((raw, latest_code)) = latest
                        && let Some(latest_state) = ShadowBuildState::parse(&raw)
                    {
                        if latest_state == ShadowBuildState::RetiredPendingDrop
                            || latest_state.is_terminal()
                        {
                            if let Some(code) = latest_code {
                                effective_code = code;
                            }
                            return Ok(());
                        }
                        if latest_state == ShadowBuildState::Aborting {
                            if let Some(code) = latest_code {
                                effective_code = code;
                                preserve_existing_reason = true;
                            }
                        } else if !transition_shadow_build_state(
                            ctx.build_id,
                            ctx.generation,
                            latest_state,
                            ShadowBuildState::Aborting,
                            Some(error_code),
                            Some(error_detail),
                        )? {
                            return Ok(());
                        }
                    }
                }
            }
        }

        if let Err(e) = super::shadow_lifecycle::retire_aborted_diff(ctx.build_id, ctx.generation) {
            pgrx::warning!("pg_trickle: deferring cleanup after rollback: {}", e);
            return Err(e);
        }
        let shadow_tag = format!(
            "pg_trickle:shadow:{}:{}:{}",
            ctx.build_id,
            ctx.generation,
            ctx.shadow_relid.to_u32()
        );
        if let Err(e) = super::shadow_lifecycle::verify_and_drop_private_relation_tagged(
            &ctx.pgt_schema,
            &ctx.shadow_table_name,
            ctx.shadow_relid,
            false,
            Some(&shadow_tag),
        ) {
            pgrx::warning!(
                "pg_trickle: deferring shadow relation cleanup for build {}: {}",
                ctx.build_id,
                e
            );
            return Err(e);
        }

        let _ = Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables
                SET in_shadow_build = FALSE,
                    shadow_table_name = NULL,
                    updated_at = now()
              WHERE pgt_id = $1
                AND shadow_table_name IS NOT DISTINCT FROM $2",
            &[ctx.pgt_id.into(), ctx.shadow_table_name.as_str().into()],
        );

        let terminal = if !mark_failed || effective_code == "SHADOW_CANCELLED" {
            ShadowBuildState::Aborted
        } else {
            ShadowBuildState::Failed
        };
        let (code_arg, detail_arg) = if preserve_existing_reason {
            (None, None)
        } else {
            (Some(error_code), Some(error_detail))
        };
        let _ = transition_shadow_build_state(
            ctx.build_id,
            ctx.generation,
            ShadowBuildState::Aborting,
            terminal,
            code_arg,
            detail_arg,
        );
        Ok(())
    }));

    shmem::release_shadow_handoff_slot(ctx.build_id, ctx.generation);
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let _ = release_shadow_build_owner_lock(ctx.owner_lock_key);
    }));
    effective_code
}

// ── Transient Phase 1 Fencing Helper BGW ──────────────────────────────────

fn parse_helper_extra(extra: &str) -> Option<(String, i64, i64)> {
    let parts: Vec<&str> = extra.split('|').collect();
    if parts.len() != 3 {
        return None;
    }
    let db_name = parts[0].to_string();
    let build_id = parts[1].parse::<i64>().ok()?;
    let generation = parts[2].parse::<i64>().ok()?;
    if db_name.is_empty() || build_id <= 0 || generation <= 0 {
        return None;
    }
    Some((db_name, build_id, generation))
}

type HelperBuildSetup = (
    i64,
    String,
    String,
    Vec<FrozenSourceEntry>,
    Option<Frontier>,
);

/// Entry point for the reserved transient Phase 1 fencing Helper BGW.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_shadow_helper_main(_arg: pg_sys::Datum) {
    crate::scheduler::dispatch::install_postgres_sigterm_handler();
    BackgroundWorker::attach_signal_handlers(pgrx::bgworkers::SignalWakeFlags::SIGHUP);
    if crate::config::shadow_full_execution_contained() {
        pgrx::warning!(
            "pg_trickle shadow helper: Shadow FULL execution is contained in v0.109.0 (#1519); exiting"
        );
        return;
    }

    let extra = BackgroundWorker::get_extra();
    let Some((db_name, build_id, generation)) = parse_helper_extra(extra) else {
        pgrx::warning!("pg_trickle shadow helper: malformed bgw_extra '{extra}', exiting");
        return;
    };

    BackgroundWorker::connect_worker_to_spi(Some(&db_name), None);

    // SAFETY: MyProcPid is initialized by PostgreSQL before worker entry.
    let helper_pid = unsafe { pg_sys::MyProcPid };
    if !shmem::register_shadow_helper_pid(build_id, generation, helper_pid) {
        shmem::abort_shadow_handoff(build_id, generation, "SHADOW_HELPER_SLOT_MISSING");
        return;
    }

    let setup_res = shadow_transaction(AssertUnwindSafe(
        || -> Result<Option<HelperBuildSetup>, PgTrickleError> {
            let _ = Spi::run("SET application_name = 'pg_trickle_shadow_helper'");
            let _ = Spi::run_with_args(
                "UPDATE pgtrickle.pgt_shadow_builds
                    SET helper_pid = $1, updated_at = now()
                  WHERE build_id = $2 AND generation = $3 AND state = 'SNAPSHOT_FENCING'",
                &[helper_pid.into(), build_id.into(), generation.into()],
            );

            let row = Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT b.pgt_id, b.pgt_schema, b.pgt_name, b.state,
                            b.frozen_sources::text, st.frontier::text
                       FROM pgtrickle.pgt_shadow_builds b
                       LEFT JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = b.pgt_id
                      WHERE b.build_id = $1 AND b.generation = $2",
                    None,
                    &[build_id.into(), generation.into()],
                )?;
                if let Some(r) = rows.next() {
                    Ok(Some((
                        r.get::<i64>(1)?.unwrap_or(0),
                        r.get::<String>(2)?.unwrap_or_default(),
                        r.get::<String>(3)?.unwrap_or_default(),
                        r.get::<String>(4)?.unwrap_or_default(),
                        r.get::<String>(5)?.unwrap_or_else(|| "[]".to_string()),
                        r.get::<String>(6)?,
                    )))
                } else {
                    Ok(None)
                }
            })
            .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

            let Some((pgt_id, pgt_schema, pgt_name, state, frozen_raw, frontier_raw)) = row else {
                return Ok(None);
            };
            if state != "SNAPSHOT_FENCING" {
                return Ok(None);
            }
            let frozen: Vec<FrozenSourceEntry> = serde_json::from_str(&frozen_raw)
                .map_err(|e| PgTrickleError::InternalError(format!("parse frozen_sources: {e}")))?;
            let live_frontier = frontier_raw
                .as_deref()
                .map(Frontier::from_json)
                .transpose()
                .map_err(|e| PgTrickleError::InternalError(format!("parse live frontier: {e}")))?;

            Ok(Some((pgt_id, pgt_schema, pgt_name, frozen, live_frontier)))
        },
    ));

    let Ok(Some((pgt_id, _pgt_schema, pgt_name, frozen_sources, live_frontier))) = setup_res else {
        shmem::abort_shadow_handoff(build_id, generation, "SHADOW_HELPER_INIT_FAILED");
        return;
    };

    let lock_wait_ms = crate::config::pg_trickle_shadow_snapshot_lock_wait_ms();
    let deadline_ms =
        u64::try_from(crate::config::pg_trickle_shadow_snapshot_deadline_ms()).unwrap_or(5_000);
    let queue_start = Instant::now();
    let deadline = queue_start + Duration::from_millis(deadline_ms);

    let mut source_oids_sorted: Vec<pg_sys::Oid> = frozen_sources
        .iter()
        .map(|s| pg_sys::Oid::from(s.source_oid))
        .collect();
    source_oids_sorted.sort_by_key(|o| o.to_u32());
    let mut buffer_oids_sorted: Vec<pg_sys::Oid> = frozen_sources
        .iter()
        .filter_map(|s| s.buffer_oid.map(pg_sys::Oid::from))
        .collect();
    buffer_oids_sorted.sort_by_key(|o| o.to_u32());
    let source_oids_i64: Vec<i64> = frozen_sources
        .iter()
        .map(|s| i64::from(s.source_oid))
        .collect();

    loop {
        if let Some(snap) = shmem::read_shadow_handoff(build_id, generation) {
            if snap.state == ShadowHandoffState::Aborted {
                return;
            }
            if snap.builder_pid > 0 && !shmem::backend_pid_is_live(snap.builder_pid) {
                shmem::abort_shadow_handoff(build_id, generation, "SHADOW_BUILDER_EXITED");
                return;
            }
        } else {
            return;
        }

        if Instant::now() >= deadline {
            shmem::abort_shadow_handoff(build_id, generation, "SHADOW_SNAPSHOT_TIMEOUT");
            return;
        }

        start_transaction_without_snapshot();
        let attempt = std::panic::catch_unwind(AssertUnwindSafe(
            || -> Result<(String, String), PgTrickleError> {
                with_transaction_snapshot(|| {
                    // Verify READ COMMITTED isolation (PO-1).
                    crate::cdc::require_frontier_snapshot()?;

                    // Level 3: unified per-source retention advisory locks.
                    acquire_retention_locks_ordered(&source_oids_sorted)?;

                    if lock_wait_ms > 0 {
                        // nosemgrep: rust.spi.run.dynamic-format — lock_wait_ms is clamped integer milliseconds.
                        Spi::run(&format!("SET LOCAL lock_timeout = '{lock_wait_ms}ms'"))
                            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                    }

                    // Level 4: source SHARE locks in ascending OID order.
                    for &oid in &source_oids_sorted {
                        lock_relation_share(oid, lock_wait_ms == 0)?;
                    }
                    // Level 5: change buffer SHARE locks in ascending OID order.
                    for &oid in &buffer_oids_sorted {
                        lock_relation_share(oid, lock_wait_ms == 0)?;
                    }

                    if lock_wait_ms > 0 {
                        Spi::run("SET LOCAL lock_timeout = '0'")
                            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                    }

                    // Re-verify under SHARE locks that no pg_inherits edge was added.
                    let has_inherits = Spi::get_one_with_args::<bool>(
                        "SELECT EXISTS (
                             SELECT 1 FROM pg_catalog.pg_inherits
                              WHERE inhparent::bigint = ANY($1)
                                 OR inhrelid::bigint = ANY($1)
                         )",
                        &[source_oids_i64.clone().into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(true);
                    if has_inherits {
                        return Err(PgTrickleError::ShadowBuildAborted {
                            code: "SHADOW_SOURCE_TOPOLOGY_CHANGED".to_string(),
                            detail: "concurrent inheritance/partition edge detected during Phase 1"
                                .to_string(),
                        });
                    }

                    // Constant-time O(1) post-lock snapshot export & WAL insert LSN (before XID).
                    Spi::connect(|client| {
                        let mut rows = client.select(
                            "SELECT pg_catalog.pg_export_snapshot(),
                                    pg_catalog.pg_current_wal_insert_lsn()::text",
                            None,
                            &[],
                        )?;
                        let row = rows.next().ok_or_else(|| {
                            pgrx::spi::Error::from(pgrx::spi::SpiError::CursorNotFound(
                                "pg_export_snapshot returned no rows".into(),
                            ))
                        })?;
                        let snap = row.get::<String>(1)?.unwrap_or_default();
                        let lsn = row.get::<String>(2)?.unwrap_or_default();
                        Ok((snap, lsn))
                    })
                    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))
                })
            },
        ));

        let (snap_id, lsn_0) = match attempt {
            Ok(Ok(pair)) => pair,
            Ok(Err(e)) => {
                abort_current_transaction_cleanly();
                let code = match &e {
                    PgTrickleError::ShadowBuildAborted { code, .. } => code.as_str(),
                    _ => "SHADOW_FENCE_FAILED",
                };
                shmem::abort_shadow_handoff(build_id, generation, code);
                return;
            }
            Err(payload) => {
                abort_current_transaction_cleanly();
                let (msg, sqlstate) = extract_panic_error(&payload);
                if is_retryable_lock_or_deadlock(sqlstate.as_deref(), &msg)
                    && Instant::now() < deadline
                {
                    let jitter = ((build_id as u64).wrapping_mul(7) % 15) + 10;
                    std::thread::sleep(Duration::from_millis(jitter));
                    continue;
                }
                let code = if is_retryable_lock_or_deadlock(sqlstate.as_deref(), &msg) {
                    "SHADOW_SNAPSHOT_TIMEOUT"
                } else {
                    "SHADOW_FENCE_ERROR"
                };
                shmem::abort_shadow_handoff(build_id, generation, code);
                return;
            }
        };

        // Verify F_0 >= F_old.
        match frontier_is_ge(&lsn_0, live_frontier.as_ref(), &frozen_sources) {
            Ok(true) => {}
            _ => {
                abort_current_transaction_cleanly();
                shmem::abort_shadow_handoff(build_id, generation, "SHADOW_FRONTIER_BACKWARD");
                return;
            }
        }

        let hold_start = Instant::now();
        let queue_ms = queue_start.elapsed().as_millis() as i64;
        if !shmem::publish_shadow_handoff_export(build_id, generation, &snap_id, &lsn_0, queue_ms) {
            abort_current_transaction_cleanly();
            return;
        }

        // Wait for Builder to import Snap_0 and take AccessShareLock on sources.
        let imported_ok = wait_for_handoff(
            build_id,
            generation,
            deadline,
            |snap| snap.state == ShadowHandoffState::Imported,
            |snap| snap.builder_pid,
        )
        .is_ok();
        if !imported_ok {
            abort_current_transaction_cleanly();
            return;
        }

        // Write WAL-logged baseline_frontier, shadow_frontier, pin_frontier, state='BUILDING'
        // and COMMIT while holding SHARE locks!
        let f0 = build_uniform_frontier(&frozen_sources, &lsn_0, &data_ts_frontier_now());
        let f0_json = match f0.to_json() {
            Ok(j) => j,
            Err(_) => {
                abort_current_transaction_cleanly();
                shmem::abort_shadow_handoff(build_id, generation, "SHADOW_FRONTIER_JSON");
                return;
            }
        };

        let pin_res =
            std::panic::catch_unwind(AssertUnwindSafe(|| -> Result<bool, PgTrickleError> {
                with_transaction_snapshot(|| {
                    let updated = Spi::connect_mut(|client| {
                        let res = client.update(
                            "UPDATE pgtrickle.pgt_shadow_builds
                            SET state = 'BUILDING',
                                baseline_frontier = $1::jsonb,
                                shadow_frontier = $1::jsonb,
                                pin_frontier = $1::jsonb,
                                snapshot_queue_ms = $2,
                                updated_at = now()
                          WHERE build_id = $3
                            AND generation = $4
                            AND state = 'SNAPSHOT_FENCING'",
                            None,
                            &[
                                f0_json.as_str().into(),
                                queue_ms.into(),
                                build_id.into(),
                                generation.into(),
                            ],
                        )?;
                        Ok::<usize, pgrx::spi::Error>(res.len())
                    })
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

                    if updated == 1 {
                        crate::refresh::shadow_test_barrier(pgt_id, &pgt_name, "shadow_after_pin");
                    }
                    Ok(updated == 1)
                })
            }));

        match pin_res {
            Ok(Ok(true)) => {
                commit_transaction_without_snapshot();
                let hold_ms = hold_start.elapsed().as_millis() as i64;
                shmem::mark_shadow_handoff_pin_committed(build_id, generation, hold_ms);
                return;
            }
            _ => {
                abort_current_transaction_cleanly();
                shmem::abort_shadow_handoff(build_id, generation, "SHADOW_PIN_COMMIT_FAILED");
                return;
            }
        }
    }
}

fn lock_relation_share(oid: pg_sys::Oid, nowait: bool) -> Result<(), PgTrickleError> {
    let relname = Spi::get_one_with_args::<String>(
        "SELECT (
             SELECT pg_catalog.format('%I.%I', n.nspname, c.relname)
               FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE c.oid = $1
         )",
        &[oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| PgTrickleError::ShadowBuildAborted {
        code: "SHADOW_SOURCE_MISSING".to_string(),
        detail: format!("relation OID {} missing during SHARE fence", oid.to_u32()),
    })?;
    let clause = if nowait { " NOWAIT" } else { "" };
    // nosemgrep: rust.spi.run.dynamic-format — relname comes from pg_catalog.format('%I.%I').
    Spi::run(&format!("LOCK TABLE {relname} IN SHARE MODE{clause}"))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rewrite_user_index_def_for_shadow() {
        let sql = rewrite_user_index_def_for_shadow(
            "CREATE INDEX idx_sales_cust ON public.silver_sales USING btree (cust_id, ts)",
            "public",
            "silver_sales",
            "idx_sales_cust",
            "__pgt_shadow_7_1",
            "__pgt_si_7_1_0",
        )
        .expect("rewrite");
        assert_eq!(
            sql,
            "CREATE INDEX \"__pgt_si_7_1_0\" ON \"public\".\"__pgt_shadow_7_1\" USING btree (cust_id, ts)"
        );

        let quoted = rewrite_user_index_def_for_shadow(
            "CREATE INDEX \"Idx Sales\" ON \"My Schema\".\"My Table\" USING btree (\"Col\")",
            "My Schema",
            "My Table",
            "Idx Sales",
            "__pgt_shadow_8_2",
            "__pgt_si_8_2_0",
        )
        .expect("rewrite quoted");
        assert_eq!(
            quoted,
            "CREATE INDEX \"__pgt_si_8_2_0\" ON \"My Schema\".\"__pgt_shadow_8_2\" USING btree (\"Col\")"
        );
    }

    #[test]
    fn test_frontier_is_ge_validation() {
        let frozen = vec![FrozenSourceEntry {
            source_oid: 10,
            buffer_oid: Some(20),
            relkind: "r".to_string(),
        }];
        let mut live = Frontier::new();
        live.set_source(10, "0/200".to_string(), "1Z".to_string());

        assert!(frontier_is_ge("0/200", Some(&live), &frozen).unwrap());
        assert!(frontier_is_ge("0/300", Some(&live), &frozen).unwrap());
        assert!(!frontier_is_ge("0/100", Some(&live), &frozen).unwrap());
        assert!(frontier_is_ge("0/100", None, &frozen).unwrap());
    }
}
