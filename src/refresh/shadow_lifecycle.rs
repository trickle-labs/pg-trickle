//! Durable shadow-build lifecycle, ownership fencing, unified CDC retention
//! synchronization, crash reaper, and cancellation (#1519 Phase 1).

use crate::error::PgTrickleError;
use crate::version::lsn_to_u64;
use pgrx::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Advisory-lock namespace for unified per-source CDC retention synchronization.
///
/// Shared by pin registration, GC (`cleanup_change_buffers_by_frontier`,
/// `cleanup_st_change_buffers_by_frontier`, `drain_pending_cleanups`),
/// partition detach, buffer compaction (`compact_change_buffer`,
/// `compact_st_change_buffer`), and fuse buffer resets.
pub(crate) const RETENTION_LOCK_NS: i32 = 0x5047_5254; // "PGRT"

/// Prefix bits for worker-lifetime shadow-build session advisory locks.
///
/// The upper 16 bits (`0x5342`) isolate these keys from `pgt_id`, `source_oid`
/// (`0..2^32`), and single-arg compaction keys (`0x5047_54xx` / `0x5047_55xx`).
const SHADOW_BUILD_LOCK_PREFIX: i64 = 0x5342_0000_0000_0000;

/// Compute the deterministic 64-bit session advisory lock key for a shadow build.
pub fn shadow_build_owner_lock_key(build_id: i64) -> i64 {
    SHADOW_BUILD_LOCK_PREFIX | (build_id & 0x0000_FFFF_FFFF_FFFF)
}

/// Durable state machine for `pgtrickle.pgt_shadow_builds.state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowBuildState {
    Preparing,
    SnapshotFencing,
    Building,
    Indexing,
    CatchingUp,
    StagingDiff,
    Cutover,
    RetiredPendingDrop,
    Completed,
    Aborting,
    Aborted,
    Failed,
}

impl ShadowBuildState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "PREPARING",
            Self::SnapshotFencing => "SNAPSHOT_FENCING",
            Self::Building => "BUILDING",
            Self::Indexing => "INDEXING",
            Self::CatchingUp => "CATCHING_UP",
            Self::StagingDiff => "STAGING_DIFF",
            Self::Cutover => "CUTOVER",
            Self::RetiredPendingDrop => "RETIRED_PENDING_DROP",
            Self::Completed => "COMPLETED",
            Self::Aborting => "ABORTING",
            Self::Aborted => "ABORTED",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "PREPARING" => Some(Self::Preparing),
            "SNAPSHOT_FENCING" => Some(Self::SnapshotFencing),
            "BUILDING" => Some(Self::Building),
            "INDEXING" => Some(Self::Indexing),
            "CATCHING_UP" => Some(Self::CatchingUp),
            "STAGING_DIFF" => Some(Self::StagingDiff),
            "CUTOVER" => Some(Self::Cutover),
            "RETIRED_PENDING_DROP" => Some(Self::RetiredPendingDrop),
            "COMPLETED" => Some(Self::Completed),
            "ABORTING" => Some(Self::Aborting),
            "ABORTED" => Some(Self::Aborted),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Aborted | Self::Failed)
    }

    /// True while a build has not yet committed cutover or aborted/failed.
    /// These states require retention pins and block compaction.
    pub const fn is_pre_cutover_active(self) -> bool {
        matches!(
            self,
            Self::Preparing
                | Self::SnapshotFencing
                | Self::Building
                | Self::Indexing
                | Self::CatchingUp
                | Self::StagingDiff
                | Self::Cutover
                | Self::Aborting
        )
    }

    /// Validate a CAS state machine transition according to §6.2 of
    /// `PLAN_FULL_REFRESH_AVAILABILITY.md`.
    pub const fn can_transition_to(self, next: Self) -> bool {
        match (self, next) {
            (Self::Preparing, Self::SnapshotFencing | Self::Aborting) => true,
            (Self::SnapshotFencing, Self::Building | Self::Aborting) => true,
            (Self::Building, Self::Indexing | Self::Aborting) => true,
            (Self::Indexing, Self::CatchingUp | Self::Aborting) => true,
            (
                Self::CatchingUp,
                Self::CatchingUp | Self::StagingDiff | Self::Cutover | Self::Aborting,
            ) => true,
            (Self::StagingDiff, Self::Cutover | Self::Aborting) => true,
            (Self::Cutover, Self::RetiredPendingDrop | Self::Aborting) => true,
            // Cutover has already committed; retirement can only finish.
            (Self::RetiredPendingDrop, Self::Completed) => true,
            (Self::Aborting, Self::Aborted | Self::Failed) => true,
            _ => false,
        }
    }
}

/// Trigger source for `pgtrickle.pgt_shadow_builds.trigger_kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowTriggerKind {
    ScheduledFull,
    ManualFull,
    ElectiveAuto,
}

impl ShadowTriggerKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ScheduledFull => "SCHEDULED_FULL",
            Self::ManualFull => "MANUAL_FULL",
            Self::ElectiveAuto => "ELECTIVE_AUTO",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "SCHEDULED_FULL" => Some(Self::ScheduledFull),
            "MANUAL_FULL" => Some(Self::ManualFull),
            "ELECTIVE_AUTO" => Some(Self::ElectiveAuto),
            _ => None,
        }
    }
}

/// One source dependency frozen into `pgt_shadow_builds.frozen_contract`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenSourceDep {
    pub source_relid: u32,
    pub source_type: String,
    #[serde(default)]
    pub columns_used: Option<Vec<String>>,
}

/// Complete build-local execution contract frozen before Phase 1 so Phase 2a,
/// Phase 3 catch-up, and Phase 4 cutover execute identical semantics even if
/// underlying catalog rows or view definitions evolve under `needs_reinit`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenExecutionContract {
    #[serde(default)]
    pub is_reinit: bool,
    #[serde(default)]
    pub defining_query: String,
    #[serde(default)]
    pub defining_query_hash: i64,
    #[serde(default)]
    pub has_keyless_source: bool,
    #[serde(default)]
    pub functions_used: Vec<String>,
    #[serde(default)]
    pub function_hashes: Option<String>,
    #[serde(default)]
    pub source_deps: Vec<FrozenSourceDep>,
    #[serde(default)]
    pub view_oids: Vec<u32>,
    #[serde(default)]
    pub aux_columns: Vec<(String, String)>,
}

/// One source or buffer entry recorded in `pgt_shadow_builds.frozen_sources`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenSourceEntry {
    pub source_oid: u32,
    pub buffer_oid: Option<u32>,
    pub relkind: String,
}

/// Active shadow retention pin projection for pure minimum-LSN calculation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveShadowPin {
    pub build_id: i64,
    pub state: ShadowBuildState,
    pub pin_lsn: Option<String>,
}

/// Compute the safe upper LSN (inclusive) for CDC garbage collection and
/// partition detachment under the unified per-source retention lock.
///
/// Returns `None` when destructive cleanup must skip this source:
/// - Any active build referencing this source is in `SNAPSHOT_FENCING` or has a
///   `NULL` pin in a pre-cutover active state.
/// - `require_all_consumers_initialized` is `true` and any consumer lacks an LSN.
/// - No valid non-zero LSN bound exists across consumers or active pins.
pub fn compute_effective_gc_lsn(
    consumer_lsns: &[Option<&str>],
    active_pins: &[ActiveShadowPin],
    require_all_consumers_initialized: bool,
) -> Option<String> {
    if active_pins.iter().any(|pin| {
        pin.state == ShadowBuildState::SnapshotFencing
            || (pin.state.is_pre_cutover_active()
                && !matches!(
                    pin.state,
                    ShadowBuildState::Preparing | ShadowBuildState::Aborting
                )
                && pin.pin_lsn.is_none())
    }) {
        return None;
    }

    if require_all_consumers_initialized && consumer_lsns.iter().any(Option::is_none) {
        return None;
    }

    let mut min_lsn: Option<(u64, String)> = None;
    let mut consider = |raw: &str| -> bool {
        let Ok(parsed) = lsn_to_u64(raw) else {
            return false;
        };
        if parsed == 0 {
            return false;
        }
        match &min_lsn {
            Some((best, _)) if parsed >= *best => {}
            _ => min_lsn = Some((parsed, raw.to_string())),
        }
        true
    };

    for lsn in consumer_lsns.iter().flatten() {
        if !consider(lsn) {
            return None;
        }
    }

    for pin in active_pins {
        if pin.state.is_pre_cutover_active()
            && let Some(lsn) = pin.pin_lsn.as_deref()
            && !consider(lsn)
        {
            return None;
        }
    }

    min_lsn.map(|(_, s)| s)
}

/// Returns `true` when any pre-cutover active shadow build references the source,
/// preventing destructive `I`/`D` compaction from collapsing snapshot-splitting pairs.
pub fn shadow_pin_blocks_compaction(active_pins: &[ActiveShadowPin]) -> bool {
    active_pins
        .iter()
        .any(|pin| pin.state.is_pre_cutover_active())
}

/// Full catalog row from `pgtrickle.pgt_shadow_builds`.
#[derive(Debug, Clone)]
pub struct ShadowBuildRow {
    pub build_id: i64,
    pub pgt_id: i64,
    pub pgt_schema: String,
    pub pgt_name: String,
    pub generation: i64,
    pub state: ShadowBuildState,
    pub trigger_kind: ShadowTriggerKind,
    pub owner_lock_key: i64,
    pub worker_pid: Option<i32>,
    pub helper_pid: Option<i32>,
    pub live_relid: pg_sys::Oid,
    pub shadow_relid: Option<pg_sys::Oid>,
    pub shadow_table_name: String,
    pub diff_relid: Option<pg_sys::Oid>,
    pub diff_table_name: Option<String>,
    pub retired_relid: Option<pg_sys::Oid>,
    pub retired_table_name: Option<String>,
    pub start_contract_gen: i64,
    pub start_semantic_gen: i64,
    pub start_storage_gen: i64,
    pub start_cost_model_gen: i64,
    pub frozen_contract: Option<FrozenExecutionContract>,
    pub error_code: Option<String>,
    pub error_detail: Option<String>,
}

/// Outcome of OID+name-verified private relation cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropPrivateResult {
    Dropped,
    AlreadyGone,
    DeferredHoldersActive,
}

fn validate_private_relation_name(name: &str) -> Result<(), PgTrickleError> {
    if name.starts_with("__pgt_shadow_")
        || name.starts_with("__pgt_shadow_diff_")
        || name.starts_with("__pgt_retired_")
    {
        Ok(())
    } else {
        Err(PgTrickleError::InternalError(format!(
            "refusing to drop unexpected relation name {name:?}"
        )))
    }
}

fn shadow_builds_table_exists() -> Result<bool, PgTrickleError> {
    Spi::get_one::<bool>("SELECT pg_catalog.to_regclass('pgtrickle.pgt_shadow_builds') IS NOT NULL")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        .map(|opt| opt.unwrap_or(false))
}

/// Acquire the unified per-source CDC retention transaction advisory lock.
///
/// Must be called **before** reading `pgt_stream_tables.frontier` or
/// `pgt_shadow_builds.pin_frontier` (in `READ COMMITTED`) so pin installation
/// and destructive CDC operations are strictly linearizable.
pub(crate) fn acquire_retention_xact_lock(
    source_oid: pg_sys::Oid,
    wait: bool,
) -> Result<bool, PgTrickleError> {
    let key = source_oid.to_u32() as i32;
    if wait {
        Spi::run_with_args(
            "SELECT pg_catalog.pg_advisory_xact_lock($1, $2)",
            &[RETENTION_LOCK_NS.into(), key.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Ok(true)
    } else {
        Spi::get_one_with_args::<bool>(
            "SELECT pg_catalog.pg_try_advisory_xact_lock($1, $2)",
            &[RETENTION_LOCK_NS.into(), key.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        .map(|opt| opt.unwrap_or(false))
    }
}

/// Acquire unified per-source retention locks in strictly ascending `source_oid` order.
pub(crate) fn acquire_retention_locks_ordered(
    source_oids: &[pg_sys::Oid],
) -> Result<(), PgTrickleError> {
    let ordered: BTreeSet<u32> = source_oids.iter().map(|oid| oid.to_u32()).collect();
    for oid in ordered {
        acquire_retention_xact_lock(pg_sys::Oid::from(oid), true)?;
    }
    Ok(())
}

/// Acquire the worker-lifetime session advisory lock for a shadow build.
pub(crate) fn acquire_shadow_build_owner_lock(owner_lock_key: i64) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_try_advisory_lock($1::bigint)",
        &[owner_lock_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|opt| opt.unwrap_or(false))
}

/// Release the worker-lifetime session advisory lock for a shadow build.
pub(crate) fn release_shadow_build_owner_lock(owner_lock_key: i64) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_advisory_unlock($1::bigint)",
        &[owner_lock_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|opt| opt.unwrap_or(false))
}

/// Non-blocking check for reaper ownership of a potentially abandoned build.
pub(crate) fn try_lock_shadow_build_reaper(owner_lock_key: i64) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_try_advisory_xact_lock($1::bigint)",
        &[owner_lock_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|opt| opt.unwrap_or(false))
}

/// Query all active pre-cutover shadow-build pins referencing `source_oid`.
///
/// Must be called *after* acquiring `(RETENTION_LOCK_NS, source_oid)`.
pub(crate) fn active_shadow_pins_for_source(
    source_oid: u32,
    frontier_key: &str,
) -> Result<Vec<ActiveShadowPin>, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(Vec::new());
    }
    let oid_key = source_oid.to_string();
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT build_id, state,
                    COALESCE(
                        pin_frontier->'sources'->($2::text)->>'lsn',
                        pin_frontier->'sources'->($3::text)->>'lsn'
                    )
               FROM pgtrickle.pgt_shadow_builds
              WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED', 'RETIRED_PENDING_DROP')
                AND EXISTS (
                    SELECT 1
                      FROM pg_catalog.jsonb_array_elements(frozen_sources) AS elem
                     WHERE (elem->>'source_oid')::bigint = $1
                )
              ORDER BY build_id",
            None,
            &[
                i64::from(source_oid).into(),
                frontier_key.into(),
                oid_key.as_str().into(),
            ],
        )?;
        let mut pins = Vec::new();
        for row in rows {
            let build_id = row.get::<i64>(1)?.ok_or_else(|| {
                pgrx::spi::Error::from(pgrx::spi::SpiError::CursorNotFound(
                    "missing build_id".into(),
                ))
            })?;
            let state_raw = row.get::<String>(2)?.unwrap_or_default();
            let Some(state) = ShadowBuildState::parse(&state_raw) else {
                continue;
            };
            let pin_lsn = row.get::<String>(3)?;
            pins.push(ActiveShadowPin {
                build_id,
                state,
                pin_lsn,
            });
        }
        Ok(pins)
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))
}

/// Return `true` if any active shadow build pins `source_oid` for retention.
pub(crate) fn is_source_pinned_by_shadow_build(source_oid: u32) -> Result<bool, PgTrickleError> {
    let oid_key = source_oid.to_string();
    let pins = active_shadow_pins_for_source(source_oid, &oid_key)?;
    Ok(shadow_pin_blocks_compaction(&pins))
}

/// Compute the safe GC upper LSN for `source_oid` under the unified retention
/// lock across both `pgt_stream_tables.frontier` and `pgt_shadow_builds.pin_frontier`.
///
/// Caller MUST already hold `(RETENTION_LOCK_NS, source_oid)` in `READ COMMITTED`.
pub(crate) fn compute_locked_source_safe_gc_lsn(
    source_oid: u32,
    frontier_key: &str,
    source_types: &[&str],
    require_all_consumers_initialized: bool,
) -> Result<Option<String>, PgTrickleError> {
    let types: Vec<String> = source_types.iter().map(|s| (*s).to_string()).collect();
    let consumer_lsns: Vec<Option<String>> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT st.frontier->'sources'->($2::text)->>'lsn'
               FROM pgtrickle.pgt_stream_tables st
               JOIN pgtrickle.pgt_dependencies dep ON dep.pgt_id = st.pgt_id
              WHERE dep.source_relid = $1::oid
                AND dep.source_type = ANY($3)",
            None,
            &[
                pg_sys::Oid::from(source_oid).into(),
                frontier_key.into(),
                types.into(),
            ],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.get::<String>(1)?);
        }
        Ok(out)
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

    let pins = active_shadow_pins_for_source(source_oid, frontier_key)?;
    let refs: Vec<Option<&str>> = consumer_lsns.iter().map(|opt| opt.as_deref()).collect();
    Ok(compute_effective_gc_lsn(
        &refs,
        &pins,
        require_all_consumers_initialized,
    ))
}

fn read_shadow_build_row(
    row: &pgrx::spi::SpiHeapTupleData<'_>,
) -> Result<ShadowBuildRow, PgTrickleError> {
    let state_raw = row
        .get::<String>(6)
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("missing pgt_shadow_builds.state".into()))?;
    let state = ShadowBuildState::parse(&state_raw).ok_or_else(|| {
        PgTrickleError::InternalError(format!("unknown shadow build state {state_raw:?}"))
    })?;
    let trigger_raw = row
        .get::<String>(7)
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| {
            PgTrickleError::InternalError("missing pgt_shadow_builds.trigger_kind".into())
        })?;
    let trigger_kind = ShadowTriggerKind::parse(&trigger_raw).ok_or_else(|| {
        PgTrickleError::InternalError(format!("unknown shadow trigger_kind {trigger_raw:?}"))
    })?;

    Ok(ShadowBuildRow {
        build_id: row
            .get::<i64>(1)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing build_id".into()))?,
        pgt_id: row
            .get::<i64>(2)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing pgt_id".into()))?,
        pgt_schema: row
            .get::<String>(3)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing pgt_schema".into()))?,
        pgt_name: row
            .get::<String>(4)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing pgt_name".into()))?,
        generation: row
            .get::<i64>(5)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing generation".into()))?,
        state,
        trigger_kind,
        owner_lock_key: row
            .get::<i64>(8)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing owner_lock_key".into()))?,
        worker_pid: row
            .get::<i32>(9)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        helper_pid: row
            .get::<i32>(10)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        live_relid: row
            .get::<pg_sys::Oid>(11)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing live_relid".into()))?,
        shadow_relid: row
            .get::<pg_sys::Oid>(12)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        shadow_table_name: row
            .get::<String>(13)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing shadow_table_name".into()))?,
        diff_relid: row
            .get::<pg_sys::Oid>(14)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        diff_table_name: row
            .get::<String>(15)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        retired_relid: row
            .get::<pg_sys::Oid>(16)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        retired_table_name: row
            .get::<String>(17)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        start_contract_gen: row
            .get::<i64>(18)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing start_contract_gen".into()))?,
        start_semantic_gen: row
            .get::<i64>(19)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing start_semantic_gen".into()))?,
        start_storage_gen: row
            .get::<i64>(20)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing start_storage_gen".into()))?,
        start_cost_model_gen: row
            .get::<i64>(21)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing start_cost_model_gen".into()))?,
        frozen_contract: row
            .get::<String>(22)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .map(|raw| {
                serde_json::from_str::<FrozenExecutionContract>(&raw).map_err(|e| {
                    PgTrickleError::InternalError(format!("invalid frozen_contract JSON: {e}"))
                })
            })
            .transpose()?,
        error_code: row
            .get::<String>(23)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
        error_detail: row
            .get::<String>(24)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
    })
}

const SHADOW_BUILD_SELECT_COLS: &str = "build_id, pgt_id, pgt_schema, pgt_name, generation, \
     state, trigger_kind, owner_lock_key, worker_pid, helper_pid, live_relid, \
     shadow_relid, shadow_table_name, diff_relid, diff_table_name, retired_relid, \
     retired_table_name, start_contract_gen, start_semantic_gen, start_storage_gen, \
     start_cost_model_gen, frozen_contract::text, error_code, error_detail";

/// Fetch the non-terminal shadow build for `pgt_id`, if any exists.
pub(crate) fn get_active_shadow_build_for_st(
    pgt_id: i64,
) -> Result<Option<ShadowBuildRow>, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(None);
    }
    Spi::connect(|client| {
        let sql = format!(
            "SELECT {SHADOW_BUILD_SELECT_COLS} \
               FROM pgtrickle.pgt_shadow_builds \
              WHERE pgt_id = $1 \
                AND state NOT IN ('COMPLETED', 'ABORTED', 'FAILED') \
              ORDER BY build_id DESC LIMIT 1"
        );
        let mut rows = client
            .select(&sql, None, &[pgt_id.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if let Some(row) = rows.next() {
            Ok(Some(read_shadow_build_row(&row)?))
        } else {
            Ok(None)
        }
    })
}

/// CAS state transition enforcing `from.can_transition_to(to)` in Rust and
/// `(build_id, generation, state)` in SQL. Once ABORTING has a reason, keep
/// it through terminal cleanup, even when a caller observed stale state.
/// A committed cancellation finishes as ABORTED rather than FAILED.
pub(crate) fn transition_shadow_build_state(
    build_id: i64,
    generation: i64,
    from: ShadowBuildState,
    to: ShadowBuildState,
    error_code: Option<&str>,
    error_detail: Option<&str>,
) -> Result<bool, PgTrickleError> {
    if !from.can_transition_to(to) {
        return Err(PgTrickleError::InvalidArgument(format!(
            "invalid shadow build transition {} -> {} for build_id={build_id}",
            from.as_str(),
            to.as_str()
        )));
    }
    let set_completed = to.is_terminal();
    let clear_pin = to.is_terminal() || to == ShadowBuildState::RetiredPendingDrop;
    Spi::connect_mut(|client| {
        let updated = client
            .update(
                "UPDATE pgtrickle.pgt_shadow_builds
                    SET state = CASE
                            WHEN state = 'ABORTING' AND error_code = 'SHADOW_CANCELLED'
                            THEN 'ABORTED' ELSE $4 END,
                        error_code = CASE
                            WHEN state = 'ABORTING' AND error_code IS NOT NULL
                            THEN error_code ELSE COALESCE($5, error_code) END,
                        error_detail = CASE
                            WHEN state = 'ABORTING' AND error_code IS NOT NULL
                            THEN error_detail ELSE COALESCE($6, error_detail) END,
                        pin_frontier = CASE WHEN $7 THEN NULL ELSE pin_frontier END,
                        completed_at = CASE WHEN $8 THEN now() ELSE completed_at END,
                        updated_at = now()
                  WHERE build_id = $1
                    AND generation = $2
                    AND state = $3",
                None,
                &[
                    build_id.into(),
                    generation.into(),
                    from.as_str().into(),
                    to.as_str().into(),
                    error_code.into(),
                    error_detail.into(),
                    clear_pin.into(),
                    set_completed.into(),
                ],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Ok(updated.len() == 1)
    })
}

/// OID+name-verified deletion for private shadow/diff/retired relations.
///
/// Acquires `AccessExclusiveLock` by recorded `expected_relid` BEFORE reading
/// catalog metadata, verifies OID/schema/name/persistence/non-live/dependents
/// and optional generation tag under that lock, and deletes strictly by OID via
/// `performDeletion(..., DROP_RESTRICT, 0)` so concurrent DDL replacement under
/// the same relation name can never cause committed replacement data to be dropped.
pub(crate) fn verify_and_drop_private_relation(
    expected_schema: &str,
    expected_name: &str,
    expected_relid: pg_sys::Oid,
    check_access_share_holders: bool,
) -> Result<DropPrivateResult, PgTrickleError> {
    verify_and_drop_private_relation_tagged(
        expected_schema,
        expected_name,
        expected_relid,
        check_access_share_holders,
        None,
    )
}

pub(crate) fn verify_and_drop_private_relation_tagged(
    expected_schema: &str,
    expected_name: &str,
    expected_relid: pg_sys::Oid,
    check_access_share_holders: bool,
    expected_comment_tag: Option<&str>,
) -> Result<DropPrivateResult, PgTrickleError> {
    validate_private_relation_name(expected_name)?;
    if expected_relid == pg_sys::InvalidOid {
        return Ok(DropPrivateResult::AlreadyGone);
    }

    if check_access_share_holders {
        let has_holders = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pg_catalog.pg_locks
                  WHERE relation = $1
                    AND pid <> pg_catalog.pg_backend_pid()
                    AND granted
             )",
            &[expected_relid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);
        if has_holders {
            return Ok(DropPrivateResult::DeferredHoldersActive);
        }
    }

    // SAFETY: Lock strictly by recorded OID before verifying catalogs so a
    // concurrent DDL replacement with the same name cannot be targeted.
    let locked = unsafe {
        pg_sys::ConditionalLockRelationOid(expected_relid, pg_sys::AccessExclusiveLock as i32)
    };
    if !locked {
        if check_access_share_holders {
            return Ok(DropPrivateResult::DeferredHoldersActive);
        }
        return Err(PgTrickleError::InternalError(format!(
            "could not acquire exclusive lock on private relation OID {} ({}.{})",
            expected_relid.to_u32(),
            expected_schema,
            expected_name,
        )));
    }

    let found: Option<(String, String, bool, Option<String>)> = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT n.nspname::text, c.relname::text,
                    (pg_catalog.current_setting('transaction_isolation') IN ('read committed', 'read uncommitted')
                     AND c.relkind = 'r'
                     AND c.relpersistence = 'p'
                     AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = c.oid)
                     AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhparent = c.oid OR inhrelid = c.oid)
                     AND NOT EXISTS (
                         SELECT 1 FROM pg_catalog.pg_depend d
                         JOIN pg_catalog.pg_class child ON child.oid = d.objid
                         WHERE d.refclassid = 'pg_catalog.pg_class'::regclass
                           AND d.refobjid = c.oid
                           AND d.classid = d.refclassid
                           AND d.deptype IN ('a', 'i')
                           AND child.relkind NOT IN ('i', 't')
                     )),
                    pg_catalog.obj_description(c.oid, 'pg_class')
               FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE c.oid = $1",
            None,
            &[expected_relid.into()],
        )?;
        if let Some(row) = rows.next() {
            Ok(Some((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<String>(2)?.unwrap_or_default(),
                row.get::<bool>(3)?.unwrap_or(false),
                row.get::<String>(4)?,
            )))
        } else {
            Ok(None)
        }
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

    let Some((actual_schema, actual_name, invariants_ok, actual_comment)) = found else {
        return Ok(DropPrivateResult::AlreadyGone);
    };

    if actual_schema != expected_schema || actual_name != expected_name {
        return Err(PgTrickleError::InternalError(format!(
            "private relation OID {} mismatch: expected {}.{}, found {}.{}",
            expected_relid.to_u32(),
            expected_schema,
            expected_name,
            actual_schema,
            actual_name
        )));
    }
    if !invariants_ok {
        return Err(PgTrickleError::InternalError(format!(
            "private relation {}.{} (OID {}) failed storage/dependency verification",
            expected_schema,
            expected_name,
            expected_relid.to_u32()
        )));
    }
    if let Some(expected_tag) = expected_comment_tag {
        if let Some(actual_tag) = actual_comment.as_deref()
            && actual_tag != expected_tag
        {
            return Err(PgTrickleError::InternalError(format!(
                "private relation {}.{} (OID {}) comment tag mismatch: expected {:?}, found {:?}",
                expected_schema,
                expected_name,
                expected_relid.to_u32(),
                expected_tag,
                actual_tag
            )));
        }
    } else if let Some(actual_tag) = actual_comment.as_deref()
        && actual_tag.starts_with("pg_trickle:")
        && !actual_tag.ends_with(&format!(":{}", expected_relid.to_u32()))
    {
        return Err(PgTrickleError::InternalError(format!(
            "private relation {}.{} (OID {}) failed pg_trickle attestation tag check: {:?}",
            expected_schema,
            expected_name,
            expected_relid.to_u32(),
            actual_tag
        )));
    }

    let guard_functions = if expected_name.starts_with("__pgt_shadow_diff_") {
        None
    } else {
        crate::api::dml_guard_function_identities(expected_relid)?
    };
    let target = pg_sys::ObjectAddress {
        classId: pg_sys::RelationRelationId,
        objectId: expected_relid,
        objectSubId: 0,
    };
    // SAFETY: Delete only the attested, still exclusively locked relation OID.
    unsafe {
        pg_sys::performDeletion(&target, pg_sys::DropBehavior::DROP_RESTRICT, 0);
        pg_sys::CommandCounterIncrement();
    }
    crate::api::cleanup_dml_guard_functions(guard_functions)?;
    Ok(DropPrivateResult::Dropped)
}

// An aborted swap restores the stage and its registration. Clean up only
// the exact heap created for this generation. Stages never own guard functions.
pub(super) fn retire_aborted_diff(build_id: i64, generation: i64) -> Result<(), PgTrickleError> {
    let args = &[build_id.into(), generation.into()];
    // ABORTING cannot resume consumption. Release the retention pin even
    // when a conflicting relation makes destruction unsafe.
    let Some(oid) = Spi::get_one_with_args::<pg_sys::Oid>(
        "WITH released AS (UPDATE pgtrickle.pgt_shadow_builds SET pin_frontier=NULL
          WHERE build_id=$1 AND generation=$2 AND state='ABORTING' RETURNING diff_relid) SELECT diff_relid FROM released",
        args,
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    else {
        return Ok(());
    };
    // SAFETY: Take the transaction lock by recorded OID before checking
    // catalogs. A conflict leaves ABORTING inventory for the reaper.
    let locked =
        unsafe { pg_sys::ConditionalLockRelationOid(oid, pg_sys::AccessExclusiveLock as i32) };
    let schema = crate::config::pg_trickle_change_buffer_schema();
    if !locked || Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT FROM pgtrickle.pgt_shadow_builds b
           JOIN pg_catalog.pg_class c ON c.oid=b.diff_relid
           JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE b.build_id=$1 AND b.generation=$2 AND b.diff_relid=$3
           AND pg_catalog.current_setting('transaction_isolation') IN ('read committed','read uncommitted')
           AND c.relkind='r' AND c.relpersistence='p' AND n.nspname=$4
           AND c.relname=b.diff_table_name
           AND c.relname=pg_catalog.format('__pgt_shadow_diff_%s_%s',b.pgt_id,b.generation)
           AND pg_catalog.obj_description(c.oid,'pg_class')=
               pg_catalog.format('pg_trickle:diff:%s:%s:%s',b.build_id,b.generation,c.oid)
           AND NOT EXISTS (SELECT FROM pgtrickle.pgt_stream_tables WHERE pgt_relid=c.oid)
           AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_class child ON child.oid=d.objid
              WHERE d.refclassid='pg_class'::regclass AND d.refobjid=c.oid AND d.classid=d.refclassid
                AND d.deptype IN ('a','i') AND child.relkind NOT IN ('i','t'))
           AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits WHERE inhparent=c.oid OR inhrelid=c.oid))",
        &[build_id.into(),generation.into(),oid.into(),schema.as_str().into()]
    ).map_err(|e|PgTrickleError::SpiError(e.to_string()))? != Some(true) {
        return Err(PgTrickleError::InternalError(format!("cannot verify staged diff for build {}",build_id)));
    }
    let target = pg_sys::ObjectAddress {
        classId: pg_sys::RelationRelationId,
        objectId: oid,
        objectSubId: 0,
    };
    // SAFETY: Drop only the attested, still exclusively locked relation.
    unsafe {
        pg_sys::performDeletion(&target, pg_sys::DropBehavior::DROP_RESTRICT, 0);
        pg_sys::CommandCounterIncrement();
    }
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_shadow_builds SET diff_relid=NULL, diff_table_name=NULL
         WHERE build_id=$1 AND generation=$2 AND state='ABORTING'",
        args,
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

fn cleanup_pre_cutover_build(
    build: &ShadowBuildRow,
    error_code: &str,
) -> Result<bool, PgTrickleError> {
    if build.state != ShadowBuildState::Aborting
        && !transition_shadow_build_state(
            build.build_id,
            build.generation,
            build.state,
            ShadowBuildState::Aborting,
            Some(error_code),
            None,
        )?
    {
        return Ok(false);
    }

    // Ensure retention pin is released immediately once ABORTING even if
    // relation deletion must defer due to a concurrent DDL lock/conflict.
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_shadow_builds
            SET pin_frontier = NULL, updated_at = now()
          WHERE build_id = $1 AND generation = $2 AND state = 'ABORTING' AND pin_frontier IS NOT NULL",
        &[build.build_id.into(), build.generation.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    if let Err(e) = retire_aborted_diff(build.build_id, build.generation) {
        pgrx::warning!("pg_trickle: deferring diff cleanup after rollback: {}", e);
        return Ok(false);
    }
    if let Some(shadow_relid) = build.shadow_relid {
        let shadow_tag = format!(
            "pg_trickle:shadow:{}:{}:{}",
            build.build_id,
            build.generation,
            shadow_relid.to_u32()
        );
        match verify_and_drop_private_relation_tagged(
            &build.pgt_schema,
            &build.shadow_table_name,
            shadow_relid,
            false,
            Some(&shadow_tag),
        ) {
            Ok(DropPrivateResult::DeferredHoldersActive) => return Ok(false),
            Ok(DropPrivateResult::Dropped | DropPrivateResult::AlreadyGone) => {}
            Err(e) => {
                pgrx::warning!(
                    "pg_trickle: deferring shadow cleanup for build {}: {}",
                    build.build_id,
                    e
                );
                return Ok(false);
            }
        }
    }
    // Stream table may already be dropped (`drop_stream_table` leaves the
    // non-cascading `pgt_shadow_builds` cleanup inventory intact).
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_stream_tables
            SET in_shadow_build = FALSE,
                shadow_table_name = NULL,
                updated_at = now()
          WHERE pgt_id = $1
            AND shadow_table_name IS NOT DISTINCT FROM $2",
        &[build.pgt_id.into(), build.shadow_table_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    transition_shadow_build_state(
        build.build_id,
        build.generation,
        ShadowBuildState::Aborting,
        ShadowBuildState::Aborted,
        Some(error_code),
        None,
    )?;
    Ok(true)
}

fn reap_single_shadow_build_in_subtxn(build_id: i64) -> bool {
    let subtxn = crate::scheduler::SubTransaction::begin();
    let result = pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
        reap_single_shadow_build_inner(build_id).map_err(|e| e.to_string())
    }))
    .catch_others(|err| Err(format!("{err:?}")))
    .execute();

    match result {
        Ok(reaped) => {
            subtxn.commit();
            reaped
        }
        Err(err) => {
            subtxn.rollback();
            pgrx::warning!(
                "pg_trickle: isolated reaper failure for shadow build {}: {}",
                build_id,
                err
            );
            false
        }
    }
}

fn reap_single_shadow_build_inner(build_id: i64) -> Result<bool, PgTrickleError> {
    let row: Option<ShadowBuildRow> = Spi::connect_mut(|client| {
        let sql = format!(
            "SELECT {SHADOW_BUILD_SELECT_COLS}
               FROM pgtrickle.pgt_shadow_builds
              WHERE build_id = $1
              FOR UPDATE"
        );
        let mut rows = client
            .update(&sql, None, &[build_id.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if let Some(r) = rows.next() {
            Ok(Some(read_shadow_build_row(&r)?))
        } else {
            Ok(None)
        }
    })?;

    let Some(build) = row else {
        return Ok(false);
    };
    if build.state.is_terminal() {
        return Ok(false);
    }

    if build.state == ShadowBuildState::RetiredPendingDrop {
        let retired_ready = if let (Some(retired_relid), Some(retired_name)) =
            (build.retired_relid, build.retired_table_name.as_deref())
        {
            let retired_tag = format!(
                "pg_trickle:retired:{}:{}:{}",
                build.build_id,
                build.generation,
                retired_relid.to_u32()
            );
            match verify_and_drop_private_relation_tagged(
                &build.pgt_schema,
                retired_name,
                retired_relid,
                true,
                Some(&retired_tag),
            ) {
                Ok(DropPrivateResult::DeferredHoldersActive) => false,
                Ok(DropPrivateResult::Dropped | DropPrivateResult::AlreadyGone) => true,
                Err(e) => {
                    pgrx::warning!(
                        "pg_trickle: deferring retired relation cleanup for build {}: {}",
                        build.build_id,
                        e
                    );
                    false
                }
            }
        } else {
            true
        };
        if !retired_ready {
            return Ok(false);
        }
        if let (Some(diff_relid), Some(diff_name)) =
            (build.diff_relid, build.diff_table_name.as_deref())
        {
            let change_schema = crate::config::pg_trickle_change_buffer_schema();
            let diff_tag = format!(
                "pg_trickle:diff:{}:{}:{}",
                build.build_id,
                build.generation,
                diff_relid.to_u32()
            );
            match verify_and_drop_private_relation_tagged(
                &change_schema,
                diff_name,
                diff_relid,
                false,
                Some(&diff_tag),
            ) {
                Ok(DropPrivateResult::DeferredHoldersActive) => return Ok(false),
                Ok(DropPrivateResult::Dropped | DropPrivateResult::AlreadyGone) => {}
                Err(e) => {
                    pgrx::warning!(
                        "pg_trickle: deferring diff relation cleanup for build {}: {}",
                        build.build_id,
                        e
                    );
                    return Ok(false);
                }
            }
        }
        return transition_shadow_build_state(
            build.build_id,
            build.generation,
            ShadowBuildState::RetiredPendingDrop,
            ShadowBuildState::Completed,
            None,
            None,
        );
    }

    cleanup_pre_cutover_build(&build, "SHADOW_WORKER_CRASHED")
}

/// Reap abandoned or post-cutover-pending-drop shadow builds using the session
/// advisory liveness lock so concurrent reapers never race against a live worker
/// or each other.
pub(crate) fn reap_abandoned_shadow_builds() -> Result<usize, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(0);
    }

    let candidate_ids: Vec<i64> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT build_id
               FROM pgtrickle.pgt_shadow_builds
              WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED')
              ORDER BY build_id",
            None,
            &[],
        )?;
        let mut ids = Vec::new();
        for row in rows {
            if let Some(id) = row.get::<i64>(1)? {
                ids.push(id);
            }
        }
        Ok(ids)
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

    let mut reaped = 0usize;
    for build_id in candidate_ids {
        let Some(owner_lock_key) = Spi::get_one_with_args::<i64>(
            "SELECT owner_lock_key FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
            &[build_id.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        else {
            continue;
        };

        if !try_lock_shadow_build_reaper(owner_lock_key)? {
            // Worker is genuinely live and holds the session advisory lock.
            continue;
        }

        if reap_single_shadow_build_in_subtxn(build_id) {
            reaped += 1;
        }
    }
    Ok(reaped)
}

fn signal_backend_cancel(pid: Option<i32>) {
    if let Some(pid) = pid.filter(|&p| p > 0) {
        let _ = Spi::get_one_with_args::<bool>(
            "SELECT CASE WHEN $1 <> pg_catalog.pg_backend_pid()
                         THEN pg_catalog.pg_cancel_backend($1)
                         ELSE FALSE END",
            &[pid.into()],
        );
    }
}

/// CAS-safe cancellation of an active pre-cutover shadow build for `pgt_id`.
///
/// Returns `false` when no active pre-cutover build exists or when Phase 4 has
/// already committed `RETIRED_PENDING_DROP`.
pub(crate) fn cancel_shadow_refresh_for_st(pgt_id: i64) -> Result<bool, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(false);
    }

    let Some(build) = get_active_shadow_build_for_st(pgt_id)? else {
        return Ok(false);
    };

    if build.state == ShadowBuildState::RetiredPendingDrop || build.state.is_terminal() {
        return Ok(false);
    }

    if build.state != ShadowBuildState::Aborting
        && !transition_shadow_build_state(
            build.build_id,
            build.generation,
            build.state,
            ShadowBuildState::Aborting,
            Some("SHADOW_CANCELLED"),
            Some("Cancelled by cancel_shadow_refresh()"),
        )?
    {
        return Ok(false);
    }

    signal_backend_cancel(build.helper_pid);
    signal_backend_cancel(build.worker_pid);

    if try_lock_shadow_build_reaper(build.owner_lock_key)? {
        let latest = get_active_shadow_build_for_st(pgt_id)?;
        if let Some(latest_build) = latest
            && latest_build.build_id == build.build_id
            && latest_build.state == ShadowBuildState::Aborting
        {
            cleanup_pre_cutover_build(&latest_build, "SHADOW_CANCELLED")?;
        }
    }

    Ok(true)
}

/// Abort a single stream table's active pre-cutover shadow build when lifecycle
/// operations (`drop_stream_table`, `alter_stream_table_query`) require it.
pub(crate) fn abort_pre_cutover_shadow_build_for_st(
    pgt_id: i64,
    reason_code: &str,
    reason_detail: &str,
) -> Result<bool, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(false);
    }
    let Some(build) = get_active_shadow_build_for_st(pgt_id)? else {
        return Ok(false);
    };
    if build.state == ShadowBuildState::RetiredPendingDrop || build.state.is_terminal() {
        return Ok(false);
    }
    if build.state != ShadowBuildState::Aborting {
        let _ = transition_shadow_build_state(
            build.build_id,
            build.generation,
            build.state,
            ShadowBuildState::Aborting,
            Some(reason_code),
            Some(reason_detail),
        )?;
    }
    signal_backend_cancel(build.helper_pid);
    signal_backend_cancel(build.worker_pid);
    if try_lock_shadow_build_reaper(build.owner_lock_key)? {
        cleanup_pre_cutover_build(&build, reason_code)?;
    }
    Ok(true)
}

/// Signal cancellation of all pre-cutover shadow builds before quiesce drain.
pub(crate) fn cancel_all_pre_cutover_shadow_builds_for_quiesce() -> Result<usize, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(0);
    }
    let rows: Vec<ShadowBuildRow> = Spi::connect(|client| {
        let sql = format!(
            "SELECT {SHADOW_BUILD_SELECT_COLS}
               FROM pgtrickle.pgt_shadow_builds
              WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED', 'RETIRED_PENDING_DROP')
              ORDER BY build_id"
        );
        let rs = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut out = Vec::new();
        for row in rs {
            out.push(read_shadow_build_row(&row)?);
        }
        Ok(out)
    })?;

    let mut cancelled = 0usize;
    for build in rows {
        if build.state != ShadowBuildState::Aborting {
            let _ = transition_shadow_build_state(
                build.build_id,
                build.generation,
                build.state,
                ShadowBuildState::Aborting,
                Some("SHADOW_QUIESCED"),
                Some("Cancelled by quiesce()"),
            )?;
        }
        signal_backend_cancel(build.helper_pid);
        signal_backend_cancel(build.worker_pid);
        if try_lock_shadow_build_reaper(build.owner_lock_key)? {
            cleanup_pre_cutover_build(&build, "SHADOW_QUIESCED")?;
        }
        cancelled += 1;
    }
    Ok(cancelled)
}

/// Abort/reap any lingering shadow builds when adopting capture ownership in
/// `recover_capture_instance()`.
pub(crate) fn abort_all_shadow_builds_for_capture_recovery() -> Result<usize, PgTrickleError> {
    if !shadow_builds_table_exists()? {
        return Ok(0);
    }
    let count = cancel_all_pre_cutover_shadow_builds_for_quiesce()?;
    let _ = reap_abandoned_shadow_builds()?;
    Spi::run(
        "UPDATE pgtrickle.pgt_stream_tables
            SET in_shadow_build = FALSE,
                shadow_table_name = NULL,
                updated_at = now()
          WHERE in_shadow_build OR shadow_table_name IS NOT NULL",
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shadow_build_owner_lock_key_preserves_namespace_separation() {
        let k1 = shadow_build_owner_lock_key(1);
        let k2 = shadow_build_owner_lock_key(2);
        assert_ne!(k1, k2);
        assert_eq!(k1 >> 48, 0x5342);
        assert!(k1 > i64::from(u32::MAX));
    }

    #[test]
    fn test_shadow_build_state_machine_cas_transitions() {
        use ShadowBuildState::*;

        let valid = [
            (Preparing, SnapshotFencing),
            (Preparing, Aborting),
            (SnapshotFencing, Building),
            (SnapshotFencing, Aborting),
            (Building, Indexing),
            (Building, Aborting),
            (Indexing, CatchingUp),
            (Indexing, Aborting),
            (CatchingUp, CatchingUp),
            (CatchingUp, StagingDiff),
            (CatchingUp, Cutover),
            (CatchingUp, Aborting),
            (StagingDiff, Cutover),
            (StagingDiff, Aborting),
            (Cutover, RetiredPendingDrop),
            (Cutover, Aborting),
            (RetiredPendingDrop, Completed),
            (Aborting, Aborted),
            (Aborting, Failed),
        ];

        for (from, to) in valid {
            assert!(
                from.can_transition_to(to),
                "{from:?} -> {to:?} should be valid"
            );
        }

        let invalid = [
            (Preparing, Building),
            (Preparing, Completed),
            (SnapshotFencing, CatchingUp),
            (Building, Cutover),
            (RetiredPendingDrop, Aborting),
            (RetiredPendingDrop, Aborted),
            (Completed, Aborting),
            (Aborted, Preparing),
            (Failed, Preparing),
            (Aborting, Completed),
        ];

        for (from, to) in invalid {
            assert!(
                !from.can_transition_to(to),
                "{from:?} -> {to:?} must be rejected"
            );
        }
    }

    #[test]
    fn test_retention_pin_min_lsn_protects_null_frontier_consumer() {
        // Active shadow build with F_0 = 0/200 while st.frontier IS NULL and
        // sibling consumer already advanced to 0/500 -> safe GC is 0/200!
        let pins = vec![ActiveShadowPin {
            build_id: 1,
            state: ShadowBuildState::Building,
            pin_lsn: Some("0/200".into()),
        }];
        let safe = compute_effective_gc_lsn(&[None, Some("0/500")], &pins, false);
        assert_eq!(safe.as_deref(), Some("0/200"));
    }

    #[test]
    fn test_retention_pin_blocks_gc_during_snapshot_fencing_or_null_pin() {
        let fencing = vec![ActiveShadowPin {
            build_id: 1,
            state: ShadowBuildState::SnapshotFencing,
            pin_lsn: None,
        }];
        assert_eq!(
            compute_effective_gc_lsn(&[Some("0/500")], &fencing, false),
            None
        );

        let missing_pin = vec![ActiveShadowPin {
            build_id: 2,
            state: ShadowBuildState::Building,
            pin_lsn: None,
        }];
        assert_eq!(
            compute_effective_gc_lsn(&[Some("0/500")], &missing_pin, false),
            None
        );

        // Consumer initialized at baseline 0/0 has not yet consumed > 0/0 rows,
        // so sibling LSN 0/500 must NOT pull the minimum above 0/0.
        assert_eq!(
            compute_effective_gc_lsn(&[Some("0/500"), Some("0/0")], &[], false),
            None
        );
        assert_eq!(
            compute_effective_gc_lsn(&[Some("0/500"), Some("0/0")], &[], true),
            None
        );
        let zero_pin = vec![ActiveShadowPin {
            build_id: 3,
            state: ShadowBuildState::Building,
            pin_lsn: Some("0/0".into()),
        }];
        assert_eq!(
            compute_effective_gc_lsn(&[Some("0/500")], &zero_pin, false),
            None
        );
    }

    #[test]
    fn test_retention_pin_min_across_multiple_concurrent_builds() {
        let pins = vec![
            ActiveShadowPin {
                build_id: 1,
                state: ShadowBuildState::CatchingUp,
                pin_lsn: Some("0/400".into()),
            },
            ActiveShadowPin {
                build_id: 2,
                state: ShadowBuildState::Building,
                pin_lsn: Some("0/150".into()),
            },
            // RetiredPendingDrop no longer pins CDC.
            ActiveShadowPin {
                build_id: 3,
                state: ShadowBuildState::RetiredPendingDrop,
                pin_lsn: Some("0/10".into()),
            },
        ];
        let safe = compute_effective_gc_lsn(&[Some("0/300")], &pins, false);
        assert_eq!(safe.as_deref(), Some("0/150"));
    }

    #[test]
    fn test_retention_pin_st_consumer_requires_all_initialized() {
        let pins = vec![ActiveShadowPin {
            build_id: 1,
            state: ShadowBuildState::CatchingUp,
            pin_lsn: Some("0/200".into()),
        }];
        assert_eq!(
            compute_effective_gc_lsn(&[None, Some("0/300")], &pins, true),
            None
        );
        assert_eq!(
            compute_effective_gc_lsn(&[Some("0/400"), Some("0/300")], &pins, true).as_deref(),
            Some("0/200")
        );
    }

    #[test]
    fn test_shadow_pin_blocks_compaction_only_pre_cutover() {
        assert!(!shadow_pin_blocks_compaction(&[]));
        assert!(!shadow_pin_blocks_compaction(&[ActiveShadowPin {
            build_id: 1,
            state: ShadowBuildState::RetiredPendingDrop,
            pin_lsn: None,
        }]));
        assert!(!shadow_pin_blocks_compaction(&[ActiveShadowPin {
            build_id: 2,
            state: ShadowBuildState::Completed,
            pin_lsn: None,
        }]));
        assert!(shadow_pin_blocks_compaction(&[ActiveShadowPin {
            build_id: 3,
            state: ShadowBuildState::Building,
            pin_lsn: Some("0/200".into()),
        }]));
        assert!(shadow_pin_blocks_compaction(&[ActiveShadowPin {
            build_id: 4,
            state: ShadowBuildState::SnapshotFencing,
            pin_lsn: None,
        }]));
    }
}
