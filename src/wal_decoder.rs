//! WAL-based Change Data Capture via logical replication.
//!
//! Provides an alternative CDC mechanism that uses PostgreSQL's built-in
//! logical decoding instead of row-level triggers. This eliminates the
//! synchronous write-side overhead (~2–15 μs per row) that triggers impose
//! on tracked source tables.
//!
//! # Architecture
//!
//! The WAL decoder uses a **polling** approach via SPI:
//! - Calls `pg_logical_slot_get_changes()` during the scheduler tick
//! - Decodes `pgoutput` protocol messages into typed buffer table rows
//! - Writes changes to the same `pgtrickle_changes.changes_<oid>` tables
//!   used by trigger-based CDC
//!
//! # Transition Lifecycle
//!
//! ```text
//! TRIGGER ──► TRANSITIONING ──► WAL
//!    ▲                           │
//!    └───────── (fallback) ──────┘
//! ```
//!
//! 1. **start**: Create publication + replication slot, set mode to TRANSITIONING
//! 2. **poll**: Both trigger and WAL decoder write to buffer (dedup at refresh)
//! 3. **complete**: Decoder caught up → drop trigger, set mode to WAL
//! 4. **fallback**: Timeout or error → drop slot/publication, revert to TRIGGER
//!
//! # Prerequisites
//!
//! - `wal_level = logical` in `postgresql.conf`
//! - Available replication slots (`max_replication_slots`)
//! - Source table has REPLICA IDENTITY DEFAULT (PK) or FULL
//! - `pg_trickle.cdc_mode` set to `'auto'` or `'wal'`

use pgrx::prelude::*;
use std::borrow::Cow;
use std::rc::Rc;

use crate::catalog::{CdcMode, StDependency};
use crate::cdc;
use crate::config;
use crate::error::PgTrickleError;
use crate::monitor;

fn wal_capture_unavailable() -> PgTrickleError {
    PgTrickleError::IntegrationError {
        code: "PGT_EXT_CDC_UNAVAILABLE",
        detail: "WAL-based CDC is unavailable for this PostgreSQL configuration; use trigger-based CDC or enable logical WAL decoding prerequisites".to_string(),
    }
}

/// WAL receipt is enabled in v0.103.0. Sources still fall back to trigger CDC
/// when logical decoding prerequisites or receipt replay fail.
pub(crate) fn wal_capture_is_disabled() -> bool {
    false
}

// ── Naming Conventions ─────────────────────────────────────────────────────

/// Replication slot name for a source table: `pgtrickle_<oid>`.
pub fn slot_name_for_source(source_oid: pg_sys::Oid) -> String {
    // CITUS-4: Use stable_name so slot names survive OID reassignment.
    let stable = crate::citus::stable_name_for_oid(source_oid)
        .unwrap_or_else(|_| source_oid.to_u32().to_string());
    format!("pgtrickle_{}", stable)
}

/// Publication name for a source table: `pgtrickle_cdc_<stable_name>`.
pub fn publication_name_for_source(source_oid: pg_sys::Oid) -> String {
    // CITUS-4: Use stable_name so publication names survive OID reassignment.
    let stable = crate::citus::stable_name_for_oid(source_oid)
        .unwrap_or_else(|_| source_oid.to_u32().to_string());
    format!("pgtrickle_cdc_{}", stable)
}

// ── Publication Management ─────────────────────────────────────────────────

/// Create a publication for a source table to enable logical decoding.
///
/// Publications tell `pgoutput` which tables to include in the change stream.
/// Each tracked source gets its own publication for independent lifecycle
/// management.
pub fn create_publication(source_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    if cdc::is_timescaledb_hypertable(source_oid)? {
        return Err(PgTrickleError::WalTransitionError(format!(
            "TimescaleDB hypertable OID {} is not eligible for WAL CDC publication creation",
            source_oid.to_u32()
        )));
    }
    let pub_name = publication_name_for_source(source_oid);

    // Get the fully-qualified source table name
    let source_table =
        Spi::get_one_with_args::<String>("SELECT $1::oid::regclass::text", &[source_oid.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::NotFound(format!(
                    "Table with OID {} not found",
                    source_oid.to_u32()
                ))
            })?;

    // Create publication if it doesn't already exist.
    // PostgreSQL doesn't have CREATE PUBLICATION IF NOT EXISTS, so check first.
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1)",
        &[pub_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if !exists {
        // PT3: For partitioned tables, use publish_via_partition_root = true
        // so child partition changes are published under the parent table's
        // identity, matching trigger-mode CDC behavior.
        let is_partitioned = Spi::get_one_with_args::<String>(
            "SELECT relkind::text FROM pg_catalog.pg_class WHERE oid = $1",
            &[source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .map(|rk| rk == "p")
        .unwrap_or(false);

        let with_clause = if is_partitioned {
            " WITH (publish_via_partition_root = true)"
        } else {
            ""
        };

        let sql = format!(
            "CREATE PUBLICATION {} FOR TABLE {}{}",
            quote_ident(&pub_name),
            source_table,
            with_clause,
        );
        Spi::run(&sql) // nosemgrep: rust.spi.run.dynamic-format — publication name is quote_ident()-escaped.
            .map_err(|e| {
                PgTrickleError::WalTransitionError(format!(
                    "Failed to create publication {}: {}",
                    pub_name, e
                ))
            })?;
    }

    Ok(())
}

/// Drop a publication for a source table.
///
/// Safe to call even if the publication doesn't exist (uses IF EXISTS).
pub fn drop_publication(source_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let pub_name = publication_name_for_source(source_oid);
    let sql = format!("DROP PUBLICATION IF EXISTS {}", quote_ident(&pub_name));
    Spi::run(&sql) // nosemgrep: rust.spi.run.dynamic-format — publication name is quote_ident()-escaped.
        .map_err(|e| {
            PgTrickleError::WalTransitionError(format!(
                "Failed to drop publication {}: {}",
                pub_name, e
            ))
        })?;
    Ok(())
}

/// Check if a publication needs to be rebuilt because its source table was
/// converted to partitioned after publication creation (SF-11).
///
/// When a regular table is converted to a partitioned table (via
/// `CREATE TABLE ... PARTITION OF` or dump/restore), the existing
/// publication lacks `publish_via_partition_root = true`.  WAL events from
/// child partitions arrive with child-partition names instead of the parent
/// table name, causing the WAL decoder's table-name filter to silently skip
/// all changes — the stream table freezes with no error.
///
/// This function detects that condition and rebuilds the publication with
/// the correct setting.
pub fn check_publication_health(source_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let pub_name = publication_name_for_source(source_oid);

    // Check if publication exists at all
    let pub_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
        &[pub_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if !pub_exists {
        return Ok(());
    }

    // Check current relkind — is the table now partitioned?
    let is_partitioned = Spi::get_one_with_args::<String>(
        "SELECT relkind::text FROM pg_class WHERE oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .map(|rk| rk == "p")
    .unwrap_or(false);

    if !is_partitioned {
        return Ok(());
    }

    // Table is partitioned — check if publication already has PVPR
    let has_pvpr = Spi::get_one_with_args::<bool>(
        "SELECT pubviaroot FROM pg_publication WHERE pubname = $1",
        &[pub_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if has_pvpr {
        return Ok(());
    }

    // Publication exists, table is partitioned, but PVPR is not set.
    // Rebuild the publication with the correct setting.
    info!(
        "pg_trickle: source OID {} is now partitioned but publication '{}' \
         lacks publish_via_partition_root — rebuilding publication",
        source_oid.to_u32(),
        pub_name
    );

    // Drop and recreate with PVPR
    drop_publication(source_oid)?;
    create_publication(source_oid)?;

    Ok(())
}

// ── Replication Slot Management ────────────────────────────────────────────

/// Create a logical replication slot for WAL decoding.
///
/// Uses the `pgoutput` output plugin (built into PostgreSQL) which provides
/// structured change data including column names and values.
///
/// The slot captures WAL from the moment of creation, ensuring no changes
/// are missed between slot creation and the first poll.
///
/// # Implementation Note
///
/// This uses the low-level C replication API (`ReplicationSlotCreate`,
/// `CreateInitDecodingContext`, etc.) instead of the SQL function
/// `pg_create_logical_replication_slot()`.
///
/// Both the SQL wrapper and `CreateInitDecodingContext` reject calls from
/// transactions that have an assigned XID (transaction ID).  With
/// `wal_level = logical`, even read-only SPI queries can trigger hint-bit
/// WAL writes that assign an XID.
///
/// **CRITICAL**: This function must be called in a transaction that has not
/// done ANY prior SPI queries or catalog reads.  The prerequisite checks
/// (wal_level, permissions, replica identity) must be done in a *separate,
/// earlier* transaction.  `CheckSlotPermissions` and
/// `CheckLogicalDecodingRequirements` are intentionally skipped here because
/// they access the catalog (which could assign an XID); instead the caller
/// must verify prerequisites before calling this function.
pub fn create_replication_slot_pristine(slot_name: &str) -> Result<String, PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    // COR-004 (v0.72.0): Guard against transactions that have already been
    // assigned a transaction ID.  `CreateInitDecodingContext` (called inside
    // `create_replication_slot_internal`) rejects XID-assigned transactions,
    // so we detect the condition early and return an actionable error instead
    // of letting PostgreSQL abort with an opaque internal message.
    //
    // SAFETY: `GetCurrentTransactionIdIfAny()` reads `MyProc->xid` without
    // any side effects.  It is safe to call at any point from a PostgreSQL
    // background worker or executor context.
    unsafe {
        let xid = pg_sys::GetCurrentTransactionIdIfAny();
        if xid != pg_sys::InvalidTransactionId {
            return Err(PgTrickleError::ReplicationSlotError(format!(
                "cannot create logical replication slot '{}': current transaction has \
                 an assigned XID ({}). create_replication_slot_pristine() must be called \
                 in a fresh transaction with no prior SPI queries or catalog reads. \
                 Separate prerequisite checks from slot creation.",
                slot_name, xid
            )));
        }
    }
    create_replication_slot_internal(slot_name)
}

/// Check if a replication slot already exists and return its confirmed_flush_lsn.
///
/// Returns `Some(lsn)` if the slot exists, `None` if it doesn't.
/// This function does SPI reads and must NOT be called in the same
/// transaction as `create_replication_slot_pristine`.
pub fn get_existing_slot_lsn(slot_name: &str) -> Result<Option<String>, PgTrickleError> {
    // Filter by database = current_database() so that identically-named slots
    // belonging to other databases (e.g. parallel test databases in the same
    // PostgreSQL instance) are not mistakenly reused.  pg_logical_slot_get_changes
    // errors if called for a slot that belongs to a different database.
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots \
         WHERE slot_name = $1 AND database = current_database())",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if !exists {
        return Ok(None);
    }

    let lsn = Spi::get_one_with_args::<String>(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
         WHERE slot_name = $1 AND database = current_database()",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or_else(|| "0/0".to_string());

    Ok(Some(lsn))
}

/// Create a logical replication slot via the PostgreSQL C API.
///
/// Replicates the logic of `pg_create_logical_replication_slot()` from
/// `replicationfuncs.c` but skips the `XactHasPerformedWrites()` guard
/// AND the catalog-touching permission/requirement checks.  Those checks
/// must be done by the caller in a prior transaction.
///
/// **CRITICAL**: Must run in a pristine transaction with NO prior SPI
/// calls or catalog access, otherwise `CreateInitDecodingContext` will
/// fail because the transaction has an assigned XID.
fn create_replication_slot_internal(slot_name: &str) -> Result<String, PgTrickleError> {
    use std::ffi::CString;

    let c_slot_name = CString::new(slot_name)
        .map_err(|e| PgTrickleError::ReplicationSlotError(format!("Invalid slot name: {}", e)))?;
    // STAB-5: Use compile-time CStr literal — no NUL bytes possible, no runtime allocation.
    let c_plugin = c"test_decoding";

    // SAFETY: Calling PostgreSQL C API functions for replication slot management.
    // These are the same functions called by pg_create_logical_replication_slot(),
    // minus the XactHasPerformedWrites guard and minus CheckSlotPermissions /
    // CheckLogicalDecodingRequirements (which do catalog reads that would assign
    // an XID).  The caller guarantees prerequisites were checked in a prior
    // transaction.
    //
    // Sequence: ReplicationSlotCreate (ephemeral) → CreateInitDecodingContext →
    // DecodingContextFindStartpoint → persist → release.
    unsafe {
        // Create as ephemeral first — if anything fails, PG cleans up automatically.
        pg_sys::ReplicationSlotCreate(
            c_slot_name.as_ptr(),
            true, // db_specific
            pg_sys::ReplicationSlotPersistency::RS_EPHEMERAL,
            false, // two_phase
            false, // failover
            false, // synced
        );

        // Set up the XLogReaderRoutine with the standard local WAL readers.
        // We use thin wrappers because Rust edition 2024 does not implicitly
        // coerce function items across ABI boundaries.
        unsafe extern "C-unwind" fn page_read_wrapper(
            state: *mut pg_sys::XLogReaderState,
            target: pg_sys::XLogRecPtr,
            req_len: std::ffi::c_int,
            target_rec: pg_sys::XLogRecPtr,
            cur_page: *mut std::ffi::c_char,
        ) -> std::ffi::c_int {
            // SAFETY: Delegating to the PG-provided read_local_xlog_page with
            // the same arguments the caller passed.
            unsafe { pg_sys::read_local_xlog_page(state, target, req_len, target_rec, cur_page) }
        }
        unsafe extern "C-unwind" fn segment_open_wrapper(
            state: *mut pg_sys::XLogReaderState,
            next_seg_no: pg_sys::XLogSegNo,
            tli_p: *mut pg_sys::TimeLineID,
        ) {
            // SAFETY: Delegating to the PG-provided wal_segment_open.
            unsafe { pg_sys::wal_segment_open(state, next_seg_no, tli_p) }
        }
        unsafe extern "C-unwind" fn segment_close_wrapper(state: *mut pg_sys::XLogReaderState) {
            // SAFETY: Delegating to the PG-provided wal_segment_close.
            unsafe { pg_sys::wal_segment_close(state) }
        }
        let mut xl_routine = pg_sys::XLogReaderRoutine {
            page_read: Some(page_read_wrapper),
            segment_open: Some(segment_open_wrapper),
            segment_close: Some(segment_close_wrapper),
        };

        // Create the initial decoding context — this finds the starting LSN
        let ctx = pg_sys::CreateInitDecodingContext(
            c_plugin.as_ptr(),
            std::ptr::null_mut(), // output_plugin_options (NIL)
            false,                // need_full_snapshot
            pg_sys::InvalidXLogRecPtr as u64,
            &mut xl_routine,
            None, // prepare_write
            None, // do_write
            None, // update_progress
        );

        // Build the initial snapshot and find the start point
        pg_sys::DecodingContextFindStartpoint(ctx);

        // Read the confirmed_flush LSN before releasing
        let confirmed_flush = (*pg_sys::MyReplicationSlot).data.confirmed_flush;

        // Clean up the decoding context
        pg_sys::FreeDecodingContext(ctx);

        // Persist the slot (it was created as ephemeral)
        pg_sys::ReplicationSlotMarkDirty();
        pg_sys::ReplicationSlotSave();
        pg_sys::ReplicationSlotPersist();

        // Release the slot
        pg_sys::ReplicationSlotRelease();

        // Format LSN as "X/Y"
        let lsn_str = format!(
            "{:X}/{:X}",
            (confirmed_flush >> 32) as u32,
            confirmed_flush as u32
        );

        Ok(lsn_str)
    }
}

/// Drop a logical replication slot.
///
/// Safe to call even if the slot doesn't exist (checks first).
pub fn drop_replication_slot(slot_name: &str) -> Result<(), PgTrickleError> {
    // Filter by database = current_database() to avoid accidentally dropping a
    // slot that belongs to a different database but shares the same name.
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots \
         WHERE slot_name = $1 AND database = current_database())",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if exists {
        Spi::run_with_args("SELECT pg_drop_replication_slot($1)", &[slot_name.into()]).map_err(
            |e| {
                PgTrickleError::ReplicationSlotError(format!(
                    "Failed to drop replication slot '{}': {}",
                    slot_name, e
                ))
            },
        )?;
    }

    Ok(())
}

const CAPTURE_OWNER_PROBE_SKIP_LOCKED_SQL: &str =
    "SELECT (SELECT instance_id::text FROM pgtrickle.pgt_capture_instance
     WHERE singleton AND state='ACTIVE'
       AND database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
       AND system_identifier=(SELECT system_identifier::text FROM pg_control_system())
     FOR SHARE SKIP LOCKED)";

const CAPTURE_OWNER_PROBE_BLOCKING_SQL: &str =
    "SELECT (SELECT instance_id::text FROM pgtrickle.pgt_capture_instance
     WHERE singleton AND state='ACTIVE'
       AND database_oid=(SELECT oid FROM pg_database WHERE datname=current_database())
       AND system_identifier=(SELECT system_identifier::text FROM pg_control_system())
     FOR SHARE)";

fn capture_owner_probe_sql(skip_locked: bool) -> &'static str {
    if skip_locked {
        CAPTURE_OWNER_PROBE_SKIP_LOCKED_SQL
    } else {
        CAPTURE_OWNER_PROBE_BLOCKING_SQL
    }
}

fn locked_capture_owner(skip_locked: bool) -> Result<Option<String>, PgTrickleError> {
    Spi::get_one::<String>(capture_owner_probe_sql(skip_locked))
        .map_err(|e| PgTrickleError::SpiError(format!("WAL retirement capture ownership: {e}")))
}

/// Enqueue in the same transaction that removes or downgrades its consumers.
pub fn retire_replication_slot(
    source_oid: pg_sys::Oid,
    slot_name: &str,
) -> Result<(), PgTrickleError> {
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true);
    if !exists {
        return Ok(());
    }
    reserve_slot_cleanup(source_oid, slot_name)
}

// Also records a committed cleanup obligation before nontransactional creation.
fn reserve_slot_cleanup(source_oid: pg_sys::Oid, slot_name: &str) -> Result<(), PgTrickleError> {
    reserve_slot_cleanup_with_lock(source_oid, slot_name, false).map(|_| ())
}

fn try_reserve_slot_cleanup(
    source_oid: pg_sys::Oid,
    slot_name: &str,
) -> Result<bool, PgTrickleError> {
    reserve_slot_cleanup_with_lock(source_oid, slot_name, true)
}

fn reserve_slot_cleanup_with_lock(
    source_oid: pg_sys::Oid,
    slot_name: &str,
    skip_locked: bool,
) -> Result<bool, PgTrickleError> {
    assert_valid_identifier(slot_name, "retiring replication slot")?;
    let slot = Spi::get_one_with_args::<bool>(
        "SELECT (SELECT coalesce(plugin='test_decoding' AND database=current_database(),false)
         FROM pg_replication_slots WHERE slot_name=$1)",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("retire slot '{slot_name}': {e}")))?;
    match slot {
        None => {}
        Some(false) => {
            return Err(PgTrickleError::ReplicationSlotError(format!(
                "refusing to retire slot '{slot_name}': plugin or database does not match"
            )));
        }
        Some(true) => {}
    }
    let Some(owner) = locked_capture_owner(skip_locked)? else {
        if skip_locked {
            return Ok(false);
        }
        return Err(PgTrickleError::ReplicationSlotError(format!(
            "slot '{slot_name}' retirement requires active capture ownership"
        )));
    };
    let local = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_change_tracking
                       WHERE source_relid=$1 AND source_placement='local')
             OR EXISTS(SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements
                       WHERE source_relid=$1 AND slot_name=$2 AND capture_instance_id=$3)",
        &[source_oid.into(), slot_name.into(), owner.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !local {
        return Err(PgTrickleError::ReplicationSlotError(format!(
            "slot '{slot_name}' retirement requires a tracked local source (OID {})",
            source_oid.to_u32()
        )));
    }
    let reserved = Spi::get_one_with_args::<bool>(
        "WITH reserved AS (
         INSERT INTO pgtrickle.pgt_wal_slot_retirements AS pending(slot_name,source_relid,capture_instance_id)
         VALUES($1,$2,$3) ON CONFLICT(slot_name) DO UPDATE SET queued_at=now()
         WHERE pending.source_relid=EXCLUDED.source_relid
           AND pending.capture_instance_id=EXCLUDED.capture_instance_id
         RETURNING 1) SELECT EXISTS(SELECT 1 FROM reserved)",
        &[slot_name.into(), source_oid.into(), owner.as_str().into()],
    ).map_err(|e| PgTrickleError::SpiError(format!("queue retirement of slot '{slot_name}': {e}; upgrade the extension catalog if needed")))?
    .unwrap_or(false);
    if !reserved {
        return Err(PgTrickleError::ReplicationSlotError(format!(
            "slot '{slot_name}' has a pending reservation for another source or capture owner; retire that slot before retrying"
        )));
    }
    Ok(true)
}

/// Phase 0 only: the scheduler session lock excludes local creation/adoption.
pub fn drain_retired_replication_slots() -> Result<(), PgTrickleError> {
    use crate::receipt::{RetiredSlotAction, RetiredSlotState};
    let has_pending =
        Spi::get_one::<bool>("SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements)")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
    if !has_pending {
        return Ok(());
    }
    let Some(owner) = locked_capture_owner(true)? else {
        return Ok(());
    };
    let pending = Spi::connect(|client| {
        let rows = client.select(
            "SELECT source_relid,slot_name FROM pgtrickle.pgt_wal_slot_retirements ORDER BY source_relid,slot_name",
            None,&[],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut pending = Vec::new();
        for row in rows {
            let source_oid = row
                .get::<pg_sys::Oid>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("retirement source OID is NULL".into())
                })?;
            let slot_name = row
                .get::<String>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("retirement slot name is NULL".into())
                })?;
            pending.push((source_oid, slot_name));
        }
        Ok::<_, PgTrickleError>(pending)
    })?;
    for (source_oid, slot_name) in pending {
        let locked = Spi::get_one_with_args::<bool>(
            "SELECT pg_try_advisory_xact_lock($1)",
            &[i64::from(source_oid.to_u32()).into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);
        if !locked {
            continue;
        }
        let queued_owner = Spi::get_one_with_args::<String>(
            "SELECT (SELECT capture_instance_id::text FROM pgtrickle.pgt_wal_slot_retirements
             WHERE slot_name=$1 AND source_relid=$2 FOR UPDATE)",
            &[slot_name.as_str().into(), source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let Some(queued_owner) = queued_owner else {
            continue;
        };
        let mut active_reference = false;
        for dep in StDependency::get_all()? {
            if matches!(dep.cdc_mode, CdcMode::Wal | CdcMode::Transitioning) {
                // A dropped source cannot resolve a legacy NULL slot name.
                if dep.slot_name.is_none() && dep.source_relid == source_oid {
                    active_reference = true;
                    break;
                }
                let expected = dep.slot_name.clone().unwrap_or_else(|| {
                    dep.source_stable_name
                        .as_ref()
                        .map(|stable| format!("pgtrickle_{stable}"))
                        .unwrap_or_else(|| slot_name_for_source(dep.source_relid))
                });
                if expected == slot_name {
                    active_reference = true;
                    break;
                }
            }
        }
        let slot = Spi::get_one_with_args::<bool>(
            "SELECT (SELECT coalesce(plugin='test_decoding' AND database=current_database(),false)
             FROM pg_replication_slots WHERE slot_name=$1)",
            &[slot_name.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let state = match slot {
            None => RetiredSlotState::Absent,
            Some(true) => RetiredSlotState::Owned,
            Some(false) => RetiredSlotState::Mismatch,
        };
        match crate::receipt::retired_slot_action(queued_owner == owner, active_reference, state) {
            RetiredSlotAction::Keep => {
                test_wal_receipt_barrier(source_oid, "slot_retirement_kept", Some(&slot_name))?;
                continue;
            }
            RetiredSlotAction::Drop => {
                test_wal_receipt_barrier(source_oid, "before_slot_retirement", Some(&slot_name))?;
                drop_replication_slot(&slot_name)?;
                test_wal_receipt_barrier(source_oid, "after_slot_retirement", Some(&slot_name))?;
            }
            RetiredSlotAction::Forget => {}
        }
        Spi::run_with_args(
            "DELETE FROM pgtrickle.pgt_wal_slot_retirements WHERE slot_name=$1",
            &[slot_name.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    Ok(())
}

/// Get the confirmed flush LSN for a replication slot.
///
/// Returns the LSN up to which the slot consumer has confirmed processing.
/// Returns `None` if the slot doesn't exist.
pub fn get_slot_confirmed_lsn(slot_name: &str) -> Result<Option<String>, PgTrickleError> {
    Spi::get_one_with_args::<String>(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
         WHERE slot_name = $1 AND database = current_database()",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

/// Get the lag in bytes between a slot's confirmed LSN and the current WAL position.
///
/// A high lag indicates the decoder is falling behind.
pub fn get_slot_lag_bytes(slot_name: &str) -> Result<i64, PgTrickleError> {
    Spi::get_one_with_args::<i64>(
        "SELECT (pg_current_wal_lsn() - confirmed_flush_lsn)::bigint \
         FROM pg_replication_slots \
         WHERE slot_name = $1 AND database = current_database()",
        &[slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|v| v.unwrap_or(0))
}

/// A12 (v0.36.0): Check whether WAL slot lag backpressure should pause CDC writes.
///
/// When `pg_trickle.enforce_backpressure = true` and the slot lag for `slot_name`
/// exceeds `slot_lag_critical_threshold_mb`, returns `true` to indicate that CDC
/// trigger writes should be suppressed (no-op).
///
/// Backpressure is released (returns `false`) when the lag drops below 50% of
/// the critical threshold.
///
/// When `enforce_backpressure = false` (default), always returns `false`.
pub fn is_backpressure_active(slot_name: &str) -> bool {
    if !crate::config::pg_trickle_enforce_backpressure() {
        return false;
    }
    let critical_bytes = crate::config::pg_trickle_slot_lag_critical_threshold_bytes();
    let lag_bytes = match get_slot_lag_bytes(slot_name) {
        Ok(b) => b,
        Err(_) => return false, // On error, don't suppress writes
    };
    // Backpressure active when: lag >= critical threshold
    // Backpressure released when: lag < 50% of critical threshold
    // Hysteresis prevents rapid on/off oscillation
    if lag_bytes >= critical_bytes {
        pgrx::warning!(
            "pg_trickle: WAL slot '{}' lag {}MB >= critical threshold {}MB, \
             enabling backpressure (CDC writes suppressed)",
            slot_name,
            lag_bytes / (1024 * 1024),
            critical_bytes / (1024 * 1024),
        );
        return true;
    }
    // Below the lower hysteresis threshold: backpressure off
    false
}

/// A44-3 (v0.43.0): Maximum number of changes to process per poll cycle.
///
/// Previously hardcoded at 10 000. Now controlled by
/// `pg_trickle.wal_max_changes_per_poll` GUC. Kept as fallback for tests.
#[cfg(test)]
const MAX_CHANGES_PER_POLL: i64 = 10_000;

/// Number of consecutive WAL poll errors before automatically falling back
/// to trigger-based CDC. Prevents a permanently broken WAL decoder from
/// blocking change capture indefinitely.
///
/// Set to 20 (≈ 20 seconds at a 1 s scheduler interval) so that transient
/// slot contention under CI load does not trigger an irreversible fallback.
/// The fallback should only fire for a genuinely broken slot that fails
/// reliably across many ticks — not for the brief spike that can occur
/// right after slot creation or on a loaded test machine.
const MAX_CONSECUTIVE_WAL_ERRORS: u32 = 20;

/// Poll WAL changes from a replication slot into the durable receipt table.
///
/// Uses `pg_logical_slot_peek_changes()` with the `test_decoding` plugin to
/// retrieve decoded WAL changes without acknowledging the slot. Complete
/// transactions are persisted before replay, except source-free receipt
/// bookkeeping that would recursively capture its own durable payloads.
///
/// The `test_decoding` output format provides structured text output that
/// we parse to extract action type, column values, and LSN information.
/// Since `test_decoding` decodes ALL tables (not just the source), we
/// filter by matching the qualified table name in each row.
///
/// **Schema-change detection**: When the decoded column set doesn't match
/// our expected columns, this function returns `Err(WalTransitionError)`
/// so the caller can abort the WAL transition and fall back to triggers.
///
/// Returns the number of source changes received and last represented COMMIT LSN.
pub fn poll_wal_changes(
    source_oid: pg_sys::Oid,
    slot_name: &str,
    source_table_name: &str,
    _change_schema: &str,
    _pk_columns: &[String],
    columns: &[(String, String)],
) -> Result<(i64, Option<String>), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    let oid_u32 = source_oid.to_u32();

    // Peek changes without advancing the logical slot. Receipt persistence and
    // slot acknowledgement intentionally happen in separate transactions.
    // We use test_decoding which produces text output
    // in the format: "table schema.table: ACTION: col[type]:val ..."
    // A44-3: Read max changes per poll from GUC (default 10 000, previously hardcoded).
    // If a prior bounded peek persisted only an open transaction prefix, extend
    // this peek enough to get past that prefix and reach its COMMIT.
    let configured_limit = crate::config::pg_trickle_wal_max_changes_per_poll();
    // An outer aggregate would scan every receipt before evaluating CASE.
    // Only run the count subquery when the newest message is not a COMMIT.
    let pending_prefix_count = Spi::get_one_with_args::<i64>(
        "SELECT CASE WHEN (SELECT data NOT LIKE 'COMMIT %' \
                             FROM pgtrickle.pgt_wal_receipts \
                            WHERE source_relid = $1 AND slot_name = $2 AND status = 'RECEIVED' \
                            ORDER BY receipt_id DESC LIMIT 1) \
                     THEN (SELECT count(*) FROM pgtrickle.pgt_wal_receipts \
                            WHERE source_relid = $1 AND slot_name = $2 AND status = 'RECEIVED') \
                     ELSE 0 END",
        &[source_oid.into(), slot_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(0);
    let max_changes_per_poll = wal_poll_limit(configured_limit, pending_prefix_count);
    assert_valid_identifier(slot_name, "replication slot name")?;
    let poll_sql = format!(
        "SELECT lsn::text, xid::text, data, receipt_order \
         FROM pg_logical_slot_peek_changes(\
             '{slot_name}', NULL, {max_changes}\
         ) WITH ORDINALITY AS decoded(lsn, xid, data, receipt_order) \
         ORDER BY receipt_order",
        slot_name = slot_name,
        max_changes = max_changes_per_poll,
    );

    let mut count: i64 = 0;
    let mut last_lsn: Option<String> = None;
    // A receipt is the durability boundary for a source transaction.
    Spi::run("SET LOCAL synchronous_commit = 'on'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    // COR-5: Resolve canonical qualified names for WAL filter matching once per
    // poll cycle. This handles case-sensitive quoted identifiers, search-path-
    // sensitive names, and partition routing (child table arrives instead of root).
    let filter_names = resolve_wal_filter_names(source_oid, source_table_name)?;

    // Own the peek once. Release its SPI result before consuming any prefix.
    let raw = read_decoded_messages(&poll_sql, slot_name, &filter_names)?;
    if is_complete_internal_wal_batch(&raw) {
        // Receipt-table writes are part of the same slot; consume their
        // complete transactions directly so they cannot create receipt loops.
        let sql = format!(
            "SELECT lsn::text, xid::text, data \
               FROM pg_logical_slot_get_changes('{slot_name}', NULL, {max_changes})",
            slot_name = slot_name,
            max_changes = raw.len(),
        );
        if !verify_decoded_prefix(&sql, raw.iter())? {
            return Err(PgTrickleError::WalTransitionError(format!(
                "internal WAL transaction acknowledgement mismatch for source OID {}",
                oid_u32
            )));
        }
        // Clear receipt prefixes persisted before this source-free transaction was complete.
        let xids = raw
            .iter()
            .filter(|row| row.data.starts_with("BEGIN "))
            .filter_map(|row| row.source_xid.as_deref());
        acknowledge_source_free_receipts(source_oid, slot_name, xids)?;
        return Ok((0, None));
    }

    let source_free = source_free_prefix_len(&raw)?;
    let consumable = if source_free > 0 {
        source_free
    } else {
        acknowledged_replay_len(source_oid, &raw)?
    };
    if consumable > 0 {
        let max_changes = crate::receipt::receipt_ack_row_limit(consumable).ok_or_else(|| {
            PgTrickleError::WalTransitionError(
                "WAL replay prefix exceeds PostgreSQL's row-count bound".into(),
            )
        })?;
        let sql = format!(
            "SELECT lsn::text, xid::text, data \
               FROM pg_logical_slot_get_changes('{slot_name}', NULL, {max_changes})",
            slot_name = slot_name,
        );
        if !verify_decoded_prefix(&sql, raw[..consumable].iter())? {
            return Err(PgTrickleError::WalTransitionError(format!(
                "WAL replay prefix acknowledgement mismatch for source OID {}",
                oid_u32
            )));
        }
        let xids = source_free_cleanup_xids(&raw[..consumable], source_free)?;
        acknowledge_source_free_receipts(source_oid, slot_name, xids)?;
        return Ok((0, None));
    }
    let mut ends = receipt_complete_transaction_ends(&raw)?;
    let complete_end = ends.last().copied().unwrap_or(0);
    if complete_end < raw.len() {
        ends.push(raw.len());
    }
    let mut start = 0;
    for end in ends {
        let transaction = &raw[start..end];
        let complete = end <= complete_end;
        let source_free = complete && is_source_free_transaction(transaction);
        if !source_free {
            for row in transaction {
                let data = &row.data;
                let source_change = row.source_change;
                if source_change && let Some(action) = parse_pgoutput_action(data) {
                    if action != 'T' {
                        let parsed = parse_pgoutput_columns(data);
                        if detect_schema_mismatch(&parsed, columns) {
                            return Err(PgTrickleError::WalTransitionError(format!(
                                "Schema change detected for source OID {} — \
                                 decoded columns don't match expected columns",
                                oid_u32
                            )));
                        }
                    }
                    count += 1;
                }

                // Preserve unrelated rows in mixed transactions for exact slot framing.
                let receipt_data = durable_receipt_data(
                    data,
                    source_change,
                    row.source_xid.as_deref(),
                    row.receipt_id,
                );
                store_wal_receipt(
                    source_oid,
                    slot_name,
                    &row.lsn,
                    row.source_xid.as_deref(),
                    &receipt_data,
                    source_change,
                )?;
            }
            last_lsn = transaction.last().map(|row| row.lsn.clone());
        }
        start = end;
    }

    if let Some(ref lsn) = last_lsn {
        update_receipt_watermark(source_oid, "receipt_high_water_lsn", lsn)?;
    }

    Ok((count, last_lsn))
}

fn is_complete_internal_wal_batch(messages: &[WalReceipt]) -> bool {
    if messages.is_empty() {
        return false;
    }

    let mut index = 0;
    while index < messages.len() {
        let xid = messages[index].source_xid.as_deref();
        if !messages[index].data.starts_with("BEGIN ") {
            return false;
        }
        index += 1;

        while index < messages.len() && !messages[index].data.starts_with("COMMIT ") {
            let row = &messages[index];
            if row.source_xid.as_deref() != xid
                || !extract_table_name_from_test_decoding(&row.data).is_some_and(|name| {
                    name.starts_with("pgtrickle.") || name.starts_with("pgtrickle_changes.")
                })
            {
                return false;
            }
            index += 1;
        }

        if index == messages.len() || messages[index].source_xid.as_deref() != xid {
            return false;
        }
        index += 1;
    }

    true
}

/// Persist one WAL receipt before the logical slot is acknowledged.
fn store_wal_receipt(
    source_oid: pg_sys::Oid,
    slot_name: &str,
    lsn: &str,
    source_xid: Option<&str>,
    data: &str,
    source_change: bool,
) -> Result<(), PgTrickleError> {
    test_wal_receipt_barrier(source_oid, "before_receipt", Some(data))?;
    Spi::run_with_args(
        "INSERT INTO pgtrickle.pgt_wal_receipts \
             (source_relid, slot_name, lsn, source_xid, data, source_change) \
         VALUES ($1, $2, $3::pg_lsn, NULLIF($4, '')::xid, $5, $6) \
         ON CONFLICT (source_relid, lsn, data) DO NOTHING",
        &[
            source_oid.into(),
            slot_name.into(),
            lsn.into(),
            source_xid.unwrap_or_default().into(),
            data.into(),
            source_change.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("persist WAL receipt: {e}")))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WalReceipt {
    receipt_id: i64,
    slot_name: Rc<str>,
    lsn: String,
    source_xid: Option<String>,
    data: String,
    source_change: bool,
}

fn receipt_transaction_ends(receipts: &[WalReceipt]) -> Result<Vec<usize>, PgTrickleError> {
    use crate::receipt::FrameError;
    match crate::receipt::receipt_frame_ends(&BorrowedReceiptFrames(receipts)) {
        Ok(ends) => Ok(ends),
        Err(error) => {
            let index = match error {
                FrameError::Invalid(index) | FrameError::MalformedLsn(index) => index,
                FrameError::Incomplete => {
                    return Err(PgTrickleError::WalTransitionError(
                        "incomplete WAL receipt transaction".into(),
                    ));
                }
            };
            let receipt = receipts.get(index).ok_or_else(|| {
                PgTrickleError::InternalError(
                    "WAL framing returned an invalid receipt index".into(),
                )
            })?;
            if matches!(error, FrameError::MalformedLsn(_)) {
                return match lsn_position(&receipt.lsn) {
                    Err(error) => Err(error),
                    Ok(_) => Err(PgTrickleError::InternalError(
                        "WAL framing rejected a valid receipt LSN".into(),
                    )),
                };
            }
            Err(PgTrickleError::WalTransitionError(format!(
                "invalid transaction framing at WAL receipt {}",
                receipt.receipt_id
            )))
        }
    }
}

struct BorrowedReceiptFrames<'a>(&'a [WalReceipt]);

impl crate::receipt::ReceiptFrameSource for BorrowedReceiptFrames<'_> {
    fn message_count(&self) -> usize {
        self.0.len()
    }

    fn check_row(&self, index: usize) -> bool {
        let row = &self.0[index];
        row.source_xid.is_some()
            && row.slot_name == self.0[0].slot_name
            && (index == 0 || self.0[index - 1].receipt_id < row.receipt_id)
    }

    fn same_xid(&self, start: usize, index: usize) -> bool {
        self.0[start].source_xid == self.0[index].source_xid
    }

    fn marker(&self, index: usize) -> crate::receipt::FrameMarker {
        use crate::receipt::FrameMarker;
        let row = &self.0[index];
        let Some(xid) = row.source_xid.as_deref() else {
            return FrameMarker::Malformed;
        };
        if let Some(marker_xid) = row.data.strip_prefix("BEGIN ") {
            if marker_xid == xid {
                FrameMarker::Begin
            } else {
                FrameMarker::Malformed
            }
        } else if let Some(marker_xid) = row.data.strip_prefix("COMMIT ") {
            if marker_xid == xid {
                FrameMarker::Commit
            } else {
                FrameMarker::Malformed
            }
        } else {
            FrameMarker::Body
        }
    }

    fn position(&self, index: usize) -> Option<u64> {
        crate::version::lsn_to_u64(&self.0[index].lsn).ok()
    }
}

/// Return complete transaction boundaries, preserving a valid trailing partial prefix.
fn receipt_complete_transaction_ends(
    receipts: &[WalReceipt],
) -> Result<Vec<usize>, PgTrickleError> {
    let mut ends = Vec::new();
    let mut start = 0;
    let mut previous_commit = None;
    for (index, receipt) in receipts.iter().enumerate() {
        let invalid = || {
            PgTrickleError::WalTransitionError(format!(
                "invalid transaction framing at WAL receipt {}",
                receipt.receipt_id
            ))
        };
        let xid = receipt.source_xid.as_deref().ok_or_else(invalid)?;
        if receipt.slot_name != receipts[0].slot_name
            || (index > 0 && receipts[index - 1].receipt_id >= receipt.receipt_id)
        {
            return Err(invalid());
        }
        if index == start {
            if receipt.data != format!("BEGIN {xid}") {
                return Err(invalid());
            }
        } else if receipt.source_xid != receipts[start].source_xid {
            return Err(invalid());
        } else if receipt.data == format!("COMMIT {xid}") {
            let commit = lsn_position(&receipt.lsn)?;
            if previous_commit.is_some_and(|previous| previous >= commit) {
                return Err(invalid());
            }
            for row in &receipts[start..=index] {
                if lsn_position(&row.lsn)? > commit {
                    return Err(invalid());
                }
            }
            ends.push(index + 1);
            start = index + 1;
            previous_commit = Some(commit);
        } else if receipt.data.starts_with("BEGIN ") || receipt.data.starts_with("COMMIT ") {
            return Err(invalid());
        }
    }
    Ok(ends)
}

fn load_wal_receipts(
    source_oid: pg_sys::Oid,
    status: &str,
    limit: i32,
    first_id: i64,
) -> Result<Vec<WalReceipt>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(
                "WITH cutoff AS ( \
                     SELECT receipt_id FROM pgtrickle.pgt_wal_receipts \
                      WHERE source_relid = $1 AND status = $2 AND receipt_id >= $4 \
                      ORDER BY receipt_id LIMIT $3 \
                 ), boundary AS ( \
                     SELECT receipt_id FROM pgtrickle.pgt_wal_receipts \
                      WHERE source_relid = $1 AND status = $2 AND receipt_id >= $4 \
                        AND receipt_id >= \
                            (SELECT max(receipt_id) FROM cutoff) \
                        AND data LIKE 'COMMIT %' \
                      ORDER BY receipt_id LIMIT 1 \
                 ) \
                 SELECT receipt_id, slot_name, lsn::text, source_xid::text, data, source_change \
                   FROM pgtrickle.pgt_wal_receipts \
                  WHERE source_relid = $1 AND status = $2 AND receipt_id >= $4 \
                    AND receipt_id <= (SELECT receipt_id FROM boundary) \
                  ORDER BY receipt_id",
                None,
                &[
                    source_oid.into(),
                    status.into(),
                    limit.into(),
                    first_id.into(),
                ],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut receipts = Vec::new();
        for row in rows {
            receipts.push(WalReceipt {
                receipt_id: row
                    .get::<i64>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| {
                        PgTrickleError::InternalError("WAL receipt_id is NULL".into())
                    })?,
                slot_name: row
                    .get::<String>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| PgTrickleError::InternalError("WAL slot name is NULL".into()))?
                    .into(),
                lsn: row
                    .get::<String>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| {
                        PgTrickleError::InternalError("WAL receipt LSN is NULL".into())
                    })?,
                source_xid: row
                    .get::<String>(4)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                data: row
                    .get::<String>(5)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or_default(),
                source_change: row
                    .get::<bool>(6)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
            });
        }
        if receipts.is_empty() {
            let pending = client
                .select(
                    "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_wal_receipts \
                     WHERE source_relid = $1 AND status = $2)",
                    None,
                    &[source_oid.into(), status.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .first()
                .get::<bool>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(false);
            if pending && status == "RECEIVED" {
                // A bounded peek can leave a durable prefix until a later poll
                // extends it through COMMIT. Keep WAL capture active meanwhile.
                return Ok(receipts);
            }
            if pending {
                return Err(PgTrickleError::WalTransitionError(format!(
                    "incomplete {status} WAL receipt transaction for source OID {}",
                    source_oid.to_u32()
                )));
            }
        } else if !receipts
            .first()
            .is_some_and(|receipt| receipt.data.starts_with("BEGIN "))
            || !receipts
                .last()
                .is_some_and(|receipt| receipt.data.starts_with("COMMIT "))
        {
            return Err(PgTrickleError::WalTransitionError(format!(
                "invalid {status} WAL receipt transaction boundary for source OID {}",
                source_oid.to_u32()
            )));
        }
        Ok(receipts)
    })
}

fn wal_poll_limit(configured: i64, pending_prefix_count: i64) -> i32 {
    configured
        .max(1)
        .saturating_add(pending_prefix_count.max(0))
        .min(i32::MAX as i64) as i32
}

fn wal_ack_peek_limit(
    configured: i64,
    applied_receipt_count: usize,
) -> Result<i32, PgTrickleError> {
    let applied_limit = i32::try_from(applied_receipt_count).map_err(|_| {
        PgTrickleError::WalTransitionError(
            "applied WAL receipt prefix exceeds PostgreSQL's row limit".into(),
        )
    })?;
    Ok(configured
        .max(i64::from(applied_limit))
        .max(1)
        .min(i32::MAX as i64) as i32)
}

fn durable_receipt_data<'a>(
    data: &'a str,
    source_change: bool,
    source_xid: Option<&str>,
    receipt_order: i64,
) -> Cow<'a, str> {
    if source_change || data.starts_with("BEGIN ") || data.starts_with("COMMIT ") {
        Cow::Borrowed(data)
    } else {
        Cow::Owned(format!(
            "pgtrickle:non-source:{}:{receipt_order}",
            source_xid.unwrap_or_default()
        ))
    }
}

fn receipt_matches_decoded_message(
    receipt: &WalReceipt,
    lsn: &str,
    source_xid: Option<&str>,
    data: &str,
) -> bool {
    let must_match_data = receipt.source_change
        || receipt.data.starts_with("BEGIN ")
        || receipt.data.starts_with("COMMIT ");
    receipt.lsn == lsn
        && receipt.source_xid.as_deref() == source_xid
        && (!must_match_data || receipt.data == data)
}

fn read_decoded_messages(
    sql: &str,
    slot_name: &str,
    filter_names: &std::collections::HashSet<String>,
) -> Result<Vec<WalReceipt>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let slot_name: Rc<str> = slot_name.into();
        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            let data = row
                .get::<String>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            messages.push(WalReceipt {
                // WITH ORDINALITY supplies the one-based durable marker order.
                receipt_id: row
                    .get::<i64>(4)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| {
                        PgTrickleError::WalTransitionError("decoded WAL ordinal is NULL".into())
                    })?,
                slot_name: Rc::clone(&slot_name),
                lsn: row
                    .get::<String>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or_default(),
                source_xid: row
                    .get::<String>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?,
                source_change: extract_table_name_from_test_decoding(&data)
                    .is_some_and(|name| filter_names.contains(name)),
                data,
            });
        }
        Ok(messages)
    })
}

type DecodedFields = (String, Option<String>, String);

/// Compare even unrelated payloads verbatim here. Durable receipts may store
/// markers instead, so receipt_matches_decoded_message is too permissive.
fn decoded_prefix_matches<'a>(
    expected: impl Iterator<Item = &'a WalReceipt>,
    mut actual: impl Iterator<Item = Result<DecodedFields, PgTrickleError>>,
) -> Result<bool, PgTrickleError> {
    for message in expected {
        let Some((lsn, xid, data)) = actual.next().transpose()? else {
            return Ok(false);
        };
        if message.lsn != lsn || message.source_xid != xid || message.data != data {
            return Ok(false);
        }
    }
    // A consuming call can return more rows than requested to finish a transaction.
    Ok(actual.next().transpose()?.is_none())
}

fn verify_decoded_prefix<'a>(
    sql: &str,
    expected: impl Iterator<Item = &'a WalReceipt>,
) -> Result<bool, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        // SPI still owns its result. Only one converted row is live in Rust.
        let actual = rows.map(|row| {
            let spi_error = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());
            Ok((
                row.get::<String>(1).map_err(spi_error)?.unwrap_or_default(),
                row.get::<String>(2).map_err(spi_error)?,
                row.get::<String>(3).map_err(spi_error)?.unwrap_or_default(),
            ))
        });
        decoded_prefix_matches(expected, actual)
    })
}

fn is_source_free_transaction(rows: &[WalReceipt]) -> bool {
    rows.get(1..rows.len().saturating_sub(1))
        .is_some_and(|body| {
            body.iter().all(|row| {
                crate::receipt::may_skip_source_free_row(
                    row.source_change,
                    extract_table_name_from_test_decoding(&row.data)
                        .is_some_and(|name| !name.is_empty()),
                    matches!(parse_pgoutput_action(&row.data), Some('I' | 'U' | 'D')),
                )
            })
        })
}

fn source_free_prefix_len(receipts: &[WalReceipt]) -> Result<usize, PgTrickleError> {
    let mut prefix = 0;
    let mut start = 0;
    for end in receipt_complete_transaction_ends(receipts)? {
        if !is_source_free_transaction(&receipts[start..end]) {
            break;
        }
        prefix = end;
        start = end;
    }
    Ok(prefix)
}

// A crash can rewind a logical slot behind already committed acknowledgements.
// Prove the entire transaction before consuming it without a second buffer write.
fn acknowledged_replay_len(
    source_oid: pg_sys::Oid,
    raw: &[WalReceipt],
) -> Result<usize, PgTrickleError> {
    let Some(first) = raw.first() else {
        return Ok(0);
    };
    let Some(id) = Spi::get_one_with_args::<i64>(
        "SELECT max(receipt_id) FROM pgtrickle.pgt_wal_receipts \
         WHERE source_relid = $1 AND lsn = $2::pg_lsn AND data = $3 \
           AND slot_name = $4 AND status = 'ACKNOWLEDGED'",
        &[
            source_oid.into(),
            first.lsn.as_str().into(),
            first.data.as_str().into(),
            first.slot_name.as_ref().into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    else {
        return Ok(0);
    };
    let limit = crate::receipt::receipt_ack_row_limit(raw.len()).ok_or_else(|| {
        PgTrickleError::WalTransitionError("invalid WAL replay batch length".into())
    })?;
    let stored = load_wal_receipts(source_oid, "ACKNOWLEDGED", limit, id)?;
    let (consumed, represented, _) = represented_slot_prefix(raw, &stored, 0)?;
    if represented == 0 {
        return Err(PgTrickleError::WalTransitionError(
            "decoded transaction differs from its acknowledged WAL receipts".into(),
        ));
    }
    Ok(consumed)
}

fn same_receipt_transaction(raw: &[WalReceipt], applied: &[WalReceipt]) -> bool {
    raw.len() == applied.len()
        && raw.iter().zip(applied).all(|(message, receipt)| {
            message.slot_name == receipt.slot_name
                && message.source_change == receipt.source_change
                && receipt_matches_decoded_message(
                    receipt,
                    &message.lsn,
                    message.source_xid.as_deref(),
                    &message.data,
                )
        })
}

fn represented_slot_prefix(
    raw: &[WalReceipt],
    applied: &[WalReceipt],
    confirmed: u64,
) -> Result<(usize, usize, usize), PgTrickleError> {
    let applied_ends = receipt_transaction_ends(applied)?;
    let mut represented = 0;
    let mut next = 0;
    for &end in &applied_ends {
        if lsn_position(&applied[end - 1].lsn)? <= confirmed {
            represented = end;
            next += 1;
        } else {
            break;
        }
    }
    let already_confirmed = represented;
    let mut consumed = 0;
    let mut start = 0;
    for end in receipt_complete_transaction_ends(raw)? {
        let transaction = &raw[start..end];
        if let Some(&applied_end) = applied_ends.get(next)
            && same_receipt_transaction(transaction, &applied[represented..applied_end])
        {
            represented = applied_end;
            next += 1;
        } else if !is_source_free_transaction(transaction) {
            if next < applied_ends.len() {
                return Err(PgTrickleError::WalTransitionError(
                    "decoded transaction differs from the next applied WAL receipt".into(),
                ));
            }
            break;
        }
        consumed = end;
        start = end;
    }
    Ok((consumed, represented, already_confirmed))
}

fn set_receipts_status(
    source_oid: pg_sys::Oid,
    from_status: &str,
    to_status: &str,
    through_receipt_id: i64,
) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_wal_receipts \
            SET status = $2, \
                acknowledged_at = CASE WHEN $2 = 'ACKNOWLEDGED' THEN now() ELSE acknowledged_at END \
          WHERE source_relid = $1 AND status = $3 AND receipt_id <= $4",
        &[
            source_oid.into(),
            to_status.into(),
            from_status.into(),
            through_receipt_id.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("update WAL receipt status: {e}")))
}

// Only the leading source-free prefix has already been classified. A rewound
// slot can also replay source-bearing transactions interleaved with noise.
fn source_free_cleanup_xids(
    consumed: &[WalReceipt],
    source_free_prefix: usize,
) -> Result<impl Iterator<Item = &str>, PgTrickleError> {
    // Validate the entire consumed slice (including non-NULL XIDs) before
    // issuing the first UPDATE. Never include an open trailing transaction.
    let ends = receipt_transaction_ends(consumed)?;
    let mut start = 0;
    Ok(ends.into_iter().filter_map(move |end| {
        let transaction = &consumed[start..end];
        start = end;
        if end <= source_free_prefix || is_source_free_transaction(transaction) {
            transaction[0].source_xid.as_deref()
        } else {
            None
        }
    }))
}

const RECEIPT_XIDS_PER_UPDATE: usize = 512;

// The decoder supplies decimal xid::text values. Bind one bounded array
// literal as a parameter, without interpolating any values into the SQL.
fn receipt_xid_batches<'a>(
    mut xids: impl Iterator<Item = &'a str>,
) -> impl Iterator<Item = String> {
    std::iter::from_fn(move || {
        let first = xids.next()?;
        let mut batch = format!("{{{first}");
        for xid in xids.by_ref().take(RECEIPT_XIDS_PER_UPDATE - 1) {
            batch.push(',');
            batch.push_str(xid);
        }
        batch.push('}');
        Some(batch)
    })
}

fn acknowledge_source_free_receipts<'a>(
    source_oid: pg_sys::Oid,
    slot_name: &str,
    xids: impl Iterator<Item = &'a str>,
) -> Result<(), PgTrickleError> {
    for batch in receipt_xid_batches(xids) {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_wal_receipts \
                SET status = 'ACKNOWLEDGED', acknowledged_at = now() \
              WHERE source_relid = $1 AND slot_name = $2 AND source_xid = ANY($3::xid[]) \
                AND status = 'RECEIVED' AND NOT source_change",
            &[source_oid.into(), slot_name.into(), batch.as_str().into()],
        )
        .map_err(|e| {
            PgTrickleError::SpiError(format!("acknowledge source-free WAL receipts: {e}"))
        })?;
    }
    Ok(())
}

fn update_receipt_watermark(
    source_oid: pg_sys::Oid,
    column: &str,
    lsn: &str,
) -> Result<(), PgTrickleError> {
    if !matches!(
        column,
        "receipt_high_water_lsn" | "acknowledged_high_water_lsn"
    ) {
        return Err(PgTrickleError::InternalError(format!(
            "invalid WAL receipt watermark column '{column}'"
        )));
    }
    let sql = format!(
        "UPDATE pgtrickle.pgt_change_tracking SET {column} = $2::pg_lsn WHERE source_relid = $1"
    );
    Spi::run_with_args(&sql, &[source_oid.into(), lsn.into()])
        .map_err(|e| PgTrickleError::SpiError(format!("update WAL receipt watermark: {e}")))
}

fn update_acknowledged_watermark(source_oid: pg_sys::Oid, lsn: &str) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_change_tracking \
            SET acknowledged_high_water_lsn = $2::pg_lsn, last_consumed_lsn = $2::pg_lsn \
          WHERE source_relid = $1",
        &[source_oid.into(), lsn.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("update acknowledged WAL watermark: {e}")))?;
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_dependencies \
            SET decoder_confirmed_lsn = GREATEST(\
                COALESCE(decoder_confirmed_lsn, '0/0'::pg_lsn), $2::pg_lsn) \
          WHERE source_relid = $1 AND cdc_mode IN ('WAL', 'TRANSITIONING')",
        &[source_oid.into(), lsn.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("update confirmed WAL position: {e}")))
}

/// Test-only witness for the durable receipt boundaries.
///
/// The existing refresh chaos GUC targets a stream table. A `wal:<oid>:<text>`
/// target selects this path instead and blocks the scheduler transaction on a
/// transaction-scoped advisory lock when the receipt contains `<text>`.
fn test_wal_receipt_barrier(
    source_oid: pg_sys::Oid,
    phase: &str,
    data: Option<&str>,
) -> Result<(), PgTrickleError> {
    let configured = crate::config::pg_trickle_test_chaos_for_table();
    if !configured.starts_with("wal:") {
        return Ok(());
    }

    let target_prefix = format!("wal:{}:", source_oid.to_u32());
    let Some(token) = configured.strip_prefix(&target_prefix) else {
        return Ok(());
    };
    if token.is_empty()
        || !data.is_some_and(|receipt_data| receipt_data.contains(token))
        || crate::config::pg_trickle_test_chaos_phase() != phase
    {
        return Ok(());
    }

    let phase_code = match phase {
        "before_receipt" => 1_i64,
        "before_replay" => 2,
        "before_ack" => 3,
        "after_slot_advance" => 4,
        "before_slot_retirement" => 5,
        "after_slot_retirement" => 6,
        "slot_retirement_kept" => 7,
        "before_slot_adoption" => 8,
        _ => return Ok(()),
    };
    let lock_key = i64::from(source_oid.to_u32()) * 10 + phase_code;
    let application_name = format!("pgt_wal_receipt:{}:{}", source_oid.to_u32(), phase);
    Spi::get_one_with_args::<String>(
        "SELECT set_config('application_name', $1, true)",
        &[application_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("set WAL receipt witness: {e}")))?;
    Spi::get_one_with_args::<bool>(
        "SELECT pg_advisory_xact_lock($1::bigint) IS NULL",
        &[lock_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("wait at WAL receipt witness: {e}")))?;
    Ok(())
}

/// Replay receipts into the ordinary change buffers and mark them APPLIED.
/// This transaction is separate from slot acknowledgement, so a crash cannot
/// lose a receipt between buffer application and the acknowledgement step.
pub fn replay_pending_wal_receipts(change_schema: &str) -> Result<(), PgTrickleError> {
    let mut processed_sources = std::collections::HashSet::new();
    for dep in StDependency::get_all()? {
        if dep.source_type != "TABLE"
            || !matches!(dep.cdc_mode, CdcMode::Wal | CdcMode::Transitioning)
            || !processed_sources.insert(dep.source_relid.to_u32())
        {
            continue;
        }

        let replay_result = (|| {
            let receipt_limit = config::pg_trickle_wal_max_changes_per_poll()
                .max(1)
                .min(i32::MAX as i64) as i32;
            let receipts = load_wal_receipts(dep.source_relid, "RECEIVED", receipt_limit, 0)?;
            if receipts.is_empty() {
                return Ok(());
            }
            for receipt in receipts.iter().filter(|receipt| receipt.source_change) {
                test_wal_receipt_barrier(dep.source_relid, "before_replay", Some(&receipt.data))?;
            }

            let pk_columns = cdc::resolve_pk_columns(dep.source_relid)?;
            let columns = cdc::resolve_source_column_defs(dep.source_relid)?;
            let ends = receipt_transaction_ends(&receipts)?;
            let target = ReplayTarget::new(dep.source_relid, change_schema, &pk_columns, &columns)?;
            let mut start = 0;
            for end in ends {
                // Framing proves all messages have the same XID. Never carry
                // a timestamp across frame, source or replay boundaries.
                let mut commit = ReplayCommit::default();
                let commit_lsn = &receipts[end - 1].lsn;
                for receipt in &receipts[start..end] {
                    if !receipt.source_change {
                        continue;
                    }
                    let action = parse_pgoutput_action(&receipt.data).ok_or_else(|| {
                        PgTrickleError::WalTransitionError(format!(
                            "WAL receipt {} has no DML action",
                            receipt.receipt_id
                        ))
                    })?;
                    write_decoded_change(
                        &target,
                        &mut commit,
                        commit_lsn,
                        receipt.source_xid.as_deref(),
                        &action,
                        &receipt.data,
                    )?;
                }
                start = end;
            }

            let through_receipt_id = receipts
                .last()
                .map(|receipt| receipt.receipt_id)
                .ok_or_else(|| {
                    PgTrickleError::InternalError("WAL receipt batch is empty".into())
                })?;
            set_receipts_status(dep.source_relid, "RECEIVED", "APPLIED", through_receipt_id)
        })();
        if let Err(error) = replay_result {
            warning!(
                "pg_trickle: WAL receipt replay failed for source OID {} — falling back to triggers: {}",
                dep.source_relid.to_u32(),
                error
            );
            abort_wal_transition(dep.source_relid, dep.pgt_id, change_schema)?;
        }
    }
    Ok(())
}

fn lsn_position(lsn: &str) -> Result<u64, PgTrickleError> {
    crate::version::lsn_to_u64(lsn)
        .map_err(|e| PgTrickleError::WalTransitionError(format!("malformed WAL LSN '{lsn}': {e}")))
}

fn acknowledge_receipt_batch(
    source_oid: pg_sys::Oid,
    receipts: &[WalReceipt],
) -> Result<(), PgTrickleError> {
    let first = receipts.first().ok_or_else(|| {
        PgTrickleError::InternalError("cannot acknowledge empty WAL batch".into())
    })?;
    assert_valid_identifier(&first.slot_name, "replication slot name")?;
    let confirmed = get_slot_confirmed_lsn(&first.slot_name)?.ok_or_else(|| {
        PgTrickleError::WalTransitionError(format!(
            "WAL slot '{}' disappeared while acknowledging receipts",
            first.slot_name
        ))
    })?;
    let source_name = cdc::get_qualified_table_name(source_oid)?;
    let filters = resolve_wal_filter_names(source_oid, &source_name)?;
    let peek_limit = wal_ack_peek_limit(
        config::pg_trickle_wal_max_changes_per_poll(),
        receipts.len(),
    )?;
    let peek_sql = format!(
        "SELECT lsn::text, xid::text, data, receipt_order \
           FROM pg_logical_slot_peek_changes('{}', NULL, {}) \
                WITH ORDINALITY AS decoded(lsn, xid, data, receipt_order) \
          ORDER BY receipt_order",
        first.slot_name, peek_limit
    );
    let raw = read_decoded_messages(&peek_sql, &first.slot_name, &filters)?;
    // Polling drains a rewound slot before newer APPLIED transactions can be acknowledged.
    let start = source_free_prefix_len(&raw)?;
    if acknowledged_replay_len(source_oid, &raw[start..])? > 0 {
        return Ok(());
    }
    let (consumed, represented, already_confirmed) =
        represented_slot_prefix(&raw, receipts, lsn_position(&confirmed)?)?;
    if consumed > 0 {
        let max_changes = crate::receipt::receipt_ack_row_limit(consumed).ok_or_else(|| {
            PgTrickleError::WalTransitionError(
                "WAL acknowledgement requires a complete transaction within the row-count bound"
                    .into(),
            )
        })?;
        let sql = format!(
            "SELECT lsn::text, xid::text, data, decoded.ordinality AS receipt_order \
               FROM pg_logical_slot_get_changes('{}', NULL, {}) \
                    WITH ORDINALITY AS decoded(lsn, xid, data, ordinality) \
              ORDER BY decoded.lsn, decoded.ordinality",
            first.slot_name, max_changes
        );
        let mut expected = raw[..consumed]
            .iter()
            .map(|message| Ok((lsn_position(&message.lsn)?, message.receipt_id, message)))
            .collect::<Result<Vec<_>, PgTrickleError>>()?;
        expected.sort_by_key(|(lsn, order, _)| (*lsn, *order));
        if !verify_decoded_prefix(&sql, expected.into_iter().map(|(_, _, row)| row))? {
            return Err(PgTrickleError::WalTransitionError(format!(
                "WAL receipt acknowledgement mismatch for source OID {}",
                source_oid.to_u32()
            )));
        }
        for receipt in receipts[already_confirmed..represented]
            .iter()
            .filter(|receipt| receipt.source_change)
        {
            test_wal_receipt_barrier(source_oid, "after_slot_advance", Some(&receipt.data))?;
        }
    }
    if represented > already_confirmed {
        let through = &receipts[represented - 1];
        set_receipts_status(source_oid, "APPLIED", "ACKNOWLEDGED", through.receipt_id)?;
        update_acknowledged_watermark(source_oid, &through.lsn)?;
    }
    Ok(())
}

/// Acknowledge APPLIED receipts only after their exact slot sequence is known.
/// If a worker crashed after PostgreSQL advanced the slot, the confirmed LSN
/// lets this step finish without consuming the slot a second time.
pub fn acknowledge_pending_wal_receipts(change_schema: &str) -> Result<(), PgTrickleError> {
    let mut processed_sources = std::collections::HashSet::new();
    for dep in StDependency::get_all()? {
        if dep.source_type != "TABLE"
            || !matches!(dep.cdc_mode, CdcMode::Wal | CdcMode::Transitioning)
            || !processed_sources.insert(dep.source_relid.to_u32())
        {
            continue;
        }
        let acknowledge_result = (|| {
            let locked = Spi::get_one_with_args::<bool>(
                "SELECT pg_try_advisory_xact_lock($1::bigint)",
                &[i64::from(dep.source_relid.to_u32()).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
            if !locked {
                return Ok(());
            }
            let receipt_limit = config::pg_trickle_wal_max_changes_per_poll()
                .max(1)
                .min(i32::MAX as i64) as i32;
            let receipts = load_wal_receipts(dep.source_relid, "APPLIED", receipt_limit, 0)?;
            if receipts.is_empty() {
                return Ok(());
            }
            for receipt in receipts.iter().filter(|receipt| receipt.source_change) {
                test_wal_receipt_barrier(dep.source_relid, "before_ack", Some(&receipt.data))?;
            }
            acknowledge_receipt_batch(dep.source_relid, &receipts)
        })();
        if let Err(error) = acknowledge_result {
            warning!(
                "pg_trickle: WAL receipt acknowledgement failed for source OID {} — falling back to triggers: {}",
                dep.source_relid.to_u32(),
                error
            );
            abort_wal_transition(dep.source_relid, dep.pgt_id, change_schema)?;
        }
    }
    Ok(())
}

/// COR-5: Extract the qualified table name from a `test_decoding` output line.
///
/// Handles lines of the form:
/// `table schema.table: ACTION: col[type]:val ...`
///
/// Returns the slice `schema.table` (the substring between `"table "` and
/// the first `": "` separator).  Returns `None` for non-DML lines (`BEGIN`,
/// `COMMIT`, etc.) that do not start with `"table "`.
///
/// This is a pure function — it can be unit-tested without a PostgreSQL backend.
pub(crate) fn extract_table_name_from_test_decoding(data: &str) -> Option<&str> {
    let rest = data.strip_prefix("table ")?;
    let colon_pos = rest.find(": ")?;
    Some(&rest[..colon_pos])
}

#[doc(hidden)]
pub fn extract_test_decoding_table_for_fuzz(data: &str) -> Option<&str> {
    extract_table_name_from_test_decoding(data)
}

/// COR-5: Resolve the set of canonical qualified table names to match against
/// WAL filter output during a poll cycle.
///
/// Queries `pg_class` and `pg_inherits` ONCE to obtain:
/// 1. The canonical `schema.table` for `source_oid` itself.
/// 2. Canonical names for all immediate partition children, so that changes
///    routed to a child partition are also accepted.
///
/// The `fallback_name` (caller-supplied qualified name) is always inserted so
/// the common case is handled even if the catalog query finds nothing.
fn resolve_wal_filter_names(
    source_oid: pg_sys::Oid,
    fallback_name: &str,
) -> Result<std::collections::HashSet<String>, PgTrickleError> {
    let oid_val = source_oid.to_u32() as i64;
    let mut names = std::collections::HashSet::new();
    names.insert(fallback_name.to_string());

    let extra = Spi::connect(|client| {
        let sql = "\
            SELECT n.nspname::text || '.' || c.relname::text \
            FROM pg_catalog.pg_class c \
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
            WHERE c.oid = $1 \
            UNION ALL \
            SELECT n.nspname::text || '.' || c.relname::text \
            FROM pg_catalog.pg_class c \
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
            JOIN pg_catalog.pg_inherits i ON i.inhrelid = c.oid \
            WHERE i.inhparent = $1";
        let rows = client
            .select(sql, None, &[oid_val.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut resolved: Vec<String> = Vec::new();
        for row in rows {
            if let Ok(Some(name)) = row.get::<String>(1) {
                resolved.push(name);
            }
        }
        Ok::<Vec<String>, PgTrickleError>(resolved)
    })?;
    names.extend(extra);
    Ok(names)
}

/// Parse the action type from a pgoutput data string.
///
/// The `pgoutput` plugin with `proto_version = 1` outputs text lines like:
/// - `table public.users: INSERT: id[integer]:1 name[text]:'Alice'`
/// - `table public.users: UPDATE: ...`
/// - `table public.users: DELETE: ...`
/// - `table public.users: TRUNCATE: (no column data)`
///
/// Returns the action character ('I', 'U', 'D', 'T') or None if not a DML line.
///
/// Parses the action **positionally** rather than with `contains()` to avoid
/// false matches when a schema/table name or column value happens to contain
/// an action keyword (G2.3).
fn parse_pgoutput_action(data: &str) -> Option<char> {
    let (action, _) = pgoutput_action_payload(data)?;
    match action {
        "INSERT" => Some('I'),
        "UPDATE" => Some('U'),
        "DELETE" => Some('D'),
        "TRUNCATE" => Some('T'),
        _ => None,
    }
}

fn pgoutput_action_payload(data: &str) -> Option<(&str, &str)> {
    let rest = data.strip_prefix("table ")?;
    let after_table_colon = rest.split_once(": ")?.1;
    let (action, payload) = after_table_colon.split_once(':')?;
    Some((action.trim(), payload))
}

#[doc(hidden)]
pub fn parse_test_decoding_action_for_fuzz(data: &str) -> Option<char> {
    parse_pgoutput_action(data)
}

/// Parse column values from a pgoutput data line.
///
/// Extracts `column_name[type]:value` pairs from the pgoutput text format.
/// Returns a map from column name to string value.
fn parse_pgoutput_columns(data: &str) -> std::collections::HashMap<String, String> {
    let Some((action, payload)) = pgoutput_action_payload(data) else {
        return std::collections::HashMap::new();
    };
    if !matches!(action, "INSERT" | "UPDATE" | "DELETE") {
        return std::collections::HashMap::new();
    }
    parse_pgoutput_column_payload(payload)
}

/// Parse `name[type]:value` fields without splitting quoted values on spaces.
/// Later occurrences replace earlier ones, so UPDATE's `new-tuple` wins over
/// matching `old-key` columns. SQL NULLs remove earlier values from the map.
fn parse_pgoutput_column_payload(payload: &str) -> std::collections::HashMap<String, String> {
    let mut cols = std::collections::HashMap::new();
    let bytes = payload.as_bytes();
    let mut pos = 0;

    while pos < bytes.len() {
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if payload[pos..].starts_with("old-key:") {
            pos += "old-key:".len();
            continue;
        }
        if payload[pos..].starts_with("new-tuple:") {
            pos += "new-tuple:".len();
            continue;
        }

        let (column, after_name) = if bytes.get(pos) == Some(&b'"') {
            let mut name = String::new();
            let mut cursor = pos + 1;
            let mut closed = false;
            while cursor < bytes.len() {
                if bytes[cursor] == b'"' {
                    if bytes.get(cursor + 1) == Some(&b'"') {
                        name.push('"');
                        cursor += 2;
                    } else {
                        cursor += 1;
                        closed = true;
                        break;
                    }
                } else if let Some(ch) = payload[cursor..].chars().next() {
                    name.push(ch);
                    cursor += ch.len_utf8();
                } else {
                    break;
                }
            }
            if !closed {
                break;
            }
            (name, cursor)
        } else {
            let start = pos;
            while pos < bytes.len() && bytes[pos] != b'[' && !bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            (payload[start..pos].to_string(), pos)
        };

        pos = after_name;
        if bytes.get(pos) != Some(&b'[') {
            while pos < bytes.len() && !bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            continue;
        }
        let Some(type_end) = payload[pos..].find("]:") else {
            break;
        };
        pos += type_end + 2;

        if bytes.get(pos) == Some(&b'\'') {
            pos += 1;
            let mut value = String::new();
            let mut closed = false;
            while pos < bytes.len() {
                if bytes[pos] == b'\'' {
                    if bytes.get(pos + 1) == Some(&b'\'') {
                        value.push('\'');
                        pos += 2;
                    } else {
                        pos += 1;
                        closed = true;
                        break;
                    }
                } else if let Some(ch) = payload[pos..].chars().next() {
                    value.push(ch);
                    pos += ch.len_utf8();
                } else {
                    break;
                }
            }
            if !closed {
                break;
            }
            cols.insert(column, value);
        } else {
            let start = pos;
            while pos < bytes.len() && !bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            let value = &payload[start..pos];
            if value != "null" {
                cols.insert(column, value.to_string());
            } else {
                cols.remove(&column);
            }
        }
    }

    cols
}

#[doc(hidden)]
pub fn parse_test_decoding_columns_for_fuzz(
    data: &str,
) -> std::collections::HashMap<String, String> {
    parse_pgoutput_columns(data)
}

/// Parse old-tuple column values from a pgoutput UPDATE data line.
///
/// With `REPLICA IDENTITY FULL`, pgoutput UPDATE messages include an
/// "old-key:" section before the "new-tuple:" section:
/// ```text
/// table public.t: UPDATE: old-key: id[integer]:1 name[text]:'Alice' new-tuple: id[integer]:1 name[text]:'Bob'
/// ```
///
/// This function extracts the "old-key:" portion and parses column values.
/// Returns an empty map for non-UPDATE messages or messages without an
/// "old-key:" section (i.e., REPLICA IDENTITY DEFAULT where only PK
/// columns appear in old-key).
fn parse_pgoutput_old_columns(data: &str) -> std::collections::HashMap<String, String> {
    let Some(("UPDATE", payload)) = pgoutput_action_payload(data) else {
        return std::collections::HashMap::new();
    };
    let Some(old_key_start) = payload.find("old-key:") else {
        return std::collections::HashMap::new();
    };
    let old_payload = &payload[old_key_start + "old-key:".len()..];
    let old_payload = old_payload
        .split_once("new-tuple:")
        .map_or(old_payload, |(old, _)| old);
    parse_pgoutput_column_payload(old_payload)
}

#[doc(hidden)]
pub fn parse_test_decoding_old_columns_for_fuzz(
    data: &str,
) -> std::collections::HashMap<String, String> {
    parse_pgoutput_old_columns(data)
}

/// Resolve the descriptor and stable (or legacy OID) buffer once per source batch.
struct ReplayTarget<'a> {
    source_oid: pg_sys::Oid,
    buffer: String,
    columns: &'a [(String, String)],
    identity_columns: Vec<String>,
    identity_domain: &'static str,
    track_commit_timestamp: bool,
}

impl<'a> ReplayTarget<'a> {
    fn new(
        source_oid: pg_sys::Oid,
        change_schema: &str,
        pk_columns: &[String],
        columns: &'a [(String, String)],
    ) -> Result<Self, PgTrickleError> {
        let name = cdc::buffer_base_name_for_oid(source_oid);
        assert_valid_identifier(&name, "change buffer name")?;
        assert_valid_identifier(change_schema, "change schema")?;
        let (identity_columns, identity_domain) = if pk_columns.is_empty() {
            (
                columns.iter().map(|(name, _)| name.clone()).collect(),
                "KEYLESS_ROW",
            )
        } else {
            (pk_columns.to_vec(), "SCAN_KEY")
        };
        // This setting can only change at server start.
        let tracking_sql = "SELECT current_setting('track_commit_timestamp', true) = 'on'";
        let track_commit_timestamp = Spi::get_one::<bool>(tracking_sql)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
        Ok(Self {
            source_oid,
            buffer: crate::sql_builder::qualified(change_schema, &name),
            columns,
            identity_columns,
            identity_domain,
            track_commit_timestamp,
        })
    }
}

/// Cache a missing commit time too. A missing XID must never inherit a
/// previous message's timestamp, even in the unframed worker path.
#[derive(Default)]
struct ReplayCommit {
    xid: String,
    timestamp: Option<TimestampWithTimeZone>,
}

impl ReplayCommit {
    fn resolve(
        &mut self,
        xid: Option<&str>,
        lookup: impl FnOnce(&str) -> Result<Option<TimestampWithTimeZone>, PgTrickleError>,
    ) -> Result<Option<TimestampWithTimeZone>, PgTrickleError> {
        let Some(xid) = xid.filter(|id| !id.is_empty()) else {
            self.xid.clear();
            self.timestamp = None;
            return Ok(None);
        };
        if self.xid != xid {
            self.timestamp = lookup(xid)?;
            self.xid.clear();
            self.xid.push_str(xid);
        }
        Ok(self.timestamp)
    }
}

/// Write a decoded WAL change to the buffer table.
///
/// Maps the parsed pgoutput data into the typed buffer table columns,
/// matching the same schema used by trigger-based CDC.
fn write_decoded_change(
    target: &ReplayTarget<'_>,
    commit: &mut ReplayCommit,
    lsn: &str,
    source_xid: Option<&str>,
    action: &char,
    data: &str,
) -> Result<(), PgTrickleError> {
    if *action == 'T' {
        return mark_downstream_for_reinit(target.source_oid);
    }

    let committed_at = if target.track_commit_timestamp {
        commit.resolve(source_xid, |xid| {
            Spi::get_one_with_args::<TimestampWithTimeZone>(
                "SELECT pg_catalog.pg_xact_commit_timestamp($1::xid)",
                &[xid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        })?
    } else {
        None
    };
    let columns = target.columns;
    let identity_columns = &target.identity_columns;
    let identity_domain = target.identity_domain;
    let buffer = &target.buffer;
    let parsed = parse_pgoutput_columns(data);

    // G2.2: Parse old-tuple values for UPDATE events.
    // With REPLICA IDENTITY FULL, pgoutput includes the old tuple in the
    // "old-key:" section before the new tuple. Parse both sections.
    let old_parsed = if *action == 'U' {
        parse_pgoutput_old_columns(data)
    } else {
        std::collections::HashMap::new()
    };

    // A42-13: Build a fully parameterized INSERT.
    // All data values are passed as SPI parameters ($1, $2, ...)
    // instead of being escaped inline. This eliminates the risk of SQL
    // injection via WAL-decoded column values containing quotes, backslashes,
    // or other special characters.
    //
    // Column-name identifiers and schema/table identifiers are static
    // (derived from internal catalog / OID lookup) and are not user-controlled
    // at the point they reach this function.

    // Map parsed columns to flat buffer columns (A44-10 D+I schema).
    // A42-14: Add explicit `::col_type` casts to each placeholder so that
    // the text-typed SPI parameter datums are cast to the actual column type
    // at query-plan time. Without explicit casts, PostgreSQL rejects text→integer
    // (and other non-implicit-coercible) assignments in parameterized queries.

    // A44-10: UPDATE is decomposed into D-row (OLD values) + I-row (NEW values)
    // emitted as a single multi-row VALUES INSERT for atomicity (single SPI call,
    // single heap operation). This avoids the risk of a crash between D and I rows.
    if *action == 'U' {
        // A44-10 atomicity: single multi-row INSERT for D+I pair.
        // D-row: OLD values with action='D'. I-row: NEW values with action='I'.
        // D-row must appear before I-row (change_id ordering invariant).
        //
        // Build column list and value lists as Vecs to avoid comma-joining bugs.
        // $1 is shared for lsn; D-row data starts at $2; I-row data is offset
        // by the number of D-row params.

        let d_pk_hash_expr =
            build_identity_from_values(identity_columns, identity_domain, columns, &old_parsed);
        let i_pk_hash_expr =
            build_identity_from_values(identity_columns, identity_domain, columns, &parsed);

        let num_columns = columns.len();
        let row_width = 5 + num_columns;

        // PERF-5: Pre-allocate all column/value Vecs with known capacity to
        // eliminate incremental heap reallocation per column.

        // col_names: INSERT column list (shared for both rows).
        let mut col_names_u: Vec<String> = Vec::with_capacity(row_width);
        col_names_u.push("lsn".to_string());
        col_names_u.push("action".to_string());
        col_names_u.push("__pgt_row_id".to_string());
        col_names_u.push("source_xid".to_string());
        col_names_u.push("source_commit_at".to_string());
        for (col_name, _) in columns {
            let cb_name = crate::cdc::cb_col_name(col_name);
            col_names_u.push(format!("\"{}\"", cb_name.replace('"', "\"\"")));
        }

        // D-row params: $1=lsn, $2..=old column values.
        let mut d_all_params: Vec<Option<String>> = Vec::with_capacity(2 + 2 * num_columns);
        d_all_params.push(Some(lsn.to_string()));
        // D-row value expressions.
        let mut d_vals: Vec<String> = Vec::with_capacity(row_width);
        d_vals.push("$1::pg_lsn".to_string());
        d_vals.push("'D'".to_string());
        d_vals.push(d_pk_hash_expr);
        let source_xid_idx = 2 + num_columns;
        let source_xid_expr = format!("NULLIF(${source_xid_idx}, '')::xid");
        let commit_idx = source_xid_idx + num_columns + 1;
        let commit_param = format!("${commit_idx}::timestamptz");
        d_vals.push(source_xid_expr.clone());
        d_vals.push(commit_param.clone());
        for (col_name, col_type) in columns {
            d_all_params.push(old_parsed.get(col_name).cloned());
            d_vals.push(format!("${}::{}", d_all_params.len(), col_type));
        }

        d_all_params.push(source_xid.map(str::to_owned));

        // I-row params: offset by d_all_params.len() (they follow D params in the SPI args).
        let d_len = d_all_params.len();
        let mut i_all_params: Vec<Option<String>> = Vec::with_capacity(num_columns);
        // I-row value expressions.
        let mut i_vals: Vec<String> = Vec::with_capacity(row_width);
        i_vals.push("$1::pg_lsn".to_string());
        i_vals.push("'I'".to_string());
        i_vals.push(i_pk_hash_expr);
        i_vals.push(source_xid_expr);
        i_vals.push(commit_param);
        for (col_name, col_type) in columns {
            i_all_params.push(parsed.get(col_name).cloned());
            i_vals.push(format!("${}::{}", d_len + i_all_params.len(), col_type));
        }

        let sql = format!(
            // nosemgrep: rust.spi.query.dynamic-format
            "INSERT INTO {buffer} ({cols}) VALUES ({d_vals}), ({i_vals})",
            cols = col_names_u.join(", "),
            d_vals = d_vals.join(", "),
            i_vals = i_vals.join(", "),
        );

        let mut all_params = d_all_params;
        all_params.extend(i_all_params);
        let mut spi_args: Vec<pgrx::datum::DatumWithOid<'_>> =
            all_params.into_iter().map(|v| v.into()).collect();

        spi_args.push(committed_at.into());
        pgrx::Spi::run_with_args(&sql, &spi_args).map_err(|e| {
            PgTrickleError::WalTransitionError(format!(
                "Failed to write D+I pair for WAL UPDATE to buffer: {}",
                e
            ))
        })?;
        return Ok(());
    }

    // param_values: the ordered list of bound values (None = SQL NULL).
    let mut param_values: Vec<Option<String>> = Vec::new();
    // col_names:  the quoted column identifiers for the INSERT list.
    let mut col_names: Vec<String> = Vec::new();
    // placeholder:  the corresponding $N expressions (or sub-expressions for __pgt_row_id).
    let mut placeholders: Vec<String> = Vec::new();

    // $1: lsn (text cast to pg_lsn)
    param_values.push(Some(lsn.to_string()));
    col_names.push("lsn".to_string());
    let lsn_idx = param_values.len();
    placeholders.push(format!("${}::pg_lsn", lsn_idx));

    // $N: action (single character stored as text)
    param_values.push(Some(action.to_string()));
    col_names.push("action".to_string());
    let action_idx = param_values.len();
    placeholders.push(format!("${}", action_idx));

    // __pgt_row_id column (uses subsequent $N params for PK column values)
    {
        col_names.push("__pgt_row_id".to_string());
        let pk_hash_expr = build_pk_hash_parameterized(
            identity_columns,
            identity_domain,
            columns,
            &parsed,
            &mut param_values,
        );
        placeholders.push(pk_hash_expr);
    }

    // Logical decoding emits changes only after the source transaction has
    // committed. Preserve its xid and let PostgreSQL resolve the authoritative
    // commit timestamp; never substitute the local WAL polling transaction.
    param_values.push(source_xid.map(str::to_owned));
    let source_xid_idx = param_values.len();
    let source_xid_expr = format!("NULLIF(${source_xid_idx}, '')::xid");
    col_names.push("source_xid".to_string());
    placeholders.push(source_xid_expr);
    col_names.push("source_commit_at".to_string());
    let commit_idx = param_values.len() + columns.len() + 1;
    placeholders.push(format!("${commit_idx}::timestamptz"));

    for (col_name, col_type) in columns {
        let cb_name = crate::cdc::cb_col_name(col_name);
        let safe_cb_name = cb_name.replace('"', "\"\"");

        match action {
            'I' => {
                // A44-10: flat column "col" (was "new_col").
                // Use cb_col_name() so reserved names are stored as "__usr_{name}".
                col_names.push(format!("\"{}\"", safe_cb_name));
                let val = parsed.get(col_name).cloned();
                param_values.push(val);
                placeholders.push(format!("${}::{}", param_values.len(), col_type));
            }
            'D' => {
                // A44-10: flat column "col" (was "old_col").
                col_names.push(format!("\"{}\"", safe_cb_name));
                let val = parsed.get(col_name).cloned();
                param_values.push(val);
                placeholders.push(format!("${}::{}", param_values.len(), col_type));
            }
            _ => {}
        }
    }

    let sql = format!(
        // nosemgrep: rust.spi.query.dynamic-format
        "INSERT INTO {buffer} ({cols}) VALUES ({vals})",
        cols = col_names.join(", "),
        vals = placeholders.join(", "),
    );

    // A42-13: Convert param_values to DatumWithOid args.
    // Option<String> implements IntoDatum (None → SQL NULL) so we can use
    // the standard .into() conversion for each element.
    let mut spi_args: Vec<pgrx::datum::DatumWithOid<'_>> =
        param_values.into_iter().map(|v| v.into()).collect();

    // A42-13: Use run_with_args so every value is passed as a type-safe
    // parameter — no inline string escaping.
    spi_args.push(committed_at.into());
    pgrx::Spi::run_with_args(&sql, &spi_args).map_err(|e| {
        PgTrickleError::WalTransitionError(format!(
            "Failed to write decoded WAL change to buffer: {}",
            e
        ))
    })?;

    Ok(())
}

/// A42-13: Assert that an identifier contains only characters that are safe to
/// embed as unquoted names in SQL (alphanumerics and underscores).
///
/// Change-buffer names and the change schema are generated internally from OIDs
/// and configuration, so they should never contain special characters. This
/// assertion converts a programming error into an immediate, actionable error
/// instead of a silent SQL injection.
fn assert_valid_identifier(s: &str, context: &str) -> Result<(), PgTrickleError> {
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '"')
    {
        Ok(())
    } else {
        Err(PgTrickleError::InternalError(format!(
            "WAL decoder: {} '{}' contains unexpected characters (expected [A-Za-z0-9_\"])",
            context, s
        )))
    }
}

/// A42-13: Build a parameterized __pgt_row_id sub-expression.
///
/// Instead of embedding the PK values as SQL string literals (old approach),
/// we add each PK value to `param_values` and reference them via `$N`
/// placeholders in the generated expression. NULL pk-column values produce
/// a 0 hash (matching the trigger behaviour).
fn build_pk_hash_parameterized(
    identity_columns: &[String],
    domain: &str,
    columns: &[(String, String)],
    parsed: &std::collections::HashMap<String, String>,
    param_values: &mut Vec<Option<String>>,
) -> String {
    if identity_columns.is_empty() {
        return "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string();
    }

    let type_for = |column: &str| {
        columns
            .iter()
            .find(|(name, _)| name == column)
            .map(|(_, ty)| ty.as_str())
            .unwrap_or("text")
    };
    let mut items = Vec::with_capacity(identity_columns.len());
    for col in identity_columns {
        let val = parsed.get(col).cloned();
        param_values.push(val.clone());
        let idx = param_values.len();
        items.push(if val.is_some() {
            format!("${idx}::{}", type_for(col))
        } else {
            format!("NULL::{}", type_for(col))
        });
    }
    crate::hash::build_row_identity_expr(domain, &items)
}

#[doc(hidden)]
pub fn build_test_decoding_parameter_plan_for_fuzz(
    pk_columns: &[String],
    parsed: &std::collections::HashMap<String, String>,
) -> (String, Vec<Option<String>>) {
    let mut params = Vec::new();
    let expression = build_pk_hash_parameterized(pk_columns, "SCAN_KEY", &[], parsed, &mut params);
    (expression, params)
}

/// Build a __pgt_row_id expression from parsed column values (legacy — kept for
/// any callers outside the parameterized path).
///
/// Uses the same hash computation as the trigger-based CDC to ensure
/// __pgt_row_id values match between trigger and WAL decoder outputs.
fn build_identity_from_values(
    identity_columns: &[String],
    domain: &str,
    columns: &[(String, String)],
    parsed: &std::collections::HashMap<String, String>,
) -> String {
    if identity_columns.is_empty() {
        return "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string();
    }

    let items: Vec<String> = identity_columns
        .iter()
        .map(|col| {
            let ty = columns
                .iter()
                .find(|(name, _)| name == col)
                .map(|(_, ty)| ty.as_str())
                .unwrap_or("text");
            match parsed.get(col) {
                Some(val) => format!("'{}'::{}", val.replace('\'', "''"), ty),
                None => format!("NULL::{ty}"),
            }
        })
        .collect();
    crate::hash::build_row_identity_expr(domain, &items)
}

/// Compatibility helper for unit callers that only provide textual values.
fn build_pk_hash_from_values(
    identity_columns: &[String],
    parsed: &std::collections::HashMap<String, String>,
) -> String {
    build_identity_from_values(identity_columns, "SCAN_KEY", &[], parsed)
}

/// Mark all downstream stream tables for reinitialization.
///
/// Called when a TRUNCATE is detected via WAL decoding. Since TRUNCATE
/// invalidates all existing change tracking, downstream STs need a
/// full refresh to resync.
fn mark_downstream_for_reinit(source_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_stream_tables \
         SET needs_reinit = true, updated_at = now() \
         WHERE pgt_id IN ( \
             SELECT pgt_id FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = $1 \
         )",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    warning!(
        "pg_trickle: TRUNCATE detected on source OID {} via WAL — downstream STs marked for reinit",
        source_oid.to_u32()
    );

    Ok(())
}

// ── Transition Orchestration ───────────────────────────────────────────────

/// Check if the WAL transition is complete and finalize if so.
///
/// Called by the scheduler on each tick for sources in TRANSITIONING mode.
/// The transition is complete when the WAL decoder has caught up close to
/// the current WAL position (within a reasonable lag threshold).
///
/// If the transition has timed out, falls back to trigger-based CDC.
pub fn check_and_complete_transition(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
    dep: &StDependency,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    // A41-3: Re-check eligibility (PK, replica identity FULL) before advancing
    // or completing the transition.  DDL executed concurrently during the
    // TRANSITIONING window must abort immediately rather than proceeding to WAL
    // mode with an invalid slot.
    match recheck_source_eligible_for_wal(source_oid) {
        Ok(true) => {}
        Ok(false) => {
            warning!(
                "pg_trickle: TRANSITIONING source OID {} is no longer eligible \
                 (PK or replica identity changed) — aborting WAL transition",
                source_oid.to_u32()
            );
            abort_wal_transition(source_oid, pgt_id, change_schema)?;
            return Ok(());
        }
        Err(e) => {
            warning!(
                "pg_trickle: eligibility recheck error for TRANSITIONING source OID {}: {} \
                 — aborting WAL transition",
                source_oid.to_u32(),
                e
            );
            abort_wal_transition(source_oid, pgt_id, change_schema)?;
            return Ok(());
        }
    }

    let default_slot = slot_name_for_source(source_oid);
    let slot_name = dep.slot_name.as_deref().unwrap_or(&default_slot);

    let required_lsn =
        dep.cutover_lsn
            .as_deref()
            .ok_or_else(|| PgTrickleError::CdcCutoverUnproven {
                source_oid: source_oid.to_u32(),
                target: "WAL".to_string(),
                required_lsn: "unknown".to_string(),
                confirmed_lsn: None,
            })?;
    let confirmed_lsn =
        get_existing_slot_lsn(slot_name)?.ok_or_else(|| PgTrickleError::CdcCutoverUnproven {
            source_oid: source_oid.to_u32(),
            target: "WAL".to_string(),
            required_lsn: required_lsn.to_string(),
            confirmed_lsn: None,
        })?;
    let lag_bytes = get_slot_lag_bytes(slot_name)?;

    if crate::version::lsn_gte(&confirmed_lsn, required_lsn).map_err(|e| {
        PgTrickleError::WalTransitionError(format!(
            "invalid WAL transition LSN comparison ('{confirmed_lsn}', '{required_lsn}'): {e}"
        ))
    })? {
        // Decoder has committed the exact handoff LSN — complete the transition.
        complete_wal_transition(source_oid, pgt_id, change_schema, slot_name, &confirmed_lsn)?;
        return Ok(());
    }

    // Not caught up — check for timeout with progressive backoff (F32: G2.4).
    // We allow up to 3× the configured timeout before aborting, logging
    // warnings at 1× and 2× to give operators visibility into slow transitions.
    if let Some(ref started_at) = dep.transition_started_at {
        let base_timeout = config::pg_trickle_wal_transition_timeout();

        // Check if we've exceeded the final deadline (3× base timeout)
        let final_deadline = base_timeout * 3;
        let exceeded_final = Spi::get_one_with_args::<bool>(
            "SELECT (now() - $1::timestamptz) > ($2 * interval '1 second')",
            &[started_at.as_str().into(), final_deadline.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);

        if exceeded_final {
            warning!(
                "pg_trickle: WAL transition exhausted all retries for source OID {} \
                 (lag: {} bytes after {}s, max {}s); falling back to triggers",
                source_oid.to_u32(),
                lag_bytes,
                final_deadline,
                final_deadline,
            );
            abort_wal_transition(source_oid, pgt_id, change_schema)?;
            return Ok(());
        }

        // Emit warnings at intermediate checkpoints (1× and 2× base timeout)
        let exceeded_first = Spi::get_one_with_args::<bool>(
            "SELECT (now() - $1::timestamptz) > ($2 * interval '1 second')",
            &[started_at.as_str().into(), base_timeout.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);

        if exceeded_first {
            let exceeded_second = Spi::get_one_with_args::<bool>(
                "SELECT (now() - $1::timestamptz) > ($2 * interval '1 second')",
                &[started_at.as_str().into(), (base_timeout * 2).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);

            if exceeded_second {
                warning!(
                    "pg_trickle: WAL transition slow for source OID {} \
                     (lag: {} bytes, retry 2/3 — will abort after {}s)",
                    source_oid.to_u32(),
                    lag_bytes,
                    final_deadline,
                );
            } else {
                log!(
                    "pg_trickle: WAL transition slow for source OID {} \
                     (lag: {} bytes, retry 1/3 — extending deadline)",
                    source_oid.to_u32(),
                    lag_bytes,
                );
            }
        }
    }

    Ok(())
}

/// Complete the WAL transition — drop the trigger and switch to WAL mode.
///
/// Called when the WAL decoder has caught up past the handoff point.
///
/// COR-003 (v0.72.0): The handoff is now serialized by:
///
/// 1. Acquiring a session-level advisory lock keyed by `source_oid` so that
///    concurrent calls for the same source cannot interleave.
/// 2. Updating the catalog mode to `WAL` **before** dropping the trigger.
///    This ensures that once the catalog is flipped, any DML that observes
///    the new mode will write through WAL (duplication is handled by the
///    dedup logic at refresh time).  After `DROP TRIGGER` takes `ACCESS
///    EXCLUSIVE`, no new trigger invocations can start.
/// 3. Releasing the advisory lock after both steps complete.
fn complete_wal_transition(
    source_oid: pg_sys::Oid,
    _pgt_id: i64,
    change_schema: &str,
    slot_name: &str,
    confirmed_lsn: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // COR-003: Use the source OID as the advisory lock key.  A negative
    // cast avoids collisions with other positive-domain keys already used
    // in the codebase (refresh advisory locks use pgt_id, which is a
    // positive BIGINT sequence value).
    let lock_key = -(oid_u32 as i64);

    // Acquire a session-level advisory lock to serialize concurrent transition
    // completion for the same source.  Session-level (not xact-level) so the
    // lock spans the two SPI calls below even if they run in sub-transactions.
    Spi::run_with_args("SELECT pg_advisory_lock($1)", &[lock_key.into()])
        .map_err(|e| PgTrickleError::SpiError(format!("advisory lock for COR-003: {}", e)))?;
    let source_table = match cdc::get_qualified_table_name(source_oid) {
        Ok(name) => name,
        Err(e) => {
            let _ = Spi::run_with_args("SELECT pg_advisory_unlock($1)", &[lock_key.into()]);
            return Err(e);
        }
    };
    // nosemgrep: rust.spi.run.dynamic-format — source_table is PostgreSQL format('%I.%I') output from a catalog OID.
    if let Err(e) = Spi::run(&format!("LOCK TABLE {source_table} IN SHARE MODE")) {
        let _ = Spi::run_with_args("SELECT pg_advisory_unlock($1)", &[lock_key.into()]);
        return Err(PgTrickleError::CdcCutoverUnproven {
            source_oid: oid_u32,
            target: "WAL".to_string(),
            required_lsn: "source lock".to_string(),
            confirmed_lsn: Some(e.to_string()),
        });
    }

    // Final cutover recheck under SHARE lock: reject hypertables and any
    // concurrent DDL that invalidated eligibility before dropping triggers.
    match recheck_source_eligible_for_wal(source_oid) {
        Ok(true) => {}
        Ok(false) => {
            let _ = Spi::run_with_args("SELECT pg_advisory_unlock($1)", &[lock_key.into()]);
            warning!(
                "pg_trickle: final WAL cutover recheck failed for source OID {} \
                 — aborting cutover back to triggers",
                oid_u32
            );
            abort_wal_transition(source_oid, _pgt_id, change_schema)?;
            return Ok(());
        }
        Err(e) => {
            let _ = Spi::run_with_args("SELECT pg_advisory_unlock($1)", &[lock_key.into()]);
            warning!(
                "pg_trickle: final WAL cutover recheck error for source OID {}: {} \
                 — aborting cutover back to triggers",
                oid_u32,
                e
            );
            abort_wal_transition(source_oid, _pgt_id, change_schema)?;
            return Ok(());
        }
    }

    // Step 1: Update catalog to WAL mode FIRST.
    // After this point the scheduler knows the source is in WAL mode.  Any
    // concurrent DML that fires before DROP TRIGGER takes effect will write
    // through both trigger and WAL (dedup at refresh) — this is the safe side.
    // Keep the slot's proven checkpoint; an unset WAL position stalls refresh.
    if let Err(e) = StDependency::update_cdc_mode_for_source(
        source_oid,
        CdcMode::Wal,
        Some(slot_name),
        Some(confirmed_lsn),
    ) {
        let _ = Spi::run_with_args("SELECT pg_advisory_unlock($1)", &[lock_key.into()]);
        return Err(e);
    }

    // Step 2: Drop the CDC trigger (WAL decoder now covers all changes).
    // DROP TRIGGER takes ACCESS EXCLUSIVE — it waits for all in-flight DML
    // that might be executing the trigger body before proceeding.
    let trigger_result = cdc::drop_change_trigger(source_oid, change_schema);

    // Release the advisory lock regardless of trigger-drop outcome.
    let _ = Spi::run_with_args("SELECT pg_advisory_unlock($1)", &[lock_key.into()]);

    trigger_result?;
    StDependency::set_cutover_for_source(source_oid, None, None)?;

    info!(
        "pg_trickle: completed WAL transition for source OID {} — catalog set to WAL, trigger dropped",
        oid_u32
    );

    // Emit NOTIFY for transition completion
    let slot_name = slot_name_for_source(source_oid);
    monitor::emit_cdc_transition_notify(
        source_oid,
        CdcMode::Transitioning,
        CdcMode::Wal,
        Some(&slot_name),
    );

    Ok(())
}

/// Abort the WAL transition and fall back to trigger-based CDC.
///
/// Called when the transition times out or encounters an unrecoverable error.
/// Restores trigger capture and requires a rebaseline before consumers resume.
pub fn abort_wal_transition(
    source_oid: pg_sys::Oid,
    _pgt_id: i64,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();

    let lock_key = -(oid_u32 as i64);
    Spi::run_with_args("SELECT pg_advisory_xact_lock($1)", &[lock_key.into()]).map_err(|e| {
        PgTrickleError::CdcCutoverUnproven {
            source_oid: oid_u32,
            target: "TRIGGER".to_string(),
            required_lsn: "advisory lock".to_string(),
            confirmed_lsn: Some(e.to_string()),
        }
    })?;

    force_source_to_trigger(source_oid, change_schema)?;

    warning!(
        "pg_trickle: aborted WAL transition for source OID {}; reverted to triggers",
        oid_u32
    );

    Ok(())
}

fn ensure_trigger_for_source(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    force_rebuild: bool,
) -> Result<(), PgTrickleError> {
    if !force_rebuild && cdc::trigger_exists(source_oid)? {
        return Ok(());
    }
    let pk_columns = cdc::resolve_pk_columns(source_oid)?;
    if pk_columns.is_empty() && !cdc::trigger_exists(source_oid)? {
        return Err(PgTrickleError::CdcStateInvalid {
            pgt_id: 0,
            source_name: format!("OID {}", source_oid.to_u32()),
            buffer: "CDC trigger".to_string(),
            reason: "cannot restore trigger without a primary key".to_string(),
        });
    }
    cdc::drop_change_trigger(source_oid, change_schema)?;
    let columns = cdc::resolve_referenced_column_defs(source_oid)?;
    let source_id = crate::citus::SourceIdentifier::from_oid(source_oid).unwrap_or_else(|_| {
        crate::citus::SourceIdentifier::from_oid_and_stable_name(
            source_oid,
            source_oid.to_u32().to_string(),
        )
    });
    cdc::create_change_trigger(
        source_oid,
        change_schema,
        &pk_columns,
        &columns,
        &source_id.stable_name,
    )?;
    if !cdc::trigger_exists(source_oid)? {
        return Err(PgTrickleError::CdcStateInvalid {
            pgt_id: 0,
            source_name: format!("OID {}", source_oid.to_u32()),
            buffer: "CDC trigger".to_string(),
            reason: "restored CDC triggers are missing or disabled".to_string(),
        });
    }
    Ok(())
}

/// Force a source back to trigger-based CDC to satisfy a conservative request.
pub fn force_source_to_trigger(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let deps = StDependency::get_all()?;
    let source_deps: Vec<_> = deps
        .into_iter()
        .filter(|dep| dep.source_relid == source_oid && dep.source_type == "TABLE")
        .collect();

    let previous_mode = if source_deps.iter().any(|dep| dep.cdc_mode == CdcMode::Wal) {
        Some(CdcMode::Wal)
    } else if source_deps
        .iter()
        .any(|dep| dep.cdc_mode == CdcMode::Transitioning)
    {
        Some(CdcMode::Transitioning)
    } else {
        None
    };

    let source_table = cdc::get_qualified_table_name(source_oid)?;
    Spi::run(&format!("LOCK TABLE {source_table} IN SHARE MODE")) // nosemgrep: rust.spi.run.dynamic-format — source_table is PostgreSQL format('%I.%I') output from a catalog OID.
        .map_err(|e| PgTrickleError::CdcCutoverUnproven {
            source_oid: source_oid.to_u32(),
            target: "TRIGGER".to_string(),
            required_lsn: "source lock".to_string(),
            confirmed_lsn: Some(e.to_string()),
        })?;
    ensure_trigger_for_source(source_oid, change_schema, previous_mode.is_some())?;

    let mut slot_names: Vec<String> = source_deps
        .iter()
        .filter_map(|dep| dep.slot_name.clone())
        .collect();
    slot_names.push(slot_name_for_source(source_oid));
    slot_names.sort_unstable();
    slot_names.dedup();
    for slot_name in slot_names {
        retire_replication_slot(source_oid, &slot_name)?;
    }
    if let Err(e) = drop_publication(source_oid) {
        warning!(
            "pg_trickle: failed to drop publication while forcing trigger CDC for OID {}: {}",
            source_oid.to_u32(),
            e
        );
    }

    StDependency::update_cdc_mode_for_source(source_oid, CdcMode::Trigger, None, None)?;
    StDependency::set_cutover_for_source(source_oid, None, None)?;

    // Restoring triggers cannot recover undecoded WAL or unreplayed receipts;
    // every consumer needs a fresh baseline before advancing its frontier.
    if previous_mode.is_some() {
        for dep in &source_deps {
            Spi::run_with_args(
                "UPDATE pgtrickle.pgt_stream_tables \
                    SET needs_reinit = true, frontier = NULL, updated_at = now() \
                  WHERE pgt_id = $1",
                &[dep.pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
    }

    if let Some(prev) = previous_mode {
        monitor::emit_cdc_transition_notify(source_oid, prev, CdcMode::Trigger, None);
    }

    Ok(())
}

/// Convert legacy WAL-backed dependencies before the scheduler can inspect a
/// WAL frontier or call any decoder function. Failed conversions stay blocked
/// behind `needs_reinit` and are retried after operator repair.
pub fn reconcile_legacy_wal_sources(change_schema: &str) -> Result<(), PgTrickleError> {
    let deps = StDependency::get_all()?;
    let mut sources = Vec::new();
    for dep in deps {
        if dep.source_type == "TABLE"
            && matches!(dep.cdc_mode, CdcMode::Wal | CdcMode::Transitioning)
            && !sources.contains(&dep.source_relid)
        {
            sources.push(dep.source_relid);
        }
    }

    let mut first_error = None;
    for source_oid in sources {
        if let Err(error) = force_source_to_trigger(source_oid, change_schema) {
            warning!(
                "pg_trickle: legacy WAL source OID {} requires rebuild before trigger CDC: {}",
                source_oid.to_u32(),
                error
            );
            if let Err(mark_error) = Spi::run_with_args(
                "UPDATE pgtrickle.pgt_stream_tables st \
                    SET needs_reinit = true, frontier = NULL, updated_at = now() \
                  WHERE st.pgt_id IN (SELECT pgt_id FROM pgtrickle.pgt_dependencies WHERE source_relid = $1)",
                &[source_oid.into()],
            ) {
                warning!(
                    "pg_trickle: could not mark legacy WAL source OID {} for rebuild: {}",
                    source_oid.to_u32(),
                    mark_error
                );
            }
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

// ── Scheduler Integration ──────────────────────────────────────────────────

/// Pending slot creation request, collected in Phase 1 and executed in Phase 2.
pub struct PendingSlotCreation {
    pub source_relid: pg_sys::Oid,
    pub pgt_id: i64,
    pub slot_name: String,
}

/// WAL source that reached the error threshold and needs to be aborted
/// (reverted to trigger CDC) in a separate transaction.
pub struct PendingAbort {
    pub source_relid: pg_sys::Oid,
    pub pgt_id: i64,
}

/// Result from Phase 1: pending slot creations and pending aborts.
pub struct Phase1Result {
    pub pending_slots: Vec<PendingSlotCreation>,
    pub pending_aborts: Vec<PendingAbort>,
}

/// Phase 1: Check eligibility, collect pending slot creations, and handle
/// already-transitioned/WAL sources.
///
/// This phase does SPI reads (catalog, pg_replication_slots).
/// Must run in its own transaction BEFORE Phase 2.
///
/// Returns pending slot creations (Phase 2) and pending aborts (Phase 4).
/// WAL poll panics (from missing slots) are caught and counted. Sources
/// that exceed `MAX_CONSECUTIVE_WAL_ERRORS` are queued for abort in a
/// separate transaction (because the SPI connection is broken after a
/// caught panic).
pub fn advance_wal_transitions_phase1(change_schema: &str) -> Result<Phase1Result, PgTrickleError> {
    if wal_capture_is_disabled() {
        reconcile_legacy_wal_sources(change_schema)?;
        return Ok(Phase1Result {
            pending_slots: Vec::new(),
            pending_aborts: Vec::new(),
        });
    }
    // Get all dependencies to check their CDC mode
    let mut all_deps = StDependency::get_all()?;
    // Match restore's source-lock order across a multi-source poll transaction.
    all_deps.sort_by_key(|dep| dep.source_relid.to_u32());

    // Group by source_relid to avoid processing the same source multiple times
    let mut processed_sources = std::collections::HashSet::new();
    let mut pending_slots = Vec::new();
    let mut pending_aborts: Vec<PendingAbort> = Vec::new();

    for dep in &all_deps {
        // Only process TABLE sources (not STREAM_TABLE or VIEW)
        if dep.source_type != "TABLE" {
            continue;
        }

        // Skip if we already processed this source in this tick
        let source_key = dep.source_relid.to_u32();
        if !processed_sources.insert(source_key) {
            continue;
        }

        let requested_mode = StDependency::effective_requested_mode_for_source(dep.source_relid)?;
        match requested_mode.as_deref() {
            None | Some("trigger") => {
                if dep.cdc_mode != CdcMode::Trigger {
                    pending_aborts.push(PendingAbort {
                        source_relid: dep.source_relid,
                        pgt_id: dep.pgt_id,
                    });
                }
                continue;
            }
            Some("auto") | Some("wal") => {}
            Some(_) => continue,
        }

        match dep.cdc_mode {
            CdcMode::Trigger => {
                // Check if this source is eligible for WAL transition
                match check_transition_eligible(dep, requested_mode.as_deref().unwrap_or("auto")) {
                    Ok(true) => {
                        let slot_name = slot_name_for_source(dep.source_relid);
                        if !try_reserve_slot_cleanup(dep.source_relid, &slot_name)? {
                            continue;
                        }
                        // Check if slot already exists (SPI read — fine in Phase 1)
                        match get_existing_slot_lsn(&slot_name)? {
                            Some(slot_lsn) => {
                                // Slot already exists — go straight to Phase 3
                                log!(
                                    "pg_trickle: slot '{}' already exists, finishing transition",
                                    slot_name
                                );
                                if let Err(e) = finish_wal_transition(
                                    dep.source_relid,
                                    dep.pgt_id,
                                    &slot_name,
                                    &slot_lsn,
                                ) {
                                    log!(
                                        "pg_trickle: failed to finish WAL transition for OID {}: {}",
                                        source_key,
                                        e
                                    );
                                }
                            }
                            None => {
                                // Slot needs creation — queue for Phase 2
                                log!(
                                    "pg_trickle: source OID {} eligible for WAL transition, queuing slot creation",
                                    source_key
                                );
                                pending_slots.push(PendingSlotCreation {
                                    source_relid: dep.source_relid,
                                    pgt_id: dep.pgt_id,
                                    slot_name,
                                });
                            }
                        }
                    }
                    Ok(false) => {
                        // Not eligible — keep safe trigger capture, but make the
                        // unmet prerequisite visible even for per-table WAL.
                        emit_cdc_stuck_log(dep, requested_mode.as_deref().unwrap_or("auto"));
                    }
                    Err(e) => {
                        log!(
                            "pg_trickle: failed to check WAL transition eligibility for source OID {}: {}",
                            source_key,
                            e
                        );
                    }
                }
            }
            CdcMode::Transitioning => {
                // Re-verify eligibility before polling WAL so hypertable
                // conversion or DDL invalidation aborts immediately without
                // waiting for consecutive WAL poll failures.
                match recheck_source_eligible_for_wal(dep.source_relid) {
                    Ok(true) => {}
                    Ok(false) => {
                        warning!(
                            "pg_trickle: TRANSITIONING source OID {} is no longer eligible \
                             for WAL CDC — aborting transition back to triggers",
                            source_key,
                        );
                        reset_wal_error_count(source_key);
                        pending_aborts.push(PendingAbort {
                            source_relid: dep.source_relid,
                            pgt_id: dep.pgt_id,
                        });
                        continue;
                    }
                    Err(e) => {
                        warning!(
                            "pg_trickle: eligibility recheck error for TRANSITIONING source OID {}: {} \
                             — aborting transition back to triggers",
                            source_key,
                            e,
                        );
                        reset_wal_error_count(source_key);
                        pending_aborts.push(PendingAbort {
                            source_relid: dep.source_relid,
                            pgt_id: dep.pgt_id,
                        });
                        continue;
                    }
                }
                // Poll WAL changes (both trigger and WAL are active).
                // Catch worker errors for the same reason as the Wal branch:
                // a missing/invalid slot causes a PG ERROR → Rust panic.
                let poll_result =
                    crate::scheduler::catch_worker_error(std::panic::AssertUnwindSafe(|| {
                        poll_source_changes(dep, change_schema)
                    }));
                let poll_err = match poll_result {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e.to_string()),
                    Err(_panic) => {
                        Some("PG error during TRANSITIONING WAL poll (likely missing slot)".into())
                    }
                };

                if let Some(err_msg) = poll_err {
                    let count = bump_wal_error_count(source_key);
                    if count >= MAX_CONSECUTIVE_WAL_ERRORS {
                        warning!(
                            "pg_trickle: TRANSITIONING WAL poll failed {} consecutive times \
                             for source OID {} — aborting transition back to triggers. \
                             Last error: {}",
                            count,
                            source_key,
                            err_msg
                        );
                        reset_wal_error_count(source_key);
                        // Defer abort to Phase 4 (separate transaction)
                        // because the SPI connection may be broken after
                        // a caught PG ERROR.
                        pending_aborts.push(PendingAbort {
                            source_relid: dep.source_relid,
                            pgt_id: dep.pgt_id,
                        });
                    } else {
                        warning!(
                            "pg_trickle: TRANSITIONING WAL poll error for source OID {} \
                             ({}/{} before abort): {}",
                            source_key,
                            count,
                            MAX_CONSECUTIVE_WAL_ERRORS,
                            err_msg
                        );
                    }
                } else {
                    reset_wal_error_count(source_key);
                    // Check if transition is complete or timed out
                    if let Err(e) = check_and_complete_transition(
                        dep.source_relid,
                        dep.pgt_id,
                        dep,
                        change_schema,
                    ) {
                        log!(
                            "pg_trickle: transition check error for source OID {}: {}",
                            source_key,
                            e
                        );
                    }
                }
            }
            CdcMode::Wal => {
                // Re-verify eligibility before polling WAL so hypertable
                // conversion or DDL invalidation triggers immediate fallback
                // to safe trigger CDC and protected recovery.
                match recheck_source_eligible_for_wal(dep.source_relid) {
                    Ok(true) => {}
                    Ok(false) => {
                        warning!(
                            "pg_trickle: WAL source OID {} is no longer eligible \
                             for WAL CDC — falling back to triggers",
                            source_key,
                        );
                        reset_wal_error_count(source_key);
                        pending_aborts.push(PendingAbort {
                            source_relid: dep.source_relid,
                            pgt_id: dep.pgt_id,
                        });
                        continue;
                    }
                    Err(e) => {
                        warning!(
                            "pg_trickle: eligibility recheck error for WAL source OID {}: {} \
                             — falling back to triggers",
                            source_key,
                            e,
                        );
                        reset_wal_error_count(source_key);
                        pending_aborts.push(PendingAbort {
                            source_relid: dep.source_relid,
                            pgt_id: dep.pgt_id,
                        });
                        continue;
                    }
                }
                // Poll WAL changes (steady-state WAL mode).
                // Catch worker errors because a missing/invalid slot causes a
                // PG ERROR → Rust panic that would bypass the error counter.
                let poll_result =
                    crate::scheduler::catch_worker_error(std::panic::AssertUnwindSafe(|| {
                        poll_source_changes(dep, change_schema)
                    }));
                let poll_err = match poll_result {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e.to_string()),
                    Err(_panic) => Some("PG error during WAL poll (likely missing slot)".into()),
                };

                if let Some(err_msg) = poll_err {
                    let count = bump_wal_error_count(source_key);
                    if count >= MAX_CONSECUTIVE_WAL_ERRORS {
                        warning!(
                            "pg_trickle: WAL poll failed {} consecutive times for source OID {} \
                             — falling back to triggers. Last error: {}",
                            count,
                            source_key,
                            err_msg
                        );
                        reset_wal_error_count(source_key);
                        // Defer abort to Phase 4 (separate transaction) because
                        // after a caught PG ERROR the SPI connection
                        // is broken in this transaction.
                        pending_aborts.push(PendingAbort {
                            source_relid: dep.source_relid,
                            pgt_id: dep.pgt_id,
                        });
                    } else {
                        warning!(
                            "pg_trickle: WAL poll error for source OID {} ({}/{} before fallback): {}",
                            source_key,
                            count,
                            MAX_CONSECUTIVE_WAL_ERRORS,
                            err_msg
                        );
                    }
                } else {
                    reset_wal_error_count(source_key);
                    // Check decoder health periodically (slot existence, lag)
                    if let Err(e) =
                        check_decoder_health(dep.source_relid, dep.pgt_id, change_schema)
                    {
                        log!(
                            "pg_trickle: health check error for WAL source OID {}: {}",
                            source_key,
                            e
                        );
                    }
                }
            }
        }
    }

    Ok(Phase1Result {
        pending_slots,
        pending_aborts,
    })
}

/// Phase 3: Finish WAL transitions for slots that were created in Phase 2.
///
/// Creates publications and updates the catalog for each successfully created slot.
/// This phase does SPI writes and must run in its own transaction AFTER Phase 2.
pub fn advance_wal_transitions_phase3(
    created_slots: &[(PendingSlotCreation, String)],
) -> Result<(), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    for (pending, slot_lsn) in created_slots {
        if let Err(e) = finish_wal_transition(
            pending.source_relid,
            pending.pgt_id,
            &pending.slot_name,
            slot_lsn,
        ) {
            log!(
                "pg_trickle: failed to finish WAL transition for OID {}: {}",
                pending.source_relid.to_u32(),
                e
            );
        }
    }
    Ok(())
}

fn check_transition_eligible(
    dep: &StDependency,
    requested_mode: &str,
) -> Result<bool, PgTrickleError> {
    Ok(wal_transition_blocker(dep.source_relid, requested_mode)?.is_none())
}

/// Pure shape-based WAL CDC eligibility blocker.
///
/// Rejects TimescaleDB hypertables (which can have `relkind = 'r'` while writes
/// occur on chunks), native partitioned parents (`relkind = 'p'`), and
/// non-ordinary relations.
pub(crate) fn wal_source_shape_blocker(
    relkind: Option<&str>,
    is_hypertable: bool,
) -> Option<&'static str> {
    match relkind {
        Some("r") => {
            if is_hypertable {
                Some("TimescaleDB hypertables are not eligible for WAL CDC; using row triggers")
            } else {
                None
            }
        }
        Some("p") => {
            if is_hypertable {
                Some("TimescaleDB hypertables are not eligible for WAL CDC; using row triggers")
            } else {
                Some(
                    "partitioned parent relations are not yet eligible for WAL CDC; using triggers",
                )
            }
        }
        _ => Some("WAL CDC requires an ordinary source table"),
    }
}

/// Explain why a requested trigger-to-WAL transition cannot start.
///
/// This is intentionally the same prerequisite check used by the scheduler
/// and the health view; a per-table 'wal' request must not silently remain
/// on triggers. FULL replica identity is required by the current decoder's
/// old-row reconstruction, and partitioned parents and TimescaleDB hypertables
/// are not admitted by its cutover safety recheck.
pub(crate) fn wal_transition_blocker(
    source_oid: pg_sys::Oid,
    requested_mode: &str,
) -> Result<Option<String>, PgTrickleError> {
    if !matches!(requested_mode, "auto" | "wal") {
        return Ok(None);
    }
    let relkind = Spi::get_one_with_args::<String>(
        "SELECT relkind::text FROM pg_catalog.pg_class WHERE oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let is_hypertable = if matches!(relkind.as_deref(), Some("r" | "p")) {
        cdc::is_timescaledb_hypertable(source_oid)?
    } else {
        false
    };
    if let Some(reason) = wal_source_shape_blocker(relkind.as_deref(), is_hypertable) {
        return Ok(Some(reason.to_string()));
    }
    match cdc::can_use_logical_replication_for_mode(requested_mode) {
        Ok(true) => {}
        Ok(false) => {
            return Ok(Some(
                "wal_level must be logical and a replication slot must be available".to_string(),
            ));
        }
        Err(e) => return Ok(Some(e.to_string())),
    }
    if cdc::resolve_pk_columns(source_oid)?.is_empty() {
        return Ok(Some("WAL CDC requires a PRIMARY KEY".to_string()));
    }
    if !cdc::check_replica_identity(source_oid)? {
        return Ok(Some("WAL CDC requires REPLICA IDENTITY FULL".to_string()));
    }
    let identity = cdc::get_replica_identity_mode(source_oid)?;
    if identity != "full" {
        return Ok(Some(format!(
            "WAL CDC requires REPLICA IDENTITY FULL (currently {identity}); run ALTER TABLE ... REPLICA IDENTITY FULL"
        )));
    }
    Ok(None)
}

/// Finish a WAL transition after the replication slot has been created.
///
/// Creates the publication and updates the catalog to TRANSITIONING mode.
/// Called from the scheduler after slot creation succeeds in a separate
/// transaction.
///
/// A41-3: Re-checks table eligibility (relkind, non-hypertable, existence, PK,
/// replica identity FULL) immediately before committing the TRANSITIONING
/// catalog state update.  If any check fails, the transition is aborted:
/// the replication slot is dropped, the catalog status is reset to TRIGGER
/// mode, and a warning is emitted.  This closes the TOCTOU window between
/// eligibility check and catalog commit.
pub fn finish_wal_transition(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
    slot_name: &str,
    slot_lsn: &str,
) -> Result<(), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    test_wal_receipt_barrier(source_oid, "before_slot_adoption", Some(slot_name))?;
    let owner = locked_capture_owner(false)?.ok_or_else(|| {
        PgTrickleError::WalTransitionError(format!(
            "slot '{slot_name}' adoption requires active capture ownership"
        ))
    })?;
    let reservation = Spi::get_one_with_args::<String>(
        "SELECT (SELECT capture_instance_id::text FROM pgtrickle.pgt_wal_slot_retirements
         WHERE slot_name=$1 AND source_relid=$2 FOR UPDATE)",
        &[slot_name.into(), source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let current_dependency = StDependency::get_for_st(pgt_id)?.iter().any(|dep| {
        dep.source_relid == source_oid
            && dep.source_type == "TABLE"
            && dep.cdc_mode == CdcMode::Trigger
    });
    let requested = StDependency::effective_requested_mode_for_source(source_oid)?;
    if reservation.as_deref() != Some(owner.as_str())
        || !current_dependency
        || slot_name_for_source(source_oid) != slot_name
        || !matches!(requested.as_deref(), Some("auto" | "wal"))
    {
        return Err(PgTrickleError::WalTransitionError(format!(
            "slot '{slot_name}' reservation no longer matches current source, consumer or capture ownership"
        )));
    }
    // A41-3: Eligibility recheck before committing the TRANSITIONING state.
    //
    // Between Phase 1 (eligibility check) and Phase 3 (this function), a
    // concurrent DDL statement or hypertable conversion could have changed the
    // table's relkind, hypertable status, primary key, or replica identity.
    // Re-verify before committing to TRANSITIONING so we never get stuck with an
    // invalid WAL slot.
    let still_eligible = recheck_source_eligible_for_wal(source_oid);
    if let Ok(false) | Err(_) = still_eligible {
        let reason = match still_eligible {
            Ok(false) => {
                "eligibility check failed (relkind, hypertable status, PK, or replica identity changed)"
            }
            Err(ref e) => {
                let _ = e; // drop borrow
                "error during eligibility recheck"
            }
            Ok(true) => unreachable!(),
        };
        warning!(
            "pg_trickle: A41-3: WAL transition eligibility recheck failed for source OID {} \
             — aborting transition back to trigger mode. Reason: {}",
            source_oid.to_u32(),
            reason,
        );
        // Ensure valid row triggers if a heap-to-hypertable conversion changed
        // the required trigger granularity before Phase 3 ran.
        if cdc::is_timescaledb_hypertable(source_oid).unwrap_or(false)
            && !cdc::trigger_exists(source_oid).unwrap_or(true)
        {
            let change_schema = config::pg_trickle_change_buffer_schema();
            if let Err(e) = ensure_trigger_for_source(source_oid, &change_schema, true) {
                log!(
                    "pg_trickle: could not rebuild hypertable triggers for OID {} during Phase 3 abort: {}",
                    source_oid.to_u32(),
                    e,
                );
            }
        }
        // The committed reservation remains available to Phase 0 cleanup.
        // Update catalog to reflect fallback to trigger mode.
        if let Err(e) =
            StDependency::update_cdc_mode_for_source(source_oid, CdcMode::Trigger, None, None)
        {
            log!(
                "pg_trickle: A41-3: could not reset CDC mode for OID {} (non-fatal): {}",
                source_oid.to_u32(),
                e,
            );
        }
        return Err(PgTrickleError::WalTransitionError(format!(
            "eligibility recheck failed for source OID {}: {}",
            source_oid.to_u32(),
            reason,
        )));
    }

    // Create publication for this source table
    create_publication(source_oid)?;

    StDependency::set_cutover_for_source(source_oid, Some("WAL"), Some(slot_lsn))?;

    // Update catalog — mark as TRANSITIONING
    StDependency::update_cdc_mode_for_source(
        source_oid,
        CdcMode::Transitioning,
        Some(slot_name),
        Some(slot_lsn),
    )?;

    Spi::run_with_args(
        "DELETE FROM pgtrickle.pgt_wal_slot_retirements WHERE slot_name=$1 AND capture_instance_id=$2",
        &[slot_name.into(),owner.as_str().into()],
    ).map_err(|e|PgTrickleError::SpiError(e.to_string()))?;

    info!(
        "pg_trickle: started WAL transition for source OID {} \
         (slot: {}, slot LSN: {})",
        source_oid.to_u32(),
        slot_name,
        slot_lsn
    );

    // Emit NOTIFY so clients can track the transition
    monitor::emit_cdc_transition_notify(
        source_oid,
        CdcMode::Trigger,
        CdcMode::Transitioning,
        Some(slot_name),
    );

    Ok(())
}

/// A41-3: Re-check whether a source table is still eligible for WAL-based CDC.
///
/// Checks table existence (`relkind = 'r'`), non-hypertable status, primary
/// key presence, and `REPLICA IDENTITY FULL`. Returns `Ok(true)` when all
/// checks pass, `Ok(false)` when the table is no longer eligible, and `Err`
/// when a catalog lookup fails.
///
/// This is a pure eligibility check — it does not modify any state.
pub(crate) fn recheck_source_eligible_for_wal(
    source_oid: pg_sys::Oid,
) -> Result<bool, PgTrickleError> {
    // 1. Table must still exist and be a regular table.
    let relkind: Option<String> = Spi::get_one_with_args(
        "SELECT relkind::text FROM pg_catalog.pg_class WHERE oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    match relkind.as_deref() {
        Some("r") => {} // regular table — check hypertable status next
        Some(k) => {
            log!(
                "pg_trickle: A41-3: source OID {} relkind is '{}', expected 'r'",
                source_oid.to_u32(),
                k,
            );
            return Ok(false);
        }
        None => {
            log!(
                "pg_trickle: A41-3: source OID {} no longer exists",
                source_oid.to_u32(),
            );
            return Ok(false);
        }
    }

    // 2. TimescaleDB hypertables are not eligible for WAL CDC (writes go to chunks).
    if cdc::is_timescaledb_hypertable(source_oid)? {
        log!(
            "pg_trickle: A41-3: source OID {} is a TimescaleDB hypertable — ineligible for WAL CDC",
            source_oid.to_u32(),
        );
        return Ok(false);
    }

    // 3. Table must have a primary key.
    let pk_columns = cdc::resolve_pk_columns(source_oid)?;
    if pk_columns.is_empty() {
        log!(
            "pg_trickle: A41-3: source OID {} has no primary key",
            source_oid.to_u32(),
        );
        return Ok(false);
    }

    // 4. Replica identity must be FULL.
    let identity = cdc::get_replica_identity_mode(source_oid)?;
    if identity != "full" {
        log!(
            "pg_trickle: A41-3: source OID {} replica identity is '{}', expected 'full'",
            source_oid.to_u32(),
            identity,
        );
        return Ok(false);
    }

    Ok(true)
}

// ── Consecutive WAL error tracking ─────────────────────────────────────────

use std::sync::Mutex;

/// Shared consecutive-error counters per source OID.
static WAL_ERROR_COUNTS: Mutex<Option<std::collections::HashMap<u32, u32>>> = Mutex::new(None);

/// Increment the consecutive error counter for a WAL source and return the
/// new count.
fn bump_wal_error_count(source_oid: u32) -> u32 {
    let mut guard = WAL_ERROR_COUNTS.lock().unwrap_or_else(|e| e.into_inner());
    let map = guard.get_or_insert_with(std::collections::HashMap::new);
    let entry = map.entry(source_oid).or_insert(0);
    *entry += 1;
    *entry
}

/// Reset the consecutive error counter for a source after a successful poll.
fn reset_wal_error_count(source_oid: u32) {
    let mut guard = WAL_ERROR_COUNTS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(map) = guard.as_mut() {
        map.remove(&source_oid);
    }
}

/// Rate-limited diagnostic for a CDC request that cannot transition.
/// The persistent reason is also exposed in check_cdc_health().alert.
fn emit_cdc_stuck_log(dep: &StDependency, requested_mode: &str) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static TICK_COUNTER: AtomicU64 = AtomicU64::new(0);

    let tick = TICK_COUNTER.fetch_add(1, Ordering::Relaxed);
    if !tick.is_multiple_of(60) {
        return;
    }

    let reason = wal_transition_blocker(dep.source_relid, requested_mode)
        .ok()
        .flatten()
        .unwrap_or_else(|| "transition has not started yet; check the scheduler".to_string());
    if requested_mode == "wal" {
        pgrx::warning!(
            "pg_trickle: cdc_mode='wal' requested for source OID {} but trigger CDC is still active: {}",
            dep.source_relid.to_u32(),
            reason,
        );
    } else {
        pgrx::log!(
            "pg_trickle: cdc_mode='auto' source OID {} is still using triggers: {}",
            dep.source_relid.to_u32(),
            reason,
        );
    }
}

/// Poll WAL changes for a source that's in TRANSITIONING or WAL mode.
fn poll_source_changes(dep: &StDependency, change_schema: &str) -> Result<(), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    let slot_name = match &dep.slot_name {
        Some(name) => name.clone(),
        None => slot_name_for_source(dep.source_relid),
    };

    // COR-3: Acquire a transaction-scoped advisory lock keyed on the source OID
    // before consuming the replication slot.  This serialises the eligibility
    // check (recheck_source_eligible_for_wal) and WAL consumption into an atomic
    // unit, preventing a concurrent pg_drop_replication_slot() from invalidating
    // the slot between the check and the first pg_logical_slot_get_changes() call.
    let lock_key = dep.source_relid.to_u32() as i64;
    Spi::run_with_args(
        "SELECT pg_advisory_xact_lock($1::bigint)",
        &[lock_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("COR-3: advisory lock acquire failed: {e}")))?;

    // Resolve qualified source table name for filtering test_decoding output
    let source_table_name = cdc::get_qualified_table_name(dep.source_relid)?;

    // Resolve source column definitions for decoding
    let pk_columns = cdc::resolve_pk_columns(dep.source_relid)?;
    let columns = cdc::resolve_source_column_defs(dep.source_relid)?;

    // Poll and decode changes
    let (count, last_lsn) = poll_wal_changes(
        dep.source_relid,
        &slot_name,
        &source_table_name,
        change_schema,
        &pk_columns,
        &columns,
    )?;

    // OBS-3: Publish the count of records written in this poll cycle.
    crate::shmem::set_wal_decoder_pending_records(count as u64);

    if count > 0 {
        log!(
            "pg_trickle: polled {} WAL changes for source OID {} (last LSN: {})",
            count,
            dep.source_relid.to_u32(),
            last_lsn.as_deref().unwrap_or("none")
        );
    }

    Ok(())
}

/// Check health of a WAL decoder for a source in WAL mode.
///
/// Verifies the replication slot exists, `wal_level` is still `logical`,
/// and lag is within bounds.
/// If the slot is missing, `wal_level` changed, or lag is excessive,
/// attempts recovery or fallback.
pub fn check_decoder_health(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    if wal_capture_is_disabled() {
        return Err(wal_capture_unavailable());
    }
    let slot_name = slot_name_for_source(source_oid);

    // Check wal_level hasn't been changed (takes effect after restart)
    let wal_level = Spi::get_one::<String>("SELECT current_setting('wal_level')")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_default();
    if wal_level != "logical" {
        warning!(
            "pg_trickle: wal_level changed from 'logical' to '{}' — \
             WAL decoder for source OID {} will fail after next restart. \
             Falling back to triggers now.",
            wal_level,
            source_oid.to_u32()
        );
        abort_wal_transition(source_oid, pgt_id, change_schema)?;
        return Ok(());
    }

    // Check if the slot still exists (scoped to the current database to avoid
    // false positives from identically-named slots in other databases).
    let slot_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots \
         WHERE slot_name = $1 AND database = current_database())",
        &[slot_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if !slot_exists {
        warning!(
            "pg_trickle: replication slot '{}' for source OID {} is missing — \
             falling back to triggers",
            slot_name,
            source_oid.to_u32()
        );
        abort_wal_transition(source_oid, pgt_id, change_schema)?;
        return Ok(());
    }

    // A41-3: Re-check eligibility (primary key, replica identity FULL) for the
    // WAL steady-state.  DDL executed after the transition completed (DROP
    // CONSTRAINT, ALTER TABLE REPLICA IDENTITY) can invalidate the session;
    // detect this and fall back to triggers immediately.
    match recheck_source_eligible_for_wal(source_oid) {
        Ok(true) => {}
        Ok(false) => {
            warning!(
                "pg_trickle: WAL source OID {} is no longer eligible \
                 (PK or replica identity changed) — falling back to triggers",
                source_oid.to_u32()
            );
            abort_wal_transition(source_oid, pgt_id, change_schema)?;
            return Ok(());
        }
        Err(e) => {
            warning!(
                "pg_trickle: eligibility recheck error for WAL source OID {}: {} \
                 — falling back to triggers",
                source_oid.to_u32(),
                e
            );
            abort_wal_transition(source_oid, pgt_id, change_schema)?;
            return Ok(());
        }
    }

    // Check lag — if excessive (>1GB), warn but keep running
    let lag_bytes = get_slot_lag_bytes(&slot_name)?;
    const WARN_LAG_BYTES: i64 = 1_073_741_824; // 1 GB

    if lag_bytes > WARN_LAG_BYTES {
        warning!(
            "pg_trickle: WAL decoder for source OID {} has excessive lag: {} bytes",
            source_oid.to_u32(),
            lag_bytes
        );
    }

    // SF-11: Check if the publication needs rebuilding because the source
    // table was converted to partitioned after publication creation.
    check_publication_health(source_oid)?;

    Ok(())
}

// ── Helpers ────────────────────────────────────────────────────────────────

/// Quote a SQL identifier (simple quoting for generated names).
fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Detect a schema mismatch between decoded pgoutput columns and the
/// expected column definitions.
///
/// Returns `true` if:
/// - The decoded row contains a column that doesn't appear in the expected set
///   (e.g., a column was added via ALTER TABLE ADD COLUMN).
/// - The decoded row has at least as many columns as expected but some expected
///   columns are missing (e.g., a column was renamed). F33: G2.5.
///   The "at least as many" guard avoids false positives on partial-column
///   messages (DELETE with non-FULL replica identity sends only PK columns).
///
/// DDL event triggers in hooks.rs handle the reinitialize; this provides a
/// safety net for DDL that bypasses event triggers.
fn detect_schema_mismatch(
    parsed: &std::collections::HashMap<String, String>,
    expected_columns: &[(String, String)],
) -> bool {
    if parsed.is_empty() {
        return false;
    }

    let expected_names: std::collections::HashSet<&str> = expected_columns
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();

    // Check for unknown columns (additions)
    for col_name in parsed.keys() {
        if !expected_names.contains(col_name.as_str()) {
            return true;
        }
    }

    // Check for missing expected columns (renames) — F33
    // Only check when the decoded message has at least as many columns as
    // expected, to avoid false positives from DELETE messages that only
    // carry PK columns with non-FULL replica identity.
    if parsed.len() >= expected_columns.len() {
        let parsed_names: std::collections::HashSet<&str> =
            parsed.keys().map(|k| k.as_str()).collect();
        for expected_name in &expected_names {
            if !parsed_names.contains(*expected_name) {
                return true;
            }
        }
    }

    false
}

#[doc(hidden)]
pub fn detect_test_decoding_schema_mismatch_for_fuzz(
    parsed: &std::collections::HashMap<String, String>,
    expected_columns: &[(String, String)],
) -> bool {
    detect_schema_mismatch(parsed, expected_columns)
}

// ── Per-worker change buffer write (Citus distributed CDC) ───────────────────

/// Process change rows from a temp table (fetched from a remote Citus worker via
/// `dblink`) and write decoded events into the local change buffer.
///
/// This mirrors [`poll_wal_changes`] but reads from a pre-fetched local temp
/// table `temp_table` (columns: `lsn text, xid text, data text`) instead of
/// calling `pg_logical_slot_get_changes()` directly.  The `test_decoding`
/// text format is identical on remote workers and locally, so the same
/// parsing logic applies.
///
/// Returns the number of change rows successfully written to the buffer.
pub fn write_worker_changes_to_buffer(
    temp_table: &str,
    source_table_name: &str,
    change_schema: &str,
    source_oid: pg_sys::Oid,
    pk_columns: &[String],
    columns: &[(String, String)],
) -> Result<i64, PgTrickleError> {
    let oid_u32 = source_oid.to_u32();

    // Fetch all rows from the temp table created by the dblink call.
    let select_sql = format!(
        "SELECT lsn, xid, data FROM {} WHERE data IS NOT NULL AND data != '' ORDER BY lsn",
        temp_table
    );

    let mut count: i64 = 0;

    // COR-5: Pre-resolve canonical names for OID-based filter (same approach as poll_wal_changes).
    let filter_names = resolve_wal_filter_names(source_oid, source_table_name)?;
    let target = ReplayTarget::new(source_oid, change_schema, pk_columns, columns)?;
    // Worker rows are not framed. Reuse only adjacent identical XIDs.
    let mut commit = ReplayCommit::default();

    Spi::connect(|client| {
        let result = client
            .select(&select_sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        for row in result {
            let lsn = row
                .get::<String>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let source_xid = row
                .get::<String>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let data = row
                .get::<String>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();

            // COR-5: OID-based filter via pre-resolved canonical names set.
            match extract_table_name_from_test_decoding(&data) {
                Some(name) if filter_names.contains(name) => {} // our table — process
                _ => continue,
            }

            if let Some(action) = parse_pgoutput_action(&data) {
                if action != 'T' {
                    let parsed = parse_pgoutput_columns(&data);
                    if detect_schema_mismatch(&parsed, columns) {
                        return Err(PgTrickleError::WalTransitionError(format!(
                            "Schema change detected on worker for source OID {} — \
                             decoded columns don't match expected",
                            oid_u32
                        )));
                    }
                }

                write_decoded_change(
                    &target,
                    &mut commit,
                    &lsn,
                    source_xid.as_deref(),
                    &action,
                    &data,
                )?;
                count += 1;
            }
        }

        Ok::<(), PgTrickleError>(())
    })?;

    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replay_commit_caches_missing_time_only_for_the_current_xid() {
        let mut commit = ReplayCommit::default();
        let mut lookups = Vec::new();
        let mut resolve = |xid| {
            commit
                .resolve(xid, |id| {
                    lookups.push(id.to_owned());
                    Ok(None)
                })
                .unwrap()
        };
        for _ in 0..10_000 {
            assert!(resolve(Some("42")).is_none());
        }
        for xid in [Some("43"), None, Some("43"), Some(""), Some("42")] {
            assert!(resolve(xid).is_none());
        }
        assert_eq!(lookups, ["42", "43", "43", "42"]);
    }

    #[test]
    fn test_replay_commit_lookup_error_is_not_cached() {
        let mut commit = ReplayCommit::default();
        let error = commit.resolve(Some("42"), |_| {
            Err(PgTrickleError::SpiError("lookup failed".into()))
        });
        assert!(error.is_err());
        let mut retried = false;
        commit
            .resolve(Some("42"), |_| {
                retried = true;
                Ok(None)
            })
            .unwrap();
        assert!(retried);
    }

    fn decoded_transaction(index: i64, body: &[(&str, bool)]) -> Vec<WalReceipt> {
        let xid = index.to_string();
        let mut values = vec![(format!("BEGIN {xid}"), false)];
        values.extend(
            body.iter()
                .map(|(data, source)| (data.to_string(), *source)),
        );
        values.push((format!("COMMIT {xid}"), false));
        let count = values.len();
        values
            .into_iter()
            .enumerate()
            .map(|(row, (data, source_change))| WalReceipt {
                receipt_id: index * 100 + row as i64,
                slot_name: "slot".into(),
                source_xid: Some(xid.clone()),
                lsn: format!("0/{:X}", index * 16 + if row == count - 1 { 8 } else { 0 }),
                data,
                source_change,
            })
            .collect()
    }

    #[test]
    fn test_receipt_cleanup_batches_are_bounded_and_exact() {
        assert_eq!(receipt_xid_batches(std::iter::empty()).count(), 0);
        for count in [1, 511, 512, 513, 1024, 2000] {
            let xids: Vec<_> = (0..count).map(|i| (u32::MAX - i).to_string()).collect();
            let batches: Vec<_> = receipt_xid_batches(xids.iter().map(String::as_str)).collect();
            assert_eq!(batches.len(), xids.len().div_ceil(RECEIPT_XIDS_PER_UPDATE));
            for (batch, expected) in batches.iter().zip(xids.chunks(RECEIPT_XIDS_PER_UPDATE)) {
                assert_eq!(batch, &format!("{{{}}}", expected.join(",")));
            }
        }
    }

    #[test]
    fn test_receipt_cleanup_selects_only_consumed_source_free_frames() {
        let noise = ("table public.other: INSERT: id[int4]:1", false);
        let source = ("table public.source: INSERT: id[int4]:1", true);
        let truncate = ("table public.other: TRUNCATE: (no-flags)", false);
        let mut raw = decoded_transaction(1, &[noise]);
        raw.extend(decoded_transaction(2, &[noise, source]));
        raw.extend(decoded_transaction(3, &[truncate]));
        raw.extend(decoded_transaction(4, &[noise]));
        let end = raw.len();
        raw.extend(decoded_transaction(5, &[noise]));
        raw.pop();

        let prefix = source_free_prefix_len(&raw).unwrap();
        assert_eq!(prefix, 3);
        let first = source_free_cleanup_xids(&raw[..prefix], prefix).unwrap();
        assert_eq!(first.collect::<Vec<_>>(), ["1"]);
        let replay = source_free_cleanup_xids(&raw[..end], 0).unwrap();
        assert_eq!(replay.collect::<Vec<_>>(), ["1", "4"]);
        assert!(source_free_cleanup_xids(&raw, 0).is_err());
        raw[3].source_xid = None;
        assert!(source_free_cleanup_xids(&raw[..end], 0).is_err());
    }

    #[test]
    fn test_receipt_source_free_skip_rejects_source_unrecognized_and_truncate() {
        let known = "table pgtrickle.pgt_wal_receipts: UPDATE: data[text]:'payload'";
        for (body, source, expected) in [
            (known, false, true),
            (known, true, false),
            (
                "table pgtrickle.pgt_change_tracking: UPDATE: source_relid[oid]:42",
                false,
                true,
            ),
            ("table public.other: INSERT: id[integer]:1", false, true),
            ("table public.src: INSERT: id[integer]:1", true, false),
            ("table : INSERT: id[integer]:1", false, false),
            (
                "table pgtrickle.pgt_wal_receipts_extra: INSERT: id[integer]:1",
                false,
                true,
            ),
            (
                "table pgtrickle.pgt_wal_receipts: TRUNCATE: (no-flags)",
                false,
                false,
            ),
            (
                "message: transactional: 1 prefix: user, sz: 0 content:",
                false,
                false,
            ),
        ] {
            let tx = decoded_transaction(1, &[(body, source)]);
            receipt_transaction_ends(&tx).unwrap();
            assert_eq!(is_source_free_transaction(&tx), expected, "{body}");
        }
        assert!(!is_source_free_transaction(&decoded_transaction(
            1,
            &[
                (known, false),
                ("table public.src: INSERT: id[integer]:1", true)
            ]
        )));
        assert!(is_source_free_transaction(&decoded_transaction(1, &[])));
        assert!(is_source_free_transaction(&decoded_transaction(
            1,
            &[
                (known, false),
                (
                    "table pgtrickle_changes.changes_42: INSERT: id[integer]:1",
                    false
                ),
                (
                    "table pgtrickle.pgt_capture_instance: UPDATE: singleton[boolean]:true",
                    false
                ),
            ]
        )));
    }

    #[test]
    fn test_receipt_prefix_covers_applied_transactions_and_stops_before_unknown_work() {
        let noise1 = decoded_transaction(
            1,
            &[(
                "table pgtrickle.pgt_wal_receipts: UPDATE: data[text]:'first'",
                false,
            )],
        );
        let source = decoded_transaction(2, &[("table public.src: INSERT: id[integer]:1", true)]);
        let noise3 = decoded_transaction(
            3,
            &[(
                "table pgtrickle.pgt_change_tracking: UPDATE: source_relid[oid]:42",
                false,
            )],
        );
        let unknown = decoded_transaction(
            4,
            &[(
                "message: transactional: 1 prefix: user, sz: 0 content:",
                false,
            )],
        );
        let raw = [noise1.clone(), source.clone(), noise3.clone(), unknown].concat();
        assert_eq!(
            represented_slot_prefix(&raw, &source, 0).unwrap(),
            (9, 3, 0)
        );
        assert_eq!(represented_slot_prefix(&raw, &[], 0).unwrap(), (3, 0, 0));
        assert_eq!(
            represented_slot_prefix(&noise3, &source, 0x28).unwrap(),
            (3, 3, 3)
        );
        assert_eq!(
            represented_slot_prefix(&raw, &raw[..9], 0).unwrap(),
            (9, 9, 0),
            "legacy bookkeeping receipts remain valid"
        );
        let mut changed = source.clone();
        changed[1].data = "table public.src: INSERT: id[integer]:99".into();
        assert!(
            represented_slot_prefix(&raw, &changed, 0).is_err(),
            "mismatched source work must fail before consuming the slot"
        );
        assert_eq!(
            represented_slot_prefix(&raw[..5], &source, 0).unwrap(),
            (3, 0, 0),
            "a trailing partial transaction must remain unconsumed"
        );
    }

    #[test]
    fn test_decoded_prefix_requires_exact_order_fields_and_length() {
        let mut rows = decoded_transaction(1, &[("unrelated payload", false)]);
        rows[1].source_xid = None;
        let matches = |actual: &[WalReceipt]| {
            let fields = actual
                .iter()
                .map(|row| Ok((row.lsn.clone(), row.source_xid.clone(), row.data.clone())));
            decoded_prefix_matches(rows.iter(), fields).unwrap()
        };
        assert!(matches(&rows));
        assert!(!matches(&rows[..2]));
        assert!(!matches(&[]));
        let mut extra = rows.clone();
        extra.push(rows[2].clone());
        assert!(!matches(&extra));
        let mut reordered = rows.clone();
        reordered.swap(0, 1);
        assert!(!matches(&reordered));
        for index in 0..rows.len() {
            let mut changed = rows.clone();
            changed[index].data.push('!');
            assert!(!matches(&changed));
        }
        let mut changed = rows.clone();
        changed[0].lsn.push('0');
        assert!(!matches(&changed));
        let mut changed = rows.clone();
        changed[1].source_xid = Some(String::new());
        assert!(!matches(&changed));
        let error = PgTrickleError::SpiError("interrupted".into());
        let interrupted = std::iter::once(Err(error));
        assert!(decoded_prefix_matches(rows.iter(), interrupted).is_err());
    }

    #[test]
    fn test_receipt_interrupted_ack_skips_confirmed_prefix_only() {
        let first = decoded_transaction(1, &[("table public.src: INSERT: id[int4]:1", true)]);
        let next = decoded_transaction(2, &[("table public.src: INSERT: id[int4]:2", true)]);
        let applied = [first, next.clone()].concat();
        // The slot advanced through the first COMMIT before status persistence.
        assert_eq!(
            represented_slot_prefix(&next, &applied, 0x18).unwrap(),
            (3, 6, 3)
        );
        assert_eq!(
            represented_slot_prefix(&[], &applied, 0x28).unwrap(),
            (0, 6, 6)
        );
    }

    #[test]
    fn test_receipt_rewind_requires_exact_source_slot_and_frame() {
        let raw = decoded_transaction(
            42,
            &[
                ("table public.src: INSERT: id[int4]:1", true),
                ("table public.journal: INSERT: id[int4]:1", false),
            ],
        );
        let mut stored = raw.clone();
        stored[2].data = "pgtrickle:non-source:42:17".into();
        assert!(same_receipt_transaction(&raw, &stored));
        assert!(!same_receipt_transaction(&raw[..3], &stored));
        stored[1].data.push('2');
        assert!(!same_receipt_transaction(&raw, &stored));
        stored[1] = raw[1].clone();
        stored[1].source_change = false;
        assert!(!same_receipt_transaction(&raw, &stored));
        stored[1] = raw[1].clone();
        stored[0].slot_name = "other".into();
        assert!(!same_receipt_transaction(&raw, &stored));
    }

    #[test]
    fn test_receipt_rewind_stops_before_fresh_work() {
        let source =
            |id| decoded_transaction(id, &[("table public.src: INSERT: id[int4]:1", true)]);
        let other = decoded_transaction(2, &[("table public.other: INSERT: id[int4]:1", false)]);
        let raw = [source(1), other, source(3), source(4)].concat();
        let stored = [source(1), source(3)].concat();
        assert_eq!(
            represented_slot_prefix(&raw, &stored, 0).unwrap(),
            (9, 6, 0)
        );
    }

    #[test]
    fn test_wal_poll_limit_extends_only_for_pending_prefix() {
        assert_eq!(wal_poll_limit(100, 0), 100);
        assert_eq!(wal_poll_limit(100, 100), 200);
        assert_eq!(wal_poll_limit(1, -1), 1);
        assert_eq!(wal_poll_limit(i64::MAX, i64::MAX), i32::MAX);
    }

    #[test]
    fn test_wal_ack_peek_limit_covers_applied_transaction_prefix() {
        assert_eq!(wal_ack_peek_limit(2, 106).unwrap(), 106);
        assert_eq!(wal_ack_peek_limit(10_000, 106).unwrap(), 10_000);
        assert!(wal_ack_peek_limit(2, i32::MAX as usize + 1).is_err());
    }

    #[test]
    fn test_unrelated_receipts_keep_order_without_indexing_payloads() {
        let payload = format!(
            "table public.other: INSERT: value[text]:{}",
            "x".repeat(4000)
        );
        let marker = durable_receipt_data(&payload, false, Some("42"), 17);
        assert_eq!(marker, "pgtrickle:non-source:42:17");
        assert!(marker.len() < payload.len());
        assert_eq!(
            durable_receipt_data("BEGIN 42", false, Some("42"), 1),
            "BEGIN 42"
        );
        assert_eq!(
            durable_receipt_data("COMMIT 42", false, Some("42"), 2),
            "COMMIT 42"
        );
        assert!(matches!(
            durable_receipt_data(&payload, true, Some("42"), 17),
            Cow::Borrowed(data) if data == payload
        ));
    }

    #[test]
    fn test_complete_internal_wal_batch_can_be_acknowledged_without_receipts() {
        let message = |lsn: &str, data: &str, order| WalReceipt {
            receipt_id: order,
            slot_name: "slot".into(),
            lsn: lsn.into(),
            source_xid: Some("42".into()),
            data: data.into(),
            source_change: false,
        };
        let internal = vec![
            message("0/10", "BEGIN 42", 1),
            message(
                "0/11",
                "table pgtrickle.pgt_wal_receipts: INSERT: id[int8]:1",
                2,
            ),
            message("0/12", "COMMIT 42", 3),
        ];
        assert!(is_complete_internal_wal_batch(&internal));

        let external = vec![
            message("0/10", "BEGIN 42", 1),
            message("0/11", "table public.source: INSERT: id[int4]:1", 2),
            message("0/12", "COMMIT 42", 3),
        ];
        assert!(!is_complete_internal_wal_batch(&external));
        assert!(!is_complete_internal_wal_batch(&internal[..2]));
    }

    #[test]
    fn test_source_free_transactions_require_recognized_non_source_dml() {
        let transaction = |data: &str, source_change| {
            vec![
                WalReceipt {
                    receipt_id: 1,
                    slot_name: "slot".into(),
                    lsn: "0/10".into(),
                    source_xid: Some("42".into()),
                    data: "BEGIN 42".into(),
                    source_change: false,
                },
                WalReceipt {
                    receipt_id: 2,
                    slot_name: "slot".into(),
                    lsn: "0/11".into(),
                    source_xid: Some("42".into()),
                    data: data.into(),
                    source_change,
                },
                WalReceipt {
                    receipt_id: 3,
                    slot_name: "slot".into(),
                    lsn: "0/12".into(),
                    source_xid: Some("42".into()),
                    data: "COMMIT 42".into(),
                    source_change: false,
                },
            ]
        };

        assert!(is_source_free_transaction(&transaction(
            "table public.other: UPDATE: id[int4]:1",
            false
        )));
        assert!(!is_source_free_transaction(&transaction(
            "table public.source: INSERT: id[int4]:1",
            true
        )));
        assert!(!is_source_free_transaction(&transaction(
            "table public.other: TRUNCATE: (no column data)",
            false
        )));
        assert!(!is_source_free_transaction(&transaction(
            "unrecognized decoder output",
            false
        )));
    }

    #[test]
    fn test_source_free_prefix_ends_before_first_source_transaction() {
        let receipt = |id, xid: &str, lsn: &str, data: &str, source_change| WalReceipt {
            receipt_id: id,
            slot_name: "slot".into(),
            lsn: lsn.into(),
            source_xid: Some(xid.into()),
            data: data.into(),
            source_change,
        };
        let internal = vec![
            receipt(1, "41", "0/10", "BEGIN 41", false),
            receipt(
                2,
                "41",
                "0/11",
                "table pgtrickle.pgt_wal_receipts: INSERT: id[int8]:1",
                false,
            ),
            receipt(3, "41", "0/12", "COMMIT 41", false),
        ];
        let source = vec![
            receipt(4, "42", "0/20", "BEGIN 42", false),
            receipt(
                5,
                "42",
                "0/21",
                "table public.source: INSERT: id[int4]:1",
                true,
            ),
            receipt(6, "42", "0/22", "COMMIT 42", false),
        ];
        let mut raw = internal.clone();
        raw.extend(source.clone());

        assert_eq!(source_free_prefix_len(&raw).unwrap(), 3);
        assert_eq!(source_free_prefix_len(&source).unwrap(), 0);
        assert_eq!(source_free_prefix_len(&internal[..2]).unwrap(), 0);
    }

    #[test]
    fn test_ack_prefix_skips_source_free_transactions_and_matches_markers() {
        let receipt = |id, xid: &str, lsn: &str, data: &str, source_change| WalReceipt {
            receipt_id: id,
            slot_name: "slot".into(),
            lsn: lsn.into(),
            source_xid: Some(xid.into()),
            data: data.into(),
            source_change,
        };
        let mut raw = vec![
            receipt(1, "41", "0/10", "BEGIN 41", false),
            receipt(
                2,
                "41",
                "0/11",
                "table public.other: INSERT: id[int4]:1",
                false,
            ),
            receipt(3, "41", "0/12", "COMMIT 41", false),
            receipt(4, "42", "0/13", "BEGIN 42", false),
            receipt(
                5,
                "42",
                "0/14",
                "table public.source: INSERT: id[int4]:2",
                true,
            ),
            receipt(6, "42", "0/15", "COMMIT 42", false),
        ];
        let applied = vec![
            receipt(10, "42", "0/13", "BEGIN 42", false),
            receipt(
                11,
                "42",
                "0/14",
                "table public.source: INSERT: id[int4]:2",
                true,
            ),
            receipt(12, "42", "0/15", "COMMIT 42", false),
        ];
        raw.extend([
            receipt(7, "43", "0/16", "BEGIN 43", false),
            receipt(
                8,
                "43",
                "0/17",
                "table public.source: INSERT: id[int4]:3",
                true,
            ),
            receipt(9, "43", "0/18", "COMMIT 43", false),
        ]);
        assert_eq!(
            represented_slot_prefix(&raw, &applied, 0).unwrap(),
            (6, 3, 0),
            "acknowledgement must stop before the unrepresented source transaction"
        );

        let unrecognized = vec![
            receipt(1, "41", "0/10", "BEGIN 41", false),
            receipt(2, "41", "0/11", "not a table change", false),
            receipt(3, "41", "0/12", "COMMIT 41", false),
        ];
        assert!(represented_slot_prefix(&unrecognized, &applied, 0).is_err());
    }

    #[test]
    fn test_receipt_ack_matches_unrelated_rows_by_position_and_source_rows_by_data() {
        let receipt = |data: &str, source_change| WalReceipt {
            receipt_id: 1,
            slot_name: "slot".into(),
            lsn: "0/20".into(),
            source_xid: Some("42".into()),
            data: data.into(),
            source_change,
        };
        let unrelated = receipt("pgtrickle:non-source:42:1", false);
        assert!(receipt_matches_decoded_message(
            &unrelated,
            "0/20",
            Some("42"),
            "table public.other: INSERT: value[text]:original"
        ));
        assert!(!receipt_matches_decoded_message(
            &unrelated,
            "0/21",
            Some("42"),
            "table public.other: INSERT: value[text]:original"
        ));
        assert!(!receipt_matches_decoded_message(
            &unrelated,
            "0/20",
            Some("43"),
            "table public.other: INSERT: value[text]:original"
        ));
        let source = receipt("table public.src: INSERT: id[integer]:1", true);
        assert!(receipt_matches_decoded_message(
            &source,
            "0/20",
            Some("42"),
            "table public.src: INSERT: id[integer]:1"
        ));
        assert!(!receipt_matches_decoded_message(
            &source,
            "0/20",
            Some("42"),
            "table public.src: INSERT: id[integer]:2"
        ));
    }

    #[test]
    fn test_receipt_transactions_preserve_commit_order_and_reject_partial_frames() {
        let receipt = |id, xid: &str, lsn: &str, data: &str| WalReceipt {
            receipt_id: id,
            slot_name: "slot".into(),
            lsn: lsn.into(),
            source_xid: Some(xid.into()),
            data: data.into(),
            source_change: false,
        };
        let rows = vec![
            receipt(1, "11", "0/20", "BEGIN 11"),
            receipt(2, "11", "0/20", "table public.src: INSERT: id[integer]:2"),
            receipt(3, "11", "0/30", "COMMIT 11"),
            receipt(4, "10", "0/10", "BEGIN 10"),
            receipt(5, "10", "0/10", "table public.src: INSERT: id[integer]:1"),
            receipt(6, "10", "0/40", "COMMIT 10"),
        ];
        assert_eq!(receipt_transaction_ends(&rows).unwrap(), vec![3, 6]);
        assert!(receipt_transaction_ends(&rows[..5]).is_err());
        assert_eq!(
            receipt_complete_transaction_ends(&rows[..5]).unwrap(),
            vec![3]
        );
        assert!(
            receipt_complete_transaction_ends(&rows[..2])
                .unwrap()
                .is_empty()
        );
        assert!(receipt_transaction_ends(&rows[1..]).is_err());
        let mut wrong_xid = rows.clone();
        wrong_xid[1].source_xid = Some("12".into());
        assert!(receipt_transaction_ends(&wrong_xid).is_err());
        let mut wrong_slot = rows.clone();
        wrong_slot[1].slot_name = "other_slot".into();
        assert!(receipt_transaction_ends(&wrong_slot).is_err());
    }

    #[test]
    fn test_receipt_framing_adapter_preserves_reserved_markers_and_lazy_lsn_errors() {
        assert_eq!(receipt_transaction_ends(&[]).unwrap(), Vec::<usize>::new());
        let rows = decoded_transaction(1, &[("table public.src: INSERT: id[integer]:1", true)]);
        assert_eq!(receipt_transaction_ends(&rows).unwrap(), vec![3]);
        for (index, data) in [
            (0, "BEGIN 2"),
            (1, "BEGIN 1"),
            (1, "COMMIT 2"),
            (2, "COMMIT 2"),
        ] {
            let mut malformed = rows.clone();
            malformed[index].data = data.into();
            assert_eq!(
                receipt_transaction_ends(&malformed)
                    .unwrap_err()
                    .to_string(),
                format!(
                    "WAL transition error: invalid transaction framing at WAL receipt {}",
                    rows[index].receipt_id
                ),
            );
        }
        let mut malformed = rows.clone();
        malformed[0].lsn = "bad-begin".into();
        malformed[1].lsn = "bad-body".into();
        assert!(
            receipt_transaction_ends(&malformed[..2])
                .unwrap_err()
                .to_string()
                .contains("incomplete WAL receipt transaction")
        );
        malformed[2].lsn = "bad-commit".into();
        assert!(
            receipt_transaction_ends(&malformed)
                .unwrap_err()
                .to_string()
                .contains("malformed WAL LSN 'bad-commit'")
        );
        malformed[2].lsn = rows[2].lsn.clone();
        assert!(
            receipt_transaction_ends(&malformed)
                .unwrap_err()
                .to_string()
                .contains("malformed WAL LSN 'bad-begin'")
        );
        let mut beyond_commit = rows.clone();
        beyond_commit[1].lsn = "0/19".into();
        assert!(
            receipt_transaction_ends(&beyond_commit)
                .unwrap_err()
                .to_string()
                .contains("WAL receipt 102")
        );
        let mut absent_xid = rows.clone();
        absent_xid[1].source_xid = None;
        assert!(
            receipt_transaction_ends(&absent_xid)
                .unwrap_err()
                .to_string()
                .contains("WAL receipt 101")
        );
        let mut duplicate_id = rows.clone();
        duplicate_id[1].receipt_id = duplicate_id[0].receipt_id;
        assert!(receipt_transaction_ends(&duplicate_id).is_err());
        let mut same_commit = rows.clone();
        same_commit.extend(decoded_transaction(2, &[]));
        same_commit[4].lsn = rows[2].lsn.clone();
        assert!(
            receipt_transaction_ends(&same_commit)
                .unwrap_err()
                .to_string()
                .contains("WAL receipt 201")
        );
    }
    use proptest::prelude::*;

    #[test]
    fn test_v103_wal_capture_is_enabled() {
        assert!(!wal_capture_is_disabled());
        assert!(matches!(
            wal_capture_unavailable(),
            PgTrickleError::IntegrationError {
                code: "PGT_EXT_CDC_UNAVAILABLE",
                ..
            }
        ));
    }

    #[test]
    fn test_v103_lsn_position_orders_receipt_high_watermarks() {
        assert!(
            lsn_position("0/10").expect("valid LSN") < lsn_position("0/11").expect("valid LSN")
        );
        assert_eq!(lsn_position("1/0").ok(), Some(1_u64 << 32));
        assert!(lsn_position("not-an-lsn").is_err());
    }

    // ── Naming convention tests ────────────────────────────────────
    // NOTE: slot_name_for_source and publication_name_for_source now use
    // stable hash names (CITUS-4, v0.32.0) and require SPI context to
    // resolve OID → schema.table. They are tested at the pg_test / integration
    // level where a real PostgreSQL connection is available.

    // ── quote_ident tests ──────────────────────────────────────────

    #[test]
    fn test_quote_ident_simple() {
        assert_eq!(quote_ident("my_slot"), "\"my_slot\"");
    }

    #[test]
    fn test_quote_ident_with_quotes() {
        assert_eq!(quote_ident("my\"slot"), "\"my\"\"slot\"");
    }

    // ── COR-5: extract_table_name_from_test_decoding tests ────────

    #[test]
    fn test_extract_table_name_insert() {
        let data = "table public.orders: INSERT: id[integer]:1";
        assert_eq!(
            extract_table_name_from_test_decoding(data),
            Some("public.orders")
        );
    }

    #[test]
    fn test_extract_table_name_update() {
        let data = "table myschema.events: UPDATE: id[integer]:7 name[text]:'X'";
        assert_eq!(
            extract_table_name_from_test_decoding(data),
            Some("myschema.events")
        );
    }

    #[test]
    fn test_extract_table_name_partition_child() {
        // partition child name — OID filter accepts it if inhparent matches
        let data = "table public.orders_2024: INSERT: id[integer]:2";
        assert_eq!(
            extract_table_name_from_test_decoding(data),
            Some("public.orders_2024")
        );
    }

    #[test]
    fn test_extract_table_name_begin_returns_none() {
        assert_eq!(extract_table_name_from_test_decoding("BEGIN 12345"), None);
    }

    #[test]
    fn test_extract_table_name_commit_returns_none() {
        assert_eq!(
            extract_table_name_from_test_decoding("COMMIT 12345 (at ...)"),
            None
        );
    }

    // ── parse_pgoutput_action tests ────────────────────────────────

    #[test]
    fn test_parse_pgoutput_insert() {
        let data = "table public.users: INSERT: id[integer]:1 name[text]:'Alice'";
        assert_eq!(parse_pgoutput_action(data), Some('I'));
    }

    #[test]
    fn test_parse_pgoutput_update() {
        let data = "table public.users: UPDATE: id[integer]:1 name[text]:'Bob'";
        assert_eq!(parse_pgoutput_action(data), Some('U'));
    }

    #[test]
    fn test_parse_pgoutput_delete() {
        let data = "table public.users: DELETE: id[integer]:1";
        assert_eq!(parse_pgoutput_action(data), Some('D'));
    }

    #[test]
    fn test_parse_pgoutput_truncate() {
        let data = "table public.users: TRUNCATE: (no column data)";
        assert_eq!(parse_pgoutput_action(data), Some('T'));
    }

    #[test]
    fn test_parse_pgoutput_begin() {
        let data = "BEGIN 12345";
        assert_eq!(parse_pgoutput_action(data), None);
    }

    #[test]
    fn test_parse_pgoutput_commit() {
        let data = "COMMIT 12345";
        assert_eq!(parse_pgoutput_action(data), None);
    }

    #[test]
    fn test_parse_pgoutput_table_named_insert_log() {
        // Table named INSERT_LOG must not be misclassified (G2.3 edge case).
        let data = "table public.INSERT_LOG: UPDATE: id[integer]:1 msg[text]:'hello'";
        assert_eq!(parse_pgoutput_action(data), Some('U'));
    }

    #[test]
    fn test_parse_pgoutput_column_value_contains_delete() {
        // Column value containing "DELETE:" must not be misclassified (G2.3 edge case).
        let data = "table audit.log: UPDATE: op[text]:'DELETE: old row' id[integer]:42";
        assert_eq!(parse_pgoutput_action(data), Some('U'));
    }

    #[test]
    fn test_parse_pgoutput_schema_named_insert() {
        // Schema named "insert" must not affect action classification.
        let data = "table insert.orders: DELETE: id[integer]:7";
        assert_eq!(parse_pgoutput_action(data), Some('D'));
    }

    // ── parse_pgoutput_columns tests ───────────────────────────────

    #[test]
    fn test_parse_pgoutput_columns_insert() {
        let data = "table public.users: INSERT: id[integer]:1 name[text]:'Alice'";
        let cols = parse_pgoutput_columns(data);
        assert_eq!(cols.get("id").map(|s| s.as_str()), Some("1"));
        assert_eq!(cols.get("name").map(|s| s.as_str()), Some("Alice"));
    }

    #[test]
    fn test_parse_pgoutput_columns_preserves_quoted_values_and_nulls() {
        let data = "table public.users: INSERT: id[integer]:1 name[text]:'Alice O''Brien' note[text]:null \"display name\"[text]:'東京 user'";
        let cols = parse_pgoutput_columns(data);
        assert_eq!(cols.get("name").map(String::as_str), Some("Alice O'Brien"));
        assert_eq!(
            cols.get("display name").map(String::as_str),
            Some("東京 user")
        );
        assert!(!cols.contains_key("note"));
    }

    #[test]
    fn test_parse_pgoutput_columns_update_prefers_new_tuple() {
        let data = "table public.users: UPDATE: old-key: id[integer]:1 name[text]:'Before value' new-tuple: id[integer]:1 name[text]:'After value'";
        let cols = parse_pgoutput_columns(data);
        let old = parse_pgoutput_old_columns(data);
        assert_eq!(cols.get("name").map(String::as_str), Some("After value"));
        assert_eq!(old.get("name").map(String::as_str), Some("Before value"));
    }

    #[test]
    fn test_parse_pgoutput_columns_update_to_null_preserves_old_tuple() {
        let data = "table public.t: UPDATE: old-key: id[integer]:1 value[text]:'before' new-tuple: id[integer]:1 value[text]:null";
        let new = parse_pgoutput_columns(data);
        let old = parse_pgoutput_old_columns(data);
        assert_eq!(old.get("id").map(String::as_str), Some("1"));
        assert_eq!(old.get("value").map(String::as_str), Some("before"));
        assert_eq!(new.get("id").map(String::as_str), Some("1"));
        assert_eq!(new.get("value"), None, "missing entries bind as SQL NULL");
    }

    #[test]
    fn test_parse_pgoutput_columns_empty() {
        let data = "BEGIN 12345";
        let cols = parse_pgoutput_columns(data);
        assert!(cols.is_empty());
    }

    #[test]
    fn test_parse_pgoutput_columns_truncated_action_marker() {
        let data = format!("{}DELETE:", "x".repeat(24));
        assert_eq!(data.len(), 31);
        assert!(parse_pgoutput_columns(&data).is_empty());
    }

    // ── build_pk_hash_from_values tests ────────────────────────────

    #[test]
    fn test_build_pk_hash_empty() {
        let pk: Vec<String> = vec![];
        let parsed = std::collections::HashMap::new();
        assert_eq!(
            build_pk_hash_from_values(&pk, &parsed),
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))"
        );
    }

    #[test]
    fn test_build_pk_hash_single_key() {
        let pk = vec!["id".to_string()];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("id".to_string(), "42".to_string());
        let result = build_pk_hash_from_values(&pk, &parsed);
        assert!(result.contains("pgtrickle.encode_row_id_v3('SCAN_KEY'"));
        assert!(result.contains("42"));
    }

    #[test]
    fn test_build_pk_hash_composite_key() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("a".to_string(), "1".to_string());
        parsed.insert("b".to_string(), "2".to_string());
        let result = build_pk_hash_from_values(&pk, &parsed);
        assert!(result.contains("pgtrickle.encode_row_id_v3('SCAN_KEY'"));
        assert!(result.contains("'1'"));
        assert!(result.contains("'2'"));
    }

    #[test]
    fn test_build_pk_hash_missing_key() {
        let pk = vec!["id".to_string()];
        let parsed = std::collections::HashMap::new(); // no "id" key
        assert_eq!(
            build_pk_hash_from_values(&pk, &parsed),
            "pgtrickle.encode_row_id_v3('SCAN_KEY', ROW(NULL::text))"
        );
    }

    #[test]
    fn test_build_pk_hash_sql_injection_safe() {
        let pk = vec!["id".to_string()];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("id".to_string(), "'; DROP TABLE users; --".to_string());
        let result = build_pk_hash_from_values(&pk, &parsed);
        // Value should have single quotes escaped
        assert!(result.contains("''"));
    }

    // ── detect_schema_mismatch tests ───────────────────────────────

    #[test]
    fn test_schema_mismatch_no_mismatch() {
        let expected = vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "text".to_string()),
        ];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("id".to_string(), "42".to_string());
        parsed.insert("name".to_string(), "Alice".to_string());
        assert!(!detect_schema_mismatch(&parsed, &expected));
    }

    #[test]
    fn test_schema_mismatch_new_column() {
        let expected = vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "text".to_string()),
        ];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("id".to_string(), "42".to_string());
        parsed.insert("name".to_string(), "Alice".to_string());
        parsed.insert("email".to_string(), "alice@example.com".to_string());
        assert!(detect_schema_mismatch(&parsed, &expected));
    }

    #[test]
    fn test_schema_mismatch_empty_parsed() {
        let expected = vec![("id".to_string(), "integer".to_string())];
        let parsed = std::collections::HashMap::new();
        assert!(!detect_schema_mismatch(&parsed, &expected));
    }

    #[test]
    fn test_schema_mismatch_subset_ok() {
        // Fewer decoded columns than expected is OK (e.g., DELETE only sends PK)
        let expected = vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "text".to_string()),
        ];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("id".to_string(), "42".to_string());
        assert!(!detect_schema_mismatch(&parsed, &expected));
    }

    #[test]
    fn test_schema_mismatch_column_rename() {
        // F33: Column renamed from "name" to "full_name" — same count, different names
        let expected = vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "text".to_string()),
        ];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("id".to_string(), "42".to_string());
        parsed.insert("full_name".to_string(), "Alice".to_string());
        assert!(detect_schema_mismatch(&parsed, &expected));
    }

    // ── parse_pgoutput_old_columns tests (G2.2) ───────────────────

    // ── TEST-3: Additional WAL decoder coverage ────────────────────

    /// TEST-3a: old_col_* extraction for UPDATE with REPLICA IDENTITY FULL
    /// returns all old column values, not just PK columns.
    #[test]
    fn test_old_columns_full_replica_identity_all_values() {
        let data = "table public.products: UPDATE: old-key: id[integer]:5 name[text]:'Widget' price[numeric]:9.99 new-tuple: id[integer]:5 name[text]:'Gadget' price[numeric]:19.99";
        let old = parse_pgoutput_old_columns(data);
        assert_eq!(old.get("id").map(|s| s.as_str()), Some("5"));
        assert_eq!(old.get("name").map(|s| s.as_str()), Some("Widget"));
        assert_eq!(old.get("price").map(|s| s.as_str()), Some("9.99"));
        assert_eq!(
            old.len(),
            3,
            "FULL replica identity should return all old columns"
        );
    }

    /// TEST-3b: old_col_* returns empty for INSERT (no old tuple exists).
    #[test]
    fn test_old_columns_insert_returns_empty() {
        let data = "table public.products: INSERT: id[integer]:1 name[text]:'New'";
        let old = parse_pgoutput_old_columns(data);
        assert!(old.is_empty(), "INSERT should have no old columns");
    }

    /// TEST-3c: keyless tables use the deterministic synthetic identity.
    #[test]
    fn test_pk_hash_keyless_table_returns_zero() {
        // Keyless tables have no PK columns, so use the synthetic identity.
        let pk_cols: Vec<String> = vec![];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("val".to_string(), "hello".to_string());
        parsed.insert("num".to_string(), "42".to_string());
        assert_eq!(
            build_pk_hash_from_values(&pk_cols, &parsed),
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))",
            "Keyless table __pgt_row_id must use the synthetic identity"
        );
    }

    /// TEST-3d: Action string parsing uses exact position-based comparison,
    /// not substring search (table named "DELETE_LOG" must parse correctly).
    #[test]
    fn test_action_exact_matching_not_substring() {
        // Table named "DELETE_LOG" — action is INSERT, not DELETE
        let data = "table public.DELETE_LOG: INSERT: id[integer]:1 msg[text]:'row deleted'";
        assert_eq!(parse_pgoutput_action(data), Some('I'));

        // Table named "UPDATE_AUDIT" — action is DELETE
        let data2 = "table public.UPDATE_AUDIT: DELETE: id[integer]:99";
        assert_eq!(parse_pgoutput_action(data2), Some('D'));
    }

    /// TEST-3e: __pgt_row_id with special characters in PK values are properly
    /// escaped to prevent SQL injection in generated expressions.
    #[test]
    fn test_pk_hash_special_chars_escaped() {
        let pk = vec!["name".to_string()];
        let mut parsed = std::collections::HashMap::new();
        parsed.insert("name".to_string(), "O'Brien".to_string());
        let result = build_pk_hash_from_values(&pk, &parsed);
        // The single quote should be doubled for SQL safety
        assert!(
            result.contains("O''Brien"),
            "Single quotes in PK values must be escaped: {result}"
        );
    }

    #[test]
    fn test_parse_old_columns_update_with_old_key() {
        let data = "table public.users: UPDATE: old-key: id[integer]:1 name[text]:'Alice' new-tuple: id[integer]:1 name[text]:'Bob'";
        let old = parse_pgoutput_old_columns(data);
        assert_eq!(old.get("id").map(|s| s.as_str()), Some("1"));
        assert_eq!(old.get("name").map(|s| s.as_str()), Some("Alice"));
    }

    #[test]
    fn test_parse_old_columns_no_old_key_section() {
        // UPDATE without REPLICA IDENTITY FULL produces no old-key section
        let data = "table public.users: UPDATE: id[integer]:1 name[text]:'Bob'";
        let old = parse_pgoutput_old_columns(data);
        assert!(old.is_empty());
    }

    #[test]
    fn test_parse_old_columns_truncated_old_key_marker() {
        let old = parse_pgoutput_old_columns("old-key:");
        assert!(old.is_empty());
    }

    #[test]
    fn test_parse_old_columns_insert_has_no_old_key() {
        let data = "table public.users: INSERT: id[integer]:1 name[text]:'Alice'";
        let old = parse_pgoutput_old_columns(data);
        assert!(old.is_empty());
    }

    #[test]
    fn test_parse_old_columns_delete_has_no_old_key() {
        let data = "table public.users: DELETE: id[integer]:1";
        let old = parse_pgoutput_old_columns(data);
        assert!(old.is_empty());
    }

    #[test]
    fn test_parse_old_columns_old_key_at_end() {
        // Edge case: old-key section without a following new-tuple marker
        let data = "table public.users: UPDATE: old-key: id[integer]:99 name[text]:'Zara'";
        let old = parse_pgoutput_old_columns(data);
        assert_eq!(old.get("id").map(|s| s.as_str()), Some("99"));
        assert_eq!(old.get("name").map(|s| s.as_str()), Some("Zara"));
    }

    #[test]
    fn test_parse_old_columns_composite_pk() {
        let data = "table public.orders: UPDATE: old-key: customer_id[integer]:5 order_id[integer]:10 new-tuple: customer_id[integer]:5 order_id[integer]:10 status[text]:'shipped'";
        let old = parse_pgoutput_old_columns(data);
        assert_eq!(old.get("customer_id").map(|s| s.as_str()), Some("5"));
        assert_eq!(old.get("order_id").map(|s| s.as_str()), Some("10"));
        assert_eq!(old.len(), 2);
    }

    #[test]
    fn test_wal_source_shape_blocker_rejects_hypertables_and_partitions() {
        assert_eq!(wal_source_shape_blocker(Some("r"), false), None);
        let hypertable_msg = wal_source_shape_blocker(Some("r"), true)
            .expect("hypertable with relkind='r' must be blocked from WAL CDC");
        assert!(hypertable_msg.contains("TimescaleDB hypertables are not eligible for WAL CDC"));
        let part_hypertable_msg = wal_source_shape_blocker(Some("p"), true)
            .expect("hypertable with relkind='p' must be blocked from WAL CDC");
        assert!(
            part_hypertable_msg.contains("TimescaleDB hypertables are not eligible for WAL CDC")
        );
        let part_msg = wal_source_shape_blocker(Some("p"), false)
            .expect("partitioned parent must be blocked from WAL CDC");
        assert!(part_msg.contains("partitioned parent"));
        assert!(wal_source_shape_blocker(Some("v"), false).is_some());
        assert!(wal_source_shape_blocker(None, false).is_some());
    }

    #[test]
    fn test_capture_owner_probe_sql_skip_locked_vs_blocking() {
        let non_blocking = capture_owner_probe_sql(true);
        assert!(non_blocking.contains("FOR SHARE SKIP LOCKED"));
        assert!(non_blocking.contains("pgtrickle.pgt_capture_instance"));

        let blocking = capture_owner_probe_sql(false);
        assert!(blocking.contains("FOR SHARE)"));
        assert!(!blocking.contains("SKIP LOCKED"));
        assert!(blocking.contains("pgtrickle.pgt_capture_instance"));
    }

    // ── P2 property / fuzz tests ──────────────────────────────────────────

    proptest! {
        #[test]
        fn prop_parse_pgoutput_action_no_panic(input in ".*") {
            let result = parse_pgoutput_action(&input);
            if let Some(c) = result {
                prop_assert!(matches!(c, 'I' | 'U' | 'D' | 'T'));
            }
        }

        #[test]
        fn prop_parse_pgoutput_columns_no_panic(input in ".*") {
            let _ = parse_pgoutput_columns(&input);
        }

        #[test]
        fn prop_parse_pgoutput_old_columns_no_panic(input in ".*") {
            let _ = parse_pgoutput_old_columns(&input);
        }

        #[test]
        fn prop_build_pk_hash_empty_pk_returns_zero(
            values in proptest::collection::hash_map(
                "[a-z]{1,10}",
                "[a-z0-9]{1,20}",
                0..5usize
            )
        ) {
            let pk_cols: Vec<String> = vec![];
            let result = build_pk_hash_from_values(&pk_cols, &values);
            prop_assert_eq!(
                result,
                "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string()
            );
        }

        #[test]
        fn prop_build_pk_hash_no_panic(
            pk_cols in proptest::collection::vec("[a-z]{1,10}", 0..5usize),
            values in proptest::collection::hash_map(
                "[a-z]{1,10}",
                "[a-z0-9]{1,20}",
                0..10usize
            )
        ) {
            let _ = build_pk_hash_from_values(&pk_cols, &values);
        }

        #[test]
        fn prop_detect_schema_mismatch_empty_parsed_is_false(
            expected in proptest::collection::vec(
                ("[a-z]{1,10}", "[a-z]{1,10}"),
                0..5usize
            )
        ) {
            let parsed = std::collections::HashMap::<String, String>::new();
            prop_assert!(!detect_schema_mismatch(&parsed, &expected));
        }

        #[test]
        fn prop_detect_schema_mismatch_no_panic(
            parsed in proptest::collection::hash_map(
                "[a-z]{1,10}",
                "[a-z]{1,10}",
                0..5usize
            ),
            expected in proptest::collection::vec(
                ("[a-z]{1,10}", "[a-z]{1,10}"),
                0..5usize
            )
        ) {
            let _ = detect_schema_mismatch(&parsed, &expected);
        }
    }
}
