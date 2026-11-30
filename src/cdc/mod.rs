//! Change Data Capture via triggers.
//!
//! Tracks DML changes to base tables referenced by stream tables using
//! AFTER INSERT/UPDATE/DELETE triggers that write directly into change
//! buffer tables.
//!
//! # Trigger modes
//!
//! Two trigger granularities are supported, controlled by the
//! `pg_trickle.cdc_trigger_mode` GUC:
//!
//! - **`statement`** (default, v0.4.0+): One `FOR EACH STATEMENT` trigger
//!   invocation per DML statement.  All affected rows are captured in one
//!   bulk `INSERT … SELECT FROM __pgt_new / __pgt_old` using PostgreSQL 10+
//!   transition tables.  Gives **50–80% less write-side overhead** for bulk
//!   DML (e.g. `UPDATE … WHERE region = 'north'` hitting 20K rows).
//!
//! - **`row`**: Legacy `FOR EACH ROW` triggers — one trigger invocation and
//!   one change-buffer INSERT per affected row (behaviour before v0.4.0).
//!
//! # Prior Art
//!
//! Row-level AFTER triggers for change capture are a well-established
//! PostgreSQL technique predating all relevant patents. Equivalent
//! implementations appear in:
//!
//! - **Debezium** (Red Hat, open source since 2016): trigger-based CDC for
//!   PostgreSQL and other databases.
//! - **`pgaudit` extension** (2015): captures DML via AFTER row-level
//!   triggers for audit logging.
//! - Various ETL tools using PostgreSQL trigger-based CDC since the 1990s.
//! - "Trigger-based Change Data Capture in PostgreSQL", PostgreSQL wiki.
//!
//! Statement-level triggers with transition tables are documented in the
//! PostgreSQL manual §43.9 "Trigger Procedures" (available since PG 10).
//!
//! The `pgtrickle_changes` schema and buffer-table pattern is a standard
//! change-capture approach documented in PostgreSQL community literature.
//!
//! # Architecture
//!
//! - One PL/pgSQL trigger function + trigger per tracked base table
//! - Changes are written into `pgtrickle_changes.changes_<oid>` buffer tables
//! - Buffer tables are append-only; consumed changes are deleted after refresh

use pgrx::prelude::*;
use std::collections::{HashMap, HashSet};

use crate::config;
use crate::config::normalize_change_buffer_durability;
use crate::error::PgTrickleError;

#[cfg(not(test))]
thread_local! {
    static INTERNAL_TRIGGER_DDL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(not(test))]
pub(crate) fn internal_trigger_ddl_active() -> bool {
    INTERNAL_TRIGGER_DDL.with(|depth| depth.get() != 0)
}

#[cfg(not(test))]
pub(crate) fn with_internal_trigger_ddl<T>(
    operation: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    INTERNAL_TRIGGER_DDL.with(|depth| depth.set(depth.get() + 1));
    pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(operation))
        .finally(|| INTERNAL_TRIGGER_DDL.with(|depth| depth.set(depth.get() - 1)))
        .execute()
}

#[cfg(test)]
pub(crate) fn with_internal_trigger_ddl<T>(
    operation: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    operation()
}

// ── A45-7: Submodules extracted from this file ────────────────────────────

/// Trigger rebuild and WAL availability helpers.
pub(crate) mod rebuild;

/// Polling-based CDC for foreign tables and materialized views.
pub(crate) mod polling;

// ── QUAL-3 (v0.60.0): Further module decomposition ────────────────────────

/// Trigger SQL builders and column-name escaping (QUAL-3).
pub(crate) mod triggers;

/// Change-buffer naming helpers (QUAL-3).
pub(crate) mod buffer;

/// Compaction result type (QUAL-3).
pub(crate) mod compact;

/// Buffer auto-promotion decision logic (QUAL-3).
pub(crate) mod partition;

// Re-export all public items from submodules to preserve the existing API.
pub use polling::{
    poll_foreign_table_changes, poll_matview_changes, setup_foreign_table_polling,
    setup_matview_polling,
};
// Re-export for test modules within this file.
#[allow(unused_imports)]
pub(crate) use rebuild::trigger_name_for_source;
pub use rebuild::{
    can_use_logical_replication_for_mode, check_replica_identity, get_replica_identity_mode,
    has_user_triggers, rebuild_cdc_trigger, rebuild_cdc_trigger_function, trigger_exists,
};

// ── Reserved change-buffer column names ─────────────────────────────────────
// Moved to src/cdc/triggers.rs (QUAL-3). Re-exported here for API compatibility.
pub use triggers::build_changed_cols_bitmask_expr;
pub use triggers::cb_col_name;

// ── CITUS-4: Stable buffer naming helpers ──────────────────────────────────

/// Return the base name (without schema) for the change buffer table of a source.
///
/// Checks `pgt_change_tracking.source_stable_name` first; falls back to the
/// OID-based name `changes_{oid}` for rows created before v0.32.0 (STAB-1).
pub fn buffer_base_name_for_oid(source_oid: pg_sys::Oid) -> String {
    let stable = Spi::get_one_with_args::<String>(
        "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1",
        &[(source_oid.to_u32() as i64).into()],
    )
    .unwrap_or(None);

    match stable {
        Some(name) => format!("changes_{name}"),
        None => format!("changes_{}", source_oid.to_u32()),
    }
}

/// Return the schema-qualified change buffer table path for a source OID.
pub fn buffer_qualified_name_for_oid(change_schema: &str, source_oid: pg_sys::Oid) -> String {
    let base = buffer_base_name_for_oid(source_oid);
    // SEC-4: Use sql_builder::qualified() to properly quote the schema identifier.
    crate::sql_builder::qualified(change_schema, &base)
}

/// CITUS-4: Get the CDC object name suffix (stable_name or OID fallback) for a source.
///
/// Used by rebuild functions to name trigger functions and buffer tables consistently
/// with however the source was originally set up.
pub fn get_cdc_name_for_source(source_oid: pg_sys::Oid) -> String {
    Spi::get_one_with_args::<String>(
        "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1",
        &[(source_oid.to_u32() as i64).into()],
    )
    .unwrap_or(None)
    .unwrap_or_else(|| source_oid.to_u32().to_string())
}

/// Retention sources require row triggers so direct child writes are captured.
pub(crate) fn trigger_mode_for_source(
    source_oid: pg_sys::Oid,
) -> Result<config::CdcTriggerMode, PgTrickleError> {
    let retention = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_dependencies \
         WHERE source_relid = $1 AND source_type = 'TABLE' \
           AND column_snapshot ? 'partition_retention')",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    Ok(if retention {
        config::CdcTriggerMode::Row
    } else {
        config::pg_trickle_cdc_trigger_mode()
    })
}

fn resolve_relation_info(
    source_oid: pg_sys::Oid,
) -> Result<Option<(String, String)>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT format('%I.%I', n.nspname, c.relname), c.relkind::text \
                 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = $1 AND c.relkind <> 'm'",
                Some(1),
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        rows.into_iter()
            .next()
            .map(|row| {
                let name = row
                    .get::<String>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                let relkind = row
                    .get::<String>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok(name.zip(relkind))
            })
            .transpose()
            .map(Option::flatten)
    })
}

fn resolve_relation_name(source_oid: pg_sys::Oid) -> Result<Option<String>, PgTrickleError> {
    Ok(resolve_relation_info(source_oid)?.map(|(name, _)| name))
}

/// Lock all managed source relations, including partition descendants, in OID
/// order before a FULL baseline reads them.
pub fn lock_source_relations(source_oids: &[pg_sys::Oid]) -> Result<(), PgTrickleError> {
    let mut relation_oids = HashSet::new();
    for source_oid in source_oids {
        let descendants = Spi::connect(|client| {
            let rows = client
                .select(
                    "WITH RECURSIVE rels(oid) AS (
                         SELECT $1::oid
                         UNION ALL
                         SELECT i.inhrelid FROM pg_inherits i JOIN rels r ON r.oid = i.inhparent
                     ) SELECT oid::text FROM rels ORDER BY oid",
                    None,
                    &[(*source_oid).into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let mut oids = Vec::new();
            for row in rows {
                oids.push(
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::NotFound("source relation OID is NULL".into())
                        })?
                        .parse::<u32>()
                        .map_err(|e| {
                            PgTrickleError::SpiError(format!("invalid source relation OID: {e}"))
                        })?,
                );
            }
            Ok::<_, PgTrickleError>(oids)
        })?;
        relation_oids.extend(descendants);
    }

    let mut relation_oids: Vec<u32> = relation_oids.into_iter().collect();
    relation_oids.sort_unstable();
    for oid in relation_oids {
        let Some((table, relkind)) = resolve_relation_info(pg_sys::Oid::from(oid))? else {
            continue;
        };
        if relkind == "f" {
            continue;
        }
        Spi::run(&format!("LOCK TABLE {table} IN SHARE MODE")) // nosemgrep: rust.spi.run.dynamic-format — table is returned by PostgreSQL format('%I.%I') from a catalog OID.
            .map_err(|e| {
                PgTrickleError::LockTimeout(format!("could not lock source {table}: {e}"))
            })?;
    }
    Ok(())
}

/// Lock upstream metadata before storage so a competing refresh cannot wait
/// for a storage lock while holding the catalog row needed by this baseline.
pub fn lock_stream_table_source_catalogs(
    pgt_id: i64,
    dependencies: &[crate::catalog::StDependency],
) -> Result<(), PgTrickleError> {
    let mut relation_oids: Vec<pg_sys::Oid> = dependencies
        .iter()
        .filter(|dep| dep.source_type == "STREAM_TABLE")
        .map(|dep| dep.source_relid)
        .collect();
    relation_oids.sort_unstable_by_key(|oid| oid.to_u32());
    relation_oids.dedup();
    for source_oid in relation_oids {
        let upstream_id = Spi::get_one_with_args::<i64>(
            "SELECT (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_relid = $1 FOR UPDATE SKIP LOCKED)",
            &[source_oid.into()],
        )
        .map_err(|e| PgTrickleError::CdcStateInvalid {
            pgt_id,
            source_name: format!("OID {}", source_oid.to_u32()),
            buffer: "stream-table catalog row".to_string(),
            reason: format!("could not lock upstream catalog row: {e}"),
        })?;
        if upstream_id.is_none() {
            let exists = Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = $1)",
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
            if exists {
                return Err(PgTrickleError::LockTimeout(format!(
                    "upstream stream-table metadata for OID {} is locked; retry the refresh",
                    source_oid.to_u32()
                )));
            }
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id,
                source_name: format!("OID {}", source_oid.to_u32()),
                buffer: "stream-table catalog row".to_string(),
                reason: "upstream stream-table metadata is missing".to_string(),
            });
        }
    }
    Ok(())
}

/// Protect the upstream frontier and storage throughout a FULL baseline.
pub fn lock_stream_table_sources(
    pgt_id: i64,
    dependencies: &[crate::catalog::StDependency],
) -> Result<(), PgTrickleError> {
    lock_stream_table_source_catalogs(pgt_id, dependencies)?;
    let mut relation_oids: Vec<pg_sys::Oid> = dependencies
        .iter()
        .filter(|dep| dep.source_type == "STREAM_TABLE")
        .map(|dep| dep.source_relid)
        .collect();
    relation_oids.sort_unstable_by_key(|oid| oid.to_u32());
    relation_oids.dedup();
    lock_source_relations(&relation_oids)
}

/// Returns true when the source table is INSERT-only by design and therefore
/// requires only an INSERT CDC trigger (no UPDATE / DELETE triggers).
///
/// CORR-4: `pgtrickle.pgt_refresh_history` is an append-only audit log.
/// Creating UPDATE/DELETE triggers on it would register non-insert CDC
/// triggers, violating the invariant checked by `test_cdc_insert_only_trigger_on_refresh_history`.
fn is_insert_only_table(source_oid: pg_sys::Oid) -> bool {
    Spi::get_one_with_args::<bool>(
        "SELECT n.nspname = 'pgtrickle' AND c.relname = 'pgt_refresh_history' \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = $1",
        &[source_oid.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

pub(crate) fn buffer_uses_sync_commit(buffer_key: &str) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_change_buffers \
         WHERE buffer_key = $1 AND durability = 'sync')",
        &[buffer_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("change-buffer durability lookup failed: {e}")))
    .map(|sync| sync.unwrap_or(false))
}

fn sync_guard_sql(sync_commit: bool) -> &'static str {
    if sync_commit {
        "PERFORM set_config('synchronous_commit', 'on', true);"
    } else {
        ""
    }
}

pub(crate) fn with_sync_guard(sql: &str, sync_commit: bool) -> String {
    if sync_commit {
        sql.replacen(
            "BEGIN",
            &format!("BEGIN\n             {}", sync_guard_sql(sync_commit)),
            1,
        )
    } else {
        sql.to_string()
    }
}

/// Apply the registry's synchronous-commit policy to the current transaction.
pub(crate) fn set_sync_commit_for_buffer(buffer_key: &str) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM pgtrickle.pgt_change_buffers \
                                  WHERE buffer_key = $1 AND durability = 'sync') \
                    THEN set_config('synchronous_commit', 'on', true) \
                    ELSE current_setting('synchronous_commit') END",
        &[buffer_key.into()],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: 0,
        source_name: "buffer registry".to_string(),
        buffer: buffer_key.to_string(),
        reason: format!("synchronous_commit setup failed: {e}"),
    })
}

fn register_change_buffer(
    change_schema: &str,
    buffer_name: &str,
    source_kind: &str,
    source_id: i64,
    durability: config::ChangeBufferDurability,
) -> Result<(), PgTrickleError> {
    let token = source_id;
    Spi::run_with_args(
        "INSERT INTO pgtrickle.pgt_change_buffers \
             (buffer_key, source_kind, source_id, durability, sentinel_token, row_identity_version, row_probe_version) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (source_kind, source_id) DO UPDATE
         SET durability = EXCLUDED.durability,
             row_identity_version = EXCLUDED.row_identity_version,
             row_probe_version = EXCLUDED.row_probe_version",
        &[
            buffer_name.into(),
            source_kind.into(),
            source_id.into(),
            durability.as_str().into(),
            token.into(),
            crate::hash::CURRENT_ROW_IDENTITY_VERSION.into(),
            (crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16).into(),
        ],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: if source_kind == "STREAM_TABLE" {
            source_id
        } else {
            0
        },
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("registry insert failed: {e}"),
    })?;

    // A logical dump can restore an old stable-name buffer with a sentinel
    // for a different relation OID. Keep real CDC rows, but replace all
    // synthetic markers so validation sees exactly the current sentinel.
    let clear_sentinels = format!("DELETE FROM {change_schema}.{buffer_name} WHERE action = 'S'");
    Spi::run(&clear_sentinels) // nosemgrep: rust.spi.run.dynamic-format — schema and buffer_name are extension-generated identifiers.
        .map_err(|e| PgTrickleError::CdcStateInvalid {
            pgt_id: if source_kind == "STREAM_TABLE" {
                source_id
            } else {
                0
            },
            source_name: source_kind.to_string(),
            buffer: buffer_name.to_string(),
            reason: format!("sentinel cleanup failed: {e}"),
        })?;

    let sql = format!(
        "INSERT INTO {change_schema}.{buffer_name} (lsn, action, __pgt_row_id) \
         SELECT '0/0'::pg_lsn, 'S', pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)) \
         WHERE NOT EXISTS (SELECT 1 FROM {change_schema}.{buffer_name} \
                           WHERE lsn = '0/0'::pg_lsn AND action = 'S' AND __pgt_row_id = pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)))",
    );
    Spi::run_with_args(&sql, &[token.into()]).map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: if source_kind == "STREAM_TABLE" {
            source_id
        } else {
            0
        },
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("sentinel insert failed: {e}"),
    })
}

pub(crate) fn restore_registered_sentinel(
    change_schema: &str,
    buffer_name: &str,
    source_kind: &str,
    source_id: i64,
) -> Result<(), PgTrickleError> {
    let token = Spi::get_one_with_args::<i64>(
        "SELECT sentinel_token FROM pgtrickle.pgt_change_buffers \
         WHERE source_kind = $1 AND source_id = $2",
        &[source_kind.into(), source_id.into()],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: source_id,
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("registry lookup failed after cleanup: {e}"),
    })?
    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
        pgt_id: source_id,
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: "registry row missing after cleanup".to_string(),
    })?;
    let sql = format!(
        "INSERT INTO {change_schema}.{buffer_name} (lsn, action, __pgt_row_id) \
         SELECT '0/0'::pg_lsn, 'S', pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)) \
         WHERE NOT EXISTS (SELECT 1 FROM {change_schema}.{buffer_name} \
                           WHERE lsn = '0/0'::pg_lsn AND action = 'S' AND __pgt_row_id = pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)))"
    );
    Spi::run_with_args(&sql, &[token.into()]).map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: source_id,
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("sentinel restore failed: {e}"),
    })
}

/// A validated buffer descriptor reused by correctness paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedChangeBuffer {
    pub source_kind: String,
    pub source_id: i64,
    pub buffer_name: String,
    pub durability: config::ChangeBufferDurability,
    pub sentinel_token: i64,
    pub row_identity_version: i16,
    pub row_probe_version: i16,
}

pub(crate) fn validate_st_change_buffer(
    pgt_id: i64,
    change_schema: &str,
) -> Result<ResolvedChangeBuffer, PgTrickleError> {
    validate_one_change_buffer(
        pgt_id,
        &format!("stream table {pgt_id}"),
        "STREAM_TABLE",
        pgt_id,
        &format!("changes_pgt_{pgt_id}"),
        change_schema.trim_matches('"'),
        false,
    )
}

fn validate_one_change_buffer(
    pgt_id: i64,
    source: &str,
    source_kind: &str,
    source_id: i64,
    buffer_name: &str,
    change_schema: &str,
    allow_uninitialized: bool,
) -> Result<ResolvedChangeBuffer, PgTrickleError> {
    let invalid = |reason: String| PgTrickleError::CdcStateInvalid {
        pgt_id,
        source_name: source.to_string(),
        buffer: format!("{change_schema}.{buffer_name}"),
        reason,
    };
    let registry = Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT buffer_key::text, durability::text, sentinel_token::text, \
                        row_identity_version, \
                        NULLIF(to_jsonb(cb)->>'row_probe_version', '')::smallint AS row_probe_version \
                 FROM pgtrickle.pgt_change_buffers cb \
                 WHERE source_kind = $1 AND source_id = $2",
                None,
                &[source_kind.into(), source_id.into()],
            )
            .map_err(|e| invalid(format!("registry lookup failed: {e}")))?;
        if rows.is_empty() {
            return Err(invalid("registry row missing".into()));
        }
        let row = rows.first();
        let key = row
            .get::<String>(1)
            .map_err(|e| invalid(format!("registry buffer key unreadable: {e}")))?
            .ok_or_else(|| invalid("registry buffer key is NULL".into()))?;
        let durability = row
            .get::<String>(2)
            .map_err(|e| invalid(format!("registry durability unreadable: {e}")))?
            .ok_or_else(|| invalid("registry durability is NULL".into()))?;
        let token = row
            .get::<String>(3)
            .map_err(|e| invalid(format!("registry sentinel token unreadable: {e}")))?
            .ok_or_else(|| invalid("registry sentinel token is NULL".into()))?
            .parse::<i64>()
            .map_err(|e| invalid(format!("registry sentinel token malformed: {e}")))?;
        let row_identity_version = row
            .get::<i16>(4)
            .map_err(|e| invalid(format!("registry row identity version unreadable: {e}")))?;
        let row_probe_version = row
            .get::<i16>(5)
            .map_err(|e| invalid(format!("registry row probe version unreadable: {e}")))?;
        Ok::<_, PgTrickleError>((
            key,
            durability,
            token,
            row_identity_version,
            row_probe_version,
        ))
    })?;
    if registry.0 != buffer_name {
        return Err(invalid(format!(
            "registered buffer name '{}' does not match expected '{buffer_name}'",
            registry.0
        )));
    }
    if let Some(version) = registry.3
        && version != crate::hash::CURRENT_ROW_IDENTITY_VERSION
    {
        return Err(invalid(format!(
            "row identity version {} does not match binary version {}",
            version,
            crate::hash::CURRENT_ROW_IDENTITY_VERSION
        )));
    }
    if let Some(version) = registry.4
        && version != crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16
    {
        return Err(invalid(format!(
            "row probe version {} does not match binary version {}",
            version,
            crate::dvm::row_id_v2::PROBE_VERSION_V1
        )));
    }
    if !allow_uninitialized && (registry.3.is_none() || registry.4.is_none()) {
        return Err(invalid(
            "row identity or probe version is unknown; FULL reinitialization is required".into(),
        ));
    }
    let durability = normalize_change_buffer_durability(Some(registry.1.clone()));
    if !matches!(registry.1.as_str(), "logged" | "unlogged" | "sync") {
        return Err(invalid(format!(
            "unsupported registered durability '{}'",
            registry.1
        )));
    }
    let relation = Spi::get_two_with_args::<pg_sys::Oid, String>(
        "SELECT c.oid, c.relpersistence::text FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')",
        &[change_schema.into(), buffer_name.into()],
    )
    .map_err(|e| invalid(format!("relation lookup failed: {e}")))?;
    let (Some(relation_oid), Some(relpersistence)) = relation else {
        return Err(invalid(
            "buffer relation missing or has invalid relkind".into(),
        ));
    };
    let expected_persistence = if durability == config::ChangeBufferDurability::Unlogged {
        "u"
    } else {
        "p"
    };
    if relpersistence != expected_persistence {
        return Err(invalid(format!(
            "relation persistence '{relpersistence}' does not match durability '{}'",
            durability.as_str()
        )));
    }
    let columns_ok = Spi::get_one_with_args::<bool>(
        "SELECT COUNT(*) FILTER (WHERE (a.attname::text, a.atttypid) IN (\
                    ('change_id', 'int8'::regtype),\
                    ('lsn', 'pg_lsn'::regtype),\
                    ('action', 'bpchar'::regtype),\
                    ('__pgt_row_id', 'bytea'::regtype))) = 4 \
           AND COALESCE(BOOL_AND(a.attname <> '__pgt_row_id' OR a.attnotnull), false) \
           FROM pg_attribute a \
         WHERE a.attrelid = $1 AND a.attnum > 0 \
           AND NOT a.attisdropped AND a.attname::text IN ('change_id', 'lsn', 'action', '__pgt_row_id')",
        &[relation_oid.into()],
    )
    .map_err(|e| invalid(format!("buffer schema lookup failed: {e}")))?
    .unwrap_or(false);
    if !columns_ok {
        return Err(invalid("required control columns are missing".into()));
    }
    // nosemgrep: rust.spi.get_one_with_args.dynamic-format — change_schema is quote-escaped config and buffer_name is OID-derived.
    let sentinel_ok = Spi::get_one_with_args::<bool>(
        &format!(
            "SELECT COUNT(*) = 1 AND BOOL_AND(__pgt_row_id = \
                    pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint))) \
             FROM {change_schema}.{buffer_name} \
             WHERE lsn = '0/0'::pg_lsn AND action = 'S'"
        ),
        &[registry.2.into()],
    )
    .map_err(|e| invalid(format!("sentinel lookup failed: {e}")))?
    .unwrap_or(false);
    if !sentinel_ok {
        return Err(invalid("sentinel is missing or malformed".into()));
    }
    Ok(ResolvedChangeBuffer {
        source_kind: source_kind.to_string(),
        source_id,
        buffer_name: buffer_name.to_string(),
        durability,
        sentinel_token: registry.2,
        row_identity_version: registry
            .3
            .unwrap_or(crate::hash::CURRENT_ROW_IDENTITY_VERSION),
        row_probe_version: registry
            .4
            .unwrap_or(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16),
    })
}

/// Validate every CDC buffer needed by one stream table before differential work.
pub fn validate_required_change_buffers(
    st: &crate::catalog::StreamTableMeta,
    dependencies: &[crate::catalog::StDependency],
) -> Result<Vec<ResolvedChangeBuffer>, PgTrickleError> {
    validate_required_change_buffers_inner(st, dependencies, false)
}

fn validate_required_change_buffers_inner(
    st: &crate::catalog::StreamTableMeta,
    dependencies: &[crate::catalog::StDependency],
    allow_uninitialized_buffers: bool,
) -> Result<Vec<ResolvedChangeBuffer>, PgTrickleError> {
    let expected_identity_version = crate::hash::CURRENT_ROW_IDENTITY_VERSION;
    match st.row_identity_version {
        Some(version) if version == expected_identity_version => {}
        Some(version) => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: format!(
                    "row identity version {} does not match binary version {}",
                    version, expected_identity_version
                ),
            });
        }
        None => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: "row identity version is unknown; FULL reinitialization is required"
                    .to_string(),
            });
        }
    }
    match st.row_probe_version {
        Some(version) if version == crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16 => {}
        Some(version) => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: format!(
                    "row probe version {} does not match binary version {}",
                    version,
                    crate::dvm::row_id_v2::PROBE_VERSION_V1
                ),
            });
        }
        None => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: "row probe version is unknown; FULL reinitialization is required"
                    .to_string(),
            });
        }
    }
    let change_schema_setting = config::pg_trickle_change_buffer_schema();
    let change_schema = change_schema_setting.trim_matches('"');
    dependencies
        .iter()
        .filter(|dependency| {
            matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW" | "STREAM_TABLE"
            )
        })
        .map(|dependency| {
            if matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            ) {
                Ok((
                    dependency.source_type.clone(),
                    "BASE",
                    dependency.source_relid.to_u32() as i64,
                    buffer_base_name_for_oid(dependency.source_relid),
                ))
            } else {
                let id = crate::catalog::StreamTableMeta::pgt_id_for_relid(dependency.source_relid)
                    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("OID {}", dependency.source_relid.to_u32()),
                        buffer: "stream-table dependency".to_string(),
                        reason: "upstream stream table metadata is missing".to_string(),
                    })?;
                Ok((
                    dependency.source_type.clone(),
                    "STREAM_TABLE",
                    id,
                    format!("changes_pgt_{id}"),
                ))
            }
        })
        .map(|descriptor| {
            let (source, kind, id, name) = descriptor?;
            validate_one_change_buffer(
                st.pgt_id,
                &source,
                kind,
                id,
                &name,
                change_schema,
                allow_uninitialized_buffers,
            )
        })
        .collect()
}

/// Validate buffers for a protected FULL reinitialization.
///
/// An upgrade marks existing stream tables for reinitialization before their
/// persisted rows have been rebuilt.  The full path may validate the newly
/// converted buffers while the catalog row still carries the legacy identity
/// version; differential paths continue to use the strict validator above.
pub fn validate_required_change_buffers_for_full(
    st: &crate::catalog::StreamTableMeta,
    dependencies: &[crate::catalog::StDependency],
) -> Result<Vec<ResolvedChangeBuffer>, PgTrickleError> {
    if st.row_identity_version == Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION)
        && st.row_probe_version == Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16)
    {
        return validate_required_change_buffers(st, dependencies);
    }

    let mut reinitializing = st.clone();
    reinitializing.row_identity_version = Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION);
    reinitializing.row_probe_version = Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16);
    validate_required_change_buffers_inner(&reinitializing, dependencies, true)
}

/// Reject a V1 stream-table relation before a refresh can mutate it.
pub(crate) fn validate_stream_table_row_identity(
    st: &crate::catalog::StreamTableMeta,
) -> Result<(), PgTrickleError> {
    let valid = Spi::get_one_with_args::<bool>(
        "SELECT a.atttypid = 'bytea'::regtype AND a.attnotnull \
           FROM pg_attribute a \
          WHERE a.attrelid = $1 AND a.attname = '__pgt_row_id' \
            AND a.attnum > 0 AND NOT a.attisdropped",
        &[st.pgt_relid.into()],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: st.pgt_id,
        source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
        buffer: "stream-table storage".to_string(),
        reason: format!("could not inspect __pgt_row_id: {e}"),
    })?
    .unwrap_or(false);

    if valid {
        Ok(())
    } else {
        Err(PgTrickleError::CdcStateInvalid {
            pgt_id: st.pgt_id,
            source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
            buffer: "stream-table storage".to_string(),
            reason: "__pgt_row_id must be BYTEA NOT NULL; V1 storage must be recreated".to_string(),
        })
    }
}

/// Generate the TRUNCATE capture function for new and rebuilt CDC triggers.
///
/// CDC capture must not issue NOTIFY: PostgreSQL serializes transactions with
/// queued notifications at COMMIT, while the scheduler independently polls
/// change buffers.
fn build_truncate_trigger_fn_sql(change_schema: &str, name: &str, sync_commit: bool) -> String {
    let sync_guard = sync_guard_sql(sync_commit);
    format!(
        "CREATE OR REPLACE FUNCTION {change_schema}.pg_trickle_cdc_truncate_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         BEGIN
             {sync_guard}
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             INSERT INTO {change_schema}.changes_{name}
                 (lsn, action, __pgt_row_id, source_xid, source_commit_at)
             VALUES (pg_current_wal_insert_lsn(), 'T',
                     pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)),
                     NULL::xid, NULL::timestamptz);
             RETURN NULL;
         END;
         $$",
    )
}

/// Create a CDC trigger on a source table.
///
/// Dispatches to statement-level (`FOR EACH STATEMENT … REFERENCING NEW TABLE
/// AS __pgt_new OLD TABLE AS __pgt_old`) or row-level (`FOR EACH ROW`) based
/// on the `pg_trickle.cdc_trigger_mode` GUC (default: `'statement'`).
///
/// The trigger function name is always `pg_trickle_cdc_fn_{oid}` regardless
/// of mode, so `CREATE OR REPLACE FUNCTION` can switch bodies without touching
/// the trigger DDL.
///
/// `pk_columns` drives the `__pgt_row_id` computation and (for statement mode) the
/// UPDATE JOIN key.  `columns` contains `(name, sql_type)` pairs for the typed
/// change-buffer columns.
pub fn create_change_trigger(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    pk_columns: &[String],
    columns: &[(String, String)],
    stable_name: &str,
) -> Result<String, PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4: Use stable_name for all trigger/function names.
    let trigger_name = format!("pg_trickle_cdc_{}", stable_name);

    // Get the fully-qualified source table name
    let source_table = resolve_relation_name(source_oid)?
        .ok_or_else(|| PgTrickleError::NotFound(format!("Table with OID {} not found", oid_u32)))?;

    // Create trigger function(s) and DML trigger(s) for the current mode.
    //
    // IMPORTANT: all builders use pg_current_wal_insert_lsn() — NOT
    // pg_current_wal_lsn().  The INSERT position advances immediately within
    // the generating transaction, guaranteeing the captured LSN is always
    // ahead of any prior frontier.  pg_current_wal_lsn() (the write position)
    // can lag behind within an uncommitted transaction and produce stale values
    // that cause silent no-op refreshes.
    //
    // PostgreSQL does NOT allow combining INSERT OR UPDATE OR DELETE in a single
    // FOR EACH STATEMENT trigger that also declares REFERENCING transition tables.
    // Statement mode therefore creates 3 per-event triggers.
    //
    // CORR-4: INSERT-only tables (e.g. pgt_refresh_history) must not receive
    // UPDATE or DELETE CDC triggers — only an INSERT trigger is registered.
    let insert_only = is_insert_only_table(source_oid);
    let mode = trigger_mode_for_source(source_oid)?;
    let buffer_key = format!("changes_{stable_name}");
    let sync_commit = buffer_uses_sync_commit(&buffer_key)?;
    match mode {
        config::CdcTriggerMode::Statement => {
            let (ins_fn, upd_fn, del_fn) = build_stmt_trigger_fn_sql(
                change_schema,
                stable_name,
                pk_columns,
                columns,
                has_immediate_primary_key(source_oid)?,
            );
            Spi::run(&with_sync_guard(&ins_fn, sync_commit)).map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to create CDC INSERT trigger function: {}",
                    e
                ))
            })?;
            if !insert_only {
                Spi::run(&with_sync_guard(&upd_fn, sync_commit)).map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC UPDATE trigger function: {}",
                        e
                    ))
                })?;
                Spi::run(&with_sync_guard(&del_fn, sync_commit)).map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC DELETE trigger function: {}",
                        e
                    ))
                })?;
            }
            Spi::run(&format!(
                "CREATE OR REPLACE TRIGGER pg_trickle_cdc_ins_{name} \
                 AFTER INSERT ON {table} \
                 REFERENCING NEW TABLE AS __pgt_new \
                 FOR EACH STATEMENT EXECUTE FUNCTION {cs}.pg_trickle_cdc_ins_fn_{name}()",
                name = stable_name,
                table = source_table,
                cs = change_schema,
            ))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to create CDC INSERT trigger on {}: {}",
                    source_table, e
                ))
            })?;
            if !insert_only {
                Spi::run(&format!(
                    "CREATE OR REPLACE TRIGGER pg_trickle_cdc_upd_{name} \
                     AFTER UPDATE ON {table} \
                     REFERENCING NEW TABLE AS __pgt_new OLD TABLE AS __pgt_old \
                     FOR EACH STATEMENT EXECUTE FUNCTION {cs}.pg_trickle_cdc_upd_fn_{name}()",
                    name = stable_name,
                    table = source_table,
                    cs = change_schema,
                ))
                .map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC UPDATE trigger on {}: {}",
                        source_table, e
                    ))
                })?;
                Spi::run(&format!(
                    "CREATE OR REPLACE TRIGGER pg_trickle_cdc_del_{name} \
                     AFTER DELETE ON {table} \
                     REFERENCING OLD TABLE AS __pgt_old \
                     FOR EACH STATEMENT EXECUTE FUNCTION {cs}.pg_trickle_cdc_del_fn_{name}()",
                    name = stable_name,
                    table = source_table,
                    cs = change_schema,
                ))
                .map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC DELETE trigger on {}: {}",
                        source_table, e
                    ))
                })?;
            }
        }
        config::CdcTriggerMode::Row => {
            let fn_sql = build_row_trigger_fn_sql(change_schema, stable_name, pk_columns, columns);
            Spi::run(&with_sync_guard(&fn_sql, sync_commit)).map_err(|e| {
                PgTrickleError::SpiError(format!("Failed to create CDC trigger function: {}", e))
            })?;
            let dml_events = if insert_only {
                "INSERT"
            } else {
                "INSERT OR UPDATE OR DELETE"
            };
            Spi::run(&format!(
                "CREATE OR REPLACE TRIGGER {trigger} \
                 AFTER {events} ON {table} \
                 FOR EACH ROW EXECUTE FUNCTION {cs}.pg_trickle_cdc_fn_{name}()",
                trigger = trigger_name,
                events = dml_events,
                table = source_table,
                cs = change_schema,
                name = stable_name,
            ))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to create CDC trigger on {}: {}",
                    source_table, e
                ))
            })?;
        }
    }

    // ── TRUNCATE capture (statement-level trigger) ──────────────────
    let truncate_fn_sql = build_truncate_trigger_fn_sql(change_schema, stable_name, sync_commit);

    Spi::run(&truncate_fn_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create CDC TRUNCATE trigger function: {}",
            e
        ))
    })?;

    let truncate_trigger_name = format!("pg_trickle_cdc_truncate_{}", stable_name);
    let create_truncate_trigger_sql = format!(
        "CREATE OR REPLACE TRIGGER {trigger}
         AFTER TRUNCATE ON {table}
         FOR EACH STATEMENT EXECUTE FUNCTION {change_schema}.pg_trickle_cdc_truncate_fn_{name}()",
        trigger = truncate_trigger_name,
        table = source_table,
        change_schema = change_schema,
        name = stable_name,
    );

    Spi::run(&create_truncate_trigger_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create CDC TRUNCATE trigger on {}: {}",
            source_table, e
        ))
    })?;

    // Return the representative trigger name (used for logging only).
    let primary_trig = match mode {
        config::CdcTriggerMode::Statement => format!("pg_trickle_cdc_ins_{}", stable_name),
        config::CdcTriggerMode::Row => trigger_name,
    };
    Ok(primary_trig)
}

/// Drop a CDC trigger and its function for a source table.
pub fn drop_change_trigger(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4/STAB-1: Try stable_name first; fall back to OID-based names for
    // backward compat with objects created before v0.32.0.
    let stable_name = get_cdc_name_for_source(source_oid);

    // Get the source table name for the trigger drop.
    let source_table = resolve_relation_name(source_oid).unwrap_or(None);

    // Drop all trigger variants using IF EXISTS — handles both row-level
    // (combined) and statement-level (per-event) triggers safely.
    if let Some(ref table) = source_table {
        // Drop stable-name triggers first, then legacy OID-based triggers.
        let all_triggers: Vec<String> = vec![
            format!("pg_trickle_cdc_{}", stable_name), // row-level combined (stable)
            format!("pg_trickle_cdc_ins_{}", stable_name), // statement INSERT (stable)
            format!("pg_trickle_cdc_upd_{}", stable_name), // statement UPDATE (stable)
            format!("pg_trickle_cdc_del_{}", stable_name), // statement DELETE (stable)
            format!("pg_trickle_cdc_truncate_{}", stable_name), // TRUNCATE (stable)
            format!("pg_trickle_cdc_{}", oid_u32),     // row-level combined (legacy)
            format!("pg_trickle_cdc_ins_{}", oid_u32), // statement INSERT (legacy)
            format!("pg_trickle_cdc_upd_{}", oid_u32), // statement UPDATE (legacy)
            format!("pg_trickle_cdc_del_{}", oid_u32), // statement DELETE (legacy)
            format!("pg_trickle_cdc_truncate_{}", oid_u32), // TRUNCATE (legacy)
        ];
        for trig in &all_triggers {
            let _ = Spi::run(&format!("DROP TRIGGER IF EXISTS {trig} ON {table}")); // nosemgrep: rust.spi.run.dynamic-format — DDL cannot be parameterized; trig is an oid_u32 integer, table is a regclass-quoted identifier.
        }
    }

    // Drop all function variants — stable-name variants first, then legacy.
    let all_fn_suffixes: Vec<String> = vec![
        format!("pg_trickle_cdc_fn_{}", stable_name), // row-level combined (stable)
        format!("pg_trickle_cdc_ins_fn_{}", stable_name), // statement INSERT (stable)
        format!("pg_trickle_cdc_upd_fn_{}", stable_name), // statement UPDATE (stable)
        format!("pg_trickle_cdc_del_fn_{}", stable_name), // statement DELETE (stable)
        format!("pg_trickle_cdc_truncate_fn_{}", stable_name), // TRUNCATE (stable)
        format!("pg_trickle_cdc_fn_{}", oid_u32),     // row-level combined (legacy)
        format!("pg_trickle_cdc_ins_fn_{}", oid_u32), // statement INSERT (legacy)
        format!("pg_trickle_cdc_upd_fn_{}", oid_u32), // statement UPDATE (legacy)
        format!("pg_trickle_cdc_del_fn_{}", oid_u32), // statement DELETE (legacy)
        format!("pg_trickle_cdc_truncate_fn_{}", oid_u32), // TRUNCATE (legacy)
    ];
    for fn_suffix in &all_fn_suffixes {
        let _ = Spi::run(&format!(
            "DROP FUNCTION IF EXISTS {cs}.{fn_s}() CASCADE",
            cs = change_schema,
            fn_s = fn_suffix,
        ));
    }

    Ok(())
}

/// Build typed column definitions for a change buffer table.
/// A44-10 (v0.43.0 — D+I schema): Build typed column definitions for the
/// change buffer table using FLAT column names (no `new_`/`old_` prefix).
///
/// Produces SQL fragments like `,"col" TYPE` for each column in the input.
/// In the D+I schema, the same flat column holds either the old value
/// (action='D' row) or the new value (action='I' row) — the `action` column
/// determines which interpretation applies.
///
/// **Previous wide schema** (< v0.43.0): each column mirrored as
/// `"new_col" TYPE, "old_col" TYPE` and UPDATE stored as a single 'U' row.
/// **D+I schema** (>= v0.43.0): flat `"col" TYPE`, UPDATE decomposed
/// into a D-row + I-row at write time in the CDC trigger.
fn build_typed_col_defs(columns: &[(String, String)]) -> String {
    columns
        .iter()
        .map(|(name, type_name)| {
            let cb_name = cb_col_name(name);
            let qname = cb_name.replace('"', "\"\"");
            format!(",\"{qname}\" {type_name}")
        })
        .collect::<Vec<_>>()
        .join("")
}

pub fn create_change_buffer_table(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    columns: &[(String, String)],
    stable_name: &str,
) -> Result<(), PgTrickleError> {
    // __pgt_row_id is always present as the complete V3 identity.
    // changed_cols is a VARBIT bitmask for UPDATE rows — bit i (leftmost=0)
    // is B'1' when column i changed. NULL for INSERT/DELETE rows.
    let pk_col = ",__pgt_row_id BYTEA NOT NULL,changed_cols VARBIT";

    // Build typed column definitions: "new_col" TYPE, "old_col" TYPE
    let typed_col_defs = build_typed_col_defs(columns);

    // Task 3.3: Determine whether to use partitioned buffer tables.
    let partitioning_mode = crate::config::pg_trickle_buffer_partitioning();
    let use_partitioning = partitioning_mode == "on"
        || (partitioning_mode == "auto" && should_auto_partition(source_oid));

    let partition_clause = if use_partitioning {
        " PARTITION BY RANGE (lsn)"
    } else {
        ""
    };

    // COR-003/ARCH-001 (v0.68.0): Use change_buffer_durability GUC to determine
    // table persistence.  Unlogged = UNLOGGED (no WAL, max throughput);
    // Logged/Sync = permanent WAL-logged table.  The Sync variant additionally
    // sets synchronous_commit at the session level but that is handled by the
    // CDC trigger execution path, not at table-creation time.
    let durability = crate::config::pg_trickle_change_buffer_durability();
    let unlogged_kw = if durability == crate::config::ChangeBufferDurability::Unlogged {
        "UNLOGGED "
    } else {
        ""
    };

    // F10 (v0.37.0): __pgt_trace_context column always included in new change buffer
    // tables. Stores the W3C traceparent from session GUC pg_trickle.trace_id at
    // trigger execution time (NULL when GUC not set). Reading/exporting trace context
    // is gated on pg_trickle.enable_trace_propagation = on at refresh time.
    // Always-on column avoids conditional trigger SQL and ALTER TABLE migrations.

    // INVARIANT: change_id uses BIGSERIAL which defaults to CACHE 1.
    // CACHE 1 is a **hard correctness requirement** — do NOT increase it.
    //
    // With CACHE > 1, backends pre-allocate sequence blocks. Two concurrent
    // transactions modifying the same row can commit in an order that
    // inverts their cached sequence values (Tx B commits first with
    // change_id=33, Tx A commits last with change_id=16). The compaction
    // and delta pipelines use ORDER BY change_id to determine first/last
    // state per PK — a cache inversion causes them to pick the stale row
    // as the final state (silent data corruption).
    //
    // With CACHE 1, nextval() is called at trigger fire time while the
    // row lock is held, so change_id order matches row-lock serialization
    // order for same-row modifications.
    //
    // The WAL/logical-decoding CDC backend is immune (uses commit-LSN
    // ordering). See: https://github.com/trickle-labs/pg-trickle/issues/536
    //
    // CITUS-4: Use stable_name instead of OID for all object names so that
    // names survive pg_dump/restore and are identical across Citus nodes.
    let sql = format!(
        "CREATE {unlogged_kw}TABLE IF NOT EXISTS {schema}.changes_{name} (\
            change_id             BIGSERIAL,\
            lsn                   PG_LSN NOT NULL,\
            action                CHAR(1) NOT NULL,\
            source_xid            XID DEFAULT pg_current_xact_id()::xid,\
            source_commit_at     TIMESTAMPTZ\
            {pk_col}\
            {typed_col_defs},\
            __pgt_trace_context   TEXT\
        ){partition_clause}",
        schema = change_schema,
        name = stable_name,
    );

    Spi::run(&sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create change buffer table: {}", e))
    })?;

    // R2: Explicitly disable RLS on change buffer tables so CDC trigger
    // inserts always succeed, regardless of any schema-level RLS settings.
    let disable_rls_sql = format!(
        "ALTER TABLE {schema}.changes_{name} DISABLE ROW LEVEL SECURITY",
        schema = change_schema,
        name = stable_name,
    );
    Spi::run(&disable_rls_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to disable RLS on change buffer: {}", e))
    })?;

    // For partitioned tables, create a default partition to accept any LSN
    // values until the first refresh cycle creates a range partition.
    if use_partitioning {
        let default_part_sql = format!(
            "CREATE TABLE IF NOT EXISTS {schema}.changes_{name}_default \
             PARTITION OF {schema}.changes_{name} DEFAULT",
            schema = change_schema,
            name = stable_name,
        );
        Spi::run(&default_part_sql).map_err(|e| {
            PgTrickleError::SpiError(format!("Failed to create default partition: {}", e))
        })?;
    }

    register_change_buffer(
        change_schema,
        &format!("changes_{stable_name}"),
        "BASE",
        source_oid.to_u32() as i64,
        durability,
    )?;

    // AA1: Probe-accelerated covering index; full identity equality remains
    // mandatory in every consumer predicate.
    // CITUS-4: Index name uses stable_name.
    let idx_sql = format!(
        "CREATE INDEX IF NOT EXISTS idx_changes_{name}_lsn_pk_cid \
         ON {schema}.changes_{name} (lsn, pgtrickle.row_probe_v1(__pgt_row_id), change_id) INCLUDE (action)",
        schema = change_schema,
        name = stable_name,
    );
    Spi::run(&idx_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create change buffer index: {}", e))
    })?;

    Ok(())
}

// ── ST-to-ST Change Buffer Infrastructure (Phase 8) ────────────────────

/// Create a change buffer table for a stream table source.
///
/// ST change buffers use `changes_pgt_{pgt_id}` naming to avoid collision
/// with base-table buffers (`changes_{oid}`). With the A44-10 D+I schema,
/// both base-table and ST change buffers share the same flat column layout
/// — flat `"col" TYPE` columns, `action ∈ {'I','D'}`.
///
/// `columns` are the output columns of the upstream ST (name, type pairs).
pub fn create_st_change_buffer_table(
    pgt_id: i64,
    change_schema: &str,
    columns: &[(String, String)],
) -> Result<(), PgTrickleError> {
    // A44-10: Use the same flat column schema as base-table buffers.
    let typed_col_defs = build_typed_col_defs(columns);

    // COR-003/ARCH-001 (v0.68.0): Use change_buffer_durability GUC.
    let durability = crate::config::pg_trickle_change_buffer_durability();
    let unlogged_kw = if durability == crate::config::ChangeBufferDurability::Unlogged {
        "UNLOGGED "
    } else {
        ""
    };

    // INVARIANT: change_id BIGSERIAL must use CACHE 1 (the default).
    // See the base-table change buffer comment above for the full
    // rationale — increasing CACHE causes sequence-cache inversion that
    // silently corrupts compaction and delta ordering. Ref: issue #536.
    let sql = format!(
        "CREATE {unlogged_kw}TABLE IF NOT EXISTS {schema}.changes_pgt_{id} (\
            change_id             BIGSERIAL,\
            lsn                   PG_LSN NOT NULL,\
            action                CHAR(1) NOT NULL,\
            source_xid            XID,\
            source_commit_at     TIMESTAMPTZ,\
            __pgt_row_id               BYTEA NOT NULL\
            {typed_col_defs},\
            __pgt_trace_context   TEXT\
        )",
        schema = change_schema,
        id = pgt_id,
    );

    Spi::run(&sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create ST change buffer table: {}", e))
    })?;

    // Disable RLS on ST change buffer
    let disable_rls_sql = format!(
        "ALTER TABLE {schema}.changes_pgt_{id} DISABLE ROW LEVEL SECURITY",
        schema = change_schema,
        id = pgt_id,
    );
    Spi::run(&disable_rls_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to disable RLS on ST change buffer: {}", e))
    })?;

    register_change_buffer(
        change_schema,
        &format!("changes_pgt_{pgt_id}"),
        "STREAM_TABLE",
        pgt_id,
        durability,
    )?;

    // Covering index matching base-table buffer pattern
    let idx_sql = format!(
        "CREATE INDEX IF NOT EXISTS idx_changes_pgt_{id}_lsn_pk_cid \
         ON {schema}.changes_pgt_{id} (lsn, pgtrickle.row_probe_v1(__pgt_row_id), change_id) INCLUDE (action)",
        schema = change_schema,
        id = pgt_id,
    );
    Spi::run(&idx_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create ST change buffer index: {}", e))
    })?;

    Ok(())
}

/// Drop the change buffer table for a stream table source.
pub fn drop_st_change_buffer_table(pgt_id: i64, change_schema: &str) -> Result<(), PgTrickleError> {
    let sql = format!(
        "DROP TABLE IF EXISTS {schema}.changes_pgt_{id} CASCADE",
        schema = change_schema,
        id = pgt_id,
    );
    Spi::run(&sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to drop ST change buffer table: {}", e))
    })?;
    Spi::run_with_args(
        "DELETE FROM pgtrickle.pgt_change_buffers \
         WHERE source_kind = 'STREAM_TABLE' AND source_id = $1",
        &[pgt_id.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to remove ST change buffer registry row: {}",
            e
        ))
    })?;
    Ok(())
}

/// Check whether a ST change buffer table exists.
pub fn has_st_change_buffer(pgt_id: i64, change_schema: &str) -> bool {
    Spi::get_one::<bool>(&format!(
        "SELECT EXISTS(\
           SELECT 1 FROM pg_class c \
           JOIN pg_namespace n ON n.oid = c.relnamespace \
           WHERE n.nspname = '{schema}' \
             AND c.relname = 'changes_pgt_{id}'\
         )",
        schema = change_schema,
        id = pgt_id,
    ))
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

/// Resolve the output columns of a stream table for ST change buffer creation.
///
/// Returns `(column_name, column_type)` pairs from the ST's storage table,
/// excluding internal columns (`__pgt_row_id`, `__pgt_count`, etc.).
pub fn resolve_st_output_columns(
    pgt_relid: pg_sys::Oid,
) -> Result<Vec<(String, String)>, PgTrickleError> {
    let columns = Spi::connect(|client| {
        let table = client
            .select(
                "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod) AS type_name \
                 FROM pg_attribute a \
                 WHERE a.attrelid = $1 \
                   AND a.attnum > 0 \
                   AND NOT a.attisdropped \
                   AND NOT starts_with(a.attname::text, '__pgt_') \
                 ORDER BY a.attnum",
                None,
                &[pgt_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut cols = Vec::new();
        for row in table {
            let name = row
                .get::<String>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let typ = row
                .get::<String>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_else(|| "text".to_string());
            cols.push((name, typ));
        }
        Ok(cols)
    })?;
    Ok(columns)
}

/// Ensure a ST change buffer exists for an upstream ST that has downstream consumers.
///
/// Called when a new dependency is created (create_stream_table with ST source)
/// or during upgrade migration. Idempotent — skips if buffer already exists.
pub fn ensure_st_change_buffer(
    upstream_pgt_id: i64,
    upstream_pgt_relid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    if has_st_change_buffer(upstream_pgt_id, change_schema) {
        return Ok(());
    }

    let columns = resolve_st_output_columns(upstream_pgt_relid)?;
    create_st_change_buffer_table(upstream_pgt_id, change_schema, &columns)
}

/// Count consumers that require a stream-table change buffer.
pub fn count_downstream_st_consumers(pgt_id: i64) -> Result<i64, PgTrickleError> {
    // IMMEDIATE dependants consume changes through IVM triggers, not this
    // buffer. Output-delta consumers still require the same durable capture.
    // Read both consumer classes in one catalog snapshot. A failed query
    // still propagates rather than being interpreted as no consumers.
    Spi::get_one_with_args::<i64>(
        "SELECT (SELECT COUNT(*)::bigint FROM pgtrickle.pgt_dependencies \
         WHERE source_relid = (\
             SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1\
         ) AND source_type = 'STREAM_TABLE' \
           AND EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_stream_tables downstream \
             WHERE downstream.pgt_id = pgt_dependencies.pgt_id \
               AND downstream.refresh_mode <> 'IMMEDIATE'\
           )) + CASE WHEN EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_output_delta_consumers \
             WHERE pgt_id = $1 AND state <> 'DROPPED'\
           ) THEN 1::bigint ELSE 0::bigint END",
        &[pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("downstream consumer discovery: {e}")))?
    .ok_or_else(|| PgTrickleError::InternalError("downstream consumer count returned NULL".into()))
}

// QUAL-3: CompactionResult moved to src/cdc/compact.rs.
pub use compact::CompactionResult;

/// C-4: Compact a change buffer to the minimal endpoint actions per
/// `__pgt_row_id`, removing net-zero histories and superseded events.
///
/// COR-4: Returns [`CompactionResult`] instead of `Result<i64>` so callers
/// can distinguish "contended" from "nothing to compact".
///
/// Uses `pg_try_advisory_xact_lock` to serialise with concurrent refresh
/// operations — if the lock cannot be acquired, returns `Contended`.
///
/// **Safety:** Uses `change_id` (the BIGSERIAL primary key) for deletion,
/// never `ctid` which is unstable under concurrent VACUUM.
pub fn compact_change_buffer(
    change_schema: &str,
    source_oid: u32,
    prev_lsn: &str,
    new_lsn: &str,
) -> Result<CompactionResult, PgTrickleError> {
    let threshold = crate::config::pg_trickle_compact_threshold();
    if threshold <= 0 {
        return Ok(CompactionResult::BelowThreshold);
    }

    // CITUS-4: Use stable buffer name (v0.32.0+).
    let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid));

    // Quick count check — skip if below threshold.
    let pending_count: i64 = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM (\
           SELECT 1 FROM \"{schema}\".{buf} \
           WHERE action IN ('I', 'D') \
             AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn \
           LIMIT {limit}\
         ) __pgt_cnt",
        schema = change_schema,
        buf = buf_name,
        limit = threshold + 1,
    ))
    .unwrap_or(Some(0))
    .unwrap_or(0);

    if pending_count <= threshold {
        return Ok(CompactionResult::BelowThreshold);
    }

    // ponytail: keep shared/keyless histories intact; compact them only with
    // a multiplicity-preserving algorithm that respects every consumer frontier.
    let (has_immediate_unique_identity, has_single_consumer, has_truncate_barrier) = Spi::connect(
        |client| {
            let facts = client
                .select(
                    &format!(
                        "SELECT EXISTS (SELECT 1 FROM pg_constraint
                                        WHERE conrelid = $1 AND contype = 'p' AND NOT condeferrable),
                                (SELECT count(DISTINCT pgt_id) FROM pgtrickle.pgt_dependencies
                                 WHERE source_relid = $1) = 1,
                                EXISTS (SELECT 1 FROM \"{schema}\".{buffer}
                                        WHERE action = 'T'
                                          AND lsn > '{prev_lsn}'::pg_lsn
                                          AND lsn <= '{new_lsn}'::pg_lsn)",
                        schema = change_schema,
                        buffer = buf_name,
                    ),
                    None,
                    &[pg_sys::Oid::from(source_oid).into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let row = facts.first();
            Ok::<_, PgTrickleError>((
                row.get::<bool>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
            ))
        },
    )?;
    let can_compact = crate::cdc_elision::can_compact_history(
        has_immediate_unique_identity,
        has_single_consumer,
        has_truncate_barrier,
    );
    if !can_compact {
        return Ok(CompactionResult::BelowThreshold);
    }

    // Advisory lock keyed on source OID to serialise with refresh.
    // Use a fixed namespace offset to avoid collisions with other locks.
    let lock_key = 0x5047_5400_i64 | (source_oid as i64);
    let got_lock = Spi::get_one_with_args::<bool>(
        "SELECT pg_try_advisory_xact_lock($1::bigint)",
        &[lock_key.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false);

    if !got_lock {
        pgrx::debug1!(
            "[pg_trickle] C-4: skipping compaction for changes_{} (advisory lock busy)",
            source_oid,
        );
        // COR-4: Return Contended instead of Ok(0) so callers can observe lock contention.
        crate::shmem::increment_cdc_compact_contended();
        return Ok(CompactionResult::Contended);
    }

    // Keep the minimal endpoints for each identity: nothing for I→D, both for
    // D→I, only the last row for I→I, and only the first row for D→D.
    let prune_predicate =
        crate::cdc_elision::compaction_prune_sql("first_act", "last_act", "rn_asc", "rn_desc");
    let compact_sql = format!(
        "DELETE FROM \"{schema}\".{buf} \
         WHERE change_id IN (\
           SELECT change_id FROM (\
             SELECT change_id, \
                    ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id) AS rn_asc, \
                    ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id DESC) AS rn_desc, \
                    FIRST_VALUE(action) OVER (\
                      PARTITION BY __pgt_row_id ORDER BY change_id\
                    ) AS first_act, \
                    LAST_VALUE(action) OVER (\
                      PARTITION BY __pgt_row_id ORDER BY change_id \
                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING\
                    ) AS last_act \
             FROM \"{schema}\".{buf} \
             WHERE action IN ('I', 'D') \
               AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn\
           ) __pgt_ranked \
           WHERE {prune_predicate}\
         )",
        schema = change_schema,
        buf = buf_name,
        prune_predicate = prune_predicate,
    );

    let deleted = Spi::connect_mut(|client| {
        let result = client
            .update(&compact_sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(format!("C-4 compaction failed: {}", e)))?;
        Ok::<i64, PgTrickleError>(result.len() as i64)
    })?;

    if deleted > 0 {
        pgrx::info!(
            "[pg_trickle] C-4: compacted changes_{} — removed {} rows ({} pending → {})",
            source_oid,
            deleted,
            pending_count,
            pending_count - deleted,
        );
    }

    Ok(CompactionResult::Compacted(deleted))
}

/// DAG-5: Compact an ST change buffer (`changes_pgt_{pgt_id}`).
///
/// Applies the same net-effect computation as [`compact_change_buffer`] to
/// ST-to-ST change buffers. During rapid-fire upstream refreshes, multiple
/// rounds of I/D pairs for the same `__pgt_row_id` accumulate between downstream
/// reads. This function:
///
/// Keeps the minimal endpoints for each `__pgt_row_id`: none for I→D, both for
/// D→I, only the last row for I→I, and only the first row for D→D.
///
/// Called from `execute_refresh()` before the downstream reads its ST sources'
/// change buffers. Uses the same compaction threshold as base-table compaction.
pub fn compact_st_change_buffer(
    change_schema: &str,
    pgt_id: i64,
    prev_lsn: &str,
    new_lsn: &str,
) -> Result<i64, PgTrickleError> {
    let threshold = crate::config::pg_trickle_compact_threshold();
    if threshold <= 0 {
        return Ok(0);
    }

    // Quick count check — skip if below threshold.
    let pending_count: i64 = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM (\
           SELECT 1 FROM \"{schema}\".changes_pgt_{id} \
           WHERE action IN ('I', 'D') \
             AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn \
           LIMIT {limit}\
         ) __pgt_cnt",
        schema = change_schema,
        id = pgt_id,
        limit = threshold + 1,
    ))
    .unwrap_or(Some(0))
    .unwrap_or(0);

    if pending_count <= threshold {
        return Ok(0);
    }

    // The row-id index is the ST equivalent of a source primary key. Keep the
    // same verified one-consumer and no-reset-window gate for both buffers.
    let (has_immediate_unique_identity, has_single_consumer, has_truncate_barrier) = Spi::connect(
        |client| {
            let facts = client
                .select(
                    &format!(
                        "SELECT EXISTS (
                             SELECT 1 FROM pgtrickle.pgt_stream_tables st
                             JOIN pg_index i ON i.indrelid = st.pgt_relid
                             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                             WHERE st.pgt_id = $1 AND a.attname = '__pgt_row_id'
                               AND i.indisunique AND i.indisvalid AND i.indimmediate
                               AND i.indnkeyatts = 1 AND i.indpred IS NULL AND i.indexprs IS NULL
                         ),
                         (SELECT count(DISTINCT dep.pgt_id)
                          FROM pgtrickle.pgt_dependencies dep
                          JOIN pgtrickle.pgt_stream_tables st ON st.pgt_relid = dep.source_relid
                          WHERE st.pgt_id = $1) = 1,
                         EXISTS (SELECT 1 FROM \"{schema}\".changes_pgt_{id}
                                 WHERE action = 'T'
                                   AND lsn > '{prev_lsn}'::pg_lsn
                                   AND lsn <= '{new_lsn}'::pg_lsn)",
                        schema = change_schema,
                        id = pgt_id,
                    ),
                    None,
                    &[pgt_id.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let row = facts.first();
            Ok::<_, PgTrickleError>((
                row.get::<bool>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
            ))
        },
    )?;
    let can_compact = crate::cdc_elision::can_compact_history(
        has_immediate_unique_identity,
        has_single_consumer,
        has_truncate_barrier,
    );
    if !can_compact {
        return Ok(0);
    }

    // Advisory lock keyed on pgt_id to serialise with refresh.
    // Use a different namespace offset from base-table compaction to avoid collisions.
    let lock_key = compact_st_advisory_lock_key(pgt_id);
    let got_lock = Spi::get_one_with_args::<bool>(
        "SELECT pg_try_advisory_xact_lock($1::bigint)",
        &[lock_key.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false);

    if !got_lock {
        pgrx::debug1!(
            "[pg_trickle] DAG-5: skipping ST buffer compaction for changes_pgt_{} (advisory lock busy)",
            pgt_id,
        );
        return Ok(0);
    }

    let compact_sql = build_st_compact_sql(change_schema, pgt_id, prev_lsn, new_lsn);

    let deleted = Spi::connect_mut(|client| {
        let result = client.update(&compact_sql, None, &[]).map_err(|e| {
            PgTrickleError::SpiError(format!("DAG-5 ST buffer compaction failed: {}", e))
        })?;
        Ok::<i64, PgTrickleError>(result.len() as i64)
    })?;

    if deleted > 0 {
        pgrx::info!(
            "[pg_trickle] DAG-5: compacted changes_pgt_{} — removed {} rows ({} pending → {})",
            pgt_id,
            deleted,
            pending_count,
            pending_count - deleted,
        );
    }

    Ok(deleted)
}

/// DAG-5: Build the compaction SQL for an ST change buffer.
///
/// Pure function for unit-testability. Generates a DELETE that retains only
/// the minimal endpoint events for each `__pgt_row_id` history.
fn build_st_compact_sql(change_schema: &str, pgt_id: i64, prev_lsn: &str, new_lsn: &str) -> String {
    let prune_predicate =
        crate::cdc_elision::compaction_prune_sql("first_act", "last_act", "rn_asc", "rn_desc");
    format!(
        "DELETE FROM \"{schema}\".changes_pgt_{id} \
         WHERE change_id IN (\
           SELECT change_id FROM (\
             SELECT change_id, \
                    ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id) AS rn_asc, \
                    ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id DESC) AS rn_desc, \
                    FIRST_VALUE(action) OVER (\
                      PARTITION BY __pgt_row_id ORDER BY change_id\
                    ) AS first_act, \
                    LAST_VALUE(action) OVER (\
                      PARTITION BY __pgt_row_id ORDER BY change_id \
                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING\
                    ) AS last_act \
             FROM \"{schema}\".changes_pgt_{id} \
             WHERE action IN ('I', 'D') \
               AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn\
           ) __pgt_ranked \
           WHERE {prune_predicate}\
         )",
        schema = change_schema,
        id = pgt_id,
        prune_predicate = prune_predicate,
    )
}

/// DAG-5: Compute the advisory lock key for ST buffer compaction.
///
/// Uses a different namespace offset (0x5047_5500) from base-table compaction
/// (0x5047_5400) to avoid collisions.
fn compact_st_advisory_lock_key(pgt_id: i64) -> i64 {
    0x5047_5500_i64 | pgt_id
}

/// Task 3.3: Check whether the given source table's effective refresh schedule
/// warrants auto-partitioning (>= 30 s).
fn should_auto_partition(source_oid: pg_sys::Oid) -> bool {
    // Look up schedules for all stream tables that depend on this source.
    // If ALL consumers refresh at >= 30 s intervals, the DDL overhead per
    // cycle is worthwhile.
    let default_secs = crate::config::pg_trickle_default_schedule_seconds() as i64;

    let schedules: Vec<Option<String>> = Spi::connect(|client| {
        let table = client
            .select(
                &format!(
                    "SELECT s.schedule::text AS sched \
                     FROM pgtrickle.pgt_stream_tables s \
                     JOIN pgtrickle.pgt_dependencies d ON d.pgt_id = s.pgt_id \
                     WHERE d.source_relid = {oid} AND d.source_type = 'TABLE'",
                    oid = source_oid.to_u32(),
                ),
                None,
                &[],
            )
            .ok()?;
        let mut v = Vec::new();
        for row in table {
            v.push(row.get_by_name::<String, _>("sched").ok().flatten());
        }
        Some(v)
    })
    .unwrap_or_default();

    if schedules.is_empty() {
        return false;
    }

    // Parse each schedule text into seconds; treat unparseable schedules
    // (cron, 'calculated', NULL) as the global default.
    let min_secs = schedules
        .iter()
        .map(|s| {
            s.as_deref()
                .and_then(|txt| crate::api::parse_duration(txt).ok())
                .unwrap_or(default_secs)
        })
        .min()
        .unwrap_or(0);

    min_secs >= 30
}

/// Task 3.3: Check if a change buffer table is partitioned.
pub fn is_buffer_partitioned(change_schema: &str, source_oid: u32) -> bool {
    let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid));
    Spi::get_one::<bool>(&format!(
        "SELECT c.relkind = 'p' \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{buf_name}'",
        schema = change_schema,
        buf_name = buf_name,
    ))
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

/// Task 3.3: Detach and drop consumed partitions from a partitioned buffer table.
///
/// After a refresh cycle consumes all changes up to `safe_lsn`, any
/// partitions whose upper bound is <= `safe_lsn` are fully consumed and
/// can be detached + dropped.  This is O(1) — no VACUUM needed.
///
/// The default partition is never detached.
pub fn detach_consumed_partitions(
    change_schema: &str,
    source_oid: u32,
    safe_lsn: &str,
) -> Result<u32, PgTrickleError> {
    // Find child partitions with range upper bound <= safe_lsn.
    // pg_catalog.pg_partition_upper_bound() is PG 14+ but we need to
    // parse pg_get_expr(relpartbound) for portability.
    //
    // Partition naming convention: changes_{oid}_p{seq}
    // Each has a bound like: FOR VALUES FROM ('X/Y') TO ('A/B')
    // We find partitions whose upper bound <= safe_lsn.
    let partitions: Vec<(String, String)> = Spi::connect(|client| {
        let sql = format!(
            "SELECT c.relname::text, \
                    pg_get_expr(c.relpartbound, c.oid)::text AS bound_expr \
             FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE i.inhparent = ('{schema}.{buf_name}')::regclass \
               AND n.nspname = '{schema}' \
               AND c.relname != '{buf_name}_default'",
            schema = change_schema,
            buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid)),
        );
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut parts = Vec::new();
        for row in result {
            let name: String = row.get(1).unwrap_or(None).unwrap_or_default();
            let bound: String = row.get(2).unwrap_or(None).unwrap_or_default();
            parts.push((name, bound));
        }
        Ok::<_, PgTrickleError>(parts)
    })?;

    let mut detached = 0u32;
    for (part_name, bound_expr) in &partitions {
        // Parse upper bound from "FOR VALUES FROM ('X/Y') TO ('A/B')"
        let upper = match parse_partition_upper_bound(bound_expr) {
            Some(u) => u,
            None => continue,
        };

        // Compare: upper_bound <= safe_lsn
        let is_consumed =
            Spi::get_one::<bool>(&format!("SELECT '{upper}'::pg_lsn <= '{safe_lsn}'::pg_lsn",))
                .unwrap_or(Some(false))
                .unwrap_or(false);

        if is_consumed {
            // CONCURRENTLY is not available inside a transaction, so use
            // plain DETACH + DROP.
            let detach_sql = format!(
                "ALTER TABLE \"{schema}\".\"{buf_name}\" DETACH PARTITION \"{schema}\".\"{part}\"",
                schema = change_schema,
                buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid)),
                part = part_name,
            );
            if let Err(e) = Spi::run(&detach_sql) {
                pgrx::warning!(
                    "[pg_trickle] Failed to detach partition {}: {}",
                    part_name,
                    e
                );
                continue;
            }
            let drop_sql = format!(
                "DROP TABLE IF EXISTS \"{schema}\".\"{part}\"",
                schema = change_schema,
                part = part_name,
            );
            if let Err(e) = Spi::run(&drop_sql) {
                pgrx::warning!(
                    "[pg_trickle] Failed to drop detached partition {}: {}",
                    part_name,
                    e
                );
            }
            detached += 1;
        }
    }

    Ok(detached)
}

/// Parse the upper bound LSN from a partition bound expression.
///
/// Input format: `FOR VALUES FROM ('0/1234') TO ('0/5678')`
/// Returns: `Some("0/5678")`
fn parse_partition_upper_bound(bound_expr: &str) -> Option<String> {
    // Look for "TO ('" and extract the LSN between the quotes.
    let to_idx = bound_expr.find("TO ('")?;
    let start = to_idx + 5; // skip "TO ('"
    let rest = &bound_expr[start..];
    let end = rest.find("')")?;
    Some(rest[..end].to_string())
}

/// Task 3.5: Extend an existing change buffer table after ADD COLUMN DDL on the
/// source table, and rebuild the CDC trigger function in-place — without a full
/// ST reinitialize.
///
/// For each source column that does **not** yet have a corresponding `new_<col>`
/// column in the change buffer:
/// - `ALTER TABLE changes_{oid} ADD COLUMN IF NOT EXISTS "new_<col>" <type>`
/// - `ALTER TABLE changes_{oid} ADD COLUMN IF NOT EXISTS "old_<col>" <type>`
///
/// After the buffer is extended the CDC trigger function is recreated via
/// `rebuild_cdc_trigger_function`, and the stored column snapshot is refreshed
/// so that the next DDL event picks up the new baseline correctly.
pub fn alter_change_buffer_add_columns(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    pgt_id: i64,
) -> Result<(), PgTrickleError> {
    // Resolve current source columns.
    let source_cols = resolve_source_column_defs(source_oid)?;

    // Resolve the buffer base name (stable name or OID fallback).
    let buf_base = buffer_base_name_for_oid(source_oid);

    // Query existing columns in the change buffer.
    let buffer_table = format!("{}.{}", change_schema, buf_base);
    let existing_sql = format!(
        "SELECT attname::text FROM pg_attribute \
         WHERE attrelid = '{}'::regclass AND attnum > 0 AND NOT attisdropped",
        buffer_table.replace('\'', "''"),
    );
    let existing_set: std::collections::HashSet<String> = Spi::connect(|client| {
        let rows = client
            .select(&existing_sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut s = std::collections::HashSet::new();
        for row in rows {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            s.insert(name);
        }
        Ok(s)
    })?;

    // For each source column missing from the buffer, add both new_ and old_ variants.
    // Ensure changed_cols VARBIT column exists (WB-1: migrated from BIGINT).
    if !existing_set.contains("changed_cols") {
        let add_sql = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS changed_cols VARBIT",
            schema = change_schema,
            buf = buf_base,
        );
        if let Err(e) = Spi::run(&add_sql) {
            pgrx::debug1!(
                "[pg_trickle] alter_change_buffer_add_columns: failed to add changed_cols: {e}"
            );
        }
    } else {
        // atttypid 20 = int8 (BIGINT). NULL-out existing rows — changed_cols
        // is a performance hint only; losing old bitmasks is safe.
        let is_bigint: bool = Spi::get_one::<bool>(&format!(
            "SELECT a.atttypid = 20 \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{schema}' AND c.relname = '{buf}' \
             AND a.attname = 'changed_cols' AND a.attnum > 0 AND NOT a.attisdropped",
            schema = change_schema,
            buf = buf_base,
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false);
        if is_bigint {
            let migrate_sql = format!(
                "ALTER TABLE {schema}.{buf} \
                 ALTER COLUMN changed_cols TYPE VARBIT USING NULL",
                schema = change_schema,
                buf = buf_base,
            );
            if let Err(e) = Spi::run(&migrate_sql) {
                pgrx::debug1!(
                    "[pg_trickle] alter_change_buffer_add_columns: \
                     failed to migrate changed_cols to VARBIT: {e}"
                );
            }
        }
    }

    // F10 (v0.37.0): Ensure __pgt_trace_context column exists (upgrade migration path).
    // Fresh change buffers created in v0.37.0+ always have the column; buffers from
    // v0.36.0 or earlier need the column added here so the rebuilt trigger function works.
    if !existing_set.contains("__pgt_trace_context") {
        let add_trace_sql = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS __pgt_trace_context TEXT",
            schema = change_schema,
            buf = buf_base,
        );
        if let Err(e) = Spi::run(&add_trace_sql) {
            pgrx::debug1!(
                "[pg_trickle] alter_change_buffer_add_columns: \
                 failed to add __pgt_trace_context: {e}"
            );
        }
    }

    // v0.90.0: provenance is nullable so existing buffered rows remain safe
    // but are excluded from exact freshness samples.
    if !existing_set.contains("source_xid") {
        let add_source_xid = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS source_xid XID",
            schema = change_schema,
            buf = buf_base,
        );
        Spi::run(&add_source_xid).map_err(|e| {
            PgTrickleError::SpiError(format!("Failed to add source_xid to change buffer: {e}"))
        })?;
    }
    if !existing_set.contains("source_commit_at") {
        let add_source_commit = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS source_commit_at TIMESTAMPTZ",
            schema = change_schema,
            buf = buf_base,
        );
        Spi::run(&add_source_commit).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "Failed to add source_commit_at to change buffer: {e}"
            ))
        })?;
    }

    for (col_name, col_type) in &source_cols {
        // A44-10 (D+I schema): add flat column "col" instead of "new_col"/"old_col".
        // Use cb_col_name() so reserved names (e.g. "action") are stored as "__usr_action".
        let cb_name = cb_col_name(col_name);
        if !existing_set.contains(cb_name.as_str()) {
            let qcol = cb_name.replace('"', "\"\"");
            let qtype = col_type.as_str();
            let add_flat = format!(
                "ALTER TABLE {schema}.{buf} \
                 ADD COLUMN IF NOT EXISTS \"{qcol}\" {qtype}",
                schema = change_schema,
                buf = buf_base,
            );
            Spi::run(&add_flat).map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to add {} column to change buffer: {}",
                    col_name, e
                ))
            })?;
        }
    }

    // Rebuild CDC trigger function to capture the new columns.
    rebuild_cdc_trigger_function(source_oid, change_schema)?;

    // Refresh stored column snapshot so the next DDL event uses the updated baseline.
    if let Err(e) = crate::catalog::store_column_snapshot_for_pgt_id(pgt_id, source_oid) {
        pgrx::debug1!(
            "[pg_trickle] alter_change_buffer_add_columns: failed to refresh snapshot for ST {}: {}",
            pgt_id,
            e
        );
    }

    Ok(())
}

// ── PK hash helpers ─────────────────────────────────────────────────

/// Resolve all user column definitions for a source table.
///
/// Returns `(column_name, sql_type_name)` pairs using `format_type()` to
/// get the full SQL type including modifiers (e.g. `numeric`, `character varying(100)`).
///
/// Used by `create_change_buffer_table()` and `create_change_trigger()`
/// to generate typed change buffer columns and per-column trigger INSERTs.
pub fn resolve_source_column_defs(
    source_oid: pg_sys::Oid,
) -> Result<Vec<(String, String)>, PgTrickleError> {
    let sql = format!(
        "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) \
         FROM pg_attribute a \
         WHERE a.attrelid = {} AND a.attnum > 0 AND NOT a.attisdropped \
           AND a.attgenerated = '' \
         ORDER BY a.attnum",
        source_oid.to_u32(),
    );

    Spi::connect(|client| {
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut cols = Vec::new();
        for row in result {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let type_name: String = row
                .get(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_else(|| "text".to_string());
            cols.push((name, type_name));
        }
        Ok(cols)
    })
}

/// Resolves the subset of columns required by all downstream stream tables for
/// CDC capture of `source_oid` (F15: Selective CDC Column Capture).
///
/// ## Algorithm
/// 1. Query `pgt_dependencies` for the **union** of `columns_used` across every
///    ST that lists `source_oid` as a base-table dependency.
/// 2. If any ST has `columns_used = NULL` (meaning "all columns", e.g. `SELECT *`),
///    fall back to the full column list to avoid silently dropping needed columns.
/// 3. Always include PK columns (required for `__pgt_row_id` computation and row
///    identity in the change buffer — dropping them would break CDC correctness).
/// 4. Filter `resolve_source_column_defs` to the union ∪ PK set and return only
///    those (column_name, type) pairs in original table ordinal order.
///
/// When the catalog contains no dependencies yet (first-time setup before the
/// ST row has been written), `union_referenced_columns_for_source` returns `None`
/// and this function also falls back to full capture.
pub fn resolve_referenced_column_defs(
    source_oid: pg_sys::Oid,
) -> Result<Vec<(String, String)>, PgTrickleError> {
    // Step 1: ask the catalog for the minimal column set across all downstream STs.
    let maybe_referenced =
        crate::catalog::StDependency::union_referenced_columns_for_source(source_oid)?;

    let referenced = match maybe_referenced.as_deref() {
        // NULL in any row, no rows, or empty list → we cannot safely omit anything.
        None | Some([]) => return resolve_source_column_defs(source_oid),
        Some(cols) => cols.to_vec(),
    };

    // Step 2: always include PK columns.
    let pk_cols = resolve_pk_columns(source_oid)?;

    // Quoted PostgreSQL identifiers are case-sensitive. Keep the catalog and
    // parser spellings exact; unquoted identifiers have already been folded by
    // PostgreSQL before they reach this path.
    let mut keep: std::collections::HashSet<String> = referenced.iter().cloned().collect();
    for pk in &pk_cols {
        keep.insert(pk.clone());
    }

    // Step 3: filter the full column list to the keep set, preserving ordinal order.
    let all_cols = resolve_source_column_defs(source_oid)?;
    let filtered: Vec<(String, String)> = all_cols
        .into_iter()
        .filter(|(name, _)| keep.contains(name))
        .collect();

    // Safety: if the filter would drop all columns (should not happen), fall back.
    if filtered.is_empty() {
        return resolve_source_column_defs(source_oid);
    }

    Ok(filtered)
}

/// Returns `true` when F15 selective capture would restrict the tracked columns
/// for `source_oid` (i.e. not every column on the source is needed).
///
/// Used in monitoring and explain output to indicate that column-level pruning
/// is active for a given source table.
pub fn is_selective_capture_active(source_oid: pg_sys::Oid) -> bool {
    // Selective capture is active when the union of referenced columns is
    // a strict subset of the full column list.
    let Ok(Some(referenced)) =
        crate::catalog::StDependency::union_referenced_columns_for_source(source_oid)
    else {
        return false;
    };
    let Ok(pk_cols) = resolve_pk_columns(source_oid) else {
        return false;
    };
    let Ok(all_cols) = resolve_source_column_defs(source_oid) else {
        return false;
    };
    let mut keep: std::collections::HashSet<String> = referenced.iter().cloned().collect();
    for pk in &pk_cols {
        keep.insert(pk.clone());
    }
    keep.len() < all_cols.len()
}

/// Deferred keys cannot pair statement transition rows by key within a transaction.
pub fn has_immediate_primary_key(source_oid: pg_sys::Oid) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
         WHERE conrelid=$1 AND contype='p' AND NOT condeferrable)",
        &[source_oid.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "source {} key constraints: {e}",
            source_oid.to_u32()
        ))
    })
    .map(|found| found.unwrap_or(false))
}

/// Resolve primary key column names in key order; missing keys return an empty list.
pub fn resolve_pk_columns(source_oid: pg_sys::Oid) -> Result<Vec<String>, PgTrickleError> {
    let sql = format!(
        "SELECT a.attname::text \
         FROM pg_constraint c \
         JOIN pg_attribute a ON a.attrelid = c.conrelid \
           AND a.attnum = ANY(c.conkey) \
         WHERE c.conrelid = {} AND c.contype = 'p' \
         ORDER BY array_position(c.conkey, a.attnum)",
        source_oid.to_u32(),
    );

    Spi::connect(|client| {
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut pk_cols = Vec::new();
        for row in result {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            pk_cols.push(name);
        }
        Ok(pk_cols)
    })
}

/// RLS-3: Return the schema-qualified name of the first relation among
/// `oids` that has row-level security enabled, or `None` if none do.
///
/// Differential and IMMEDIATE maintenance can only check whether a row is
/// visible in the *current* state of a source table — they cannot
/// reconstruct whether an old row image was ever visible to the stream
/// owner before a policy-relevant UPDATE/DELETE. Callers use this to keep
/// RLS-protected sources on FULL refresh, which always re-evaluates the
/// defining query under the owner's current row_security from scratch.
pub(crate) fn first_rls_enabled_source(oids: &[u32]) -> Result<Option<String>, PgTrickleError> {
    for &oid in oids {
        let found = Spi::connect(|client| {
            let mut rows = client
                .select(
                    "SELECT format('%I.%I', n.nspname, c.relname) \
                     FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE c.oid = $1 AND c.relrowsecurity",
                    None,
                    &[pg_sys::Oid::from(oid).into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            rows.next()
                .map(|row| {
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError(
                                "RLS source name unexpectedly returned NULL".into(),
                            )
                        })
                })
                .transpose()
        })?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// Return the first RLS-enabled source that the given role cannot bypass.
/// PostgreSQL roles with `rolsuper` or `rolbypassrls` bypass RLS even when a
/// table has `FORCE ROW LEVEL SECURITY` set.
pub(crate) fn first_rls_source_for_role(
    oids: &[u32],
    role_oid: pg_sys::Oid,
) -> Result<Option<String>, PgTrickleError> {
    let bypasses_rls = Spi::get_one_with_args::<bool>(
        "SELECT rolsuper OR rolbypassrls \
           FROM pg_catalog.pg_roles \
          WHERE oid = $1",
        &[role_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if bypasses_rls {
        Ok(None)
    } else {
        first_rls_enabled_source(oids)
    }
}

/// Build PL/pgSQL expressions for computing `__pgt_row_id` in a CDC trigger.
///
/// Returns `(new_expr, old_expr)` — the expression using NEW record keys
/// and the expression using OLD record keys respectively.
///
/// For a single-column PK `id`, emits a typed `SCAN_KEY` record identity.
///
/// **S10 — Keyless tables:** When `pk_columns` is empty, computes an
/// all-column content hash from `all_columns` so that every row gets a
/// meaningful `__pgt_row_id` even without a primary key.
fn build_pk_hash_trigger_exprs(
    pk_columns: &[String],
    all_columns: &[(String, String)],
) -> (String, String) {
    let domain = if pk_columns.is_empty() {
        "KEYLESS_ROW"
    } else {
        "SCAN_KEY"
    };
    // Determine effective hash columns: PK if available, otherwise all columns.
    let hash_cols: Vec<String> = if pk_columns.is_empty() {
        all_columns.iter().map(|(name, _)| name.clone()).collect()
    } else {
        pk_columns.to_vec()
    };

    if hash_cols.is_empty() {
        // Degenerate case: table with zero columns (shouldn't happen).
        return (
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string(),
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string(),
        );
    }

    if hash_cols.len() == 1 {
        let col = format!("\"{}\"", hash_cols[0].replace('"', "\"\""));
        let sql_type = all_columns
            .iter()
            .find(|(name, _)| name == &hash_cols[0])
            .map(|(_, sql_type)| sql_type.as_str())
            .unwrap_or("");
        let expr = |prefix: &str| {
            let value = format!("{prefix}.{col}");
            scalar_pk_row_id_expr(domain, &value, sql_type)
                .unwrap_or_else(|| format!("pgtrickle.encode_row_id_v3('{domain}', ROW({value}))"))
        };
        (expr("NEW"), expr("OLD"))
    } else {
        let new_items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("NEW.\"{}\"", c.replace('"', "\"\"")))
            .collect();
        let old_items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("OLD.\"{}\"", c.replace('"', "\"\"")))
            .collect();
        (
            crate::hash::build_row_identity_expr(domain, &new_items),
            crate::hash::build_row_identity_expr(domain, &old_items),
        )
    }
}

fn scalar_pk_row_id_expr(domain: &str, value: &str, sql_type: &str) -> Option<String> {
    if domain != "SCAN_KEY" {
        return None;
    }
    let (type_tag, send, sign_bit) = match sql_type {
        "smallint" => (0x02, "int2send", "(-32768)::smallint"),
        "integer" => (0x03, "int4send", "(-2147483648)::integer"),
        "bigint" => (0x04, "int8send", "(-9223372036854775808)::bigint"),
        _ => return None,
    };
    Some(format!(
        "pg_catalog.decode('030100000001{type_tag:02x}01','hex') || pg_catalog.{send}(({value}) # {sign_bit}) || pg_catalog.decode('ff','hex')"
    ))
}

// ── Trigger SQL builders ──────────────────────────────────────────────────

/// Generate the PL/pgSQL function body for a **row-level** CDC trigger.
///
/// Uses `NEW` / `OLD` record variables available in `FOR EACH ROW` triggers.
/// Produces one change-buffer INSERT per affected row.
///
/// A44-10 (v0.43.0 — D+I schema): UPDATE is decomposed into two INSERT
/// statements — D-row first (OLD values), then I-row (NEW values) — using
/// the same flat column names for both.
///
/// **`change_id` ordering invariant:** the D-row must be emitted before the
/// I-row.  PL/pgSQL executes sequential INSERT statements within a single
/// trigger invocation in order, and BIGSERIAL CACHE=1 issues values
/// monotonically within the transaction.  This invariant is preserved by
/// construction and must not be changed if the trigger body is restructured.
/// -- D-row must be emitted before I-row (change_id ordering invariant).
fn build_row_trigger_fn_sql(
    change_schema: &str,
    name: &str,
    pk_columns: &[String],
    columns: &[(String, String)],
) -> String {
    let (pk_hash_new, pk_hash_old) = build_pk_hash_trigger_exprs(pk_columns, columns);
    let ins_pk = format!(", {pk_hash_new}");
    let del_pk = format!(", {pk_hash_old}");

    let bitmask_opt = build_changed_cols_bitmask_expr(pk_columns, columns);
    // A44-10: Both D-row and I-row from UPDATE carry the same changed_cols bitmask.
    let upd_cc_decl = if bitmask_opt.is_some() {
        ", changed_cols"
    } else {
        ""
    };
    let upd_cc_val = bitmask_opt
        .as_deref()
        .map(|e| format!(",\n        ({e})"))
        .unwrap_or_default();

    // A44-10: Flat column names (no new_/old_ prefix).
    // Use cb_col_name() so reserved names (e.g. "action") are stored as "__usr_action".
    let cn: String = columns
        .iter()
        .map(|(n, _)| format!(", \"{}\"", cb_col_name(n).replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("");
    // NEW row values (for INSERT and the I-row of UPDATE).
    // Always reference the source record with the original column name.
    let nv: String = columns
        .iter()
        .map(|(n, _)| format!(", NEW.\"{}\"", n.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("");
    // OLD row values (for DELETE and the D-row of UPDATE).
    let ov: String = columns
        .iter()
        .map(|(n, _)| format!(", OLD.\"{}\"", n.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("");

    // The scheduler polls change buffers; notifying here would serialize
    // concurrent source transactions at COMMIT.
    //
    // F10: Capture W3C traceparent from session GUC into __pgt_trace_context.
    // current_setting returns '' when GUC is not set; NULLIF converts to NULL.
    //
    // A44-10 UPDATE: emit D-row then I-row.  changed_cols carried by both rows
    // (WB-1 ADR: same VARBIT bitmask on both rows; NULL for genuine I/D).
    format!(
        "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             IF TG_OP = 'INSERT' THEN
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'I'
                         {ip}{nv},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 RETURN NEW;
             ELSIF TG_OP = 'UPDATE' THEN
                 -- A44-10: D+I decomposition — D-row must be emitted before I-row.
                 -- changed_cols IS NULL for INSERT/DELETE rows.
                 -- D-row (OLD values):
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action, __pgt_row_id{uccd}{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'D'
                         {dp}{ucv}{ov},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 -- I-row (NEW values):
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action, __pgt_row_id{uccd}{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'I'
                         {ip}{ucv}{nv},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 RETURN NEW;
             ELSIF TG_OP = 'DELETE' THEN
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'D'
                         {dp}{ov},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 RETURN OLD;
             END IF;
             RETURN NULL;
         END;
         $$",
        cs = change_schema,
        name = name,
        ip = ins_pk,
        uccd = upd_cc_decl,
        ucv = upd_cc_val,
        dp = del_pk,
    )
}

/// Generate the PL/pgSQL function body for a **statement-level** CDC trigger.
///
/// Uses `__pgt_new` / `__pgt_old` transition table aliases (declared in the
/// trigger's `REFERENCING` clause).  All affected rows are captured in a
/// single bulk `INSERT … SELECT FROM __pgt_new/old`, giving **50–80% less
/// write-side overhead** for bulk DML versus per-row triggers.
///
/// A44-10 (v0.43.0 — D+I schema):
/// - *Keyed tables*: Pair old/new transition rows once and materialize their
///   row identity and `changed_cols` mask before emitting D/I events together.
/// - *Keyless tables*: no stable row identity for a JOIN.  UPDATE is split
///   into DELETE from `__pgt_old` + INSERT from `__pgt_new`, preserving the
///   DVM semantics the downstream engine expects.
fn build_stmt_trigger_fn_sql(
    change_schema: &str,
    name: &str,
    pk_columns: &[String],
    columns: &[(String, String)],
    pair_updates: bool,
) -> (String, String, String) {
    let pkn = build_pk_hash_stmt_expr("n", pk_columns, columns);
    let pko = build_pk_hash_stmt_expr("o", pk_columns, columns);

    // A44-10: Flat column names (no new_/old_ prefix) for INSERT/DELETE/UPDATE.
    // Use cb_col_name() so reserved names (e.g. "action") are stored as "__usr_action".
    // PERF-10-02: Use String::with_capacity + push_str to avoid N intermediate allocations.
    let avg_col_len = 20usize;
    let mut cn = String::with_capacity(columns.len() * avg_col_len);
    for (n, _) in columns {
        cn.push_str(", \"");
        cn.push_str(&cb_col_name(n).replace('"', "\"\""));
        cn.push('"');
    }
    // New-row values (n.col from __pgt_new).
    // Always reference the transition table with the original column name.
    let mut ncr = String::with_capacity(columns.len() * avg_col_len);
    for (n, _) in columns {
        ncr.push_str(", n.\"");
        ncr.push_str(&n.replace('"', "\"\""));
        ncr.push('"');
    }
    // Old-row values (o.col from __pgt_old).
    let mut ocr = String::with_capacity(columns.len() * avg_col_len);
    for (n, _) in columns {
        ocr.push_str(", o.\"");
        ocr.push_str(&n.replace('"', "\"\""));
        ocr.push('"');
    }

    // INSERT trigger function — only accesses __pgt_new transition table.
    // F10: Capture W3C traceparent from session GUC into __pgt_trace_context.
    let ins_fn = format!(
        "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_ins_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'I', {pkn}{ncr}, trace_context
             FROM __pgt_new n;
             RETURN NULL;
         END;
         $$",
        cs = change_schema,
        name = name,
    );

    // UPDATE trigger function — accesses both __pgt_new and __pgt_old.
    // A44-10: D+I decomposition — emit D-row (OLD values) + I-row (NEW values).
    let upd_fn = if pk_columns.is_empty() || !pair_updates {
        // Keyless/deferred keys cannot pair transition rows uniquely by key.
        // Two separate INSERT … SELECT statements (row-level trigger cannot batch).
        format!(
            "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_upd_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             -- D-row (OLD values) — must be emitted before I-row.
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'D', {pko}{ocr}, trace_context
             FROM __pgt_old o;
             -- I-row (NEW values).
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'I', {pkn}{ncr}, trace_context
             FROM __pgt_new n;
             RETURN NULL;
         END;
         $$",
            cs = change_schema,
            name = name,
        )
    } else {
        let join = build_pk_join_condition(pk_columns);
        let bitmask_opt = build_changed_cols_bitmask_stmt_expr(pk_columns, columns);
        let uccd = if bitmask_opt.is_some() {
            ", changed_cols"
        } else {
            ""
        };
        let event_changed_cols = if bitmask_opt.is_some() {
            ", p.changed_cols"
        } else {
            ""
        };
        let first_pk = pk_columns[0].replace('"', "\"\"");
        let n_present = format!("n.\"{first_pk}\" IS NOT NULL");
        let o_present = format!("o.\"{first_pk}\" IS NOT NULL");
        let pair_row_id = format!("CASE WHEN {o_present} THEN {pko} ELSE {pkn} END");
        let old_event_cols = columns
            .iter()
            .enumerate()
            .map(|(i, _)| format!(", p.__pgt_old_{}", i + 1))
            .collect::<String>();
        let new_event_cols = columns
            .iter()
            .enumerate()
            .map(|(i, _)| format!(", p.__pgt_new_{}", i + 1))
            .collect::<String>();
        let new_pair_cols = columns
            .iter()
            .enumerate()
            .map(|(i, (col, _))| {
                format!("n.\"{}\" AS __pgt_new_{}", col.replace('"', "\"\""), i + 1)
            })
            .collect::<Vec<_>>()
            .join(", ");
        let old_pair_cols = columns
            .iter()
            .enumerate()
            .map(|(i, (col, _))| {
                format!("o.\"{}\" AS __pgt_old_{}", col.replace('"', "\"\""), i + 1)
            })
            .collect::<Vec<_>>()
            .join(", ");
        let matched_changed_cols = bitmask_opt.as_deref().map_or_else(
            || "NULL::varbit".to_string(),
            |bitmask| format!("CASE WHEN {n_present} AND {o_present} THEN ({bitmask}) END"),
        );
        // A materialized pair CTE computes identity and the changed mask once
        // per matched UPDATE. Scan compaction uses change_id, so explicitly order
        // the D/I stream; UNION ALL alone does not guarantee row order.
        format!(
            "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_upd_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             -- Pair stable keys and PK-changing UPDATEs once, then emit D before I.
             WITH pair_rows AS MATERIALIZED (
                 SELECT {new_pair_cols}, {old_pair_cols},
                        ({n_present}) AS __pgt_new_present,
                        ({o_present}) AS __pgt_old_present,
                        ({pair_row_id}) AS __pgt_row_id,
                        ({matched_changed_cols}) AS changed_cols
                 FROM __pgt_new n FULL JOIN __pgt_old o ON {join}
             )
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{uccd}{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'D', p.__pgt_row_id{event_changed_cols}{old_event_cols}, trace_context
             FROM pair_rows p
             WHERE p.__pgt_old_present
             UNION ALL
             SELECT statement_lsn, 'I', p.__pgt_row_id{event_changed_cols}{new_event_cols}, trace_context
             FROM pair_rows p
             WHERE p.__pgt_new_present
             ORDER BY 2;
             RETURN NULL;
         END;
         $$",
            cs = change_schema,
            name = name,
        )
    };

    // DELETE trigger function — only accesses __pgt_old transition table.
    // F10: Capture W3C traceparent from session GUC into __pgt_trace_context.
    let del_fn = format!(
        "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_del_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'D', {pko}{ocr}, trace_context
             FROM __pgt_old o;
             RETURN NULL;
         END;
         $$",
        cs = change_schema,
        name = name,
    );

    (ins_fn, upd_fn, del_fn)
}

/// Build a trigger function body that performs no CDC writes.
pub(crate) fn build_inactive_trigger_fn_sql(
    change_schema: &str,
    name: &str,
    sync_commit: bool,
) -> (String, String, String, String, String) {
    let body = |function: &str| {
        let guard = sync_guard_sql(sync_commit);
        format!(
            "CREATE OR REPLACE FUNCTION {change_schema}.{function}_{name}()\n             RETURNS trigger LANGUAGE plpgsql\n             SECURITY DEFINER -- nosemgrep: sql.security-definer.present\n             SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$\n             BEGIN\n                 {guard}\n                 RETURN NULL;\n             END;\n             $$",
            function = function,
        )
    };
    (
        body("pg_trickle_cdc_fn"),
        body("pg_trickle_cdc_ins_fn"),
        body("pg_trickle_cdc_upd_fn"),
        body("pg_trickle_cdc_del_fn"),
        body("pg_trickle_cdc_truncate_fn"),
    )
}

/// Install either the normal capture body or the inactive no-op body for a source.
pub fn refresh_capture_body_for_source(
    source_oid: pg_sys::Oid,
    capture_enabled: bool,
) -> Result<(), PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let name = get_cdc_name_for_source(source_oid);
    if capture_enabled {
        return rebuild_cdc_trigger_function(source_oid, &change_schema);
    }

    let sync_commit = buffer_uses_sync_commit(&format!("changes_{name}"))?;
    let (row, insert, update, delete, truncate) =
        build_inactive_trigger_fn_sql(&change_schema, &name, sync_commit);
    let functions = if trigger_mode_for_source(source_oid)? == config::CdcTriggerMode::Statement {
        vec![insert, update, delete, truncate]
    } else {
        vec![row, truncate]
    };
    for sql in functions {
        Spi::run(&sql).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "failed to install inactive CDC body for source {}: {}",
                source_oid.to_u32(),
                e
            ))
        })?;
    }
    Ok(())
}

/// Recompute whether a source still has an active capture consumer.
pub fn sync_capture_body_for_source(source_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let has_active_consumer = Spi::get_one_with_args::<bool>(
        r#"
            SELECT EXISTS (
                SELECT 1
                  FROM pgtrickle.pgt_dependencies d
                  JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id
                 WHERE d.source_relid = $1
                   AND (st.status IN ('ACTIVE', 'INITIALIZING')
                        OR (st.status = 'SUSPENDED' AND NOT st.needs_reinit
                            AND st.refresh_reason = 'CDC_REPLAY_PAUSE')
                        OR d.column_snapshot ? 'partition_retention')
            )"#,
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    refresh_capture_body_for_source(source_oid, has_active_consumer)
}

/// Build a `__pgt_row_id` expression for statement-level triggers using a table alias.
///
/// Echoes `build_pk_hash_trigger_exprs` but generates `{prefix}."col"` instead
/// of `NEW."col"` / `OLD."col"`.
fn build_pk_hash_stmt_expr(
    prefix: &str,
    pk_columns: &[String],
    all_columns: &[(String, String)],
) -> String {
    let domain = if pk_columns.is_empty() {
        "KEYLESS_ROW"
    } else {
        "SCAN_KEY"
    };
    let hash_cols: Vec<String> = if pk_columns.is_empty() {
        all_columns.iter().map(|(n, _)| n.clone()).collect()
    } else {
        pk_columns.to_vec()
    };

    if hash_cols.is_empty() {
        return "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string();
    }

    if hash_cols.len() == 1 {
        let col = format!("\"{}\"", hash_cols[0].replace('"', "\"\""));
        let value = format!("{prefix}.{col}");
        let sql_type = all_columns
            .iter()
            .find(|(name, _)| name == &hash_cols[0])
            .map(|(_, sql_type)| sql_type.as_str())
            .unwrap_or("");
        scalar_pk_row_id_expr(domain, &value, sql_type)
            .unwrap_or_else(|| format!("pgtrickle.encode_row_id_v3('{domain}', ROW({value}))"))
    } else {
        let items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("{prefix}.\"{}\"", c.replace('"', "\"\"")))
            .collect();
        crate::hash::build_row_identity_expr(domain, &items)
    }
}

/// WB-1: Build the `changed_cols` VARBIT expression for statement-level UPDATE triggers.
///
/// Uses the row-level conservative image policy with transition-table aliases.
/// Bit position `i` follows capture column order.
fn build_changed_cols_bitmask_stmt_expr(
    pk_columns: &[String],
    columns: &[(String, String)],
) -> Option<String> {
    if pk_columns.is_empty() {
        return None;
    }
    let parts: Vec<String> = columns
        .iter()
        .map(|(col_name, sql_type)| {
            let qcol = col_name.replace('"', "\"\"");
            crate::cdc_elision::changed_column_sql_for_type(
                &format!("o.\"{qcol}\""),
                &format!("n.\"{qcol}\""),
                sql_type,
            )
        })
        .collect();
    Some(parts.join(" ||\n\t\t        "))
}

/// Build the JOIN condition for the UPDATE path in statement-level triggers.
///
/// Returns hash/merge-joinable equality for non-null primary-key columns.
/// Returns `"TRUE"` when called with an empty PK — should not normally happen
/// because keyless tables take the DELETE+INSERT path instead.
fn build_pk_join_condition(pk_columns: &[String]) -> String {
    if pk_columns.is_empty() {
        return "TRUE".to_string();
    }
    pk_columns
        .iter()
        .map(|col| {
            let qcol = col.replace('"', "\"\"");
            format!("n.\"{qcol}\" = o.\"{qcol}\"")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

// ── Frontier / Position Queries ─────────────────────────────────────────

/// Get the current WAL insert LSN (the latest insert position).
///
/// This represents the "now" position in the WAL and is used as the
/// upper bound of the new frontier.
///
/// Uses `pg_current_wal_insert_lsn()` rather than `pg_current_wal_lsn()`
/// to match the trigger function.  The insert position is always >=
/// the write position and reflects WAL records generated by the current
/// (not-yet-committed) transaction.  See the trigger function comment
/// in `install_trigger_for_source` for the full rationale.
/// Get the schema-qualified table name (schema.table) for a source OID.
///
/// Always includes the schema, even for tables in the search path
/// (e.g. returns `public.orders` not just `orders`), because the
/// `test_decoding` logical decoding plugin always emits fully qualified
/// names in its output.
pub fn get_qualified_table_name(source_oid: pg_sys::Oid) -> Result<String, PgTrickleError> {
    Spi::get_one_with_args::<String>(
        "SELECT format('%I.%I', n.nspname::text, c.relname::text) \
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::NotFound(format!("Table with OID {} not found", source_oid.to_u32()))
    })
}

pub fn get_current_wal_lsn() -> Result<String, PgTrickleError> {
    let lsn = Spi::get_one::<String>("SELECT pg_current_wal_insert_lsn()::text")
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

    Ok(lsn.unwrap_or_else(|| "0/0".to_string()))
}

/// Legacy raw-position API. Correctness paths must provide a proven bound via
/// [`get_slot_positions_at_bound`].
#[deprecated(
    since = "0.82.0",
    note = "Use get_slot_positions_at_bound() with a proven safe frontier"
)]
pub fn get_slot_positions(
    _source_oids: &[pg_sys::Oid],
) -> Result<HashMap<u32, String>, PgTrickleError> {
    Err(PgTrickleError::SafeFrontierUnavailable {
        context: "legacy source frontier API".to_string(),
        reason: "a proven safe bound is required; call get_slot_positions_at_bound".to_string(),
    })
}

/// Build per-source frontier positions from one already-proven safe bound.
/// DIFFERENTIAL WAL sources use only the decoder position committed with buffer
/// writes; trigger sources use the visible buffer high-water mark, capped by
/// the immutable visibility bound.
///
/// A protected FULL baseline is different: callers must first lock all source
/// relations against writes, then pass a fresh WAL insertion LSN captured under
/// those locks.  The source snapshot already includes every earlier committed
/// write, even if WAL decoding lags; using the decoder's older position would
/// replay those writes on the next differential refresh (#1417).
pub fn get_slot_positions_at_bound(
    source_oids: &[pg_sys::Oid],
    safe_bound: &str,
    full_baseline: bool,
) -> Result<HashMap<u32, String>, PgTrickleError> {
    if !is_valid_lsn(safe_bound) {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: "source frontier construction".to_string(),
            reason: format!("malformed safe bound '{safe_bound}'"),
        });
    }
    let mut positions = HashMap::new();
    for oid in source_oids {
        // WAL appears before its first decoder checkpoint, so do not treat it as trigger/immediate here.
        let wal_position = Spi::get_one_with_args::<String>(
            "SELECT CASE WHEN cdc_mode = 'WAL' \
                      THEN LEAST(COALESCE(decoder_confirmed_lsn, '0/0'::pg_lsn), $1::pg_lsn)::text \
                    WHEN cdc_mode = 'TRANSITIONING' \
                      THEN LEAST(COALESCE(decoder_confirmed_lsn, '0/0'::pg_lsn), \
                                COALESCE(cutover_lsn, $1::pg_lsn), $1::pg_lsn)::text \
                    ELSE NULL END \
             FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = $2::oid \
             ORDER BY pgt_id LIMIT 1",
            &[safe_bound.into(), (*oid).into()],
        )
        .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
            context: format!("source OID {}", oid.to_u32()),
            reason: e.to_string(),
        })?;
        let tracking_slot = Spi::get_one_with_args::<String>(
            "SELECT (SELECT slot_name::text FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1)",
            &[(*oid).into()],
        )
        .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
            context: format!("source OID {}", oid.to_u32()),
            reason: e.to_string(),
        })?;
        let position = match wal_position {
            Some(_) if full_baseline => safe_bound.to_string(),
            Some(lsn) => confirmed_wal_position(*oid, &lsn)?,
            None if tracking_slot.is_none() => safe_bound.to_string(),
            None if full_baseline
                && tracking_slot
                    .as_deref()
                    .is_some_and(|slot| slot.starts_with("foreign_poll_")) =>
            {
                let change_schema = crate::config::pg_trickle_change_buffer_schema();
                let buffer = buffer_qualified_name_for_oid(&change_schema, *oid);
                // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer is a quoted catalog-derived identifier; safe_bound is a parameter.
                Spi::get_one_with_args::<String>(
                    &format!(
                        "SELECT COALESCE(MAX(lsn), $1::pg_lsn)::text \
                         FROM {buffer} WHERE lsn > '0/0'::pg_lsn"
                    ),
                    &[safe_bound.into()],
                )
                .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("polling source OID {}", oid.to_u32()),
                    reason: format!("polling baseline frontier lookup failed: {e}"),
                })?
                .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("polling source OID {}", oid.to_u32()),
                    reason: "polling baseline frontier was NULL".to_string(),
                })?
            }
            None => {
                // Protected FULL/REINITIALIZE snapshots hold source SHARE
                // locks and use an insertion LSN sampled *after* those locks.
                // That post-lock cut covers even changes above the old tick,
                // but a buffer row ahead of the cut must never extend it:
                // centroid state binding needs to see that unsafe row.
                // DIFFERENTIAL instead uses its immutable, holdback-aware
                // visibility bound and caps the visible buffer high-water mark.
                let change_schema = crate::config::pg_trickle_change_buffer_schema();
                let buffer = buffer_qualified_name_for_oid(&change_schema, *oid);
                // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer is a quoted catalog-derived identifier; safe_bound is a parameter.
                Spi::get_one_with_args::<String>(
                    &format!(
                        "SELECT (CASE WHEN $2::boolean THEN $1::pg_lsn \
                                ELSE COALESCE(LEAST(MAX(lsn), $1::pg_lsn), $1::pg_lsn) \
                                END)::text \
                         FROM {buffer} WHERE lsn > '0/0'::pg_lsn"
                    ),
                    &[safe_bound.into(), full_baseline.into()],
                )
                .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("trigger source OID {}", oid.to_u32()),
                    reason: format!("visible buffer frontier lookup failed: {e}"),
                })?
                .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("trigger source OID {}", oid.to_u32()),
                    reason: "visible buffer frontier was NULL".to_string(),
                })?
            }
        };
        positions.insert(oid.to_u32(), position);
    }
    Ok(positions)
}

fn confirmed_wal_position(source_oid: pg_sys::Oid, lsn: &str) -> Result<String, PgTrickleError> {
    if !is_valid_lsn(lsn) {
        return Err(PgTrickleError::CdcStateInvalid {
            pgt_id: 0,
            source_name: format!("OID {}", source_oid.to_u32()),
            buffer: "WAL decoder position".to_string(),
            reason: "required committed decoder position is invalid".to_string(),
        });
    }
    if lsn == "0/0" {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: format!("source OID {}", source_oid.to_u32()),
            reason: "WAL decoder has not confirmed a committed position yet".to_string(),
        });
    }
    Ok(lsn.to_string())
}

/// No-op: with trigger-based CDC, changes are written directly to buffer
/// tables by the trigger. No "consumption" step needed.
///
/// Returns the count of pending changes (for informational purposes).
///
/// **Deprecated:** This function performs a full `SELECT count(*)`
/// on the change buffer table which is wasteful. It is no longer called
/// from the refresh pipeline. Kept for potential diagnostic use only.
///
/// Q-4 (v0.79.0): Formally marked `#[deprecated]`; prefer
/// `pending_change_count()` or inspect the buffer table directly.
#[deprecated(
    since = "0.79.0",
    note = "Use `pending_change_count(source_oid, change_schema)` or query \
            `{change_schema}.changes_{oid}` directly. \
            consume_slot_changes() performs a full COUNT(*) and is never \
            called from the refresh pipeline."
)]
pub fn consume_slot_changes(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<i64, PgTrickleError> {
    // With triggers, changes are already in the buffer table.
    // Just return how many uncommitted changes exist (informational).
    let count = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM {schema}.changes_{oid} WHERE action IN ('I', 'D')",
        schema = change_schema,
        oid = source_oid.to_u32(),
    ))
    .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

    Ok(count.unwrap_or(0))
}

// ── PERF-2: Auto Buffer Partitioning ────────────────────────────────────

/// Pure decision logic for auto-promotion — testable without a PostgreSQL
/// backend.  All GUC values are passed as parameters.
///
/// Returns `true` when:
/// 1. `mode` is `"auto"`
/// 2. The buffer is not already partitioned
/// 3. `pending_count > threshold` and `threshold > 0`
// QUAL-3: should_promote_inner moved to src/cdc/partition.rs.
use partition::should_promote_inner;

/// Should an unpartitioned buffer be promoted to RANGE(lsn) partitioned mode?
///
/// Reads GUC values and delegates to the pure [`should_promote_inner`].
pub fn should_promote_to_partitioned(pending_count: i64, already_partitioned: bool) -> bool {
    let mode = crate::config::pg_trickle_buffer_partitioning();
    let threshold = crate::config::pg_trickle_compact_threshold();
    should_promote_inner(pending_count, already_partitioned, &mode, threshold)
}

/// Convert an existing unpartitioned change buffer to RANGE(lsn) partitioned
/// mode at runtime.
///
/// Strategy:
/// 1. Rename the existing heap table to a temporary name
/// 2. Create a new partitioned table with the same schema
/// 3. Create a default partition to accept incoming rows immediately
/// 4. Migrate existing rows via INSERT … SELECT
/// 5. Recreate the covering index
/// 6. Drop the old table
///
/// This runs inside the current transaction and acquires an ACCESS EXCLUSIVE
/// lock on the buffer table during the rename — which is safe because it
/// runs between refresh cycles when no concurrent readers exist.
pub fn convert_buffer_to_partitioned(
    change_schema: &str,
    source_oid: u32,
) -> Result<i64, PgTrickleError> {
    let table_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid));
    let migrated_name = format!("{table_name}_pre_part");

    // Step 1: Rename the existing unpartitioned table.
    let rename_sql = format!(
        "ALTER TABLE \"{schema}\".\"{table}\" RENAME TO \"{migrated}\"",
        schema = change_schema,
        table = table_name,
        migrated = migrated_name,
    );
    Spi::run(&rename_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "PERF-2: Failed to rename buffer for partitioning: {e}"
        ))
    })?;

    // Step 2: Read the column definitions from the renamed table so we can
    // recreate the partitioned table with identical schema.
    let col_defs: Vec<(String, String, i32)> = Spi::connect(|client| {
        let sql = format!(
            "SELECT column_name::text, data_type::text, ordinal_position::int \
             FROM information_schema.columns \
             WHERE table_schema = '{schema}' AND table_name = '{migrated}' \
             ORDER BY ordinal_position",
            schema = change_schema,
            migrated = migrated_name,
        );
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut cols = Vec::new();
        for row in result {
            let name: String = row.get(1).unwrap_or(None).unwrap_or_default();
            let dtype: String = row.get(2).unwrap_or(None).unwrap_or_default();
            let pos: i32 = row.get(3).unwrap_or(None).unwrap_or(0);
            cols.push((name, dtype, pos));
        }
        Ok::<_, PgTrickleError>(cols)
    })?;

    // Build CREATE TABLE statement replicating all columns.
    let col_sql: String = col_defs
        .iter()
        .map(|(name, dtype, _)| {
            let qname = name.replace('"', "\"\"");
            // Map information_schema types back to SQL types.
            let sql_type = match dtype.as_str() {
                "bigint" => "BIGINT",
                "pg_lsn" => "PG_LSN",
                "character" => "CHAR(1)",
                "bit varying" => "VARBIT",
                _ => dtype.as_str(),
            };
            // change_id uses BIGSERIAL for auto-increment.
            if name == "change_id" {
                return format!("\"{qname}\" BIGSERIAL");
            }
            // lsn is NOT NULL.
            if name == "lsn" {
                return format!("\"{qname}\" {sql_type} NOT NULL");
            }
            // action is NOT NULL.
            if name == "action" {
                return format!("\"{qname}\" {sql_type} NOT NULL");
            }
            if name == "__pgt_row_id" {
                return format!("\"{qname}\" BYTEA NOT NULL");
            }
            format!("\"{qname}\" {sql_type}")
        })
        .collect::<Vec<_>>()
        .join(", ");

    let create_sql = format!(
        "CREATE TABLE \"{schema}\".\"{table}\" ({col_sql}) PARTITION BY RANGE (lsn)",
        schema = change_schema,
        table = table_name,
    );
    Spi::run(&create_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("PERF-2: Failed to create partitioned buffer: {e}"))
    })?;

    // Disable RLS on the new partitioned table.
    Spi::run(&format!(
        "ALTER TABLE \"{schema}\".\"{table}\" DISABLE ROW LEVEL SECURITY",
        schema = change_schema,
        table = table_name,
    ))
    .map_err(|e| PgTrickleError::SpiError(format!("PERF-2: Failed to disable RLS: {e}")))?;

    // Step 3: Create default partition.
    let default_sql = format!(
        "CREATE TABLE \"{schema}\".\"{table}_default\" \
         PARTITION OF \"{schema}\".\"{table}\" DEFAULT",
        schema = change_schema,
        table = table_name,
    );
    Spi::run(&default_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("PERF-2: Failed to create default partition: {e}"))
    })?;

    // Step 4: Migrate existing rows.
    let migrate_sql = format!(
        "INSERT INTO \"{schema}\".\"{table}\" SELECT * FROM \"{schema}\".\"{migrated}\"",
        schema = change_schema,
        table = table_name,
        migrated = migrated_name,
    );
    Spi::run(&migrate_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "PERF-2: Failed to migrate rows to partitioned buffer: {e}"
        ))
    })?;

    // Count migrated rows for logging.
    let migrated_count = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM \"{schema}\".\"{table}\"",
        schema = change_schema,
        table = table_name,
    ))
    .unwrap_or(Some(0))
    .unwrap_or(0);

    // Step 5: Recreate the covering index.
    let idx_sql = format!(
        "CREATE INDEX IF NOT EXISTS \"idx_{table}_lsn_pk_cid\" \
         ON \"{schema}\".\"{table}\" (lsn, pgtrickle.row_probe_v1(__pgt_row_id), change_id) INCLUDE (action)",
        schema = change_schema,
        table = table_name,
    );
    Spi::run(&idx_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "PERF-2: Failed to create index on partitioned buffer: {e}"
        ))
    })?;

    // Step 6: Drop the old table.
    let drop_sql = format!(
        "DROP TABLE IF EXISTS \"{schema}\".\"{migrated}\"",
        schema = change_schema,
        migrated = migrated_name,
    );
    Spi::run(&drop_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("PERF-2: Failed to drop old buffer table: {e}"))
    })?;

    pgrx::log!(
        "pg_trickle PERF-2: promoted {} to RANGE(lsn) partitioned mode ({} rows migrated)",
        table_name,
        migrated_count,
    );

    Ok(migrated_count)
}

/// PERF-2: Check if a buffer should be auto-promoted and do the conversion.
///
/// Called after compaction in `execute_differential_refresh()`. If the
/// buffer accumulated more rows than `compact_threshold` in a single
/// refresh cycle AND `buffer_partitioning = 'auto'`, converts the buffer
/// to RANGE(lsn) partitioned mode for O(1) cleanup.
///
/// Returns `Ok(true)` if the buffer was promoted, `Ok(false)` otherwise.
pub fn maybe_auto_promote_buffer(
    change_schema: &str,
    source_oid: u32,
    pending_count: i64,
) -> Result<bool, PgTrickleError> {
    let already_partitioned = is_buffer_partitioned(change_schema, source_oid);
    if !should_promote_to_partitioned(pending_count, already_partitioned) {
        return Ok(false);
    }

    convert_buffer_to_partitioned(change_schema, source_oid)?;
    Ok(true)
}

/// Count the number of pending change rows in a buffer between two LSN boundaries.
///
/// Used by the auto-promote heuristic to measure buffer fill rate within
/// a single refresh cycle.
pub fn count_pending_changes(
    change_schema: &str,
    source_oid: u32,
    prev_lsn: &str,
    new_lsn: &str,
) -> i64 {
    // CITUS-4: Use stable buffer name (v0.32.0+).
    let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid));
    Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM \"{schema}\".{buf} \
         WHERE action IN ('I', 'D') \
           AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn",
        schema = change_schema,
        buf = buf_name,
    ))
    .unwrap_or(Some(0))
    .unwrap_or(0)
}

/// PRED-2: Estimate total pending change buffer rows across all sources for a stream table.
///
/// This uses `pg_class.reltuples` for a fast estimate (no sequential scan).
/// Returns `Ok(None)` if no change buffers exist for this ST.
pub fn estimate_pending_changes(pgt_id: i64) -> Option<i64> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    Spi::connect(|client| {
        client
            .select(
                // v0.32.0+: join via pgt_change_tracking to get stable buffer name.
                "SELECT COALESCE(SUM(c.reltuples::bigint), 0)::bigint \
                 FROM pgtrickle.pgt_dependencies d \
                 JOIN pgtrickle.pgt_change_tracking ct ON ct.source_relid = d.source_relid \
                 JOIN pg_catalog.pg_class c \
                   ON c.relname = 'changes_' || ct.source_stable_name \
                 JOIN pg_catalog.pg_namespace n \
                   ON n.oid = c.relnamespace AND n.nspname = $1 \
                 WHERE d.pgt_id = $2 AND d.source_type = 'TABLE'",
                None,
                &[change_schema.into(), pgt_id.into()],
            )
            .ok()
            .and_then(|r| {
                if r.is_empty() {
                    None
                } else {
                    r.first().get::<i64>(1).ok()?
                }
            })
    })
}

// ── v0.82.0: Frontier visibility proof ───────────────────────────────────

/// One scheduler probe: the WAL candidate is captured before blocker rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierProbe {
    pub candidate_lsn: String,
    pub active_xids: HashSet<u64>,
}

/// State carried between successful probes in one scheduler backend.
#[derive(Debug, Clone, Default)]
pub struct FrontierProbeState {
    pub previous_candidate_lsn: Option<String>,
    pub writer_fences: HashMap<u64, Option<String>>,
    pub last_safe_lsn: Option<String>,
}

/// Result of applying one probe to the writer-fence state.
#[derive(Debug, PartialEq, Eq)]
pub enum SafeFrontierDecision {
    AdvanceTo(String),
    HoldAt(String),
    HoldExisting,
}

/// Apply the writer-fence rule without touching PostgreSQL.
pub fn transition_writer_fences(
    state: &mut FrontierProbeState,
    probe: &FrontierProbe,
) -> Result<SafeFrontierDecision, crate::lsn::LsnParseError> {
    let candidate = crate::lsn::Lsn::parse(&probe.candidate_lsn)?;
    let previous_candidate = state
        .previous_candidate_lsn
        .as_deref()
        .map(|lsn| Ok((lsn.to_string(), crate::lsn::Lsn::parse(lsn)?)))
        .transpose()?;
    let last_safe = state
        .last_safe_lsn
        .as_deref()
        .map(|lsn| Ok((lsn.to_string(), crate::lsn::Lsn::parse(lsn)?)))
        .transpose()?;
    let previous_fences = state
        .writer_fences
        .iter()
        .map(|(xid, fence)| {
            Ok((
                *xid,
                fence
                    .as_deref()
                    .map(|lsn| Ok((lsn.to_string(), crate::lsn::Lsn::parse(lsn)?)))
                    .transpose()?,
            ))
        })
        .collect::<Result<HashMap<_, _>, crate::lsn::LsnParseError>>()?;

    let next_fences = probe
        .active_xids
        .iter()
        .map(|xid| {
            (
                *xid,
                previous_fences
                    .get(xid)
                    .cloned()
                    .unwrap_or_else(|| previous_candidate.clone()),
            )
        })
        .collect::<HashMap<_, _>>();
    let has_unproven_fence = next_fences.values().any(Option::is_none);
    let fence_positions = next_fences.values().flatten().cloned().collect::<Vec<_>>();

    state.writer_fences = next_fences
        .iter()
        .map(|(xid, fence)| (*xid, fence.as_ref().map(|(text, _)| text.clone())))
        .collect();
    state.previous_candidate_lsn = Some(probe.candidate_lsn.clone());

    if has_unproven_fence {
        return Ok(match last_safe {
            Some((lsn, _)) => SafeFrontierDecision::HoldAt(lsn),
            None => SafeFrontierDecision::HoldExisting,
        });
    }

    let (bound_text, bound) = fence_positions
        .into_iter()
        .min_by_key(|(_, position)| position.position())
        .map_or((probe.candidate_lsn.clone(), candidate), |fence| {
            if candidate <= fence.1 {
                (probe.candidate_lsn.clone(), candidate)
            } else {
                fence
            }
        });

    let last_safe_position = last_safe.as_ref().map(|(_, position)| *position);
    let (safe, safe_position) = match last_safe {
        Some((last, position)) if position > bound => (last, position),
        _ => (bound_text, bound),
    };
    let decision = if last_safe_position == Some(safe_position) {
        SafeFrontierDecision::HoldAt(safe.clone())
    } else {
        SafeFrontierDecision::AdvanceTo(safe.clone())
    };
    state.last_safe_lsn = Some(safe);
    Ok(decision)
}

/// Pure-logic holdback classifier — no SPI calls, fully unit-testable.
///
/// Returns `true` when the frontier should be held back to prevent
/// silently skipping change-buffer rows from a long-running transaction.
///
/// # Arguments
/// - `prev_oldest_xmin`: the minimum `backend_xmin` observed at the
///   **previous** scheduler tick. `0` means "no baseline yet" (first tick
///   or holdback was just enabled).
/// - `current_oldest_xmin`: the minimum `backend_xmin` across all
///   currently in-progress transactions (regular + 2PC). `0` means
///   there are no in-progress transactions right now.
///
/// # Decision logic
/// - No in-progress transactions → safe to advance → returns `false`.
/// - First tick (no baseline) and in-progress transaction exists → hold
///   back conservatively → returns `true`.
/// - `current_oldest_xmin <= prev_oldest_xmin` → the same (or an older)
///   transaction from before the last tick is still running → returns `true`.
/// - `current_oldest_xmin > prev_oldest_xmin` → all pre-baseline
///   transactions committed; new ones are safe → returns `false`.
pub fn classify_holdback(prev_oldest_xmin: u64, current_oldest_xmin: u64) -> bool {
    if current_oldest_xmin == 0 {
        // No in-progress transactions — always safe to advance.
        return false;
    }
    if prev_oldest_xmin == 0 {
        // No baseline from previous tick; be conservative.
        return true;
    }
    // Hold back if the oldest still-running xmin is at or before the baseline.
    //
    // Note: xids are 32-bit and wrap around at ~4 billion. We treat them as
    // linear u64 here. True wraparound between two consecutive scheduler ticks
    // (100ms–10s apart) would require ~4 billion transactions to commit in that
    // window, which is impossible in practice. This assumption holds for PG18.
    current_oldest_xmin <= prev_oldest_xmin
}

thread_local! {
    static FRONTIER_PROBE_STATE: std::cell::RefCell<FrontierProbeState> =
        std::cell::RefCell::new(FrontierProbeState::default());
}

/// Transaction age is diagnostic, not part of the writer visibility proof.
/// PostgreSQL copies activity timestamps separately from PGPROC transaction
/// IDs, so an active XID can have no reported start time (also when
/// track_activities is off). Clock adjustments can produce a negative age.
/// Neither condition may discard the blocker or fail the entire probe.
fn frontier_transaction_age(age_secs: Option<i64>) -> u64 {
    age_secs.unwrap_or(0).max(0) as u64
}

/// Capture a frontier candidate *before* inspecting active transactions.
///
/// A single SQL statement with a MATERIALIZED candidate CTE does not formally
/// guarantee that the candidate is evaluated before the activity scan.  If the
/// scan runs first, a writer can start after it and write below the later
/// candidate, producing a permanently skipped trigger change.  Separate
/// ordered operations make the writer-fence proof explicit (#1455).
fn read_frontier_probe_ordered(
    capture_candidate: impl FnOnce() -> Result<String, PgTrickleError>,
    capture_active: impl FnOnce() -> Result<(HashSet<u64>, u64), PgTrickleError>,
) -> Result<(FrontierProbe, u64), PgTrickleError> {
    let candidate_lsn = capture_candidate()?;
    if !is_valid_lsn(&candidate_lsn) {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: "frontier probe candidate".to_string(),
            reason: format!("malformed candidate LSN '{candidate_lsn}'"),
        });
    }
    let (active_xids, oldest_age_secs) = capture_active()?;
    Ok((
        FrontierProbe {
            candidate_lsn,
            active_xids,
        },
        oldest_age_secs,
    ))
}

/// Probe the cluster for a strict WAL upper bound and active writer XIDs.
///
/// Ordered SPI queries sample the candidate before live XIDs and prepared
/// transactions. Read-only snapshot horizons do not fence captured writes.
/// The call must be made inside a `BackgroundWorker::transaction` block.
///
/// # Arguments
/// - `prev_oldest_xmin`: value from `shmem::last_tick_oldest_xmin()` —
///   the oldest xmin seen at the previous tick.
///
/// # Returns
/// `(safe_lsn, write_lsn, current_oldest_xmin, oldest_txn_age_secs)`
/// - `safe_lsn`: the LSN the frontier may safely advance to.
/// - `write_lsn`: the actual current write LSN (for holdback metric).
/// - `current_oldest_xmin`: value to persist via
///   `shmem::set_last_tick_holdback_state()` for the next tick.
/// - `oldest_txn_age_secs`: age of the oldest in-progress txn in seconds
///   (0 when no age is known, for the warning threshold check).
pub fn compute_safe_upper_bound(
    prev_watermark_lsn: Option<&str>,
    _prev_oldest_xmin: u64,
) -> Result<(String, String, u64, u64), PgTrickleError> {
    let probe_start = std::time::Instant::now();
    // Capture a strict upper bound below the WAL insertion position first.
    // Trigger CDC stamps rows with pg_current_wal_insert_lsn(); a new writer
    // can share the current insertion position (notably with unlogged data).
    // Excluding that endpoint prevents an equal-LSN event after this sample
    // from being skipped by the inclusive delta window.
    let (probe, oldest_age_secs) = read_frontier_probe_ordered(
        || {
            Spi::get_one::<String>("SELECT (pg_current_wal_insert_lsn() - 1::numeric)::text")
                .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                    context: "frontier probe candidate".to_string(),
                    reason: e.to_string(),
                })?
                .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
                    context: "frontier probe candidate".to_string(),
                    reason: "candidate LSN was NULL".to_string(),
                })
        },
        || {
            // Do not reuse an activity snapshot taken before the candidate.
            Spi::run("SELECT pg_catalog.pg_stat_clear_snapshot()").map_err(|e| {
                PgTrickleError::SafeFrontierUnavailable {
                    context: "clear frontier activity snapshot".to_string(),
                    reason: e.to_string(),
                }
            })?;
            Spi::connect(|client| {
                let mut active_xids = HashSet::new();
                let mut oldest_age_secs = 0_u64;
                // A backend_xmin is a visibility horizon, not a writer's
                // identity. Every transaction that can have emitted a trigger
                // CDC row already has a top-level XID (also for subtransactions).
                // Scan live XIDs first, then prepared transactions: a writer
                // moving into 2PC between the scans is seen by the second scan.
                for sql in [
                    "SELECT backend_xid::text,
                            EXTRACT(EPOCH FROM (clock_timestamp() - xact_start))::bigint
                     FROM pg_catalog.pg_stat_activity
                     WHERE datname = current_database()
                       AND pid <> pg_backend_pid() AND backend_xid IS NOT NULL",
                    "SELECT \"transaction\"::text,
                            EXTRACT(EPOCH FROM (clock_timestamp() - prepared))::bigint
                     FROM pg_catalog.pg_prepared_xacts
                     WHERE database = current_database()",
                ] {
                    let rows = client.select(sql, None, &[]).map_err(|e| {
                        PgTrickleError::SafeFrontierUnavailable {
                            context: "frontier activity probe".to_string(),
                            reason: e.to_string(),
                        }
                    })?;
                    for row in rows {
                        let xid = row
                            .get::<String>(1)
                            .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                                context: "frontier probe xid".to_string(),
                                reason: e.to_string(),
                            })?
                            .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
                                context: "frontier probe xid".to_string(),
                                reason: "active transaction ID was NULL".to_string(),
                            })?;
                        let xid = xid.parse::<u64>().map_err(|e| {
                            PgTrickleError::SafeFrontierUnavailable {
                                context: "frontier probe xid".to_string(),
                                reason: format!("malformed transaction ID '{xid}': {e}"),
                            }
                        })?;
                        active_xids.insert(xid);
                        let age = row.get::<i64>(2).map_err(|e| {
                            PgTrickleError::SafeFrontierUnavailable {
                                context: "frontier probe transaction age".to_string(),
                                reason: e.to_string(),
                            }
                        })?;
                        oldest_age_secs = oldest_age_secs.max(frontier_transaction_age(age));
                    }
                }
                Ok::<_, PgTrickleError>((active_xids, oldest_age_secs))
            })
        },
    )?;
    crate::shmem::record_holdback_probe(probe_start.elapsed().as_millis() as u64, false);
    if let Some(previous) = prev_watermark_lsn {
        crate::lsn::Lsn::parse(previous).map_err(|e| PgTrickleError::SafeFrontierUnavailable {
            context: "previous frontier watermark".to_string(),
            reason: format!("malformed LSN '{previous}': {e}"),
        })?;
    }
    let write_lsn = probe.candidate_lsn.clone();
    let current_oldest_xmin = probe.active_xids.iter().copied().min().unwrap_or(0);
    let decision = FRONTIER_PROBE_STATE.with(|state| {
        let mut state = state.borrow_mut();
        let mut next_state = (*state).clone();
        if next_state.last_safe_lsn.is_none()
            && let Some(previous) = prev_watermark_lsn
        {
            next_state.last_safe_lsn = Some(previous.to_string());
        }
        let decision = transition_writer_fences(&mut next_state, &probe).map_err(|e| {
            PgTrickleError::SafeFrontierUnavailable {
                context: "frontier probe state".to_string(),
                reason: format!("malformed LSN in holdback state: {e}"),
            }
        })?;
        *state = next_state;
        Ok::<_, PgTrickleError>(decision)
    })?;
    let safe_lsn = match decision {
        SafeFrontierDecision::AdvanceTo(lsn) | SafeFrontierDecision::HoldAt(lsn) => lsn,
        SafeFrontierDecision::HoldExisting => {
            return Err(PgTrickleError::SafeFrontierUnavailable {
                context: "frontier probe".to_string(),
                reason: "active transaction has no proven prior fence".to_string(),
            });
        }
    };

    Ok((safe_lsn, write_lsn, current_oldest_xmin, oldest_age_secs))
}

fn is_valid_lsn(lsn: &str) -> bool {
    crate::lsn::Lsn::parse(lsn).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontier_transaction_age_accepts_missing_and_negative_diagnostics() {
        assert_eq!(frontier_transaction_age(None), 0);
        assert_eq!(frontier_transaction_age(Some(-1)), 0);
        assert_eq!(frontier_transaction_age(Some(i64::MIN)), 0);
        assert_eq!(frontier_transaction_age(Some(0)), 0);
        assert_eq!(frontier_transaction_age(Some(120)), 120);
        assert_eq!(frontier_transaction_age(Some(i64::MAX)), i64::MAX as u64);
    }

    #[test]
    fn frontier_probe_samples_candidate_before_active_transactions() {
        let order = std::cell::RefCell::new(Vec::new());
        let (probe, age) = read_frontier_probe_ordered(
            || {
                order.borrow_mut().push("candidate");
                Ok("0/20".to_string())
            },
            || {
                assert_eq!(order.borrow().as_slice(), &["candidate"]);
                order.borrow_mut().push("active");
                Ok((HashSet::from([42_u64]), 17))
            },
        )
        .expect("ordered probe");
        assert_eq!(order.borrow().as_slice(), &["candidate", "active"]);
        assert_eq!(probe.candidate_lsn, "0/20");
        assert!(probe.active_xids.contains(&42));
        assert_eq!(age, 17);
    }

    #[test]
    fn frontier_probe_does_not_advance_on_invalid_candidate() {
        let result = read_frontier_probe_ordered(
            || Ok("not an LSN".to_string()),
            || panic!("activity scan should not run with a malformed cut"),
        );
        assert!(matches!(
            result,
            Err(PgTrickleError::SafeFrontierUnavailable { .. })
        ));
    }

    #[test]
    fn writer_fences_hold_all_statements_of_an_open_writer() {
        let mut state = FrontierProbeState::default();
        assert_eq!(
            transition(&mut state, &probe("0/10", &[])),
            SafeFrontierDecision::AdvanceTo("0/10".into())
        );
        assert_eq!(
            transition(&mut state, &probe("0/30", &[42])),
            SafeFrontierDecision::HoldAt("0/10".into())
        );
        assert_eq!(
            transition(&mut state, &probe("0/70", &[42])),
            SafeFrontierDecision::HoldAt("0/10".into())
        );
        assert_eq!(
            transition(&mut state, &probe("0/90", &[])),
            SafeFrontierDecision::AdvanceTo("0/90".into())
        );
    }

    fn probe(candidate_lsn: &str, xids: &[u64]) -> FrontierProbe {
        FrontierProbe {
            candidate_lsn: candidate_lsn.to_string(),
            active_xids: xids.iter().copied().collect(),
        }
    }

    fn transition(state: &mut FrontierProbeState, probe: &FrontierProbe) -> SafeFrontierDecision {
        transition_writer_fences(state, probe).expect("valid test LSN")
    }

    #[test]
    fn wal_frontier_waits_for_first_confirmed_decoder_position() {
        let error = confirmed_wal_position(pg_sys::Oid::from(42), "0/0").unwrap_err();
        assert!(matches!(
            &error,
            PgTrickleError::SafeFrontierUnavailable { .. }
        ));
        assert!(error.is_retryable());
        assert!(!error.requires_reinitialize());
    }

    #[test]
    fn wal_frontier_accepts_confirmed_decoder_position() {
        assert_eq!(
            confirmed_wal_position(pg_sys::Oid::from(42), "0/10").unwrap(),
            "0/10"
        );
    }

    #[test]
    fn wal_frontier_rejects_malformed_decoder_position() {
        let error = confirmed_wal_position(pg_sys::Oid::from(42), "not-an-lsn").unwrap_err();
        assert!(matches!(&error, PgTrickleError::CdcStateInvalid { .. }));
        assert!(error.requires_reinitialize());
    }

    #[test]
    fn writer_fences_hold_first_unknown_writer() {
        let mut state = FrontierProbeState::default();
        assert_eq!(
            transition(&mut state, &probe("0/10", &[42])),
            SafeFrontierDecision::HoldExisting
        );
        assert_eq!(state.last_safe_lsn, None);
    }

    #[test]
    fn writer_fences_allow_progress_after_writer_disappears() {
        let mut state = FrontierProbeState::default();
        assert_eq!(
            transition(&mut state, &probe("0/10", &[])),
            SafeFrontierDecision::AdvanceTo("0/10".into())
        );
        assert_eq!(
            transition(&mut state, &probe("0/20", &[42])),
            SafeFrontierDecision::HoldAt("0/10".into())
        );
        assert_eq!(
            transition(&mut state, &probe("0/30", &[])),
            SafeFrontierDecision::AdvanceTo("0/30".into())
        );
    }

    #[test]
    fn writer_fences_fence_replacement_at_previous_candidate() {
        let mut state = FrontierProbeState::default();
        transition(&mut state, &probe("0/10", &[]));
        transition(&mut state, &probe("0/20", &[1]));
        assert_eq!(
            transition(&mut state, &probe("0/30", &[2])),
            SafeFrontierDecision::AdvanceTo("0/20".into())
        );
    }

    #[test]
    fn writer_fences_invalid_position_preserves_state() {
        let mut state = FrontierProbeState {
            previous_candidate_lsn: Some("0/10".to_string()),
            writer_fences: HashMap::from([(42, Some("invalid".to_string()))]),
            last_safe_lsn: Some("0/8".to_string()),
        };
        let result = transition_writer_fences(&mut state, &probe("0/20", &[42]));
        assert!(result.is_err());
        assert_eq!(state.previous_candidate_lsn.as_deref(), Some("0/10"));
        assert_eq!(
            state.writer_fences.get(&42).and_then(Option::as_deref),
            Some("invalid")
        );
        assert_eq!(state.last_safe_lsn.as_deref(), Some("0/8"));
    }

    // ── trigger_name_for_source tests ───────────────────────────────

    #[test]
    fn test_trigger_name_for_source_basic() {
        let oid = pgrx::pg_sys::Oid::from(12345u32);
        assert_eq!(trigger_name_for_source(oid), "pg_trickle_cdc_12345");
    }

    #[test]
    fn test_trigger_name_for_source_zero() {
        let oid = pgrx::pg_sys::Oid::from(0u32);
        assert_eq!(trigger_name_for_source(oid), "pg_trickle_cdc_0");
    }

    #[test]
    fn test_trigger_name_for_source_large_oid() {
        let oid = pgrx::pg_sys::Oid::from(4294967295u32); // u32::MAX
        assert_eq!(trigger_name_for_source(oid), "pg_trickle_cdc_4294967295");
    }

    #[test]
    fn test_capture_trigger_sql_never_queues_notifications() {
        let pk = vec!["id".to_string()];
        let columns = vec![
            ("id".to_string(), "integer".to_string()),
            ("value".to_string(), "text".to_string()),
        ];
        let row = build_row_trigger_fn_sql("pgtrickle_changes", "source", &pk, &columns);
        let (insert, paired_update, delete) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "source", &pk, &columns, true);
        let (_, unpaired_update, _) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "source", &pk, &columns, false);
        let truncate = build_truncate_trigger_fn_sql("pgtrickle_changes", "source", false);

        for (kind, sql) in [
            ("row", row.as_str()),
            ("insert", insert.as_str()),
            ("paired update", paired_update.as_str()),
            ("unpaired update", unpaired_update.as_str()),
            ("delete", delete.as_str()),
            ("truncate", truncate.as_str()),
        ] {
            assert!(
                sql.contains("INSERT INTO"),
                "{kind} must write to the change buffer"
            );
            assert!(
                !sql.to_ascii_lowercase().contains("notify"),
                "{kind} must not queue a commit-time notification: {sql}"
            );
        }

        let sync_truncate = build_truncate_trigger_fn_sql("pgtrickle_changes", "source", true);
        assert!(sync_truncate.contains("set_config('synchronous_commit', 'on', true)"));
        assert!(!sync_truncate.to_ascii_lowercase().contains("notify"));
    }

    #[test]
    fn test_inactive_trigger_bodies_are_write_free() {
        let (row, insert, update, delete, truncate) =
            build_inactive_trigger_fn_sql("pgtrickle_changes", "pg_trickle_cdc_42", false);
        for body in [row, insert, update, delete, truncate] {
            assert!(body.contains("RETURN NULL;"));
            assert!(!body.contains("INSERT INTO"));
            assert!(!body.contains("NOTIFY"));
            assert!(!body.contains("pgt_change_buffers"));
        }
    }

    #[test]
    fn test_sync_guard_is_baked_into_trigger_function() {
        let trigger_fn = "BEGIN\n    RETURN NULL;\nEND;";
        let logged_fn = with_sync_guard(trigger_fn, false);
        assert_eq!(logged_fn, trigger_fn);

        let sync_guard = sync_guard_sql(true);
        assert!(sync_guard.contains("set_config('synchronous_commit', 'on', true)"));
        assert!(!sync_guard.contains("pgt_change_buffers"));
        assert_eq!(sync_guard_sql(false), "");

        let sync_fn = with_sync_guard(trigger_fn, true);
        assert!(sync_fn.contains("set_config('synchronous_commit', 'on', true)"));
        assert!(!sync_fn.contains("pgt_change_buffers"));
    }

    #[test]
    fn test_statement_update_capture_uses_one_full_join() {
        let pk = vec!["id".to_string()];
        let columns = vec![
            ("id".to_string(), "integer".to_string()),
            ("value".to_string(), "text".to_string()),
        ];
        let (_, update, _) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "test_source", &pk, &columns, true);

        assert!(update.contains("FULL JOIN __pgt_old"), "{update}");
        assert!(
            update.contains("WITH pair_rows AS MATERIALIZED"),
            "{update}"
        );
        assert!(update.contains("p.__pgt_old_2"), "{update}");
        assert!(update.contains("p.__pgt_new_2"), "{update}");
        assert!(!update.contains("__pgt_old_row"), "{update}");
        assert!(!update.contains("__pgt_new_row"), "{update}");
        let d_row = update
            .find("SELECT statement_lsn, 'D'")
            .expect("D event query");
        let union = update[d_row..].find("UNION ALL").expect("D/I union") + d_row;
        let i_row = update[union..]
            .find("SELECT statement_lsn, 'I'")
            .expect("I event query")
            + union;
        assert!(
            d_row < union && union < i_row,
            "D must precede I in {update}"
        );
        assert!(update.contains("ORDER BY 2;"), "{update}");
        assert!(!update.contains("NOT EXISTS"), "{update}");
    }

    #[test]
    fn test_statement_deferred_key_update_retains_unpaired_transition_rows() {
        let pk = vec!["id".to_string()];
        let columns = vec![
            ("id".to_string(), "integer".to_string()),
            ("n".to_string(), "numeric".to_string()),
        ];
        let (_, update, _) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "test_source", &pk, &columns, false);
        assert!(!update.contains("FULL JOIN"), "{update}");
        assert!(update.contains("FROM __pgt_old o"));
        assert!(update.contains("FROM __pgt_new n"));
        assert!(update.contains("0301000000010301"), "{update}");
    }

    // ── build_pk_hash_trigger_exprs tests ────────────────────────────

    #[test]
    fn test_build_pk_hash_single_column() {
        let pk = vec!["id".to_string()];
        let all = vec![("id".to_string(), "integer".to_string())];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert_eq!(
            new_expr,
            "pg_catalog.decode('0301000000010301','hex') || pg_catalog.int4send((NEW.\"id\") # (-2147483648)::integer) || pg_catalog.decode('ff','hex')"
        );
        assert_eq!(
            old_expr,
            "pg_catalog.decode('0301000000010301','hex') || pg_catalog.int4send((OLD.\"id\") # (-2147483648)::integer) || pg_catalog.decode('ff','hex')"
        );
        assert_eq!(
            build_pk_hash_stmt_expr("n", &pk, &all),
            "pg_catalog.decode('0301000000010301','hex') || pg_catalog.int4send((n.\"id\") # (-2147483648)::integer) || pg_catalog.decode('ff','hex')"
        );
    }

    #[test]
    fn test_build_pk_hash_integer_widths_and_fallback() {
        for (sql_type, tag, send, sign_bit) in [
            ("smallint", "02", "int2send", "(-32768)::smallint"),
            ("integer", "03", "int4send", "(-2147483648)::integer"),
            ("bigint", "04", "int8send", "(-9223372036854775808)::bigint"),
        ] {
            let pk = vec!["id".to_string()];
            let columns = vec![("id".to_string(), sql_type.to_string())];
            let expr = build_pk_hash_stmt_expr("n", &pk, &columns);
            assert_eq!(
                expr,
                format!(
                    "pg_catalog.decode('030100000001{tag}01','hex') || pg_catalog.{send}((n.\"id\") # {sign_bit}) || pg_catalog.decode('ff','hex')"
                ),
                "{sql_type}"
            );
        }

        let pk = vec!["id".to_string()];
        let columns = vec![("id".to_string(), "text".to_string())];
        assert_eq!(
            build_pk_hash_stmt_expr("n", &pk, &columns),
            r#"pgtrickle.encode_row_id_v3('SCAN_KEY', ROW(n."id"))"#
        );
    }

    #[test]
    fn test_build_pk_hash_composite_key() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let all = vec![
            ("a".to_string(), "integer".to_string()),
            ("b".to_string(), "text".to_string()),
        ];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert!(new_expr.contains("pgtrickle.encode_row_id_v3('SCAN_KEY'"));
        assert!(new_expr.contains(r#"NEW."a""#));
        assert!(new_expr.contains(r#"NEW."b""#));
        assert!(old_expr.contains(r#"OLD."a""#));
        assert!(old_expr.contains(r#"OLD."b""#));
    }

    #[test]
    fn test_build_pk_hash_empty_pk_falls_back_to_all_columns() {
        // S10: Keyless table — should hash all columns, not return "0".
        let pk: Vec<String> = vec![];
        let all = vec![
            ("name".to_string(), "text".to_string()),
            ("value".to_string(), "integer".to_string()),
        ];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert!(
            new_expr.contains("pgtrickle.encode_row_id_v3('KEYLESS_ROW'"),
            "Got: {new_expr}",
        );
        assert!(new_expr.contains(r#"NEW."name""#), "Got: {new_expr}");
        assert!(new_expr.contains(r#"NEW."value""#), "Got: {new_expr}",);
        assert!(old_expr.contains(r#"OLD."name""#), "Got: {old_expr}");
        assert!(old_expr.contains(r#"OLD."value""#), "Got: {old_expr}",);
    }

    #[test]
    fn test_build_pk_hash_empty_pk_single_all_column() {
        // Keyless table with a single column uses the keyless identity domain.
        let pk: Vec<String> = vec![];
        let all = vec![("val".to_string(), "text".to_string())];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert_eq!(
            new_expr,
            r#"pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(NEW."val"))"#
        );
        assert_eq!(
            old_expr,
            r#"pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(OLD."val"))"#
        );
    }

    #[test]
    fn test_build_pk_hash_special_chars() {
        let pk = vec![r#"col"name"#.to_string()];
        let all = vec![(r#"col"name"#.to_string(), "text".to_string())];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        // The embedded quote should be doubled
        assert!(new_expr.contains(r#"col""name"#), "Got: {new_expr}");
        assert!(old_expr.contains(r#"col""name"#), "Got: {old_expr}");
    }

    // ── build_changed_cols_bitmask_expr tests ────────────────────────

    #[test]
    fn test_bitmask_none_when_empty_pk() {
        let cols = vec![("a".to_string(), "int".to_string())];
        assert!(build_changed_cols_bitmask_expr(&[], &cols).is_none());
    }

    #[test]
    fn test_bitmask_wide_table_64plus_cols_is_ok() {
        // WB-1: 64+ column tables must produce a bitmask (VARBIT, no cap).
        let pk = vec!["id".to_string()];
        let cols: Vec<_> = (0..64)
            .map(|i| (format!("c{i}"), "int".to_string()))
            .collect();
        assert!(
            build_changed_cols_bitmask_expr(&pk, &cols).is_some(),
            "WB-1: should produce VARBIT bitmask for 64 columns"
        );
    }

    #[test]
    fn test_bitmask_63_cols_is_ok() {
        let pk = vec!["id".to_string()];
        let cols: Vec<_> = (0..63)
            .map(|i| (format!("c{i}"), "int".to_string()))
            .collect();
        assert!(build_changed_cols_bitmask_expr(&pk, &cols).is_some());
    }

    #[test]
    fn test_bitmask_single_non_pk_col() {
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("val".to_string(), "text".to_string()),
        ];
        let expr = build_changed_cols_bitmask_expr(&pk, &cols).unwrap();
        // Each column gets a CASE expression with its bit value
        assert!(
            expr.contains("IS DISTINCT FROM"),
            "should use IS DISTINCT FROM: {expr}"
        );
        assert!(expr.contains("NEW."), "should reference NEW: {expr}");
        assert!(expr.contains("OLD."), "should reference OLD: {expr}");
    }

    #[test]
    fn test_statement_bitmask_retains_unknown_numeric_changes() {
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("amount".to_string(), "numeric(12, 2)".to_string()),
        ];
        let expr = build_changed_cols_bitmask_stmt_expr(&pk, &cols).unwrap();
        assert!(
            expr.contains("o.\"id\" IS DISTINCT FROM n.\"id\""),
            "fixed-width columns should use scalar comparison: {expr}"
        );
        assert!(
            expr.contains("pg_catalog.pg_typeof(n.\"amount\")::oid IN")
                && expr.contains("ELSE B'1' END)::varbit"),
            "statement changed_cols must conservatively retain numeric changes: {expr}"
        );
    }

    #[test]
    fn test_bitmask_uses_varbit_concatenation() {
        // WB-1: bitmask expression must use VARBIT (not BIGINT) and concat (||).
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("a".to_string(), "int".to_string()),
            ("b".to_string(), "int".to_string()),
            ("c".to_string(), "int".to_string()),
        ];
        let expr = build_changed_cols_bitmask_expr(&pk, &cols).unwrap();
        assert!(expr.contains("::varbit"), "should use VARBIT type: {expr}");
        assert!(expr.contains("B'1'"), "should use B'1' literal: {expr}");
        assert!(expr.contains("B'0'"), "should use B'0' literal: {expr}");
        assert!(expr.contains("||"), "should use || concatenation: {expr}");
        assert!(
            !expr.contains("::BIGINT"),
            "must not use BIGINT (old format): {expr}"
        );
    }

    #[test]
    fn test_bitmask_quotes_column_names() {
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("id".to_string(), "int".to_string()),
            (r#"has"quote"#.to_string(), "text".to_string()),
        ];
        let expr = build_changed_cols_bitmask_expr(&pk, &cols).unwrap();
        assert!(
            expr.contains(r#"has""quote"#),
            "should double-quote: {expr}"
        );
    }

    // ── parse_partition_upper_bound tests ────────────────────────────

    #[test]
    fn test_parse_valid_range() {
        assert_eq!(
            parse_partition_upper_bound("FOR VALUES FROM ('0/0') TO ('1/A3F')"),
            Some("1/A3F".to_string()),
        );
    }

    #[test]
    fn test_parse_no_match() {
        assert_eq!(parse_partition_upper_bound("LIST (1, 2, 3)"), None);
    }

    #[test]
    fn test_parse_empty_string() {
        assert_eq!(parse_partition_upper_bound(""), None);
    }

    #[test]
    fn test_parse_only_from_no_to() {
        assert_eq!(parse_partition_upper_bound("FOR VALUES FROM ('0/0')"), None,);
    }

    #[test]
    fn test_parse_realistic_lsn_bounds() {
        assert_eq!(
            parse_partition_upper_bound("FOR VALUES FROM ('0/15B3D20') TO ('0/2A7C640')"),
            Some("0/2A7C640".to_string()),
        );
    }

    // ── build_typed_col_defs tests ──────────────────────────────────

    #[test]
    fn test_typed_col_defs_basic() {
        // A44-10 (D+I schema): flat column defs — no new_/old_ prefix
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "text".to_string()),
        ];
        let result = build_typed_col_defs(&cols);
        assert!(
            result.contains(r#","id" integer"#),
            "flat id expected: {result}"
        );
        assert!(
            result.contains(r#","name" text"#),
            "flat name expected: {result}"
        );
        assert!(
            !result.contains("new_id"),
            "no new_ prefix in D+I schema: {result}"
        );
        assert!(
            !result.contains("old_id"),
            "no old_ prefix in D+I schema: {result}"
        );
    }

    #[test]
    fn test_typed_col_defs_empty() {
        assert_eq!(build_typed_col_defs(&[]), "");
    }

    #[test]
    fn test_typed_col_defs_quotes_special_chars() {
        // A44-10 (D+I schema): flat column defs — quote escaping still applies
        let cols = vec![(r#"my"col"#.to_string(), "varchar(100)".to_string())];
        let result = build_typed_col_defs(&cols);
        assert!(
            result.contains(r#""my""col" varchar(100)"#),
            "should double-quote: {result}"
        );
    }

    #[test]
    fn test_typed_col_defs_preserves_type() {
        let cols = vec![("ts".to_string(), "timestamp with time zone".to_string())];
        let result = build_typed_col_defs(&cols);
        assert!(result.contains("timestamp with time zone"));
    }

    #[test]
    fn test_typed_col_defs_reserved_name_prefixed() {
        // A source column named "action" must be stored as "__usr_action" to
        // avoid colliding with the built-in change-buffer metadata column.
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("action".to_string(), "text".to_string()),
            ("lsn".to_string(), "bigint".to_string()),
        ];
        let result = build_typed_col_defs(&cols);
        assert!(
            result.contains(r#","id" integer"#),
            "non-reserved column unchanged: {result}"
        );
        assert!(
            result.contains(r#","__usr_action" text"#),
            "reserved 'action' should become '__usr_action': {result}"
        );
        assert!(
            result.contains(r#","__usr_lsn" bigint"#),
            "reserved 'lsn' should become '__usr_lsn': {result}"
        );
        assert!(
            !result.contains(r#","action" text"#),
            "bare 'action' must not appear: {result}"
        );
    }

    #[test]
    fn test_cb_col_name_reserved_names() {
        assert_eq!(cb_col_name("action"), "__usr_action");
        assert_eq!(cb_col_name("lsn"), "__usr_lsn");
        assert_eq!(cb_col_name("__pgt_row_id"), "__usr___pgt_row_id");
        assert_eq!(cb_col_name("changed_cols"), "__usr_changed_cols");
        assert_eq!(cb_col_name("change_id"), "__usr_change_id");
        // Non-reserved names pass through unchanged.
        assert_eq!(cb_col_name("id"), "id");
        assert_eq!(cb_col_name("status"), "status");
        assert_eq!(cb_col_name("amount"), "amount");
    }

    // ── F15: Selective CDC Column Capture ─────────────────────────────────────

    /// Pure helper that mirrors the filter logic inside `resolve_referenced_column_defs`,
    /// extracted so it can be unit-tested without a PostgreSQL backend.
    ///
    /// Given:
    /// - `all_cols`   — the full ordered column list of the source table
    /// - `referenced` — union of `columns_used` across all downstream STs (`None` = keep all)
    /// - `pk_cols`    — primary key column names (always retained)
    ///
    /// Returns the filtered column list, preserving original ordinal order.
    fn filter_cdc_columns<'a>(
        all_cols: &'a [(String, String)],
        referenced: Option<&[String]>,
        pk_cols: &[String],
    ) -> Vec<&'a (String, String)> {
        let referenced = match referenced {
            None | Some([]) => return all_cols.iter().collect(),
            Some(r) => r,
        };

        let mut keep: std::collections::HashSet<String> = referenced.iter().cloned().collect();
        for pk in pk_cols {
            keep.insert(pk.clone());
        }

        let filtered: Vec<&(String, String)> = all_cols
            .iter()
            .filter(|(name, _)| keep.contains(name))
            .collect();

        if filtered.is_empty() {
            all_cols.iter().collect()
        } else {
            filtered
        }
    }

    fn s(name: &str, ty: &str) -> (String, String) {
        (name.to_string(), ty.to_string())
    }

    #[test]
    fn test_f15_filter_none_referenced_keeps_all() {
        // When referenced is None (SELECT * or no deps), all columns are kept.
        let all = vec![s("id", "int4"), s("name", "text"), s("secret", "text")];
        let result = filter_cdc_columns(&all, None, &[]);
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn test_f15_filter_preserves_quoted_identifier_case() {
        let all = vec![s("Value", "text"), s("value", "text"), s("id", "int4")];
        let result = filter_cdc_columns(&all, Some(&["Value".to_string()]), &["id".to_string()]);
        assert_eq!(
            result
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["Value", "id"]
        );
    }

    #[test]
    fn test_f15_filter_empty_referenced_keeps_all() {
        // Empty referenced slice also falls back to full capture.
        let all = vec![s("id", "int4"), s("name", "text")];
        let result = filter_cdc_columns(&all, Some(&[]), &[]);
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_f15_filter_restricts_to_referenced_plus_pk() {
        let all = vec![
            s("id", "int4"),
            s("name", "text"),
            s("email", "text"),
            s("secret", "text"),
        ];
        let referenced = vec!["name".to_string()];
        let pk = vec!["id".to_string()];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        // id (pk) and name (referenced) must be present; email and secret must not.
        assert!(names.contains(&"id"), "PK column must be retained");
        assert!(
            names.contains(&"name"),
            "referenced column must be retained"
        );
        assert!(
            !names.contains(&"email"),
            "unreferenced column must be dropped"
        );
        assert!(
            !names.contains(&"secret"),
            "unreferenced column must be dropped"
        );
    }

    #[test]
    fn test_f15_filter_preserves_ordinal_order() {
        let all = vec![
            s("a", "int4"),
            s("b", "text"),
            s("c", "boolean"),
            s("d", "float8"),
        ];
        let referenced = vec!["d".to_string(), "b".to_string()];
        let pk = vec!["a".to_string()];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        // Must be in original table ordinal order: a, b, d  (c dropped).
        assert_eq!(names, vec!["a", "b", "d"]);
    }

    #[test]
    fn test_f15_filter_preserves_identifier_case() {
        let all = vec![s("UserID", "int4"), s("Email", "text"), s("Notes", "text")];
        let referenced = vec!["Email".to_string()];
        let pk = vec!["UserID".to_string()];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"UserID"), "PK matched exactly");
        assert!(names.contains(&"Email"), "referenced matched exactly");
        assert!(!names.contains(&"Notes"), "unreferenced column dropped");
    }

    #[test]
    fn test_f15_filter_fallback_when_filtered_set_empty() {
        // If the filter accidentally produces zero columns, fall back to all.
        let all = vec![s("id", "int4"), s("val", "text")];
        // Referenced and pk contain a column that doesn't exist on the table.
        let referenced = vec!["nonexistent".to_string()];
        let pk: Vec<String> = vec![];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        // Should fall back to full list because filtered set is empty.
        assert_eq!(result.len(), 2);
    }

    // ── build_pk_join_condition tests (SF-9) ────────────────────────

    #[test]
    fn test_pk_join_single_column_uses_equality() {
        let pk = vec!["id".to_string()];
        let result = build_pk_join_condition(&pk);
        assert!(
            result.contains(r#"n."id" = o."id""#),
            "should use equality for non-null PK columns, got: {result}"
        );
        assert!(!result.contains("IS NOT DISTINCT FROM"), "got: {result}");
    }

    #[test]
    fn test_pk_join_composite_key() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let result = build_pk_join_condition(&pk);
        assert!(result.contains(" AND "), "got: {result}");
        assert!(result.contains(r#"n."a" = o."a""#), "got: {result}");
        assert!(result.contains(r#"n."b" = o."b""#), "got: {result}");
    }

    #[test]
    fn test_pk_join_empty_returns_true() {
        assert_eq!(build_pk_join_condition(&[]), "TRUE");
    }

    // ── DAG-5: ST buffer compaction tests ─────────────────────────────

    #[test]
    fn test_build_st_compact_sql_contains_table_name() {
        let sql = build_st_compact_sql("pgtrickle_changes", 42, "0/0", "0/FFFF");
        assert!(
            sql.contains("changes_pgt_42"),
            "SQL should reference the ST change buffer table, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_uses_lsn_range() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/1000", "0/2000");
        assert!(
            sql.contains("'0/1000'::pg_lsn"),
            "SQL should contain prev_lsn, got: {sql}"
        );
        assert!(
            sql.contains("'0/2000'::pg_lsn"),
            "SQL should contain new_lsn, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_removes_net_zero_groups() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/0", "0/FFFF");
        assert!(
            sql.contains("first_act = 'I' AND last_act = 'D'"),
            "Should remove net-zero INSERT→DELETE groups, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_removes_intermediates() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/0", "0/FFFF");
        assert!(
            sql.contains("rn_asc > 1 AND rn_desc > 1"),
            "Should remove intermediate rows, got: {sql}"
        );
        assert!(
            sql.contains("first_act = 'I' AND last_act = 'I' AND rn_asc = 1 AND rn_desc > 1"),
            "Should keep only the final INSERT when the history begins and ends absent, got: {sql}"
        );
        assert!(
            sql.contains("first_act = 'D' AND last_act = 'D' AND rn_desc = 1 AND rn_asc > 1"),
            "Should keep only the first DELETE when the history begins and ends present, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_uses_schema() {
        let sql = build_st_compact_sql("my_schema", 99, "0/0", "0/FFFF");
        assert!(
            sql.contains("\"my_schema\".changes_pgt_99"),
            "SQL should use the provided schema, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_partitions_by_pk_hash() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/0", "0/FFFF");
        assert!(
            sql.contains("PARTITION BY __pgt_row_id"),
            "Should partition by __pgt_row_id, got: {sql}"
        );
    }

    #[test]
    fn test_compact_st_advisory_lock_key_different_from_base_table() {
        // ST compaction uses 0x5047_5500, base-table uses 0x5047_5400.
        let st_key = compact_st_advisory_lock_key(42);
        let base_key = 0x5047_5400_i64 | 42;
        assert_ne!(
            st_key, base_key,
            "ST and base-table lock keys must not collide"
        );
    }

    #[test]
    fn test_compact_st_advisory_lock_key_embeds_pgt_id() {
        assert_eq!(compact_st_advisory_lock_key(0), 0x5047_5500);
        assert_eq!(compact_st_advisory_lock_key(1), 0x5047_5501);
        assert_eq!(compact_st_advisory_lock_key(255), 0x5047_55FF);
    }

    #[test]
    fn test_compact_st_advisory_lock_key_different_pgt_ids_differ() {
        let k1 = compact_st_advisory_lock_key(1);
        let k2 = compact_st_advisory_lock_key(2);
        assert_ne!(k1, k2, "Different pgt_ids must produce different keys");
    }

    // ── PERF-2: should_promote_inner tests ─────────────────────────

    #[test]
    fn test_promote_already_partitioned_returns_false() {
        assert!(!should_promote_inner(999_999, true, "auto", 100_000));
    }

    #[test]
    fn test_promote_below_threshold_returns_false() {
        assert!(!should_promote_inner(50_000, false, "auto", 100_000));
    }

    #[test]
    fn test_promote_at_threshold_returns_false() {
        // Exactly at threshold — not above.
        assert!(!should_promote_inner(100_000, false, "auto", 100_000));
    }

    #[test]
    fn test_promote_above_threshold_auto_mode() {
        assert!(should_promote_inner(100_001, false, "auto", 100_000));
    }

    #[test]
    fn test_promote_above_threshold_off_mode() {
        // Mode = "off" — never promote.
        assert!(!should_promote_inner(100_001, false, "off", 100_000));
    }

    #[test]
    fn test_promote_above_threshold_on_mode() {
        // Mode = "on" — buffers created pre-partitioned, never runtime promote.
        assert!(!should_promote_inner(100_001, false, "on", 100_000));
    }

    #[test]
    fn test_promote_zero_pending_returns_false() {
        assert!(!should_promote_inner(0, false, "auto", 100_000));
    }

    #[test]
    fn test_promote_negative_pending_returns_false() {
        assert!(!should_promote_inner(-1, false, "auto", 100_000));
    }

    #[test]
    fn test_promote_zero_threshold_returns_false() {
        // Threshold disabled (0) — never promote.
        assert!(!should_promote_inner(999_999, false, "auto", 0));
    }

    #[test]
    fn test_promote_negative_threshold_returns_false() {
        assert!(!should_promote_inner(999_999, false, "auto", -1));
    }

    // ── #536: classify_holdback unit tests ─────────────────────────

    #[test]
    fn test_classify_holdback_no_active_txns_never_holds() {
        // current_oldest_xmin == 0 means no in-progress transactions.
        assert!(!classify_holdback(0, 0));
        assert!(!classify_holdback(100, 0));
        assert!(!classify_holdback(u64::MAX, 0));
    }

    #[test]
    fn test_classify_holdback_first_tick_with_active_txn_holds() {
        // prev_oldest_xmin == 0 means no baseline yet.
        assert!(classify_holdback(0, 50));
        assert!(classify_holdback(0, 1));
        assert!(classify_holdback(0, u64::MAX));
    }

    #[test]
    fn test_classify_holdback_same_xmin_holds() {
        // Same long-running transaction still active.
        assert!(classify_holdback(100, 100));
    }

    #[test]
    fn test_classify_holdback_xmin_advanced_safe() {
        // All pre-baseline transactions committed; new ones are newer.
        assert!(!classify_holdback(100, 101));
        assert!(!classify_holdback(100, 200));
        assert!(!classify_holdback(100, u64::MAX));
    }

    #[test]
    fn test_classify_holdback_xmin_retreated_holds() {
        // current xmin smaller than prev (defensive — xids are monotone
        // but we handle it safely).
        assert!(classify_holdback(200, 100));
        assert!(classify_holdback(200, 1));
    }
}
