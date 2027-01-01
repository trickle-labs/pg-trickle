//! Polling-based CDC for foreign tables and materialized views (A45-7).
//!
//! Extracted from `cdc.rs` as part of module decomposition. Contains the
//! snapshot-based change detection logic for sources that do not support
//! trigger-based or WAL-based CDC.

use pgrx::prelude::*;

use crate::error::PgTrickleError;

pub fn setup_foreign_table_polling(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4: Compute stable_name for buffer/snapshot naming.
    let stable_name =
        crate::citus::stable_name_for_oid(source_oid).unwrap_or_else(|_| oid_u32.to_string());

    // Check if already tracked
    let already_tracked = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1)",
        &[source_oid.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false);

    if !already_tracked {
        let col_defs = super::resolve_source_column_defs(source_oid)?;

        // Create the change buffer table (same as trigger-based CDC).
        super::create_change_buffer_table(source_oid, change_schema, &col_defs, &stable_name)?;

        // Create a snapshot table: stores the previous contents of the
        // foreign table so we can compute EXCEPT-based deltas on each poll.
        let snapshot_table = format!("\"{change_schema}\".snapshot_{stable_name}");
        let source_table = Spi::get_one_with_args::<String>(
            "SELECT $1::oid::regclass::text",
            &[source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| {
            PgTrickleError::NotFound(format!("Foreign table with OID {oid_u32} not found"))
        })?;

        // Create snapshot as an empty copy of the source table structure.
        // snapshot_table: extension-controlled name (change_schema + stable_name derived from OID);
        // source_table: PostgreSQL's own regclass::text output — already properly quoted by the DB.
        let create_snap_sql = format!(
            "CREATE TABLE IF NOT EXISTS {snapshot_table} (LIKE {source_table} INCLUDING ALL)"
        );
        Spi::run(&create_snap_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?; // nosemgrep: semgrep.rust.spi.run.dynamic-format

        // Seed the snapshot with the current foreign table contents.
        let seed_snap_sql = format!("INSERT INTO {snapshot_table} SELECT * FROM {source_table}");
        Spi::run(&seed_snap_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?; // nosemgrep: semgrep.rust.spi.run.dynamic-format

        // Record tracking with synthetic slot_name indicating polling CDC.
        Spi::run_with_args(
            "INSERT INTO pgtrickle.pgt_change_tracking \
             (source_relid, slot_name, source_stable_name, tracked_by_pgt_ids) \
             VALUES ($1, $2, $3, ARRAY[$4])",
            &[
                source_oid.into(),
                format!("foreign_poll_{stable_name}").as_str().into(),
                stable_name.as_str().into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    } else {
        // Already tracked — add this pgt_id to the tracking array.
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_change_tracking \
             SET tracked_by_pgt_ids = array_append(tracked_by_pgt_ids, $1) \
             WHERE source_relid = $2 AND NOT ($1 = ANY(tracked_by_pgt_ids))",
            &[pgt_id.into(), source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    Ok(())
}

/// Poll a foreign table source for changes and populate the change buffer.
///
/// Computes the symmetric difference between the current foreign table
/// contents and the snapshot table using EXCEPT ALL, inserts the deltas
/// into the change buffer, and refreshes the snapshot.
///
/// Uses `pg_current_wal_insert_lsn()` as the LSN for delta rows (even
/// though the foreign table itself has no WAL entries, the local write
/// to the change buffer does).
pub fn poll_foreign_table_changes(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4: Use stable names for change buffer and snapshot tables.
    let stable_name =
        crate::citus::stable_name_for_oid(source_oid).unwrap_or_else(|_| oid_u32.to_string());
    let change_table = format!("\"{change_schema}\".changes_{stable_name}");
    let snapshot_table = format!("\"{change_schema}\".snapshot_{stable_name}");
    let poll_table = format!(
        "pg_temp.\"__pgt_poll_{stable_name}\"",
        stable_name = stable_name.replace('"', "\"\"")
    );

    let source_table =
        Spi::get_one_with_args::<String>("SELECT $1::oid::regclass::text", &[source_oid.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::NotFound(format!("Foreign table with OID {oid_u32} not found"))
            })?;

    let col_defs = super::resolve_source_column_defs(source_oid)?;
    if col_defs.is_empty() {
        return Ok(());
    }
    let pk_columns = super::resolve_pk_columns(source_oid)?;

    // Build column lists for INSERT into change buffer.
    // A44-10: Flat column names (no new_/old_ prefix) matching base table
    // change buffer schema created by super::create_change_buffer_table().
    // cb_col_names: change-buffer INSERT target names (uses super::cb_col_name() for reserved cols).
    // src_col_names: SELECT source names from the actual table (original names).
    let cb_col_names: Vec<String> = col_defs
        .iter()
        .map(|(name, _)| format!("\"{}\"", super::cb_col_name(name).replace('"', "\"\"")))
        .collect();
    let src_col_names: Vec<String> = col_defs
        .iter()
        .map(|(name, _)| format!("\"{}\"", name.replace('"', "\"\"")))
        .collect();

    // Build __pgt_row_id expression for delta rows.
    let hash_cols: Vec<String> = if pk_columns.is_empty() {
        col_defs.iter().map(|(n, _)| n.clone()).collect()
    } else {
        pk_columns.clone()
    };
    let pk_hash_expr = build_pk_hash_expr(&hash_cols, pk_columns.is_empty());

    let cb_col_list = cb_col_names.join(", ");
    let src_col_list = src_col_names.join(", ");

    super::set_sync_commit_for_buffer(&format!("changes_{stable_name}"))?;

    // Serialize polls for one source and materialize the source exactly once.
    // Later statements compare and replace from this local snapshot, so a
    // source update between the delete/insert comparisons cannot be skipped.
    Spi::run_with_args(
        "SELECT pg_catalog.pg_advisory_xact_lock( \
             (SELECT oid::int4 FROM pg_catalog.pg_database \
              WHERE datname = current_database()), $1::int4)",
        &[i64::from(oid_u32).into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Spi::run(&format!("DROP TABLE IF EXISTS {poll_table}")) // nosemgrep: semgrep.rust.spi.run.dynamic-format — identifier is a local temp name derived from the source OID.
        .map_err(|e| {
            PgTrickleError::SpiError(format!(
                "Failed to reset polling snapshot for {oid_u32}: {e}"
            ))
        })?; // nosemgrep: semgrep.rust.spi.run.dynamic-format — identifiers are local temp names derived from the source OID.
    // nosemgrep: rust.spi.run.dynamic-format — relation and column names are catalog-derived and quoted.
    Spi::run(&format!(
        "CREATE TEMP TABLE {poll_table} ON COMMIT DROP AS \
         SELECT {src_col_list} FROM {source_table} WITH NO DATA"
    ))
    .map_err(|e| PgTrickleError::SpiError(format!("Failed to create polling snapshot: {e}")))?;
    // nosemgrep: rust.spi.run.dynamic-format — relation and columns are catalog-derived and quoted.
    Spi::run(&format!(
        "INSERT INTO {poll_table} ({src_col_list}) SELECT {src_col_list} FROM {source_table}"
    ))
    .map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to materialize polling snapshot: {e}"))
    })?;

    // An exact binary match implies SQL equality only for a narrower set
    // than the stable senders used to check representation after SQL equality.
    // Avoid text transcoding and require the same snapshot column types.
    let image_proof = polling_image_proof(source_oid, &snapshot_table)?;
    if image_proof == ImageProof::BeforeDeltas {
        // Each local input appears once. A zero balance for every complete
        // bytea image proves equality in both directions, including duplicates,
        // NULL fields and empty inputs. A mismatch still needs SQL differences:
        // e.g. 1.0 and 1.00 have different images but are numerically equal.
        let same_image_sql = format!(
            "SELECT NOT EXISTS (
               SELECT 1 FROM (
                 SELECT pg_catalog.record_send(ROW({src_col_list})) AS image, 1 AS weight
                 FROM {snapshot_table}
                 UNION ALL
                 SELECT pg_catalog.record_send(ROW({src_col_list})), -1 FROM {poll_table}
               ) AS images
               GROUP BY image HAVING pg_catalog.sum(weight) <> 0
             )"
        );
        if Spi::get_one::<bool>(&same_image_sql)
            .map_err(|e| PgTrickleError::SpiError(format!("Compare polling images: {e}")))?
            .unwrap_or(false)
        {
            return Ok(());
        }
    }

    // ── Deleted rows: in snapshot but not in current foreign table ──
    // These appear as 'D' (delete) rows in the change buffer.
    // INSERT target uses cb_col_list (change-buffer names); SELECT uses src_col_list
    // (original source names). Values are matched positionally.
    let deleted_sql = format!(
        "INSERT INTO {change_table} (lsn, action, __pgt_row_id, source_xid, source_commit_at, {cb_col_list}) \
         SELECT pg_current_wal_insert_lsn(), 'D', {pk_hash_expr}, NULL::xid, NULL::timestamptz, {src_col_list} \
         FROM (\
           SELECT {src_col_list} FROM {snapshot_table} \
           EXCEPT ALL \
           SELECT {src_col_list} FROM {poll_table}\
         ) __pgt_del"
    );
    let deleted_rows = Spi::connect_mut(|client| {
        let result = client.update(&deleted_sql, None, &[]).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "Failed to insert polling delete changes for source OID {oid_u32}: {e}"
            ))
        })?;
        Ok::<usize, PgTrickleError>(result.len())
    })?; // nosemgrep: semgrep.rust.spi.run.dynamic-format — identifiers are catalog-derived and quoted.

    // ── Inserted rows: in current foreign table but not in snapshot ──
    // These appear as 'I' (insert) rows in the change buffer.
    let inserted_sql = format!(
        "INSERT INTO {change_table} (lsn, action, __pgt_row_id, source_xid, source_commit_at, {cb_col_list}) \
         SELECT pg_current_wal_insert_lsn(), 'I', {pk_hash_expr}, NULL::xid, NULL::timestamptz, {src_col_list} \
         FROM (\
           SELECT {src_col_list} FROM {poll_table} \
           EXCEPT ALL \
           SELECT {src_col_list} FROM {snapshot_table}\
         ) __pgt_ins"
    );
    let inserted_rows = Spi::connect_mut(|client| {
        let result = client.update(&inserted_sql, None, &[]).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "Failed to insert polling insert changes for source OID {oid_u32}: {e}"
            ))
        })?;
        Ok::<usize, PgTrickleError>(result.len())
    })?; // nosemgrep: semgrep.rust.spi.run.dynamic-format — identifiers are catalog-derived and quoted.

    if deleted_rows == 0 && inserted_rows == 0 && image_proof == ImageProof::AfterDeltas {
        // Both SQL differences are empty, so equal cardinality is already proven.
        let image_diff_sql = format!(
            "SELECT NOT EXISTS (
               SELECT pg_catalog.record_send(ROW({src_col_list})) FROM {snapshot_table}
               EXCEPT ALL
               SELECT pg_catalog.record_send(ROW({src_col_list})) FROM {poll_table}
             )"
        );
        if Spi::get_one::<bool>(&image_diff_sql)
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false)
        {
            return Ok(());
        }
    }

    // ── Refresh snapshot — replace contents with current foreign table ──
    // snapshot_table: extension-controlled name; source_table: PostgreSQL regclass::text (safe).
    let truncate_sql = format!("TRUNCATE {snapshot_table}");
    Spi::run(&truncate_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?; // nosemgrep: semgrep.rust.spi.run.dynamic-format
    let refresh_sql = format!("INSERT INTO {snapshot_table} SELECT * FROM {poll_table}");
    Spi::run(&refresh_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?; // nosemgrep: semgrep.rust.spi.run.dynamic-format

    Ok(())
}

#[derive(PartialEq, Eq)]
enum ImageProof {
    BeforeDeltas,
    AfterDeltas,
    Unsupported,
}

fn polling_image_proof(
    source_oid: pg_sys::Oid,
    snapshot_table: &str,
) -> Result<ImageProof, PgTrickleError> {
    // NULL keeps the unconditional snapshot replacement for unsupported
    // senders. Other built-ins retain the post-delta representation check.
    let early = Spi::get_one_with_args::<bool>(
        "SELECT CASE WHEN pg_catalog.bool_and(
             n.nspname = 'pg_catalog' AND t.typtype = 'b' AND t.typelem = 0
             AND t.typsend <> 0 AND send.provolatile IS NOT NULL
             AND send.provolatile IN ('i', 's')
         ) THEN pg_catalog.bool_and(
             s.atttypid IS NOT NULL AND s.atttypid = a.atttypid
             AND s.attcollation = a.attcollation
             AND (t.typname IN ('bool', 'int2', 'int4', 'int8', 'numeric', 'bytea',
                                'uuid', 'date', 'timestamp', 'timestamptz')
                  OR (t.typname IN ('text', 'varchar')
                      AND pg_catalog.current_setting('client_encoding')
                          = pg_catalog.current_setting('server_encoding')))
         ) END
         FROM pg_catalog.pg_attribute a
         JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
         JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
         LEFT JOIN pg_catalog.pg_proc send ON send.oid = t.typsend
         LEFT JOIN pg_catalog.pg_attribute s ON s.attrelid = $2::regclass
              AND s.attname = a.attname AND s.attnum > 0 AND NOT s.attisdropped
         WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped",
        &[source_oid.into(), snapshot_table.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("Check polling image support: {e}")))?;
    Ok(match early {
        Some(true) => ImageProof::BeforeDeltas,
        Some(false) => ImageProof::AfterDeltas,
        None => ImageProof::Unsupported,
    })
}

/// Set up polling-based CDC for a materialized view source (P2-4).
///
/// Identical to [`setup_foreign_table_polling`] — creates a snapshot table
/// and change buffer so that EXCEPT ALL can compute deltas when the matview
/// is refreshed externally.
pub fn setup_matview_polling(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4: Compute stable_name for buffer/snapshot naming.
    let stable_name =
        crate::citus::stable_name_for_oid(source_oid).unwrap_or_else(|_| oid_u32.to_string());

    let already_tracked = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1)",
        &[source_oid.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false);

    if !already_tracked {
        let col_defs = super::resolve_source_column_defs(source_oid)?;

        super::create_change_buffer_table(source_oid, change_schema, &col_defs, &stable_name)?;

        let snapshot_table = format!("\"{change_schema}\".snapshot_{stable_name}");
        let source_table = Spi::get_one_with_args::<String>(
            "SELECT $1::oid::regclass::text",
            &[source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| {
            PgTrickleError::NotFound(format!("Materialized view with OID {oid_u32} not found"))
        })?;

        // DDL cannot be parameterized; snapshot_table is from a stable_name, source_table is oid::regclass::text, both extension-controlled.
        let create_sql = format!(
            "CREATE TABLE IF NOT EXISTS {snapshot_table} (LIKE {source_table} INCLUDING ALL)"
        );
        Spi::run(&create_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let insert_sql = format!("INSERT INTO {snapshot_table} SELECT * FROM {source_table}");
        Spi::run(&insert_sql) // nosemgrep: rust.spi.run.dynamic-format — relation names are catalog-quoted.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        Spi::run_with_args(
            "INSERT INTO pgtrickle.pgt_change_tracking \
             (source_relid, slot_name, source_stable_name, tracked_by_pgt_ids) \
             VALUES ($1, $2, $3, ARRAY[$4])",
            &[
                source_oid.into(),
                format!("matview_poll_{stable_name}").as_str().into(),
                stable_name.as_str().into(),
                pgt_id.into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    } else {
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_change_tracking \
             SET tracked_by_pgt_ids = array_append(tracked_by_pgt_ids, $1) \
             WHERE source_relid = $2 AND NOT ($1 = ANY(tracked_by_pgt_ids))",
            &[pgt_id.into(), source_oid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    Ok(())
}

/// Poll a materialized view source for changes (P2-4).
///
/// Identical to [`poll_foreign_table_changes`] — uses EXCEPT ALL between
/// the current matview contents and the snapshot to detect inserts/deletes.
pub fn poll_matview_changes(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    // Delegate to the same implementation — the logic is identical regardless
    // of whether the source is a foreign table or a materialized view.
    poll_foreign_table_changes(source_oid, change_schema)
}

/// Build a `__pgt_row_id` SQL expression for the given list of column names.
///
/// Single-column: `pgtrickle.pg_trickle_hash("col"::text)`
/// Multi-column:  `pgtrickle.pg_trickle_hash_multi(ARRAY["c1"::text, "c2"::text])`
///
/// This is a pure-Rust helper extracted from `poll_foreign_table_changes` and
/// `setup_foreign_table_polling` to enable unit testing.
pub(crate) fn build_pk_hash_expr(hash_cols: &[String], keyless: bool) -> String {
    let domain = if keyless { "KEYLESS_ROW" } else { "SCAN_KEY" };
    if hash_cols.len() == 1 {
        let c = format!("\"{}\"", hash_cols[0].replace('"', "\"\""));
        format!("pgtrickle.encode_row_id_v3('{domain}', ROW({c}))")
    } else {
        let items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
            .collect();
        crate::hash::build_row_identity_expr(domain, &items)
    }
}

// TEST-10-02 (v0.49.0): Unit tests for pure-Rust polling CDC logic.
#[cfg(test)]
mod tests {
    use super::build_pk_hash_expr;

    #[test]
    fn test_pk_hash_single_column() {
        let expr = build_pk_hash_expr(&["id".to_string()], false);
        assert_eq!(expr, r#"pgtrickle.encode_row_id_v3('SCAN_KEY', ROW("id"))"#);
    }

    #[test]
    fn test_pk_hash_multi_column() {
        let expr = build_pk_hash_expr(&["tenant_id".to_string(), "order_id".to_string()], false);
        assert_eq!(
            expr,
            r#"pgtrickle.encode_row_id_v3('SCAN_KEY', ROW("tenant_id", "order_id"))"#
        );
    }

    #[test]
    fn test_pk_hash_column_with_double_quotes() {
        // Column names that contain double-quotes must be escaped.
        let expr = build_pk_hash_expr(&["my\"col".to_string()], false);
        assert!(
            expr.contains("\"\""),
            "embedded double-quote must be doubled: {expr}"
        );
    }

    #[test]
    fn test_pk_hash_three_columns() {
        let expr = build_pk_hash_expr(&["a".to_string(), "b".to_string(), "c".to_string()], false);
        assert!(expr.starts_with("pgtrickle.encode_row_id_v3('SCAN_KEY', ROW("));
        assert!(expr.contains(r#""a""#));
        assert!(expr.contains(r#""b""#));
        assert!(expr.contains(r#""c""#));
    }
}
