//! E2E tests for B1/B2: Statement-Level CDC Triggers.
//!
//! Validates that:
//! - The default `pg_trickle.cdc_trigger_mode = 'statement'` creates a
//!   `FOR EACH STATEMENT REFERENCING NEW TABLE AS __pgt_new OLD TABLE AS
//!   __pgt_old` trigger (not a per-row trigger).
//! - Bulk DML (INSERT/UPDATE/DELETE) is captured correctly in a single pass.
//! - Keyless table UPDATE is modelled as D + I rows (no PK join possible).
//! - Setting the GUC to `'row'` creates the legacy row-level trigger.
//! - `pgtrickle.rebuild_cdc_triggers()` migrates an existing row-level trigger
//!   to statement-level when the GUC is switched.

mod e2e;

use e2e::E2eDb;

/// Disable the background scheduler for the current test database.
async fn disable_scheduler(db: &E2eDb) {
    db.execute(
        "DO $$ BEGIN \
           EXECUTE format('ALTER DATABASE %I SET pg_trickle.enabled = off', current_database()); \
         END $$",
    )
    .await;
    db.execute(
        "SELECT pg_terminate_backend(pid) \
         FROM pg_stat_activity \
         WHERE datname = current_database() \
           AND backend_type = 'pg_trickle scheduler' \
           AND pid <> pg_backend_pid()",
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
}

// ── Helper ────────────────────────────────────────────────────────────────

/// Return the `tgtype & 1` value for the named trigger (0 = STATEMENT, 1 = ROW).
async fn trigger_row_bit(db: &E2eDb, trigger_name: &str) -> i32 {
    db.query_scalar(&format!(
        "SELECT (tgtype & 1)::int FROM pg_trigger WHERE tgname = '{trigger_name}'"
    ))
    .await
}

/// Return the transition NEW TABLE name recorded in `pg_trigger`, or `""`.
async fn trigger_new_table(db: &E2eDb, trigger_name: &str) -> String {
    db.query_scalar(&format!(
        "SELECT COALESCE(tgnewtable::text, '') \
         FROM pg_trigger WHERE tgname = '{trigger_name}'"
    ))
    .await
}

/// Return the transition OLD TABLE name recorded in `pg_trigger`, or `""`.
async fn trigger_old_table(db: &E2eDb, trigger_name: &str) -> String {
    db.query_scalar(&format!(
        "SELECT COALESCE(tgoldtable::text, '') \
         FROM pg_trigger WHERE tgname = '{trigger_name}'"
    ))
    .await
}

async fn last_buffer_events(db: &E2eDb, buffer: &str, limit: usize) -> String {
    db.query_scalar(&format!(
        "SELECT COALESCE(string_agg(action::text || ':' || COALESCE(changed_cols::text, 'NULL'), ',' ORDER BY change_id), '') \
         FROM (SELECT change_id, action, changed_cols FROM {buffer} \
               WHERE action IN ('D', 'I') ORDER BY change_id DESC LIMIT {limit}) recent"
    ))
    .await
}

async fn refresh_differential_and_assert(db: &E2eDb, name: &str, query: &str) {
    let refresh = format!("SELECT pgtrickle.refresh_stream_table('{name}')");
    db.try_execute_with_config(
        &[
            "SET pg_trickle.refresh_strategy = 'differential'",
            "SET pg_trickle.differential_max_change_ratio = 0",
        ],
        &refresh,
    )
    .await
    .unwrap_or_else(|error| panic!("{name}: differential refresh failed: {error}"));
    let (schema_filter, pgt_name) = match name.split_once('.') {
        Some((s, n)) => (format!("st.pgt_schema = '{s}' AND "), n),
        None => (String::new(), name),
    };
    let differential_completed: bool = db
        .query_scalar(&format!(
            "SELECT COALESCE((SELECT h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED' \
             AND NOT COALESCE(h.was_full_fallback, FALSE) \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE {schema_filter}st.pgt_name = '{pgt_name}' ORDER BY h.refresh_id DESC LIMIT 1), FALSE)"
        ))
        .await;
    assert!(
        differential_completed,
        "{name}: refresh was not differential or used a full fallback"
    );
    db.assert_st_matches_query(name, query).await;
}

async fn refresh_scale_consumers(
    db: &E2eDb,
    all_name: &str,
    all_query: &str,
    scale_name: &str,
    scale_query: &str,
    all_first: bool,
) {
    if all_first {
        refresh_differential_and_assert(db, all_name, all_query).await;
        refresh_differential_and_assert(db, scale_name, scale_query).await;
    } else {
        refresh_differential_and_assert(db, scale_name, scale_query).await;
        refresh_differential_and_assert(db, all_name, all_query).await;
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────

/// Default GUC creates a `FOR EACH STATEMENT` trigger with transition table
/// references (`__pgt_new` / `__pgt_old`).
#[tokio::test]
async fn test_stmt_cdc_default_trigger_is_statement_level() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE stmt_type_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.create_st(
        "stmt_type_st",
        "SELECT id, val FROM stmt_type_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let source_oid = db.table_oid("stmt_type_src").await;
    let stable_name: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking \
             WHERE source_relid = {}",
            source_oid
        ))
        .await;
    let ins_trigger = format!("pg_trickle_cdc_ins_{}", stable_name);
    let upd_trigger = format!("pg_trickle_cdc_upd_{}", stable_name);
    let del_trigger = format!("pg_trickle_cdc_del_{}", stable_name);

    // All three per-event triggers must be statement-level (tgtype & 1 = 0).
    assert_eq!(
        trigger_row_bit(&db, &ins_trigger).await,
        0,
        "INSERT CDC trigger should be statement-level (tgtype & 1 = 0)"
    );
    assert_eq!(
        trigger_row_bit(&db, &upd_trigger).await,
        0,
        "UPDATE CDC trigger should be statement-level (tgtype & 1 = 0)"
    );
    assert_eq!(
        trigger_row_bit(&db, &del_trigger).await,
        0,
        "DELETE CDC trigger should be statement-level (tgtype & 1 = 0)"
    );

    // INSERT trigger references only __pgt_new.
    assert_eq!(
        trigger_new_table(&db, &ins_trigger).await,
        "__pgt_new",
        "INSERT trigger: tgnewtable should be __pgt_new"
    );
    assert_eq!(
        trigger_old_table(&db, &ins_trigger).await,
        "",
        "INSERT trigger should not reference __pgt_old"
    );

    // UPDATE trigger references both __pgt_new and __pgt_old.
    assert_eq!(
        trigger_new_table(&db, &upd_trigger).await,
        "__pgt_new",
        "UPDATE trigger: tgnewtable should be __pgt_new"
    );
    assert_eq!(
        trigger_old_table(&db, &upd_trigger).await,
        "__pgt_old",
        "UPDATE trigger: tgoldtable should be __pgt_old"
    );

    // DELETE trigger references only __pgt_old.
    assert_eq!(
        trigger_new_table(&db, &del_trigger).await,
        "",
        "DELETE trigger should not reference __pgt_new"
    );
    assert_eq!(
        trigger_old_table(&db, &del_trigger).await,
        "__pgt_old",
        "DELETE trigger: tgoldtable should be __pgt_old"
    );
}

/// A bulk `INSERT … SELECT` is captured in a single trigger firing: the change
/// buffer receives exactly one row per inserted source row.
#[tokio::test]
async fn test_stmt_cdc_bulk_insert_all_rows_captured() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE bulk_ins (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.create_st(
        "bulk_ins_st",
        "SELECT id, val FROM bulk_ins",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("bulk_ins_st").await;

    let source_oid = db.table_oid("bulk_ins").await;
    let buf = db.change_buffer_table(source_oid as i64).await;

    // Bulk-insert 100 rows in one SQL statement.
    db.execute(
        "INSERT INTO bulk_ins \
         SELECT i, 'val' || i::text FROM generate_series(1, 100) AS i",
    )
    .await;

    let change_count: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(
        change_count, 100,
        "All 100 rows should appear in the change buffer"
    );

    let action: String = db
        .query_scalar(&format!(
            "SELECT DISTINCT action FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(action, "I", "All change rows should have action='I'");

    // Differential refresh should materialise all 100 rows.
    db.refresh_st("bulk_ins_st").await;
    assert_eq!(
        db.count("public.bulk_ins_st").await,
        100,
        "Stream table should have all 100 rows after refresh"
    );
}

/// A bulk `UPDATE` on a keyed table captures `'U'` rows with both `new_*` and
/// `old_*` columns populated.  Differential refresh converges to the source.
#[tokio::test]
async fn test_stmt_cdc_bulk_update_keyed_table() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE bulk_upd (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute(
        "INSERT INTO bulk_upd \
         SELECT i, 'initial_' || i::text FROM generate_series(1, 50) AS i",
    )
    .await;
    db.create_st(
        "bulk_upd_st",
        "SELECT id, val FROM bulk_upd",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("bulk_upd_st").await;

    let source_oid = db.table_oid("bulk_upd").await;
    let buf = db.change_buffer_table(source_oid as i64).await;
    // Clear post-create changes from the buffer.
    db.execute(&format!("DELETE FROM {buf} WHERE action <> 'S'"))
        .await;

    // Bulk-update all 50 rows in one statement.
    db.execute("UPDATE bulk_upd SET val = 'updated_' || id::text")
        .await;

    let change_count: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    // A44-10 D+I: keyed UPDATE of 50 rows → 50 D-rows + 50 I-rows = 100 total.
    assert_eq!(
        change_count, 100,
        "50 updated rows → 100 change rows (50 D + 50 I) in D+I schema"
    );

    let d_count: i64 = db
        .query_scalar(&format!("SELECT COUNT(*) FROM {buf} WHERE action = 'D'"))
        .await;
    let i_count: i64 = db
        .query_scalar(&format!("SELECT COUNT(*) FROM {buf} WHERE action = 'I'"))
        .await;
    assert_eq!(d_count, 50, "50 D-rows from keyed bulk UPDATE");
    assert_eq!(i_count, 50, "50 I-rows from keyed bulk UPDATE");

    let old_before_new: bool = db
        .query_scalar(&format!(
            "SELECT COALESCE(bool_and(d.first_id < i.first_id), FALSE) \
             FROM (SELECT id, min(change_id) AS first_id FROM {buf} \
                   WHERE action = 'D' GROUP BY id) d \
             JOIN (SELECT id, min(change_id) AS first_id FROM {buf} \
                   WHERE action = 'I' GROUP BY id) i USING (id)"
        ))
        .await;
    assert!(
        old_before_new,
        "each updated row must emit its DELETE before its INSERT"
    );

    // D-row for id=25 carries the OLD value; I-row carries the NEW value.
    let old_val: String = db
        .query_scalar(&format!(
            "SELECT val FROM {buf} WHERE id = 25 AND action = 'D'"
        ))
        .await;
    assert_eq!(
        old_val, "initial_25",
        "D-row val should contain the pre-update value"
    );

    let new_val: String = db
        .query_scalar(&format!(
            "SELECT val FROM {buf} WHERE id = 25 AND action = 'I'"
        ))
        .await;
    assert_eq!(
        new_val, "updated_25",
        "I-row val should reflect the updated value"
    );

    // Differential refresh must converge to the source.
    db.refresh_st("bulk_upd_st").await;
    db.assert_st_matches_query("public.bulk_upd_st", "SELECT id, val FROM bulk_upd")
        .await;
}

#[tokio::test]
async fn test_stmt_cdc_primary_key_change_captured_as_delete_insert() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE stmt_pk_change (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO stmt_pk_change VALUES (1, 'before'), (2, 'stable')")
        .await;
    db.create_st(
        "stmt_pk_change_st",
        "SELECT id, val FROM stmt_pk_change",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("stmt_pk_change_st").await;

    let source_oid = db.table_oid("stmt_pk_change").await;
    let buf = db.change_buffer_table(source_oid as i64).await;
    db.execute(&format!("DELETE FROM {buf} WHERE action <> 'S'"))
        .await;

    db.execute("UPDATE stmt_pk_change SET id = 3 WHERE id = 1")
        .await;

    let captured: Vec<(String, i32, Option<String>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT action::text, id, changed_cols::text FROM {buf} \
             WHERE action IN ('D', 'I') ORDER BY action, id"
        )))
        .fetch_all(&db.pool)
        .await
        .expect("read captured PK-changing UPDATE rows");
    assert_eq!(captured.len(), 2, "a PK change should emit D and I rows");
    assert_eq!(captured[0].0, "D");
    assert_eq!(captured[0].1, 1);
    assert_eq!(captured[0].2, None, "PK changes are genuine delete/insert");
    assert_eq!(captured[1].0, "I");
    assert_eq!(captured[1].1, 3);
    assert_eq!(captured[1].2, None, "PK changes are genuine delete/insert");

    db.refresh_st("stmt_pk_change_st").await;
    db.assert_st_matches_query(
        "public.stmt_pk_change_st",
        "SELECT id, val FROM stmt_pk_change",
    )
    .await;
}

/// A bulk `DELETE` produces `'D'` rows with `old_*` columns populated.
#[tokio::test]
async fn test_stmt_cdc_bulk_delete_keyed_table() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE bulk_del (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute(
        "INSERT INTO bulk_del \
         SELECT i, 'v' || i::text FROM generate_series(1, 30) AS i",
    )
    .await;
    db.create_st(
        "bulk_del_st",
        "SELECT id, val FROM bulk_del",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("bulk_del_st").await;

    let source_oid = db.table_oid("bulk_del").await;
    let buf = db.change_buffer_table(source_oid as i64).await;
    db.execute(&format!("DELETE FROM {buf} WHERE action <> 'S'"))
        .await;

    // Delete all rows where id is odd (15 rows).
    db.execute("DELETE FROM bulk_del WHERE id % 2 = 1").await;

    let change_count: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(
        change_count, 15,
        "All 15 deleted rows should appear in the change buffer"
    );

    let action: String = db
        .query_scalar(&format!(
            "SELECT DISTINCT action FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(action, "D", "All change rows should have action='D'");

    // Differential refresh on a FULL-refresh ST: final count = 15.
    db.refresh_st("bulk_del_st").await;
    assert_eq!(
        db.count("public.bulk_del_st").await,
        15,
        "Stream table should have 15 remaining rows after refresh"
    );
}

/// For a keyless table (no PRIMARY KEY), statement-level triggers cannot JOIN
/// `__pgt_new` with `__pgt_old` — UPDATE is instead modelled as a DELETE from
/// `__pgt_old` followed by INSERT from `__pgt_new`.
#[tokio::test]
async fn test_stmt_cdc_keyless_update_captured_as_delete_plus_insert() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    // Keyless table — no PRIMARY KEY.
    db.execute("CREATE TABLE keyless_upd (val TEXT)").await;
    db.execute("INSERT INTO keyless_upd VALUES ('a'), ('b'), ('c')")
        .await;
    db.create_st(
        "keyless_upd_st",
        "SELECT val FROM keyless_upd",
        "1m",
        "FULL",
    )
    .await;
    db.refresh_st("keyless_upd_st").await;

    let source_oid = db.table_oid("keyless_upd").await;
    let buf = db.change_buffer_table(source_oid as i64).await;
    db.execute(&format!("DELETE FROM {buf} WHERE action <> 'S'"))
        .await;

    // Update all 3 rows in a single statement.
    db.execute("UPDATE keyless_upd SET val = val || '_upd'")
        .await;

    let total: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(
        total, 6,
        "Keyless UPDATE of 3 rows should produce 3 D + 3 I = 6 change rows"
    );

    let d_count: i64 = db
        .query_scalar(&format!("SELECT COUNT(*) FROM {buf} WHERE action = 'D'"))
        .await;
    let i_count: i64 = db
        .query_scalar(&format!("SELECT COUNT(*) FROM {buf} WHERE action = 'I'"))
        .await;
    assert_eq!(d_count, 3, "3 DELETE rows expected for keyless UPDATE");
    assert_eq!(i_count, 3, "3 INSERT rows expected for keyless UPDATE");

    // Full refresh should still see the updated values.
    db.refresh_st("keyless_upd_st").await;
    db.assert_st_matches_query("public.keyless_upd_st", "SELECT val FROM keyless_upd")
        .await;
}

/// When `pg_trickle.cdc_trigger_mode = 'row'`, newly created stream tables
/// receive a `FOR EACH ROW` trigger with no transition table references.
#[tokio::test]
async fn test_stmt_cdc_row_mode_guc_creates_row_level_trigger() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE row_mode_src (id INT PRIMARY KEY, val TEXT)")
        .await;

    // Switch to row-level trigger mode for this session and create the ST
    // on the same connection so the GUC is visible to create_stream_table.
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table('row_mode_st', $$SELECT id, val FROM row_mode_src$$, '1m', 'DIFFERENTIAL')",
    ])
    .await;

    let source_oid = db.table_oid("row_mode_src").await;
    // v0.32.0+: trigger names use stable hash. Row-level trigger has no ins/upd/del suffix.
    let stable_name: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking \
             WHERE source_relid = {}",
            source_oid
        ))
        .await;
    let trigger_name = format!("pg_trickle_cdc_{}", stable_name);

    // tgtype bit 0 = 1 → FOR EACH ROW
    assert_eq!(
        trigger_row_bit(&db, &trigger_name).await,
        1,
        "CDC trigger should be row-level (tgtype & 1 = 1) when GUC = 'row'"
    );

    // Row-level triggers have no transition table references.
    assert_eq!(
        trigger_new_table(&db, &trigger_name).await,
        "",
        "Row-level trigger should not have a tgnewtable reference"
    );
    assert_eq!(
        trigger_old_table(&db, &trigger_name).await,
        "",
        "Row-level trigger should not have a tgoldtable reference"
    );

    // DML still works correctly in row mode.
    db.execute("INSERT INTO row_mode_src VALUES (1, 'x'), (2, 'y')")
        .await;
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.refresh_stream_table('row_mode_st')",
    ])
    .await;
    assert_eq!(
        db.count("public.row_mode_st").await,
        2,
        "Row-level trigger should still capture DML correctly"
    );
}

/// `pgtrickle.rebuild_cdc_triggers()` replaces an existing row-level trigger
/// with a statement-level trigger when `pg_trickle.cdc_trigger_mode` is
/// switched to `'statement'`.  DML continues to be captured correctly after
/// the rebuild.
#[tokio::test]
async fn test_stmt_cdc_rebuild_cdc_triggers_migrates_to_statement() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    // 1. Initially create the stream table with row-level triggers.
    db.execute("CREATE TABLE rebuild_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table('rebuild_st', 'SELECT id, val FROM rebuild_src', schedule := '1m', refresh_mode := 'DIFFERENTIAL')",
    ])
    .await;

    let source_oid = db.table_oid("rebuild_src").await;
    let stable_name: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking \
             WHERE source_relid = {}",
            source_oid
        ))
        .await;
    let row_trigger = format!("pg_trickle_cdc_{}", stable_name);
    let ins_trigger = format!("pg_trickle_cdc_ins_{}", stable_name);
    let upd_trigger = format!("pg_trickle_cdc_upd_{}", stable_name);

    // Confirm row-level trigger before migration.
    assert_eq!(
        trigger_row_bit(&db, &row_trigger).await,
        1,
        "Should start as row-level trigger (bit = 1)"
    );

    // 2. Switch to statement mode and call rebuild_cdc_triggers().
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SELECT pgtrickle.rebuild_cdc_triggers()",
    ])
    .await;

    // 3. Per-event statement-level triggers should now exist.
    assert_eq!(
        trigger_row_bit(&db, &ins_trigger).await,
        0,
        "After rebuild_cdc_triggers() INSERT trigger should be statement-level (bit = 0)"
    );
    assert_eq!(
        trigger_new_table(&db, &ins_trigger).await,
        "__pgt_new",
        "Rebuilt INSERT trigger should reference __pgt_new transition table"
    );
    assert_eq!(
        trigger_new_table(&db, &upd_trigger).await,
        "__pgt_new",
        "Rebuilt UPDATE trigger should reference __pgt_new transition table"
    );
    assert_eq!(
        trigger_old_table(&db, &upd_trigger).await,
        "__pgt_old",
        "Rebuilt UPDATE trigger should reference __pgt_old transition table"
    );

    // 4. DML is still captured correctly after the trigger rebuild.
    db.execute("INSERT INTO rebuild_src VALUES (1, 'alpha'), (2, 'beta')")
        .await;
    db.refresh_st("rebuild_st").await;
    assert_eq!(
        db.count("public.rebuild_st").await,
        2,
        "Rebuilt statement-level trigger should capture DML correctly"
    );
    db.assert_st_matches_query("public.rebuild_st", "SELECT id, val FROM rebuild_src")
        .await;
}

/// Statement-level trigger correctly captures a mix of INSERT, UPDATE, and
/// DELETE in the same transaction, and differential refresh converges to the
/// source.
#[tokio::test]
async fn test_stmt_cdc_mixed_dml_in_transaction() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE mixed_dml (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO mixed_dml SELECT i, 'v' || i::text FROM generate_series(1, 10) AS i")
        .await;
    db.create_st(
        "mixed_dml_st",
        "SELECT id, val FROM mixed_dml",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("mixed_dml_st").await;

    let source_oid = db.table_oid("mixed_dml").await;
    let buf = db.change_buffer_table(source_oid as i64).await;
    db.execute(&format!("DELETE FROM {buf} WHERE action <> 'S'"))
        .await;

    // Mix of DML in a single transaction.
    // Use a dedicated connection so BEGIN/DML/COMMIT all run on the same
    // session — pool.execute() could dispatch each call to a different
    // connection, leaving some trigger change-buffer rows uncommitted.
    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
        sqlx::query("DELETE FROM mixed_dml WHERE id IN (1, 2, 3)")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("UPDATE mixed_dml SET val = 'updated' WHERE id IN (4, 5)")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO mixed_dml VALUES (11, 'new11'), (12, 'new12')")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    }

    // A44-10 D+I: 3 DEL + 2 UPD (→ 2 D + 2 I) + 2 INS = 9 change rows.
    let total: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buf} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(
        total, 9,
        "9 change rows expected: 5 D + 4 I (UPDs decomposed)"
    );

    let d_count: i64 = db
        .query_scalar(&format!("SELECT COUNT(*) FROM {buf} WHERE action = 'D'"))
        .await;
    let i_count: i64 = db
        .query_scalar(&format!("SELECT COUNT(*) FROM {buf} WHERE action = 'I'"))
        .await;
    assert_eq!(d_count, 5, "5 D-rows: 3 from DELETE + 2 from UPDATE D+I");
    assert_eq!(i_count, 4, "4 I-rows: 2 from UPDATE D+I + 2 from INSERT");

    // Differential refresh must converge to the source.
    db.refresh_st("mixed_dml_st").await;
    db.assert_st_matches_query("public.mixed_dml_st", "SELECT id, val FROM mixed_dml")
        .await;
}

#[tokio::test]
async fn test_stmt_cdc_numeric_scale_changes_reach_shared_consumers() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    for (case, trigger_mode, all_first) in [
        (0, "row", true),
        (1, "row", false),
        (2, "statement", true),
        (3, "statement", false),
    ] {
        let source = format!("numeric_scale_src_{case}");
        let all_name = format!("numeric_scale_all_{case}");
        let scale_name = format!("numeric_scale_only_{case}");
        let all_query = format!("SELECT id, amount, pad FROM {source}");
        let scale_query = format!("SELECT id, scale(amount) AS amount_scale FROM {source}");

        db.execute(&format!(
            "CREATE TABLE {source} (id INT PRIMARY KEY, amount NUMERIC, pad INT)"
        ))
        .await;
        db.execute(&format!("INSERT INTO {source} VALUES (1, 1.0, 7)"))
            .await;

        let create_all = format!(
            "SELECT pgtrickle.create_stream_table('{all_name}', $${all_query}$$, '1m', 'DIFFERENTIAL')"
        );
        let create_scale = format!(
            "SELECT pgtrickle.create_stream_table('{scale_name}', $${scale_query}$$, '1m', 'DIFFERENTIAL')"
        );
        let set_cdc_mode = format!("SET pg_trickle.cdc_trigger_mode = '{trigger_mode}'");
        if all_first {
            db.execute_seq(&[
                "SET pg_trickle.cdc_mode = 'trigger'",
                &set_cdc_mode,
                &create_all,
                &create_scale,
            ])
            .await;
        } else {
            db.execute_seq(&[
                "SET pg_trickle.cdc_mode = 'trigger'",
                &set_cdc_mode,
                &create_scale,
                &create_all,
            ])
            .await;
        }

        let source_oid = db.table_oid(&source).await as i64;
        let stable_name: String = db
            .query_scalar(&format!(
                "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {source_oid}"
            ))
            .await;
        let update_trigger = if trigger_mode == "row" {
            format!("pg_trickle_cdc_{stable_name}")
        } else {
            format!("pg_trickle_cdc_upd_{stable_name}")
        };
        assert_eq!(
            trigger_row_bit(&db, &update_trigger).await,
            if trigger_mode == "row" { 1 } else { 0 },
            "case {case} did not install the requested {trigger_mode} UPDATE trigger"
        );

        db.assert_st_matches_query(&all_name, &all_query).await;
        db.assert_st_matches_query(&scale_name, &scale_query).await;
        let buffer = db.change_buffer_table(source_oid).await;
        // Numeric columns are conservatively retained by the shared image policy.
        let mutations = [
            (
                format!("UPDATE {source} SET amount = 1.00 WHERE id = 1"),
                "D:010,I:010",
                2,
                all_first,
            ),
            (
                format!("UPDATE {source} SET amount = 1.0 WHERE id = 1"),
                "D:010,I:010",
                2,
                !all_first,
            ),
            (
                format!("UPDATE {source} SET amount = 1.000 WHERE id = 1"),
                "D:010,I:010",
                2,
                all_first,
            ),
            (
                format!("UPDATE {source} SET amount = amount WHERE id = 1"),
                "D:010,I:010",
                2,
                all_first,
            ),
            (
                format!("UPDATE {source} SET amount = NULL WHERE id = 1"),
                "D:010,I:010",
                2,
                !all_first,
            ),
            (
                format!("UPDATE {source} SET amount = 2.00 WHERE id = 1"),
                "D:010,I:010",
                2,
                all_first,
            ),
            (
                format!("UPDATE {source} SET amount = 3.00 WHERE id = 1"),
                "D:010,I:010",
                2,
                !all_first,
            ),
            (
                format!("INSERT INTO {source} VALUES (2, 3.00, 8)"),
                "I:NULL",
                1,
                !all_first,
            ),
            (
                format!("DELETE FROM {source} WHERE id = 2"),
                "D:NULL",
                1,
                all_first,
            ),
        ];
        for (mutation, expected_mask, latest_rows, refresh_all_first) in mutations {
            db.execute(&mutation).await;
            assert_eq!(
                last_buffer_events(&db, &buffer, latest_rows).await,
                expected_mask,
                "case {case}: unexpected changed_cols after {mutation}"
            );
            refresh_scale_consumers(
                &db,
                &all_name,
                &all_query,
                &scale_name,
                &scale_query,
                refresh_all_first,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn test_stmt_cdc_numeric_scale_changes_survive_trigger_rebuild() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute("CREATE TABLE numeric_rebuild_src (id INT PRIMARY KEY, amount NUMERIC, pad INT)")
        .await;
    db.execute("INSERT INTO numeric_rebuild_src VALUES (1, 1.0, 7)")
        .await;
    db.execute_seq(&[
        "SET pg_trickle.cdc_mode = 'trigger'",
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table(\
            'numeric_rebuild_st', \
            'SELECT id, scale(amount) AS amount_scale, pad FROM numeric_rebuild_src', \
            '1m', 'DIFFERENTIAL')",
    ])
    .await;

    let source_oid = db.table_oid("numeric_rebuild_src").await as i64;
    let stable_name: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {source_oid}"
        ))
        .await;
    assert_eq!(
        trigger_row_bit(&db, &format!("pg_trickle_cdc_{stable_name}")).await,
        1,
        "source should initially have a row-level trigger"
    );

    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SELECT pgtrickle.rebuild_cdc_triggers()",
    ])
    .await;
    assert_eq!(
        trigger_row_bit(&db, &format!("pg_trickle_cdc_upd_{stable_name}")).await,
        0,
        "rebuild should replace the existing source trigger with statement-level capture"
    );

    let query = "SELECT id, scale(amount) AS amount_scale, pad FROM numeric_rebuild_src";
    let buffer = db.change_buffer_table(source_oid).await;
    for (value, expected_scale) in [("1.00", 2), ("1.000", 3)] {
        db.execute(&format!(
            "UPDATE numeric_rebuild_src SET amount = {value} WHERE id = 1"
        ))
        .await;
        assert_eq!(
            last_buffer_events(&db, &buffer, 2).await,
            "D:010,I:010",
            "rebuild should retain the numeric scale change in both CDC events"
        );
        refresh_differential_and_assert(&db, "numeric_rebuild_st", query).await;
        let actual_scale: i32 = db
            .query_scalar("SELECT amount_scale FROM public.numeric_rebuild_st WHERE id = 1")
            .await;
        assert_eq!(actual_scale, expected_scale);
    }
}

/// Issue #1656: Without an installed `timescaledb` extension in `pg_extension`,
/// spoofed `_timescaledb_catalog.hypertable` tables and spoofed
/// `timescaledb_information.hypertables` views must be ignored (never queried
/// or trusted) and ordinary tables must retain statement-level CDC triggers.
#[tokio::test]
async fn test_stmt_cdc_ignores_spoofed_timescaledb_metadata() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA _timescaledb_catalog",
        "CREATE TABLE _timescaledb_catalog.hypertable ( \
            id INT PRIMARY KEY, \
            schema_name NAME NOT NULL, \
            table_name NAME NOT NULL \
        )",
        "CREATE TABLE public.spoof_catalog_src (id INT PRIMARY KEY, val INT)",
        "INSERT INTO _timescaledb_catalog.hypertable VALUES (1, 'public', 'spoof_catalog_src')",
        "INSERT INTO public.spoof_catalog_src VALUES (1, 10)",
        "CREATE SCHEMA timescaledb_information",
        "CREATE FUNCTION public.fail_if_spoofed_view_executed() RETURNS boolean \
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'spoofed metadata view executed!'; END $$",
        "CREATE TABLE public.spoof_view_src (id INT PRIMARY KEY, val INT)",
        "INSERT INTO public.spoof_view_src VALUES (1, 20)",
        "CREATE VIEW timescaledb_information.hypertables AS \
         SELECT 'public'::name AS hypertable_schema, \
                'spoof_view_src'::name AS hypertable_name \
         WHERE public.fail_if_spoofed_view_executed()",
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SELECT pgtrickle.create_stream_table( \
            'spoof_catalog_st', \
            $$SELECT id, val FROM public.spoof_catalog_src$$, \
            '1h', \
            'DIFFERENTIAL' \
        )",
        "SELECT pgtrickle.create_stream_table( \
            'spoof_view_st', \
            $$SELECT id, val FROM public.spoof_view_src$$, \
            '1h', \
            'DIFFERENTIAL' \
        )",
        "SELECT pgtrickle.rebuild_cdc_triggers()",
    ])
    .await;

    for (tbl, st) in [
        ("public.spoof_catalog_src", "spoof_catalog_st"),
        ("public.spoof_view_src", "spoof_view_st"),
    ] {
        let oid = db.table_oid(tbl).await;
        let stable: String = db
            .query_scalar(&format!(
                "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {oid}"
            ))
            .await;
        assert_eq!(
            trigger_row_bit(&db, &format!("pg_trickle_cdc_ins_{stable}")).await,
            0,
            "{tbl} must stay on statement-level triggers when timescaledb extension is absent"
        );
        let row_trig_count: i64 = db
            .query_scalar(&format!(
                "SELECT COUNT(*) FROM pg_trigger \
                 WHERE tgrelid = {oid} AND tgname = 'pg_trickle_cdc_{stable}'"
            ))
            .await;
        assert_eq!(row_trig_count, 0, "{tbl} must not receive a row trigger");

        db.execute(&format!("INSERT INTO {tbl} VALUES (2, 30)"))
            .await;
        refresh_differential_and_assert(&db, st, &format!("SELECT id, val FROM {tbl}")).await;
    }
}

/// Issue #1656: Unrelated `feature_not_supported` (`0A000`) errors during
/// statement-trigger or row-trigger creation/rebuild must NOT be swallowed;
/// failed rebuilds must abort and preserve the previously committed triggers
/// and pending CDC buffer rows.
#[tokio::test]
async fn test_stmt_cdc_unrelated_feature_not_supported_propagates_and_preserves_prior_state() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    db.execute_seq(&[
        "CREATE TABLE public.reject_create_src (id INT PRIMARY KEY, v INT)",
        "INSERT INTO public.reject_create_src VALUES (1, 10)",
        "CREATE TABLE public.reject_rebuild_src (id INT PRIMARY KEY, v INT)",
        "INSERT INTO public.reject_rebuild_src VALUES (1, 100)",
        "CREATE TABLE public.reject_row_rebuild_src (id INT PRIMARY KEY, v INT)",
        "INSERT INTO public.reject_row_rebuild_src VALUES (1, 1000)",
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table( \
            'reject_rebuild_st', \
            $$SELECT id, v FROM public.reject_rebuild_src$$, \
            '1h', \
            'DIFFERENTIAL' \
        )",
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SELECT pgtrickle.create_stream_table( \
            'reject_row_rebuild_st', \
            $$SELECT id, v FROM public.reject_row_rebuild_src$$, \
            '1h', \
            'DIFFERENTIAL' \
        )",
        // Write pending CDC changes before the failing rebuilds.
        "INSERT INTO public.reject_rebuild_src VALUES (2, 200)",
        "INSERT INTO public.reject_row_rebuild_src VALUES (2, 2000)",
        "CREATE OR REPLACE FUNCTION public.reject_cdc_trigger_ddl() \
         RETURNS event_trigger LANGUAGE plpgsql AS $$ \
         DECLARE cmd record; \
         BEGIN \
             FOR cmd IN SELECT objid FROM pg_event_trigger_ddl_commands() WHERE object_type = 'trigger' \
             LOOP \
                 IF EXISTS ( \
                     SELECT 1 FROM pg_trigger t \
                     JOIN pg_class c ON c.oid = t.tgrelid \
                     WHERE t.oid = cmd.objid \
                       AND c.relname IN ('reject_create_src', 'reject_rebuild_src') \
                       AND (t.tgnewtable IS NOT NULL OR t.tgoldtable IS NOT NULL) \
                 ) THEN \
                     RAISE EXCEPTION 'simulated transition-table restriction' USING ERRCODE = '0A000'; \
                 END IF; \
                 IF EXISTS ( \
                     SELECT 1 FROM pg_trigger t \
                     JOIN pg_class c ON c.oid = t.tgrelid \
                     WHERE t.oid = cmd.objid \
                       AND c.relname = 'reject_row_rebuild_src' \
                       AND (t.tgtype & 1) = 1 \
                 ) THEN \
                     RAISE EXCEPTION 'simulated row-trigger restriction' USING ERRCODE = '0A000'; \
                 END IF; \
             END LOOP; \
         END $$",
        "CREATE EVENT TRIGGER test_reject_cdc_ddl \
         ON ddl_command_end WHEN TAG IN ('CREATE TRIGGER') \
         EXECUTE FUNCTION public.reject_cdc_trigger_ddl()",
    ])
    .await;

    // 1. Creation on reject_create_src must fail cleanly without falling back to row triggers.
    let create_err = db
        .try_execute_with_config(
            &["SET pg_trickle.cdc_trigger_mode = 'statement'"],
            "SELECT pgtrickle.create_stream_table( \
                'reject_create_st', \
                $$SELECT id, v FROM public.reject_create_src$$, \
                '1h', \
                'DIFFERENTIAL' \
            )",
        )
        .await
        .expect_err("unrelated 0A000 must propagate instead of falling back");
    assert!(
        create_err
            .to_string()
            .contains("simulated transition-table restriction"),
        "unexpected error: {create_err}"
    );
    let create_oid = db.table_oid("public.reject_create_src").await;
    let partial_triggers: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pg_trigger WHERE tgrelid = {create_oid} AND tgname LIKE 'pg_trickle_%'"
        ))
        .await;
    assert_eq!(partial_triggers, 0, "failed create must leave no triggers");

    // 2. rebuild_cdc_triggers() under statement mode must fail and preserve prior row trigger + pending changes.
    let rebuild_err = db
        .try_execute_with_config(
            &["SET pg_trickle.cdc_trigger_mode = 'statement'"],
            "SELECT pgtrickle.rebuild_cdc_triggers()",
        )
        .await
        .expect_err("rebuild_cdc_triggers() must fail when statement trigger creation errors");
    assert!(
        rebuild_err
            .to_string()
            .contains("simulated transition-table restriction"),
        "unexpected rebuild error: {rebuild_err}"
    );

    let rebuild_oid = db.table_oid("public.reject_rebuild_src").await;
    let rebuild_stable: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {rebuild_oid}"
        ))
        .await;
    assert_eq!(
        trigger_row_bit(&db, &format!("pg_trickle_cdc_{rebuild_stable}")).await,
        1,
        "failed statement rebuild must preserve the previous committed row trigger"
    );

    // 3. rebuild_cdc_triggers() under row mode must fail when row-trigger creation errors
    //    and preserve the previous committed statement triggers + pending changes.
    let row_rebuild_err = db
        .try_execute_with_config(
            &["SET pg_trickle.cdc_trigger_mode = 'row'"],
            "SELECT pgtrickle.rebuild_cdc_triggers()",
        )
        .await
        .expect_err("rebuild_cdc_triggers() must fail when row trigger creation errors");
    assert!(
        row_rebuild_err
            .to_string()
            .contains("simulated row-trigger restriction"),
        "unexpected row rebuild error: {row_rebuild_err}"
    );

    let row_rebuild_oid = db.table_oid("public.reject_row_rebuild_src").await;
    let row_rebuild_stable: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {row_rebuild_oid}"
        ))
        .await;
    assert_eq!(
        trigger_row_bit(&db, &format!("pg_trickle_cdc_ins_{row_rebuild_stable}")).await,
        0,
        "failed row rebuild must preserve the previous committed statement triggers"
    );

    db.execute("DROP EVENT TRIGGER test_reject_cdc_ddl").await;
    db.execute("INSERT INTO public.reject_rebuild_src VALUES (3, 300)")
        .await;
    db.execute("INSERT INTO public.reject_row_rebuild_src VALUES (3, 3000)")
        .await;
    refresh_differential_and_assert(
        &db,
        "reject_rebuild_st",
        "SELECT id, v FROM public.reject_rebuild_src",
    )
    .await;
    refresh_differential_and_assert(
        &db,
        "reject_row_rebuild_st",
        "SELECT id, v FROM public.reject_row_rebuild_src",
    )
    .await;
}

/// Issue #1656: Pending committed CDC changes, concurrent-transaction writes,
/// and rolled-back DML remain intact across `rebuild_cdc_triggers()`, while
/// partition-retention sources stay in row mode and ordinary heap sources
/// migrate to statement mode.
#[tokio::test]
async fn test_stmt_cdc_pending_changes_and_retention_survive_rebuild() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;

    let ret_query =
        "SELECT part_key, SUM(val) AS total, COUNT(*) AS n FROM public.ret_src GROUP BY part_key";
    db.execute_seq(&[
        "CREATE TABLE public.pending_heap_src (id INT PRIMARY KEY, val TEXT)",
        "INSERT INTO public.pending_heap_src VALUES (1, 'init')",
        "CREATE TABLE public.ret_src (id INT NOT NULL, part_key DATE NOT NULL, val INT NOT NULL, PRIMARY KEY (id, part_key)) PARTITION BY RANGE (part_key)",
        "CREATE TABLE public.ret_src_2025_12 PARTITION OF public.ret_src FOR VALUES FROM ('2025-12-01') TO ('2026-01-01')",
        "CREATE TABLE public.ret_src_2026_01 PARTITION OF public.ret_src FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "INSERT INTO public.ret_src VALUES (1, '2026-01-15', 10), (3, '2026-01-15', 5)",
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table('pending_heap_st', $$SELECT id, val FROM public.pending_heap_src$$, '1h', 'DIFFERENTIAL')",
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        &format!(
            "SELECT pgtrickle.create_stream_table('ret_st', $${ret_query}$$, '1h', 'DIFFERENTIAL')"
        ),
        "SELECT pgtrickle.set_stream_table_partition_retention('ret_st', 'RETAIN', 'part_key', '2026-01-01')",
    ])
    .await;

    // Commit pending changes BEFORE rebuild_cdc_triggers(), plus a rolled-back write.
    db.execute("INSERT INTO public.pending_heap_src VALUES (2, 'before_rebuild')")
        .await;
    db.execute("INSERT INTO public.ret_src VALUES (2, '2026-01-16', 20)")
        .await;
    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
        sqlx::query("INSERT INTO public.pending_heap_src VALUES (99, 'rolled_back')")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
    }

    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SELECT pgtrickle.rebuild_cdc_triggers()",
    ])
    .await;

    let heap_oid = db.table_oid("public.pending_heap_src").await;
    let heap_stable: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {heap_oid}"
        ))
        .await;
    assert_eq!(
        trigger_row_bit(&db, &format!("pg_trickle_cdc_ins_{heap_stable}")).await,
        0,
        "ordinary heap source must migrate to statement-level triggers on rebuild"
    );

    let ret_oid = db.table_oid("public.ret_src").await;
    let ret_stable: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {ret_oid}"
        ))
        .await;
    assert_eq!(
        trigger_row_bit(&db, &format!("pg_trickle_cdc_{ret_stable}")).await,
        1,
        "partition-retention source must stay in row mode on rebuild"
    );

    // Additional DML after rebuild.
    db.execute("UPDATE public.pending_heap_src SET val = 'updated' WHERE id = 1")
        .await;
    db.execute("DELETE FROM public.ret_src WHERE id = 1").await;

    refresh_differential_and_assert(
        &db,
        "pending_heap_st",
        "SELECT id, val FROM public.pending_heap_src",
    )
    .await;
    refresh_differential_and_assert(&db, "ret_st", ret_query).await;
}
