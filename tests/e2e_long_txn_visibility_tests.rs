//! E2E tests for frontier visibility holdback (Issue #536).
//!
//! These tests verify that the `pg_trickle.frontier_holdback_mode` GUC
//! prevents silent data loss when a long-running transaction inserts into
//! a tracked source table while the scheduler is advancing the frontier.
//!
//! # Background
//!
//! The CDC trigger path records changes with `lsn = pg_current_wal_insert_lsn()`
//! at trigger-fire time.  If a transaction inserts a row at LSN 100 but does
//! not commit before the scheduler captures `write_lsn = 500` and sets the
//! frontier to 500, the next tick queries `lsn > 500` and permanently misses
//! the row at LSN 100.
//!
//! The scheduler samples a strict WAL endpoint, then inspects write-capable
//! locks on each consumer's sources and buffers. All modes enforce this proof.
//!
//! These tests require the full E2E Docker image (scheduler background worker).

mod e2e;

use e2e::E2eDb;
use std::time::Duration;

/// #1412: require repeated scheduled progress before the write load stops.
#[tokio::test]
async fn test_holdback_concurrent_writers_make_progress() {
    concurrent_writers_make_progress(false, None).await;
}

/// A missing activity timestamp is a deterministic witness for the otherwise
/// timing-dependent PGPROC/activity-status race under concurrent writes.
#[tokio::test]
async fn test_holdback_concurrent_writers_without_activity_timestamps_make_progress() {
    concurrent_writers_make_progress(true, None).await;
}

#[tokio::test]
async fn test_holdback_sustained_load_pressure_parallel_makes_progress() {
    concurrent_writers_make_progress(false, Some("on")).await;
}

#[tokio::test]
async fn test_holdback_sustained_load_pressure_sequential_makes_progress() {
    concurrent_writers_make_progress(false, Some("off")).await;
}

async fn concurrent_writers_make_progress(
    disable_activity_tracking: bool,
    pressure_mode: Option<&str>,
) {
    use std::collections::VecDeque;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    // Exercise the incremental frontier, not a source-locking FULL fallback.
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "'differential'",
        "differential",
    )
    .await;
    db.execute("CREATE TABLE busy_orders (id SERIAL PRIMARY KEY, region TEXT NOT NULL, amount NUMERIC NOT NULL)").await;
    db.execute("INSERT INTO busy_orders (region, amount) VALUES ('US',100),('EU',200),('US',300),('APAC',50)").await;
    let query = "SELECT region, SUM(amount) AS total, COUNT(*) AS order_count FROM busy_orders GROUP BY region";
    db.create_st("busy_revenue", query, "1s", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("busy_revenue", query).await;

    if let Some(mode) = pressure_mode {
        db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", mode, mode)
            .await;
        // The scheduler harness normally disables load shedding. Force a
        // pressure threshold below the connection-pressure floor so this
        // witness is independent of the runner's CPU count or query timing.
        db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0.01", "0.01")
            .await;
    }

    // Eight open writers plus one handoff connection. Begin the replacement
    // before committing its predecessor so the probe never gets an accidental
    // writer-free interval. Every individual transaction remains short-lived.
    let writers = sqlx::postgres::PgPoolOptions::new()
        .max_connections(9)
        .after_connect(move |conn, _| {
            Box::pin(async move {
                sqlx::query(if disable_activity_tracking {
                    "SET track_activities = off"
                } else {
                    "SET track_activities = on"
                })
                .execute(&mut *conn)
                .await?;
                sqlx::query("SET statement_timeout = '10s'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(db.connection_string())
        .await
        .unwrap();
    let mut open = VecDeque::new();
    for _ in 0..8 {
        let mut txn = writers.begin().await.unwrap();
        sqlx::query("INSERT INTO busy_orders (region, amount) VALUES ('US',999)")
            .execute(&mut *txn)
            .await
            .unwrap();
        open.push_back(txn);
    }
    if pressure_mode.is_some() {
        let overloaded: bool = db.query_scalar(
            "SELECT count(*)::float8 / current_setting('max_connections')::float8 >= 0.01 FROM pg_stat_activity WHERE backend_type = 'client backend'"
        ).await;
        assert!(
            overloaded,
            "fixture must force sustained connection pressure"
        );
    }
    if disable_activity_tracking {
        let missing: i64 = db.query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_xid IS NOT NULL AND xact_start IS NULL"
        ).await;
        assert!(
            missing >= 8,
            "fixture must expose active XIDs with NULL ages"
        );
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writer_stop = stop.clone();
    let load = tokio::spawn(async move {
        let deadline = std::time::Instant::now() + Duration::from_secs(90);
        let mut committed = 0_i64;
        while !writer_stop.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
            let mut next = writers.begin().await.unwrap();
            sqlx::query("INSERT INTO busy_orders (region, amount) VALUES ('US',999)")
                .execute(&mut *next)
                .await
                .unwrap();
            open.pop_front().unwrap().commit().await.unwrap();
            committed += 1;
            open.push_back(next);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for txn in open {
            txn.commit().await.unwrap();
            committed += 1;
        }
        writers.close().await;
        committed
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut last_count = 2_i64;
    let mut advances = 0;
    while std::time::Instant::now() < deadline && !load.is_finished() && advances < 3 {
        let count: i64 = db
            .query_scalar("SELECT order_count FROM busy_revenue WHERE region = 'US'")
            .await;
        if count > last_count {
            advances += 1;
            last_count = count;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let progressed_during_load = advances >= 3 && !load.is_finished();
    stop.store(true, Ordering::Relaxed);
    let committed = load.await.expect("writer task must succeed");
    assert!(
        progressed_during_load,
        "scheduled SUM/COUNT must advance repeatedly while writers remain active; advances={advances}, last_count={last_count}, committed={committed}"
    );
    assert!(db.wait_for_condition(
        "all concurrent inserts consumed",
        "SELECT (SELECT SUM(order_count) FROM busy_revenue) = (SELECT COUNT(*) FROM busy_orders)",
        Duration::from_secs(60), Duration::from_millis(100),
    ).await, "scheduler must consume every committed insert");
    db.assert_st_matches_query("busy_revenue", query).await;
}

// ── Shared setup helper ────────────────────────────────────────────────────

/// Set up a fast scheduler (100 ms tick, 1 s minimum schedule) and wait for
/// the pg_trickle scheduler BGW to appear in pg_stat_activity.
async fn configure_fast_scheduler(db: &E2eDb) {
    db.execute("ALTER SYSTEM SET pg_trickle.scheduler_interval_ms = 100")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.min_schedule_seconds = 1")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.auto_backoff = off")
        .await;
    // Force trigger-based CDC so the holdback logic is exercised.
    // WAL CDC (the default when wal_level=logical) is already immune
    // to this race and would make these tests pass trivially.
    db.execute("ALTER SYSTEM SET pg_trickle.cdc_mode = 'trigger'")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.scheduler_interval_ms", "100")
        .await;
    db.wait_for_setting("pg_trickle.min_schedule_seconds", "1")
        .await;
    db.wait_for_setting("pg_trickle.cdc_mode", "trigger").await;

    let ok = db.wait_for_scheduler(Duration::from_secs(90)).await;
    assert!(ok, "pg_trickle scheduler did not start within 90 s");
}

// ── Tests ──────────────────────────────────────────────────────────────────

/// Verify that the holdback GUCs are registered with the correct defaults.
#[tokio::test]
async fn test_holdback_gucs_registered() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    let mode = db.show_setting("pg_trickle.frontier_holdback_mode").await;
    assert_eq!(
        mode, "xmin",
        "frontier_holdback_mode default should be 'xmin'"
    );

    let warn_secs = db
        .show_setting("pg_trickle.frontier_holdback_warn_seconds")
        .await;
    assert_eq!(
        warn_secs, "60",
        "frontier_holdback_warn_seconds default should be '60'"
    );
}

/// Verify that a READ COMMITTED transaction straddling a scheduler tick
/// does NOT cause its row to be permanently skipped.
///
/// Scenario:
/// 1. Begin transaction A on a second connection, insert a row (CDC records
///    the change at some LSN X).  Do NOT commit.
/// 2. Wait for 3+ scheduler ticks (300+ ms with 100 ms interval).
///    With holdback enabled, the scheduler should NOT advance the frontier
///    past X because transaction A is still in-progress.
/// 3. Commit transaction A.
/// 4. Wait for the next tick to consume the row.
/// 5. Assert the stream table contains the inserted row.
#[tokio::test]
async fn test_holdback_read_committed_long_txn() {
    read_committed_long_txn(false).await;
}

#[tokio::test]
async fn test_holdback_unknown_age_writer_preserves_late_commit() {
    read_committed_long_txn(true).await;
}

async fn read_committed_long_txn(disable_activity_tracking: bool) {
    read_committed_long_txn_with_mode(disable_activity_tracking, "xmin").await;
}

async fn read_committed_long_txn_with_mode(disable_activity_tracking: bool, mode: &str) {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.alter_system_set_and_wait(
        "pg_trickle.frontier_holdback_mode",
        &format!("'{mode}'"),
        mode,
    )
    .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "'differential'",
        "differential",
    )
    .await;

    // Create source table + stream table.
    db.execute("CREATE TABLE ltv_rc_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ltv_rc_src VALUES (1, 'initial')")
        .await;
    db.create_st(
        "ltv_rc_st",
        "SELECT id, val FROM ltv_rc_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    // Wait for the ST to be initialized (populated with initial row).
    let ok = db
        .wait_for_condition(
            "ltv_rc_st initial population",
            "SELECT is_populated FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'ltv_rc_st'",
            Duration::from_secs(30),
            Duration::from_millis(200),
        )
        .await;
    assert!(ok, "ST should be populated within 30 s");
    assert_eq!(db.count("public.ltv_rc_st").await, 1);

    // --- Phase 1: begin transaction, insert row (do NOT commit yet) ---
    let pool = db.pool.clone();
    let mut long_txn_conn = pool.acquire().await.expect("acquire long-txn connection");
    if disable_activity_tracking {
        sqlx::query("SET track_activities = off")
            .execute(&mut *long_txn_conn)
            .await
            .unwrap();
    }
    sqlx::query("BEGIN")
        .execute(&mut *long_txn_conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO ltv_rc_src VALUES (2, 'long_txn_row')")
        .execute(&mut *long_txn_conn)
        .await
        .unwrap();

    // --- Phase 2: wait for 3+ scheduler ticks while the txn is open ---
    // With frontier_holdback_mode = 'xmin', the scheduler must NOT advance
    // the frontier past the row's LSN.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Stream table should still have only 1 row (txn not committed).
    let count_before_commit: i64 = db.count("public.ltv_rc_st").await;
    assert_eq!(
        count_before_commit, 1,
        "uncommitted row must not appear in stream table"
    );

    // --- Phase 3: commit the transaction ---
    sqlx::query("COMMIT")
        .execute(&mut *long_txn_conn)
        .await
        .unwrap();
    drop(long_txn_conn);

    // --- Phase 4: wait for the row to appear ---
    let ok = db
        .wait_for_condition(
            "ltv_rc_st long-txn row",
            "SELECT count(*) = 2 FROM public.ltv_rc_st",
            Duration::from_secs(15),
            Duration::from_millis(200),
        )
        .await;
    assert!(
        ok,
        "committed row from long-running READ COMMITTED transaction \
         must appear in stream table within 15 s (holdback must not lose it)"
    );
    assert_eq!(db.count("public.ltv_rc_st").await, 2);
}

/// Same as the READ COMMITTED test but uses REPEATABLE READ isolation,
/// which holds the snapshot open for longer and exercises the xmin-tracking
/// code path across multiple ticks.
#[tokio::test]
async fn test_holdback_repeatable_read_long_txn() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("ALTER SYSTEM SET pg_trickle.frontier_holdback_mode = 'xmin'")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.frontier_holdback_mode", "xmin")
        .await;

    db.execute("CREATE TABLE ltv_rr_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ltv_rr_src VALUES (1, 'initial')")
        .await;
    db.create_st(
        "ltv_rr_st",
        "SELECT id, val FROM ltv_rr_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    let ok = db
        .wait_for_condition(
            "ltv_rr_st initial population",
            "SELECT is_populated FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'ltv_rr_st'",
            Duration::from_secs(30),
            Duration::from_millis(200),
        )
        .await;
    assert!(ok, "ST should be populated within 30 s");
    assert_eq!(db.count("public.ltv_rr_st").await, 1);

    // Open REPEATABLE READ transaction — holds xmin open for the full duration.
    let pool = db.pool.clone();
    let mut long_txn_conn = pool.acquire().await.expect("acquire long-txn connection");
    sqlx::query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *long_txn_conn)
        .await
        .unwrap();
    // Touch the table to materialise the xmin.
    sqlx::query("SELECT count(*) FROM ltv_rr_src")
        .execute(&mut *long_txn_conn)
        .await
        .unwrap();
    // On the MAIN connection, insert the row that the long txn would cause to race.
    db.execute("INSERT INTO ltv_rr_src VALUES (2, 'rr_race_row')")
        .await;

    // Let 4+ ticks pass with the RR transaction still holding its snapshot.
    tokio::time::sleep(Duration::from_millis(600)).await;

    // Commit the REPEATABLE READ transaction (no DML needed; just releasing the xmin).
    sqlx::query("COMMIT")
        .execute(&mut *long_txn_conn)
        .await
        .unwrap();
    drop(long_txn_conn);

    // Row inserted on the main connection should appear within a few ticks.
    let ok = db
        .wait_for_condition(
            "ltv_rr_st race row",
            "SELECT count(*) = 2 FROM public.ltv_rr_st",
            Duration::from_secs(15),
            Duration::from_millis(200),
        )
        .await;
    assert!(
        ok,
        "row inserted while REPEATABLE READ transaction held xmin \
         must appear in stream table after txn commits"
    );
}

/// Verify that a 2PC PREPARE TRANSACTION spanning many ticks does not
/// cause data loss once the transaction is committed.
///
/// Requires `max_prepared_transactions > 0` (set via ALTER SYSTEM).
#[tokio::test]
async fn test_holdback_prepared_transaction() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;
    db.execute("ALTER SYSTEM SET pg_trickle.frontier_holdback_mode = 'xmin'")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.frontier_holdback_mode", "xmin")
        .await;

    db.execute("CREATE TABLE ltv_2pc_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ltv_2pc_src VALUES (1, 'initial')")
        .await;
    db.create_st(
        "ltv_2pc_st",
        "SELECT id, val FROM ltv_2pc_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    let ok = db
        .wait_for_condition(
            "ltv_2pc_st initial population",
            "SELECT is_populated FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'ltv_2pc_st'",
            Duration::from_secs(30),
            Duration::from_millis(200),
        )
        .await;
    assert!(ok, "ST should be populated within 30 s");
    assert_eq!(db.count("public.ltv_2pc_st").await, 1);

    // Prepare a 2PC transaction — this holds xmin in pg_prepared_xacts.
    let pool = db.pool.clone();
    let mut prep_conn = pool.acquire().await.expect("acquire 2pc connection");
    sqlx::query("BEGIN").execute(&mut *prep_conn).await.unwrap();
    sqlx::query("INSERT INTO ltv_2pc_src VALUES (2, '2pc_row')")
        .execute(&mut *prep_conn)
        .await
        .unwrap();
    sqlx::query("PREPARE TRANSACTION 'ltv_holdback_test_2pc'")
        .execute(&mut *prep_conn)
        .await
        .unwrap();
    drop(prep_conn);

    let history = "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'ltv_2pc_st'
        AND h.initiated_by LIKE 'SCHEDULER%' AND h.action = 'DIFFERENTIAL'
        AND h.status = 'COMPLETED' AND NOT h.was_full_fallback";
    // The relevant prepared writer fences the later committed row as well.
    // A completed standalone empty cut is NO_DATA, not a cost observation.
    let empty_history = "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'ltv_2pc_st'
        AND h.initiated_by LIKE 'SCHEDULER%' AND h.action = 'NO_DATA'
        AND h.status = 'COMPLETED' AND NOT h.was_full_fallback
        AND h.delta_row_count = 0 AND h.rows_inserted = 0 AND h.rows_deleted = 0";
    db.execute("INSERT INTO ltv_2pc_src VALUES (3, 'later_commit')")
        .await;
    let before_empty: i64 = db.query_scalar(empty_history).await;
    assert!(
        db.wait_for_condition(
            "scheduler completed empty cut with relevant prepared writer",
            &format!("SELECT ({empty_history}) > {before_empty}"),
            Duration::from_secs(30),
            Duration::from_millis(100)
        )
        .await
    );
    assert_eq!(db.count("public.ltv_2pc_st").await, 1);
    // After releasing the writer, require a real differential catch-up.
    let before: i64 = db.query_scalar(history).await;
    db.execute("COMMIT PREPARED 'ltv_holdback_test_2pc'").await;
    assert!(
        db.wait_for_condition(
            "scheduler completed differential after prepared writer committed",
            &format!("SELECT ({history}) > {before}"),
            Duration::from_secs(30),
            Duration::from_millis(100)
        )
        .await
    );

    // The row should appear after the next tick.
    let ok = db
        .wait_for_condition(
            "ltv_2pc_st committed row",
            "SELECT count(*) = 3 FROM public.ltv_2pc_st",
            Duration::from_secs(15),
            Duration::from_millis(200),
        )
        .await;
    assert!(
        ok,
        "row from COMMIT PREPARED transaction must appear in stream table \
         after the 2PC transaction commits"
    );
    db.assert_st_matches_query("ltv_2pc_st", "SELECT id, val FROM ltv_2pc_src")
        .await;
}

/// A snapshot reader, unrelated DDL and an unrelated prepared writer remain open
/// through a real scheduled refresh. The reader then becomes a relevant writer.
#[tokio::test]
async fn test_source_frontier_sequential_reader_becomes_writer() {
    source_frontier_reader_becomes_writer("off").await;
}

#[tokio::test]
async fn test_source_frontier_parallel_reader_becomes_writer() {
    source_frontier_reader_becomes_writer("on").await;
}

async fn source_frontier_reader_becomes_writer(mode: &str) {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", mode, mode)
        .await;
    db.alter_system_set_and_wait("pg_trickle.frontier_holdback_mode", "none", "none")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;
    db.execute("CREATE TABLE events (id int primary key, val int) PARTITION BY RANGE (id)")
        .await;
    db.alter_system_set_and_wait("pg_trickle.unlogged_buffers", "on", "on")
        .await;
    db.execute("CREATE UNLOGGED TABLE events_leaf PARTITION OF events DEFAULT")
        .await;
    db.execute("CREATE TABLE ledger (id int)").await;
    db.execute("CREATE TABLE ledger_ddl (id int)").await;
    db.execute("INSERT INTO events VALUES (1, 3)").await;
    let query = "SELECT val, COUNT(*) AS n FROM events GROUP BY val";
    db.create_st("totals", query, "1s", "DIFFERENTIAL").await;
    let buffer: String = db.query_scalar("SELECT c.oid::regclass::text FROM pgtrickle.pgt_change_buffers b
        JOIN pg_class c ON c.relname = b.buffer_key AND c.relnamespace = 'pgtrickle_changes'::regnamespace
        WHERE b.source_kind = 'BASE' AND b.source_id = 'events'::regclass::oid::bigint AND c.relpersistence = 'u'").await;
    let mut reader = db.pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *reader)
        .await
        .unwrap();
    sqlx::query("SELECT * FROM events")
        .execute(&mut *reader)
        .await
        .unwrap();
    let mut ddl = db.pool.begin().await.unwrap();
    sqlx::query("ALTER TABLE ledger_ddl ADD COLUMN comment text")
        .execute(&mut *ddl)
        .await
        .unwrap();
    // Ordinary VACUUM holds this compatible mode on the source.
    sqlx::query("LOCK TABLE ONLY events IN SHARE UPDATE EXCLUSIVE MODE")
        .execute(&mut *ddl)
        .await
        .unwrap();
    let mut prepared = db.pool.acquire().await.unwrap();
    for sql in [
        "BEGIN",
        "INSERT INTO ledger VALUES (1)",
        "PREPARE TRANSACTION 'unrelated_ledger'",
    ] {
        sqlx::query(sql).execute(&mut *prepared).await.unwrap();
    }
    drop(prepared);
    db.execute("INSERT INTO events VALUES (2, 3)").await;
    let history = "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'totals'
        AND h.initiated_by LIKE 'SCHEDULER%' AND h.action = 'DIFFERENTIAL'
        AND h.status = 'COMPLETED' AND NOT h.was_full_fallback";
    assert!(
        db.wait_for_condition(
            "committed marker visible with unrelated locks still held",
            "SELECT EXISTS (SELECT 1 FROM totals WHERE val = 3 AND n = 2)",
            Duration::from_secs(30),
            Duration::from_millis(100)
        )
        .await
    );
    assert!(db.query_scalar::<i64>(history).await > 0);
    db.assert_st_matches_query("totals", query).await;
    sqlx::query("INSERT INTO events VALUES (3, 5), (5, 5)")
        .execute(&mut *reader)
        .await
        .unwrap();
    let (held_lsn, images, stamps): (String, i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT min(lsn)::text, count(*), count(DISTINCT lsn) FROM {buffer} WHERE source_xid = pg_current_xact_id()::xid"
    )))
    .fetch_one(&mut *reader)
    .await
    .unwrap();
    assert_eq!(
        (images, stamps),
        (2, 1),
        "both pending images must share an LSN"
    );
    // The writer fences its own images and the later committed marker. A
    // standalone refresh of this empty CDC window is recorded as NO_DATA.
    let empty_history = "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'totals'
        AND h.initiated_by LIKE 'SCHEDULER%' AND h.action = 'NO_DATA'
        AND h.status = 'COMPLETED' AND NOT h.was_full_fallback
        AND h.delta_row_count = 0 AND h.rows_inserted = 0 AND h.rows_deleted = 0";
    db.execute("INSERT INTO events VALUES (4, 7)").await;
    let before_empty: i64 = db.query_scalar(empty_history).await;
    assert!(
        db.wait_for_condition(
            "completed empty cut while former reader holds leaf writer lock",
            &format!("SELECT ({empty_history}) > {before_empty}"),
            Duration::from_secs(30),
            Duration::from_millis(100)
        )
        .await
    );
    assert!(
        db.query_scalar::<bool>("SELECT count(*) = 1 AND bool_and(val = 3 AND n = 2) FROM totals",)
            .await,
        "neither the pending images nor the later committed marker may be visible"
    );
    let behind: bool = sqlx::query_scalar(
        "SELECT (frontier->'sources'->('events'::regclass::oid::text)->>'lsn')::pg_lsn < $1::pg_lsn
        FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'totals'",
    )
    .bind(held_lsn)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        behind,
        "the strict frontier must exclude the uncommitted CDC stamp"
    );
    let before: i64 = db.query_scalar(history).await;
    reader.commit().await.unwrap();
    db.execute("ROLLBACK PREPARED 'unrelated_ledger'").await;
    ddl.rollback().await.unwrap();
    assert!(
        db.wait_for_condition(
            "completed differential after former reader commits",
            &format!("SELECT ({history}) > {before}"),
            Duration::from_secs(30),
            Duration::from_millis(100)
        )
        .await
    );
    assert!(
        db.wait_for_condition(
            "all committed rows including the late commit",
            "SELECT SUM(n) = 5 FROM totals",
            Duration::from_secs(30),
            Duration::from_millis(100)
        )
        .await
    );
    db.assert_st_matches_query("totals", query).await;
}

/// The compatibility setting "none" must not disable the mandatory proof.
#[tokio::test]
async fn test_holdback_none_mode_regression_guard() {
    read_committed_long_txn_with_mode(false, "none").await;
}

/// A snapshot without a writer XID must not block committed changes, even
/// in an unrelated repeatable-read BI session. Test both compatibility modes.
#[tokio::test]
async fn test_holdback_read_only_snapshot_does_not_block_progress() {
    for mode in ["xmin", "none"] {
        let db = E2eDb::new_on_postgres_db().await.with_extension().await;
        configure_fast_scheduler(&db).await;
        db.alter_system_set_and_wait(
            "pg_trickle.frontier_holdback_mode",
            &format!("'{mode}'"),
            mode,
        )
        .await;
        db.alter_system_set_and_wait(
            "pg_trickle.refresh_strategy",
            "'differential'",
            "differential",
        )
        .await;
        db.execute("CREATE TABLE ltv_reader_src (id INT PRIMARY KEY)")
            .await;
        db.execute("CREATE TABLE ltv_unrelated (id INT PRIMARY KEY)")
            .await;
        db.execute("INSERT INTO ltv_reader_src VALUES (1)").await;
        db.create_st(
            "ltv_reader_st",
            "SELECT id FROM ltv_reader_src",
            "1s",
            "DIFFERENTIAL",
        )
        .await;

        let mut reader = db.pool.acquire().await.expect("acquire reader");
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *reader)
            .await
            .unwrap();
        let _: i64 = sqlx::query_scalar("SELECT count(*) FROM ltv_unrelated")
            .fetch_one(&mut *reader)
            .await
            .unwrap();
        let snapshot_only: bool = sqlx::query_scalar(
            "SELECT backend_xmin IS NOT NULL AND backend_xid IS NULL
               FROM pg_stat_activity WHERE pid = pg_backend_pid()",
        )
        .fetch_one(&mut *reader)
        .await
        .unwrap();
        assert!(snapshot_only, "reader must hold an xmin without an XID");

        db.execute("INSERT INTO ltv_reader_src VALUES (2)").await;
        let progressed = db
            .wait_for_condition(
                "scheduled refresh while reader snapshot is still open",
                "SELECT count(*) = 2 FROM ltv_reader_st",
                Duration::from_secs(20),
                Duration::from_millis(200),
            )
            .await;
        sqlx::query("COMMIT").execute(&mut *reader).await.unwrap();
        assert!(progressed, "snapshot-only reader blocked mode {mode}");
        db.assert_st_matches_query("ltv_reader_st", "SELECT id FROM ltv_reader_src")
            .await;
    }
}

/// A reader can acquire an XID after the initial snapshot-only observation.
/// A later write must still be fenced until commit.
#[tokio::test]
async fn test_holdback_reader_that_becomes_writer_preserves_late_commit() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "'differential'",
        "differential",
    )
    .await;
    db.execute("CREATE TABLE ltv_promote_src (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO ltv_promote_src VALUES (1)").await;
    db.create_st(
        "ltv_promote_st",
        "SELECT id FROM ltv_promote_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    let mut reader = db.pool.acquire().await.expect("acquire reader");
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *reader)
        .await
        .unwrap();
    let _: i64 = sqlx::query_scalar("SELECT count(*) FROM ltv_promote_src")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    let xidless: bool = sqlx::query_scalar("SELECT pg_current_xact_id_if_assigned() IS NULL")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    assert!(xidless);

    db.execute("INSERT INTO ltv_promote_src VALUES (2)").await;
    assert!(
        db.wait_for_condition(
            "snapshot-only reader permits first refresh",
            "SELECT count(*) = 2 FROM ltv_promote_st",
            Duration::from_secs(20),
            Duration::from_millis(200),
        )
        .await
    );

    sqlx::query("INSERT INTO ltv_promote_src VALUES (3)")
        .execute(&mut *reader)
        .await
        .unwrap();
    db.execute("INSERT INTO ltv_promote_src VALUES (4)").await;
    // Span multiple scheduled refreshes with the newly assigned writer XID.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM ltv_promote_st WHERE id = 3")
            .await,
        0
    );
    sqlx::query("COMMIT").execute(&mut *reader).await.unwrap();
    assert!(
        db.wait_for_condition(
            "promoted writer's late commit is consumed",
            "SELECT count(*) = 4 FROM ltv_promote_st",
            Duration::from_secs(20),
            Duration::from_millis(200),
        )
        .await
    );
    db.assert_st_matches_query("ltv_promote_st", "SELECT id FROM ltv_promote_src")
        .await;
}

/// Regression test for Issue #1689: continuous multi-client batched inserts
/// into a partitioned source table under the default 1 s scheduler interval and
/// active load-shedding pressure must still complete scheduled DIFFERENTIAL
/// refreshes while writes are running and catch up promptly once writers stop.
#[tokio::test]
async fn test_holdback_partitioned_continuous_batch_writes_default_scheduler() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    };

    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    // Restore the issue's default 1 s scheduler cadence and 2 s minimum schedule
    // with active load-shedding pressure (16 writers / max_connections >= 0.10).
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "1000", "1000")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "2", "2")
        .await;
    db.alter_system_set_and_wait("pg_trickle.auto_backoff", "on", "on")
        .await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "on", "on")
        .await;
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0.1", "0.1")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "'trigger'", "trigger")
        .await;
    assert!(
        db.wait_for_scheduler(Duration::from_secs(90)).await,
        "pg_trickle scheduler did not start within 90 s"
    );

    db.execute(
        "CREATE TABLE usage_log (
            request_id text NOT NULL,
            event_day date NOT NULL,
            occurred_at timestamptz NOT NULL,
            scope_path text NOT NULL,
            meter text NOT NULL,
            value numeric NOT NULL,
            PRIMARY KEY (request_id, meter, event_day)
        ) PARTITION BY RANGE (event_day)",
    )
    .await;
    db.execute(
        "CREATE TABLE usage_log_p1 PARTITION OF usage_log
         FOR VALUES FROM ('2020-01-01') TO ('2100-01-01')",
    )
    .await;

    let query = "SELECT meter, scope_path,
                        date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                        sum(value) AS quantity,
                        count(*) AS events
                 FROM usage_log
                 GROUP BY 1, 2, 3";
    db.create_st("usage_hourly", query, "2s", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("usage_hourly", query).await;

    let writers = sqlx::postgres::PgPoolOptions::new()
        .max_connections(16)
        .min_connections(16)
        .connect(db.connection_string())
        .await
        .expect("create 16-client writer pool");

    let stop = Arc::new(AtomicBool::new(false));
    let inserted_rows = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::with_capacity(16);

    for worker_id in 0..16_i64 {
        let pool = writers.clone();
        let stop_flag = stop.clone();
        let row_counter = inserted_rows.clone();
        handles.push(tokio::spawn(async move {
            let mut batch_seq = 0_i64;
            let mut conn = pool.acquire().await.expect("acquire writer connection");
            while !stop_flag.load(Ordering::Relaxed) {
                // Generate strictly non-repeating keys per worker and batch so
                // ON CONFLICT DO NOTHING never turns writes into no-ops.
                let start_key = batch_seq * 100 + worker_id * 1_000_000_000;
                let res = sqlx::query(
                    "INSERT INTO usage_log
                        (request_id, event_day, occurred_at, scope_path, meter, value)
                     SELECT
                        'r' || e,
                        date '2024-01-01',
                        timestamptz '2024-01-01 00:00+00' + (e % 12) * interval '1 hour',
                        'org-1/ws-1',
                        'm' || (e % 2),
                        1 + e % 5
                     FROM generate_series($1::bigint + 1, $1::bigint + 100) e
                     ORDER BY e, 'm' || (e % 2)
                     ON CONFLICT (request_id, meter, event_day) DO NOTHING",
                )
                .bind(start_key)
                .execute(&mut *conn)
                .await
                .expect("batched insert into partitioned usage_log");
                let affected = i64::try_from(res.rows_affected()).expect("rows_affected fits i64");
                assert_eq!(
                    affected, 100,
                    "non-repeating batch key collided unexpectedly"
                );
                batch_seq += 1;
                row_counter.fetch_add(affected, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }));
    }

    let overloaded: bool = db
        .query_scalar(
            "SELECT count(*)::float8 / current_setting('max_connections')::float8 >= 0.10
             FROM pg_stat_activity
             WHERE backend_type = 'client backend'",
        )
        .await;
    assert!(
        overloaded,
        "fixture must keep sustained connection pressure at or above 0.10"
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut completed_differential = 0_i64;
    let mut st_events_during_writes = 0_i64;
    let mut rows_after_refresh = 0_i64;
    while std::time::Instant::now() < deadline {
        completed_differential = db
            .query_scalar(
                "SELECT count(*)
                 FROM pgtrickle.pgt_refresh_history
                 WHERE pgt_id = (
                     SELECT pgt_id FROM pgtrickle.pgt_stream_tables
                     WHERE pgt_name = 'usage_hourly'
                 )
                   AND initiated_by LIKE 'SCHEDULER%'
                   AND action = 'DIFFERENTIAL'
                   AND status = 'COMPLETED'
                   AND NOT was_full_fallback
                   AND COALESCE(delta_row_count, 0) > 0",
            )
            .await;
        st_events_during_writes = db
            .query_scalar("SELECT COALESCE(sum(events)::bigint, 0) FROM usage_hourly")
            .await;
        let current_inserted = inserted_rows.load(Ordering::Relaxed);
        if completed_differential >= 1 && st_events_during_writes > 0 && current_inserted >= 6_400 {
            if rows_after_refresh == 0 {
                rows_after_refresh = current_inserted;
            } else if current_inserted >= rows_after_refresh + 1_600 {
                // Positive source mutations kept committing after the scheduled
                // DIFFERENTIAL refresh completed while writers remained active.
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let writes_continued_after_refresh =
        rows_after_refresh > 0 && inserted_rows.load(Ordering::Relaxed) > rows_after_refresh;
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle.await.expect("writer task must complete cleanly");
    }
    writers.close().await;

    let final_inserted_rows = inserted_rows.load(Ordering::Relaxed);
    assert!(
        completed_differential >= 1
            && st_events_during_writes > 0
            && writes_continued_after_refresh,
        "expected completed non-fallback DIFFERENTIAL scheduled refresh to advance usage_hourly while positive source inserts continued (completed_differential={completed_differential}, st_events_during_writes={st_events_during_writes}, rows_after_refresh={rows_after_refresh}, final_inserted_rows={final_inserted_rows})"
    );

    let settled = db
        .wait_for_condition(
            "partitioned aggregate catches up promptly after continuous writes stop",
            "SELECT NOT EXISTS (
                (SELECT meter, scope_path, hour, quantity, events FROM usage_hourly
                 EXCEPT ALL
                 SELECT meter, scope_path,
                        date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                        sum(value) AS quantity, count(*) AS events
                 FROM usage_log GROUP BY 1, 2, 3)
                UNION ALL
                (SELECT meter, scope_path,
                        date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                        sum(value) AS quantity, count(*) AS events
                 FROM usage_log GROUP BY 1, 2, 3
                 EXCEPT ALL
                 SELECT meter, scope_path, hour, quantity, events FROM usage_hourly)
            )",
            Duration::from_secs(20),
            Duration::from_millis(250),
        )
        .await;
    assert!(
        settled,
        "stream table did not catch up promptly after continuous writes stopped"
    );
    db.assert_st_matches_query("usage_hourly", query).await;
}
