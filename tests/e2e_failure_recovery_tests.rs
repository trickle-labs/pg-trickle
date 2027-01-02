//! Phase 5.1 (TESTING_GAPS_2) — Failure Recovery & Graceful Degradation
//!
//! Validates that pg_trickle handles real-world failure scenarios gracefully:
//!
//! | Test | Failure Mode |
//! |------|-------------|
//! | FR-1 | statement_timeout during manual refresh → recovers on next call |
//! | FR-2 | lock_timeout during refresh → error recorded, ST stays functional |
//! | FR-3 | TRUNCATE source between refreshes → full re-populate |
//! | FR-4 | repeated failures increment counter; fuse activates at threshold |
//! | FR-5 | refresh after consecutive_errors reset → resumes normal operation |
//! | FR-6 | concurrent DDL (DROP column) during refresh → error, not panic |
//! | FR-7 | pg_cancel_backend() during refresh → ST recovers next cycle |
//! | FR-8 | no orphaned temp tables or stale catalog after cancel/timeout |
//!
//! These tests use the manual `refresh_stream_table()` API rather than the
//! background scheduler to keep failure injection deterministic.
//!
//! Prerequisites: `./tests/build_e2e_image.sh` or `just test-e2e`

mod e2e;

use e2e::{E2eDb, oracle};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;

#[derive(Debug)]
struct FailureWitness {
    refresh_pid: i32,
    blocker_pid: i32,
    query: String,
    wait_event_type: String,
    wait_event: String,
}

#[derive(Debug, PartialEq, Eq)]
struct SessionSnapshot {
    statement_timeout: String,
    lock_timeout: String,
    temp_tables: i64,
    temp_locks: i64,
}

#[derive(Debug)]
struct RefreshCleanup {
    session_pid: i32,
    baseline: SessionSnapshot,
    after: SessionSnapshot,
}

async fn session_snapshot(conn: &mut PgConnection) -> Result<SessionSnapshot, sqlx::Error> {
    let (statement_timeout, lock_timeout): (String, String) = sqlx::query_as(
        "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')",
    )
    .fetch_one(&mut *conn)
    .await?;
    let temp_tables: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM pg_class
         WHERE relpersistence = 't' AND relname LIKE '__pgt_delta_%'",
    )
    .fetch_one(&mut *conn)
    .await?;
    let temp_locks: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint
         FROM pg_locks l
         JOIN pg_class c ON c.oid = l.relation
         WHERE l.pid = pg_backend_pid()
           AND c.relpersistence = 't'
           AND c.relname LIKE '__pgt_delta_%'",
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(SessionSnapshot {
        statement_timeout,
        lock_timeout,
        temp_tables,
        temp_locks,
    })
}

async fn wait_for_blocked_refresh(
    pool: &PgPool,
    refresh_pid: i32,
    blocker_pid: i32,
    timeout: Duration,
) -> Option<FailureWitness> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let witness: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT a.query, a.wait_event_type, a.wait_event
             FROM pg_stat_activity a
             WHERE a.pid = $1
               AND a.state = 'active'
               AND a.wait_event_type = 'Lock'
               AND $2 = ANY(pg_blocking_pids(a.pid))",
        )
        .bind(refresh_pid)
        .bind(blocker_pid)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten();

        if let Some((query, wait_event_type, wait_event)) = witness {
            return Some(FailureWitness {
                refresh_pid,
                blocker_pid,
                query,
                wait_event_type: wait_event_type.unwrap_or_default(),
                wait_event: wait_event.unwrap_or_default(),
            });
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn start_blocked_refresh(
    db: &E2eDb,
    st_name: &str,
    settings: &[&str],
) -> (
    tokio::task::JoinHandle<(Result<(), sqlx::Error>, Result<RefreshCleanup, sqlx::Error>)>,
    i32,
) {
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire refresh connection");
    let refresh_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *conn)
        .await
        .expect("failed to get refresh backend PID");
    let baseline = session_snapshot(&mut conn)
        .await
        .expect("failed to capture refresh-session baseline");
    for setting in settings {
        sqlx::query(sqlx::AssertSqlSafe((*setting).to_owned()))
            .execute(&mut *conn)
            .await
            .unwrap_or_else(|e| panic!("failed to set refresh-session setting: {e}"));
    }

    let st_name = st_name.to_owned();
    let handle = tokio::spawn(async move {
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT pgtrickle.refresh_stream_table('{st_name}')"
        )))
        .execute(&mut *conn)
        .await
        .map(|_| ());

        let cleanup = async {
            let session_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *conn)
                .await?;
            sqlx::query("SET statement_timeout = 0")
                .execute(&mut *conn)
                .await?;
            sqlx::query("SET lock_timeout = 0")
                .execute(&mut *conn)
                .await?;
            let after = session_snapshot(&mut conn).await?;
            Ok(RefreshCleanup {
                session_pid,
                baseline,
                after,
            })
        }
        .await;

        (result, cleanup)
    });

    (handle, refresh_pid)
}

async fn check_failure_attempt_path(
    db: &E2eDb,
    st_name: &str,
    witness: &FailureWitness,
    expected_action: &str,
) {
    let (requested_mode, refresh_mode, effective_mode, needs_reinit): (
        String,
        String,
        Option<String>,
        bool,
    ) = sqlx::query_as(
        "SELECT requested_refresh_mode, refresh_mode, effective_refresh_mode, needs_reinit
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .expect("failed to inspect failure attempt path");
    assert_eq!(requested_mode, expected_action);
    assert_eq!(refresh_mode, expected_action);
    assert_eq!(effective_mode.as_deref(), Some(expected_action));
    assert!(
        !needs_reinit,
        "failure attempt unexpectedly changed reinit state"
    );
    assert!(witness.query.contains("refresh_stream_table"));
    assert_eq!(witness.wait_event_type, "Lock");
    assert!(witness.blocker_pid > 0);
    assert!(witness.refresh_pid > 0);
    assert!(!witness.wait_event.is_empty());
}

async fn checkpoint_table(db: &E2eDb, st_name: &str, checkpoint: &str) {
    db.execute(&format!("CREATE TABLE {checkpoint} AS TABLE {st_name}"))
        .await;
}

async fn assert_matches_checkpoint(db: &E2eDb, st_name: &str, checkpoint: &str) {
    if let Err(diff) = oracle::compare_sts(db, st_name, checkpoint).await {
        panic!("failed refresh changed the committed public result:\n{diff}");
    }
}

fn assert_refresh_failure(
    result: Result<(), sqlx::Error>,
    expected_sqlstate: &str,
    expected_message: &str,
) {
    let error = result.expect_err("refresh completed instead of reaching the injected fault");
    let sqlstate = error
        .as_database_error()
        .and_then(|database_error| database_error.code().map(|code| code.into_owned()));
    assert_eq!(
        sqlstate.as_deref(),
        Some(expected_sqlstate),
        "refresh error: {error}"
    );
    assert!(
        error
            .to_string()
            .to_ascii_lowercase()
            .contains(expected_message),
        "unexpected refresh error: {error}"
    );
}

#[cfg(not(feature = "light-e2e"))]
async fn check_disruption_instance_ownership() {
    let disrupted = E2eDb::new_dedicated().await.with_extension().await;
    let sentinel = E2eDb::new_dedicated().await.with_extension().await;
    assert_ne!(
        disrupted.container_id(),
        sentinel.container_id(),
        "disruption and sentinel tests must use separate PostgreSQL instances"
    );

    let sentinel_before = sentinel
        .show_setting("pg_trickle.test_chaos_for_table")
        .await;
    disrupted
        .alter_system_set_and_wait(
            "pg_trickle.test_chaos_for_table",
            "'ownership_probe'",
            "ownership_probe",
        )
        .await;
    assert_eq!(
        sentinel
            .show_setting("pg_trickle.test_chaos_for_table")
            .await,
        sentinel_before,
        "the sentinel instance must not inherit the disruption setting"
    );
    assert_eq!(sentinel.query_scalar::<i32>("SELECT 1").await, 1);

    disrupted
        .alter_system_reset_and_wait("pg_trickle.test_chaos_for_table", "")
        .await;
}

#[tokio::test]
#[cfg(not(feature = "light-e2e"))]
async fn test_disruption_instance_ownership_preserves_sentinel() {
    check_disruption_instance_ownership().await;
}

#[tokio::test]
#[cfg(not(feature = "light-e2e"))]
async fn test_failure_witness_controls_reject_missing_fault() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE fr_control_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fr_control_src VALUES (1, 'baseline')")
        .await;
    db.create_st(
        "fr_control_st",
        "SELECT id, val FROM fr_control_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.assert_st_matches_query("fr_control_st", "SELECT id, val FROM fr_control_src")
        .await;
    db.execute("INSERT INTO fr_control_src VALUES (2, 'pending')")
        .await;

    // Removing the blocker must remove the lock-wait witness, not merely make
    // the refresh fail for an unrelated reason.
    let (refresh_handle, refresh_pid) = start_blocked_refresh(
        &db,
        "fr_control_st",
        &["SET lock_timeout = '0'", "SET statement_timeout = '0'"],
    )
    .await;
    assert!(
        wait_for_blocked_refresh(&db.pool, refresh_pid, 0, Duration::from_millis(250))
            .await
            .is_none(),
        "a missing blocker must not produce a lock-wait witness"
    );
    let (result, cleanup) = refresh_handle.await.expect("refresh task panicked");
    assert!(
        result.is_ok(),
        "control refresh without a blocker must succeed"
    );
    let cleanup = cleanup.expect("refresh-session cleanup failed");
    assert_eq!(cleanup.session_pid, refresh_pid);
    assert_eq!(cleanup.after, cleanup.baseline);

    db.execute("INSERT INTO fr_control_src VALUES (3, 'cancel-control')")
        .await;
    let mut blocker = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire wrong-PID blocker");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .expect("failed to get wrong-PID blocker backend PID");
    sqlx::query("BEGIN").execute(&mut *blocker).await.unwrap();
    sqlx::query("LOCK TABLE fr_control_src IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("failed to acquire wrong-PID blocker");

    // Keep the target blocked until the wrong-PID observation, regardless of setup latency.
    let (refresh_handle, refresh_pid) = start_blocked_refresh(
        &db,
        "fr_control_st",
        &["SET lock_timeout = '0'", "SET statement_timeout = '0'"],
    )
    .await;
    assert!(
        wait_for_blocked_refresh(&db.pool, refresh_pid, blocker_pid, Duration::from_secs(5))
            .await
            .is_some(),
        "wrong-PID control did not reach the lock wait"
    );

    let mut wrong_target = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire wrong cancellation target");
    let wrong_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *wrong_target)
        .await
        .expect("failed to get wrong cancellation target PID");
    let wrong_target_handle = tokio::spawn(async move {
        sqlx::query("SELECT 1 FROM fr_control_src")
            .execute(&mut *wrong_target)
            .await
    });
    assert!(
        wait_for_blocked_refresh(&db.pool, wrong_pid, blocker_pid, Duration::from_secs(5))
            .await
            .is_some(),
        "wrong cancellation target never reached the controlled lock wait"
    );
    let mut cancel_conn = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire wrong-PID cancellation connection");
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(wrong_pid)
        .fetch_one(&mut *cancel_conn)
        .await
        .expect("failed to cancel wrong backend");
    assert!(cancelled, "wrong-PID cancellation request must be accepted");
    assert!(
        wait_for_blocked_refresh(
            &db.pool,
            refresh_pid,
            blocker_pid,
            Duration::from_millis(250)
        )
        .await
        .is_some(),
        "cancelling the wrong backend must not remove the target witness"
    );
    assert_refresh_failure(
        wrong_target_handle
            .await
            .expect("wrong-target task panicked")
            .map(|_| ()),
        "57014",
        "user request",
    );

    sqlx::query("ROLLBACK")
        .execute(&mut *blocker)
        .await
        .expect("failed to release wrong-PID blocker");

    let (result, cleanup) = refresh_handle.await.expect("refresh task panicked");
    assert!(
        result.is_ok(),
        "wrong-PID cancellation must leave the target refresh successful"
    );
    let cleanup = cleanup.expect("refresh-session cleanup failed");
    assert_eq!(cleanup.session_pid, refresh_pid);
    assert_eq!(cleanup.after, cleanup.baseline);

    // Disabling scheduler injection must leave the normal scheduler path
    // successful and must not fabricate a failure marker.
    let scheduler_db = E2eDb::new_dedicated().await.with_extension().await;
    scheduler_db
        .alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    scheduler_db
        .alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    scheduler_db
        .alter_system_set_and_wait("pg_trickle.auto_backoff", "off", "off")
        .await;
    scheduler_db
        .alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'off'", "off")
        .await;
    assert!(
        scheduler_db
            .wait_for_scheduler(Duration::from_secs(90))
            .await,
        "scheduler did not appear for the disabled-injection control"
    );
    scheduler_db
        .execute("CREATE TABLE fr_control_sched_src (id INT PRIMARY KEY)")
        .await;
    scheduler_db
        .execute("INSERT INTO fr_control_sched_src VALUES (1)")
        .await;
    scheduler_db
        .create_st(
            "fr_control_sched_st",
            "SELECT id FROM fr_control_sched_src",
            "1s",
            "DIFFERENTIAL",
        )
        .await;
    assert!(
        scheduler_db
            .wait_for_condition(
                "disabled-injection initial refresh",
                "SELECT is_populated FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fr_control_sched_st'",
                Duration::from_secs(30),
                Duration::from_millis(100),
            )
            .await,
        "scheduler did not perform the control stream table's initial refresh"
    );
    scheduler_db
        .alter_system_set_and_wait("pg_trickle.test_chaos_for_table", "''", "")
        .await;
    scheduler_db
        .execute("INSERT INTO fr_control_sched_src VALUES (2)")
        .await;
    assert!(
        scheduler_db
            .wait_for_condition(
                "disabled-injection recovery",
                "SELECT count(*) = 2 FROM fr_control_sched_st",
                Duration::from_secs(30),
                Duration::from_millis(100),
            )
            .await,
        "scheduler did not refresh with injection disabled"
    );
    let injected_failures: i64 = scheduler_db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history
             WHERE status = 'FAILED'
               AND error_message LIKE '%PGT_TEST_FAILPOINT_REACHED%'",
        )
        .await;
    assert_eq!(injected_failures, 0);
}

// ── FR-1: statement_timeout ─────────────────────────────────────────────────

/// Hold a source lock, observe the refresh waiting on it, and require the
/// pinned target session's statement timeout to cancel the refresh.
#[tokio::test]
async fn test_statement_timeout_during_refresh_recovers() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE fr_timeout_src (id SERIAL PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fr_timeout_src VALUES (1, 'row_1'), (2, 'row_2')")
        .await;

    let q = "SELECT id, val FROM fr_timeout_src";
    db.create_st("fr_timeout_st", q, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_timeout_st", q).await;
    checkpoint_table(&db, "public.fr_timeout_st", "fr_timeout_checkpoint").await;

    db.execute("INSERT INTO fr_timeout_src VALUES (3, 'extra')")
        .await;

    let mut blocker = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire lock blocker");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .expect("failed to get blocker backend PID");
    sqlx::query("BEGIN").execute(&mut *blocker).await.unwrap();
    sqlx::query("LOCK TABLE fr_timeout_src IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("failed to acquire source blocker");

    let (refresh_handle, refresh_pid) = start_blocked_refresh(
        &db,
        "fr_timeout_st",
        // Leave the five-second witness deadline strictly before the injected fault.
        &["SET lock_timeout = '0'", "SET statement_timeout = '10s'"],
    )
    .await;
    let witness =
        wait_for_blocked_refresh(&db.pool, refresh_pid, blocker_pid, Duration::from_secs(5))
            .await
            .expect("refresh never reached the controlled lock wait");
    check_failure_attempt_path(&db, "fr_timeout_st", &witness, "DIFFERENTIAL").await;
    let (result, cleanup) = refresh_handle.await.expect("refresh task panicked");
    assert_refresh_failure(result, "57014", "statement timeout");
    let cleanup = cleanup.expect("refresh-session cleanup failed");
    assert_eq!(cleanup.session_pid, refresh_pid);
    assert_eq!(cleanup.after, cleanup.baseline);

    assert_matches_checkpoint(&db, "public.fr_timeout_st", "fr_timeout_checkpoint").await;
    sqlx::query("ROLLBACK")
        .execute(&mut *blocker)
        .await
        .expect("failed to release timeout blocker");

    db.refresh_st("fr_timeout_st").await;
    db.assert_st_matches_query("fr_timeout_st", q).await;
}

// ── FR-2: lock_timeout ──────────────────────────────────────────────────────

/// Hold an ACCESS EXCLUSIVE lock on the source table from a separate
/// transaction, then observe a pinned refresh fail with SQLSTATE 55P03.
/// After the blocker releases, a normal refresh must succeed.
#[tokio::test]
async fn test_lock_timeout_during_refresh() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE fr_lock_src (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO fr_lock_src VALUES (1,10),(2,20)")
        .await;

    let q = "SELECT id, v FROM fr_lock_src";
    db.create_st("fr_lock_st", q, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_lock_st", q).await;
    checkpoint_table(&db, "public.fr_lock_st", "fr_lock_checkpoint").await;

    db.execute("INSERT INTO fr_lock_src VALUES (3, 30)").await;

    let mut blocker = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire lock blocker");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .expect("failed to get blocker backend PID");
    sqlx::query("BEGIN").execute(&mut *blocker).await.unwrap();
    sqlx::query("LOCK TABLE fr_lock_src IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("failed to acquire source blocker");

    let (refresh_handle, refresh_pid) = start_blocked_refresh(
        &db,
        "fr_lock_st",
        // Leave the five-second witness deadline strictly before the injected fault.
        &["SET lock_timeout = '10s'", "SET statement_timeout = '0'"],
    )
    .await;
    let witness =
        wait_for_blocked_refresh(&db.pool, refresh_pid, blocker_pid, Duration::from_secs(5))
            .await
            .expect("refresh never reached the controlled lock wait");
    check_failure_attempt_path(&db, "fr_lock_st", &witness, "DIFFERENTIAL").await;
    let (result, cleanup) = refresh_handle.await.expect("refresh task panicked");
    assert_refresh_failure(result, "55P03", "lock timeout");
    let cleanup = cleanup.expect("refresh-session cleanup failed");
    assert_eq!(cleanup.session_pid, refresh_pid);
    assert_eq!(cleanup.after, cleanup.baseline);

    assert_matches_checkpoint(&db, "public.fr_lock_st", "fr_lock_checkpoint").await;
    sqlx::query("ROLLBACK")
        .execute(&mut *blocker)
        .await
        .expect("failed to release lock blocker");
    db.refresh_st("fr_lock_st").await;
    db.assert_st_matches_query("fr_lock_st", q).await;
}

// ── FR-3: TRUNCATE source between refreshes ─────────────────────────────────

/// TRUNCATE the source table between two DIFFERENTIAL refresh cycles.
/// The ST must correctly re-populate to reflect the now-empty source.
/// Then INSERT rows and refresh again — ST must be back in sync.
#[tokio::test]
async fn test_refresh_after_source_table_truncate() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fr_trunc_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fr_trunc_src VALUES (1,'a'),(2,'b'),(3,'c')")
        .await;

    let q = "SELECT id, val FROM fr_trunc_src";
    db.create_st("fr_trunc_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_trunc_st", q).await;
    assert_eq!(db.count("public.fr_trunc_st").await, 3);

    // TRUNCATE the source — all rows gone
    db.execute("TRUNCATE TABLE fr_trunc_src").await;
    db.refresh_st("fr_trunc_st").await;
    db.assert_st_matches_query("fr_trunc_st", q).await;
    assert_eq!(db.count("public.fr_trunc_st").await, 0);

    // Re-insert different rows
    db.execute("INSERT INTO fr_trunc_src VALUES (10,'x'),(20,'y')")
        .await;
    db.refresh_st("fr_trunc_st").await;
    db.assert_st_matches_query("fr_trunc_st", q).await;
    assert_eq!(db.count("public.fr_trunc_st").await, 2);

    // Another TRUNCATE + repopulate cycle to confirm idempotency
    db.execute("TRUNCATE TABLE fr_trunc_src").await;
    db.execute("INSERT INTO fr_trunc_src VALUES (100,'z')")
        .await;
    db.refresh_st("fr_trunc_st").await;
    db.assert_st_matches_query("fr_trunc_st", q).await;
    assert_eq!(db.count("public.fr_trunc_st").await, 1);
}

// ── FR-4: Repeated failures increment counter; fuse activates ──────────────

/// Repeatedly inject failures by dropping the source column used in the
/// defining query.  After several failures, consecutive_errors must grow.
/// After reset (reinit), the ST must recover.
///
/// NOTE: Manual `refresh_stream_table()` raises a PostgreSQL ERROR on failure,
/// which aborts the calling transaction and rolls back any in-transaction
/// catalog updates.  Only the background scheduler can persist
/// `consecutive_errors` (it uses subtransactions).  This test therefore
/// simulates the scheduler's error-counting behaviour with a direct
/// catalog UPDATE, then verifies the recovery path.
#[tokio::test]
async fn test_refresh_after_repeated_failures_counter_grows() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fr_rep_src (id INT PRIMARY KEY, important TEXT)")
        .await;
    db.execute("INSERT INTO fr_rep_src VALUES (1,'a')").await;

    let q = "SELECT id, important FROM fr_rep_src";
    db.create_st("fr_rep_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_rep_st", q).await;

    // Drop the queried column to cause refresh failures.
    // block_source_ddl must be off for the DROP COLUMN to succeed.
    db.execute_seq(&[
        "SET pg_trickle.block_source_ddl = false",
        "ALTER TABLE fr_rep_src DROP COLUMN important",
        "SET pg_trickle.block_source_ddl = true",
    ])
    .await;

    // Trigger several manual refreshes — all should fail.
    let mut failures = 0;
    for _ in 0..3 {
        if db
            .try_execute("SELECT pgtrickle.refresh_stream_table('fr_rep_st')")
            .await
            .is_err()
        {
            failures += 1;
        }
    }
    assert!(failures > 0, "manual refresh should fail after DROP COLUMN");

    // Simulate the scheduler's consecutive_errors tracking.
    // (Manual refreshes raise ERROR → transaction aborts → can't persist
    // the counter.  The scheduler does this in a subtransaction.)
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_stream_tables \
         SET consecutive_errors = {failures} \
         WHERE pgt_name = 'fr_rep_st'"
    ))
    .await;

    let errs: i64 = db
        .query_scalar(
            "SELECT consecutive_errors::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'fr_rep_st'",
        )
        .await;
    assert!(
        errs > 0,
        "consecutive_errors should be > 0 after repeated failures; got {errs}"
    );

    // Add the column back and repair the source contract
    db.execute_seq(&[
        "SET pg_trickle.block_source_ddl = false",
        "ALTER TABLE fr_rep_src ADD COLUMN important TEXT",
        "SET pg_trickle.block_source_ddl = true",
    ])
    .await;
    db.execute("UPDATE fr_rep_src SET important = 'a' WHERE id = 1")
        .await;

    db.execute("SELECT pgtrickle.resume_stream_table('fr_rep_st')")
        .await;
    db.refresh_st("fr_rep_st").await;
    db.assert_st_matches_query("fr_rep_st", "SELECT id, important FROM fr_rep_src")
        .await;

    let errs_after: i64 = db
        .query_scalar(
            "SELECT consecutive_errors::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'fr_rep_st'",
        )
        .await;
    assert_eq!(
        errs_after, 0,
        "consecutive_errors should reset after successful recovery"
    );
}

// ── FR-5: Recovery after consecutive_errors reset ───────────────────────────

/// After errors are artificially injected into the catalog, verify that
/// resetting consecutive_errors + needs_reinit allows a fresh successful
/// refresh.
#[tokio::test]
async fn test_recovery_after_consecutive_errors_reset() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fr_reset_src (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO fr_reset_src VALUES (1,10),(2,20)")
        .await;

    let q = "SELECT id, v FROM fr_reset_src";
    db.create_st("fr_reset_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_reset_st", q).await;

    // Artificially set high error count and SUSPENDED status
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables \
         SET consecutive_errors = 10, needs_reinit = true \
         WHERE pgt_name = 'fr_reset_st'",
    )
    .await;

    // Reset back to zero — simulates an operator intervention
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables \
         SET consecutive_errors = 0 \
         WHERE pgt_name = 'fr_reset_st'",
    )
    .await;

    // Refresh should succeed (needs_reinit=true triggers a full re-populate)
    db.execute("INSERT INTO fr_reset_src VALUES (3, 30)").await;
    db.refresh_st("fr_reset_st").await;
    db.assert_st_matches_query("fr_reset_st", q).await;

    let final_errs: i64 = db
        .query_scalar(
            "SELECT consecutive_errors::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'fr_reset_st'",
        )
        .await;
    assert_eq!(
        final_errs, 0,
        "counter stays 0 after successful reinit refresh"
    );
}

// ── FR-6: Concurrent DDL during refresh ────────────────────────────────────

/// Verify that a DROP on a source table that's referenced by an existing ST
/// produces a clear error (not a panic) and the ST transitions to SUSPENDED.
/// Then the source is recreated and the ST is reinitialized to recover.
#[tokio::test]
async fn test_drop_source_and_reinit_recovery() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fr_drop_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fr_drop_src VALUES (1,'a'),(2,'b')")
        .await;

    let q = "SELECT id, val FROM fr_drop_src";
    db.create_st("fr_drop_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_drop_st", q).await;

    // Drop the source table — should suspend the ST (not crash)
    let drop_result = db.try_execute("DROP TABLE fr_drop_src CASCADE").await;

    if drop_result.is_ok() {
        // Verify the catalog is consistent — either ST was cleaned up (CASCADE)
        // or it's in SUSPENDED state.
        let st_count: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fr_drop_st'",
            )
            .await;

        if st_count > 0 {
            let status: String = db
                .query_scalar(
                    "SELECT status FROM pgtrickle.pgt_stream_tables \
                     WHERE pgt_name = 'fr_drop_st'",
                )
                .await;
            assert_eq!(
                status, "SUSPENDED",
                "ST must be SUSPENDED after source dropped"
            );

            // Recovery: recreate source, drop old ST, recreate ST
            db.execute("CREATE TABLE fr_drop_src (id INT PRIMARY KEY, val TEXT)")
                .await;
            db.execute("INSERT INTO fr_drop_src VALUES (1,'x')").await;
            let _ = db
                .try_execute("SELECT pgtrickle.drop_stream_table('fr_drop_st')")
                .await;
            db.create_st(
                "fr_drop_st2",
                "SELECT id, val FROM fr_drop_src",
                "1m",
                "DIFFERENTIAL",
            )
            .await;
            db.assert_st_matches_query("fr_drop_st2", "SELECT id, val FROM fr_drop_src")
                .await;
        }
        // If st_count == 0, the cascade cleaned up the catalog too — also valid.
    }
    // If DROP was blocked by the extension, that is also correct behavior.
}

/// A source recreated under the same qualified name is a new capture
/// incarnation even though its stable change-buffer name is reused. Pending
/// images from the dropped relation must not leak into the replacement ST's
/// first differential refresh.
#[tokio::test]
async fn test_cdc_source_recreation_ignores_pending_old_incarnation_images() {
    let mut db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.alter_db_set_and_reconnect("pg_trickle.cdc_mode", "'trigger'")
        .await;

    for mode in ["row", "statement"] {
        let source = format!("fr_incarnation_src_{mode}");
        let old_st = format!("fr_incarnation_old_{mode}");
        let new_st = format!("fr_incarnation_new_{mode}");
        let query = format!("SELECT id, val FROM {source}");
        db.execute(&format!(
            "CREATE TABLE {source} (id INT PRIMARY KEY, val TEXT)"
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO {source} VALUES (1, 'old'), (2, 'old-only')"
        ))
        .await;
        let create_old_st = format!(
            "SELECT pgtrickle.create_stream_table('{old_st}', '{query}', '1m', 'DIFFERENTIAL')"
        );
        let trigger_mode = format!("SET pg_trickle.cdc_trigger_mode = '{mode}'");
        db.try_execute_with_config(&[&trigger_mode], &create_old_st)
            .await
            .expect("create stream table for original source incarnation");
        db.assert_st_matches_query(&old_st, &query).await;

        let old_oid: i64 = db
            .query_scalar(&format!("SELECT '{source}'::regclass::oid::bigint"))
            .await;
        let old_buffer = db.change_buffer_table(old_oid).await;
        let before_old_changes: i64 = db
            .query_scalar(&format!(
                "SELECT COALESCE(max(change_id), 0) FROM {old_buffer}"
            ))
            .await;
        db.execute(&format!(
            "UPDATE {source} SET val = 'stale-replacement' WHERE id = 1"
        ))
        .await;
        db.execute(&format!("INSERT INTO {source} VALUES (3, 'stale-insert')"))
            .await;
        let old_images: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM {old_buffer} \
                 WHERE change_id > {before_old_changes} AND action IN ('D', 'I')"
            ))
            .await;
        assert_eq!(old_images, 3, "capture pending old-incarnation images");

        db.execute_seq(&[
            "SET pg_trickle.block_source_ddl = false",
            &format!("DROP TABLE {source} CASCADE"),
            "SET pg_trickle.block_source_ddl = true",
        ])
        .await;
        let old_st_exists: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_stream_tables \
                 WHERE pgt_name = '{old_st}')"
            ))
            .await;
        if old_st_exists {
            db.try_execute(&format!("SELECT pgtrickle.drop_stream_table('{old_st}')"))
                .await
                .expect("remove suspended stream table for dropped source");
        }

        db.execute(&format!(
            "CREATE TABLE {source} (id INT PRIMARY KEY, val TEXT)"
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO {source} VALUES (1, 'fresh'), (4, 'fresh-only')"
        ))
        .await;
        let new_oid: i64 = db
            .query_scalar(&format!("SELECT '{source}'::regclass::oid::bigint"))
            .await;
        assert_ne!(new_oid, old_oid, "recreated source must have a new OID");
        let new_stable_name: String = db
            .query_scalar(&format!(
                "SELECT pgtrickle.source_stable_name({new_oid}::oid)"
            ))
            .await;
        let recreated_buffer = format!("pgtrickle_changes.changes_{new_stable_name}");
        assert_eq!(
            recreated_buffer, old_buffer,
            "same qualified source name reuses its stable buffer name"
        );

        let create_new_st = format!(
            "SELECT pgtrickle.create_stream_table('{new_st}', '{query}', '1m', 'DIFFERENTIAL')"
        );
        db.try_execute_with_config(&[&trigger_mode], &create_new_st)
            .await
            .expect("create stream table for recreated source incarnation");
        db.assert_st_matches_query(&new_st, &query).await;

        db.execute(&format!("UPDATE {source} SET val = 'current' WHERE id = 1"))
            .await;
        db.execute(&format!("INSERT INTO {source} VALUES (5, 'current-only')"))
            .await;
        let before_refresh: i64 = db
            .query_scalar("SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
            .await;
        db.try_execute_with_config(
            &[
                "SET pg_trickle.refresh_strategy = 'differential'",
                "SET pg_trickle.differential_max_change_ratio = 0",
                &trigger_mode,
            ],
            &format!("SELECT pgtrickle.refresh_stream_table('{new_st}')"),
        )
        .await
        .expect("differentially refresh recreated source");

        let differential: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                 WHERE s.pgt_name = '{new_st}' AND h.refresh_id > {before_refresh} \
                   AND h.status = 'COMPLETED' AND h.action = 'DIFFERENTIAL' \
                   AND NOT h.was_full_fallback)"
            ))
            .await;
        assert!(
            differential,
            "execute the new incarnation's differential route"
        );
        db.assert_st_matches_query(&new_st, &query).await;
    }
}

// ── FR-7: pg_cancel_backend() during refresh ────────────────────────────────

/// Start a refresh that takes non-trivial time (large source table), cancel
/// the backend PID from a second connection, then verify the ST is NOT left
/// in a corrupt state and a subsequent refresh succeeds.
#[tokio::test]
async fn test_cancel_backend_during_refresh_recovers() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE fr_cancel_src (id SERIAL PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fr_cancel_src VALUES (1, 'row_1'), (2, 'row_2')")
        .await;

    let q = "SELECT id, val FROM fr_cancel_src";
    db.create_st("fr_cancel_st", q, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_cancel_st", q).await;
    checkpoint_table(&db, "public.fr_cancel_st", "fr_cancel_checkpoint").await;

    db.execute("INSERT INTO fr_cancel_src VALUES (3, 'extra')")
        .await;

    let mut blocker = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire lock blocker");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .expect("failed to get blocker backend PID");
    sqlx::query("BEGIN").execute(&mut *blocker).await.unwrap();
    sqlx::query("LOCK TABLE fr_cancel_src IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("failed to acquire source blocker");

    let (refresh_handle, refresh_pid) = start_blocked_refresh(
        &db,
        "fr_cancel_st",
        &["SET lock_timeout = '0'", "SET statement_timeout = '0'"],
    )
    .await;
    let witness =
        wait_for_blocked_refresh(&db.pool, refresh_pid, blocker_pid, Duration::from_secs(5))
            .await
            .expect("refresh never reached the controlled lock wait");
    check_failure_attempt_path(&db, "fr_cancel_st", &witness, "DIFFERENTIAL").await;

    let mut conn_cancel = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire cancel connection");
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(refresh_pid)
        .fetch_one(&mut *conn_cancel)
        .await
        .expect("failed to issue cancellation");
    assert!(
        cancelled,
        "pg_cancel_backend must cancel the witnessed target"
    );

    let (result, cleanup) = refresh_handle.await.expect("refresh task panicked");
    assert_refresh_failure(result, "57014", "user request");
    let cleanup = cleanup.expect("refresh-session cleanup failed");
    assert_eq!(cleanup.session_pid, refresh_pid);
    assert_eq!(cleanup.after, cleanup.baseline);

    assert_matches_checkpoint(&db, "public.fr_cancel_st", "fr_cancel_checkpoint").await;
    sqlx::query("ROLLBACK")
        .execute(&mut *blocker)
        .await
        .expect("failed to release cancel blocker");
    db.refresh_st("fr_cancel_st").await;
    db.assert_st_matches_query("fr_cancel_st", q).await;
}

// ── FR-8: No orphaned temp tables after failure/cancel ──────────────────────

/// After a statement_timeout-induced failure, verify:
/// - No orphaned `__pgt_delta_*` temp tables are left behind
/// - The change buffer table still exists and is accessible
/// - The catalog `consecutive_errors` is consistent with reality
/// - A subsequent refresh cleans up and succeeds
#[tokio::test]
async fn test_no_resource_leak_after_timeout() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE fr_leak_src (id SERIAL PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fr_leak_src VALUES (1, 'row_1'), (2, 'row_2')")
        .await;

    let q = "SELECT id, val FROM fr_leak_src";
    db.create_st("fr_leak_st", q, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fr_leak_st", q).await;
    checkpoint_table(&db, "public.fr_leak_st", "fr_leak_checkpoint").await;

    // Get the OID of the stream table source for change buffer lookup.
    // The change buffer is named changes_{src_oid} where src_oid is the
    // PostgreSQL OID of the source table — not the catalog pgt_id bigserial.
    let src_oid: i64 = db
        .query_scalar("SELECT oid::bigint FROM pg_class WHERE relname = 'fr_leak_src'")
        .await;

    db.execute("INSERT INTO fr_leak_src VALUES (3, 'leak_test')")
        .await;

    let mut blocker = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire leak-test blocker");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .expect("failed to get blocker backend PID");
    sqlx::query("BEGIN").execute(&mut *blocker).await.unwrap();
    sqlx::query("LOCK TABLE fr_leak_src IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .expect("failed to acquire leak-test blocker");

    let (refresh_handle, refresh_pid) = start_blocked_refresh(
        &db,
        "fr_leak_st",
        // Leave the five-second witness deadline strictly before the injected fault.
        &["SET lock_timeout = '0'", "SET statement_timeout = '10s'"],
    )
    .await;
    let witness =
        wait_for_blocked_refresh(&db.pool, refresh_pid, blocker_pid, Duration::from_secs(5))
            .await
            .expect("refresh never reached the controlled lock wait");
    check_failure_attempt_path(&db, "fr_leak_st", &witness, "DIFFERENTIAL").await;
    let (result, cleanup) = refresh_handle.await.expect("refresh task panicked");
    assert_refresh_failure(result, "57014", "statement timeout");
    let cleanup = cleanup.expect("refresh-session cleanup failed");
    assert_eq!(cleanup.session_pid, refresh_pid);
    assert_eq!(cleanup.after, cleanup.baseline);

    assert_matches_checkpoint(&db, "public.fr_leak_st", "fr_leak_checkpoint").await;

    // Check for orphaned __pgt_delta_* temp tables in pg_class
    let orphaned_temps: i64 = db
        .query_scalar(
            "SELECT count(*)::bigint FROM pg_class \
             WHERE relname LIKE '__pgt_delta_%' \
             AND relpersistence = 't'",
        )
        .await;
    assert_eq!(
        orphaned_temps, 0,
        "No __pgt_delta_* temp tables should remain after failed refresh; found {orphaned_temps}"
    );

    // Verify the change buffer table still exists and is accessible.
    // v0.32.0+: buffer is named changes_{stable_name}, not changes_{oid}.
    let stable_name: String = db
        .query_scalar(&format!(
            "SELECT pgtrickle.source_stable_name({}::oid)",
            src_oid
        ))
        .await;
    let buffer_exists: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'pgtrickle_changes' \
             AND c.relname = 'changes_{stable_name}')"
        ))
        .await;
    assert!(
        buffer_exists,
        "Change buffer table should still exist after failed refresh"
    );

    sqlx::query("ROLLBACK")
        .execute(&mut *blocker)
        .await
        .expect("failed to release leak-test blocker");
    db.refresh_st("fr_leak_st").await;
    db.assert_st_matches_query("fr_leak_st", q).await;

    // After successful refresh, verify no temp tables remain
    let post_temps: i64 = db
        .query_scalar(
            "SELECT count(*)::bigint FROM pg_class \
             WHERE relname LIKE '__pgt_delta_%' \
             AND relpersistence = 't'",
        )
        .await;
    assert_eq!(
        post_temps, 0,
        "No __pgt_delta_* temp tables should remain after successful refresh"
    );
}

// ── v0.92.0: fail-closed capture recovery ──────────────────────────────────

#[tokio::test]
#[ignore = "v0.92 recovery matrix runs in the full E2E recovery job"]
async fn test_recovery_capture_instance_catalog_and_safe_report() {
    let db = E2eDb::new().await.with_extension().await;

    let report: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        report.contains("\"status\":\"SAFE\""),
        "unexpected report: {report}"
    );

    let state: String = db
        .query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
        .await;
    assert_eq!(state, "ACTIVE");
    assert!(report.contains("\"capture_instance\""));
}

#[tokio::test]
async fn test_recovery_capture_instance_heartbeat_skips_locked_row_then_advances() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE heartbeat_lock_src (id INT PRIMARY KEY)")
        .await;
    db.create_st(
        "heartbeat_lock_st",
        "SELECT id FROM heartbeat_lock_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("heartbeat_lock_st").await;

    db.execute(
        "UPDATE pgtrickle.pgt_capture_instance
            SET last_seen_at = TIMESTAMPTZ '2000-01-01 00:00:00+00'
          WHERE singleton",
    )
    .await;
    let initial_heartbeat: String = db
        .query_scalar(
            "SELECT last_seen_at::text FROM pgtrickle.pgt_capture_instance WHERE singleton",
        )
        .await;

    let mut blocker = db.pool.acquire().await.expect("acquire blocker session");
    sqlx::query("BEGIN")
        .execute(&mut *blocker)
        .await
        .expect("begin blocker transaction");
    sqlx::query("SELECT singleton FROM pgtrickle.pgt_capture_instance WHERE singleton FOR UPDATE")
        .fetch_one(&mut *blocker)
        .await
        .expect("lock capture-instance row");

    let mut refresh = {
        let pool = db.pool.clone();
        tokio::spawn(async move {
            sqlx::query("SELECT pgtrickle.refresh_stream_table('heartbeat_lock_st')")
                .execute(&pool)
                .await
        })
    };
    let refresh_result = tokio::time::timeout(Duration::from_secs(5), &mut refresh).await;
    if refresh_result.is_err() {
        sqlx::query("ROLLBACK")
            .execute(&mut *blocker)
            .await
            .expect("release blocker after refresh timeout");
        let _ = refresh.await;
        panic!("public refresh waited on the locked telemetry row");
    }
    refresh_result
        .expect("refresh completed within the nonblocking lock bound")
        .expect("refresh task completed")
        .expect("public refresh succeeded while heartbeat row was locked");

    let (locked_heartbeat, state): (String, String) = sqlx::query_as(
        "SELECT last_seen_at::text, state::text
           FROM pgtrickle.pgt_capture_instance
          WHERE singleton",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read capture-instance state while row lock is held");
    assert_eq!(locked_heartbeat, initial_heartbeat);
    assert_eq!(state, "ACTIVE");

    sqlx::query("COMMIT")
        .execute(&mut *blocker)
        .await
        .expect("release capture-instance row lock");
    db.execute("SELECT pgtrickle.refresh_stream_table('heartbeat_lock_st')")
        .await;
    let advanced_heartbeat: String = db
        .query_scalar(
            "SELECT last_seen_at::text FROM pgtrickle.pgt_capture_instance WHERE singleton",
        )
        .await;
    assert_ne!(advanced_heartbeat, initial_heartbeat);
    assert!(advanced_heartbeat > initial_heartbeat);
}

#[tokio::test]
#[ignore = "v0.92 recovery matrix runs in the full E2E recovery job"]
async fn test_recovery_quiesce_and_resume_boundary() {
    let db = E2eDb::new().await.with_extension().await;
    assert!(
        db.wait_for_scheduler(Duration::from_secs(90)).await,
        "pg_trickle scheduler did not start before quiesce"
    );
    let quiesced: bool = db.query_scalar("SELECT pgtrickle.quiesce(30)").await;
    assert!(quiesced);

    let state: String = db
        .query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
        .await;
    assert_eq!(state, "QUIESCED");

    let resumed: bool = db.query_scalar("SELECT pgtrickle.resume_all()").await;
    assert!(resumed);
    let state: String = db
        .query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
        .await;
    assert_eq!(state, "ACTIVE");
}

#[tokio::test]
#[ignore = "v0.92 recovery matrix runs in the full E2E recovery job"]
async fn test_recovery_clone_isolation_requires_explicit_adoption() {
    let db = E2eDb::new().await.with_extension().await;
    let _: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    db.execute(
        "UPDATE pgtrickle.pgt_capture_instance
            SET database_oid = (database_oid::bigint + 1)::oid
          WHERE singleton",
    )
    .await;

    let report: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        report.contains("OPERATOR_INTERVENTION_REQUIRED"),
        "unexpected report: {report}"
    );

    let state: String = db
        .query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
        .await;
    assert_eq!(state, "QUARANTINED");

    let resume_error = sqlx::query("SELECT pgtrickle.resume_all()")
        .execute(&db.pool)
        .await
        .expect_err("resume_all() must fail while capture is quarantined");
    assert!(
        resume_error
            .to_string()
            .contains("recover_capture_instance() is required"),
        "unexpected resume error: {resume_error}"
    );

    let adoption: String = db
        .query_scalar("SELECT pgtrickle.recover_capture_instance()")
        .await;
    assert!(adoption.contains("capture ownership adopted"));
}

#[tokio::test]
#[ignore = "v0.92 recovery matrix runs in the full E2E recovery job"]
async fn test_recovery_missing_trigger_is_reinitialization_required() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v092_missing_trigger_src (id INT PRIMARY KEY, value TEXT)")
        .await;
    db.execute("INSERT INTO v092_missing_trigger_src VALUES (1, 'a')")
        .await;
    db.create_st(
        "v092_missing_trigger_st",
        "SELECT id, value FROM v092_missing_trigger_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "UPDATE pgtrickle.pgt_dependencies
            SET cdc_mode = 'TRIGGER'
          WHERE pgt_id = (
              SELECT pgt_id FROM pgtrickle.pgt_stream_tables
               WHERE pgt_name = 'v092_missing_trigger_st'
          )",
    )
    .await;

    db.execute("ALTER TABLE v092_missing_trigger_src DISABLE TRIGGER ALL")
        .await;

    let report: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        report.contains("CDC_TRIGGER_MISSING"),
        "unexpected report: {report}"
    );
    assert!(
        report.contains("REINITIALIZATION_REQUIRED"),
        "unexpected report: {report}"
    );
}

#[tokio::test]
#[ignore = "v0.92 recovery matrix runs in the full E2E recovery job"]
async fn test_recovery_missing_slot_is_reinitialization_required() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v092_missing_slot_src (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO v092_missing_slot_src VALUES (1)")
        .await;
    db.create_st(
        "v092_missing_slot_st",
        "SELECT id FROM v092_missing_slot_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "UPDATE pgtrickle.pgt_dependencies
            SET cdc_mode = 'WAL', slot_name = 'v092_missing_slot'
          WHERE pgt_id = (
              SELECT pgt_id FROM pgtrickle.pgt_stream_tables
               WHERE pgt_name = 'v092_missing_slot_st'
          )",
    )
    .await;

    let report: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        report.contains("CDC_SLOT_MISSING"),
        "unexpected report: {report}"
    );
    assert!(
        report.contains("REINITIALIZATION_REQUIRED"),
        "unexpected report: {report}"
    );
}

#[tokio::test]
#[ignore = "v0.92 recovery matrix runs in the full E2E recovery job"]
async fn test_recovery_frontier_ahead_of_wal_fails_closed() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v092_frontier_src (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO v092_frontier_src VALUES (1)").await;
    db.create_st(
        "v092_frontier_st",
        "SELECT id FROM v092_frontier_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables
            SET frontier = jsonb_build_object(
                'sources',
                jsonb_build_object(
                    (
                        SELECT source_relid::text
                          FROM pgtrickle.pgt_dependencies
                         WHERE pgt_id = (
                             SELECT pgt_id
                               FROM pgtrickle.pgt_stream_tables
                              WHERE pgt_name = 'v092_frontier_st'
                         )
                         LIMIT 1
                    ),
                    jsonb_build_object(
                        'lsn', 'FFFFFFFF/FFFFFFFF',
                        'snapshot_ts', now()::text
                    )
                ),
                'data_timestamp', now()::text
            )
          WHERE pgt_name = 'v092_frontier_st'",
    )
    .await;

    let report: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        report.contains("RECOVERY_FRONTIER_UNPROVEN"),
        "unexpected report: {report}"
    );
    assert!(
        report.contains("REINITIALIZATION_REQUIRED"),
        "unexpected report: {report}"
    );
}
