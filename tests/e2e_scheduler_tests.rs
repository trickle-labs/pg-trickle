//! v0.62.0: Full E2E tests for scheduler PERF-1 fanout cache and
//! API-1/2 per-node pause/resume control.
//!
//! These tests require the background scheduler (`shared_preload_libraries`)
//! and can only run in the full E2E harness (just test-e2e).

mod e2e;

use e2e::E2eDb;
use std::time::Duration;

// ── Helpers ────────────────────────────────────────────────────────────────

async fn configure_fast_scheduler(db: &E2eDb) {
    db.execute("ALTER SYSTEM SET pg_trickle.scheduler_interval_ms = 100")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.min_schedule_seconds = 1")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.auto_backoff = off")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.scheduler_interval_ms", "100")
        .await;
    db.wait_for_setting("pg_trickle.min_schedule_seconds", "1")
        .await;

    let sched_running = db.wait_for_scheduler(Duration::from_secs(90)).await;
    assert!(
        sched_running,
        "pg_trickle scheduler did not appear within 90 s"
    );
}

async fn scheduler_load_deferrals(db: &E2eDb) -> u64 {
    let detail: String = db
        .query_scalar(
            "SELECT detail FROM pgtrickle.health_check() \
             WHERE check_name = 'scheduler_load'",
        )
        .await;
    detail
        .split_once("cumulative_deferrals=")
        .and_then(|(_, count)| count.split(';').next())
        .and_then(|count| count.parse().ok())
        .expect("scheduler_load detail contains cumulative deferrals")
}

#[tokio::test]
async fn test_scheduler_idle_polling_clients_do_not_trigger_load_shedding() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0.8", "0.8")
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let before = scheduler_load_deferrals(&db).await;
    let pool = db.pool.clone();
    let poller = tokio::spawn(async move {
        loop {
            sqlx::query("SELECT pg_sleep(0.01)")
                .execute(&pool)
                .await
                .expect("run background-poll probe");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    });
    tokio::time::sleep(Duration::from_secs(6)).await;
    poller.abort();
    let _ = poller.await;

    let after = scheduler_load_deferrals(&db).await;
    assert!(
        after.saturating_sub(before) <= 5,
        "briefly active polling clients should not keep the scheduler deferred: {before} -> {after}"
    );
}

#[tokio::test]
async fn test_scheduler_prunes_expired_jobs_during_runtime() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_job_retention_seconds", "60", "60")
        .await;

    let job_id: i64 = db
        .query_scalar(
            "INSERT INTO pgtrickle.pgt_scheduler_jobs \
                (dag_version, unit_key, unit_kind, member_pgt_ids, root_pgt_id, \
                 status, scheduler_pid, finished_at) \
             VALUES (1, 'retention-test', 'singleton', ARRAY[]::bigint[], 0, \
                     'SUCCEEDED', pg_backend_pid(), now() - interval '2 hours') \
             RETURNING job_id",
        )
        .await;
    let pruned = db
        .wait_for_condition(
            "runtime scheduler job pruning",
            &format!(
                "SELECT NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs WHERE job_id = {job_id})"
            ),
            Duration::from_secs(10),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        pruned,
        "expired terminal jobs should be pruned after startup"
    );
}

#[tokio::test]
async fn test_scheduler_retries_full_when_upstream_is_locked() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.enable_fused_refresh", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.execute("CREATE TABLE lock_src (id INT PRIMARY KEY, amount INT NOT NULL)")
        .await;
    db.execute("INSERT INTO lock_src VALUES (1, 10)").await;
    db.create_st(
        "lock_up",
        "SELECT id, amount FROM lock_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st("lock_down", "SELECT id, amount FROM lock_up", "1h", "FULL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['lock_up', 'lock_down'])")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'before_upstream_lock'",
        "before_upstream_lock",
    )
    .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_for_table",
        "'lock_down'",
        "lock_down",
    )
    .await;

    let down_id: i32 = db
        .query_scalar(
            "SELECT pgt_id::int FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'lock_down'",
        )
        .await;
    let before: i64 = db
        .query_scalar("SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    let mut barrier = db.pool.acquire().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier)
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_lock($1, 5)")
        .bind(down_id)
        .execute(&mut *barrier)
        .await
        .unwrap();
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = true WHERE pgt_name = 'lock_down'",
    )
    .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['lock_down'])")
        .await;
    let blocked = format!(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name LIKE 'pgt_atomicity:{down_id}:before_upstream_lock:%' AND wait_event_type = 'Lock' AND {blocker_pid} = ANY(pg_blocking_pids(pid)))"
    );
    assert!(
        db.wait_for_condition(
            "scheduler upstream lock barrier",
            &blocked,
            Duration::from_secs(60),
            Duration::from_millis(50)
        )
        .await
    );
    let scheduler_pid: i32 = db.query_scalar(&format!("SELECT pid FROM pg_stat_activity WHERE application_name LIKE 'pgt_atomicity:{down_id}:before_upstream_lock:%' AND {blocker_pid} = ANY(pg_blocking_pids(pid)) LIMIT 1")).await;
    db.execute("INSERT INTO lock_src VALUES (2, 20)").await;
    let mut upstream = db.pool.begin().await.unwrap();
    sqlx::query(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'lock_up' FOR UPDATE",
    )
    .execute(&mut *upstream)
    .await
    .unwrap();
    sqlx::query("SELECT pg_advisory_unlock($1, 5)")
        .bind(down_id)
        .execute(&mut *barrier)
        .await
        .unwrap();
    let cleared = format!(
        "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = {scheduler_pid} AND application_name LIKE 'pgt_atomicity:{down_id}:before_upstream_lock:%')"
    );
    assert!(
        db.wait_for_condition(
            "scheduler skips locked upstream",
            &cleared,
            Duration::from_secs(30),
            Duration::from_millis(50)
        )
        .await
    );
    let completed: i64 = db.query_scalar(&format!("SELECT count(*) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'lock_down' AND h.refresh_id > {before} AND h.status = 'COMPLETED'")).await;
    assert_eq!(completed, 0);
    sqlx::query("SELECT pgtrickle.refresh_stream_table('lock_up')")
        .execute(&mut *upstream)
        .await
        .unwrap();
    upstream.commit().await.unwrap();
    db.alter_system_set_and_wait("pg_trickle.test_chaos_for_table", "''", "")
        .await;
    let completed = format!(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'lock_down' AND h.refresh_id > {before} AND h.initiated_by = 'SCHEDULER' AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED')"
    );
    assert!(
        db.wait_for_condition(
            "scheduled reinitialization after upstream commit",
            &completed,
            Duration::from_secs(60),
            Duration::from_millis(50)
        )
        .await
    );
    let rows: Vec<(i32, i32)> = sqlx::query_as("SELECT id, amount FROM lock_down ORDER BY id")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10), (2, 20)]);
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'before_apply'",
        "before_apply",
    )
    .await;
}

/// An ERROR raised inside a sequential (inline) scheduled FULL refresh must
/// fail only that refresh. Previously, the ERROR was re-raised as a Rust panic
/// through the scheduler's PostgreSQL exception boundary (`extern "C"`),
/// aborting the scheduler process and forcing cluster-wide crash recovery.
#[tokio::test]
async fn test_scheduler_inline_full_refresh_lock_timeout_does_not_crash_server() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.scheduled_lock_timeout_ms", "500", "500")
        .await;
    db.execute("CREATE TABLE inline_lt_src (id INT PRIMARY KEY, amount INT NOT NULL)")
        .await;
    db.execute("INSERT INTO inline_lt_src VALUES (1, 10)").await;
    db.create_st(
        "inline_lt_st",
        "SELECT id, amount FROM inline_lt_src",
        "1s",
        "FULL",
    )
    .await;

    let scheduler_pid_before: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE backend_type = 'pg_trickle scheduler' \
               AND datname = current_database() \
             LIMIT 1",
        )
        .await;

    // A reader holding ACCESS SHARE on the storage table blocks the TRUNCATE
    // that every FULL refresh starts with, until lock_timeout expires.
    let mut reader = db.pool.begin().await.unwrap();
    sqlx::query("SELECT count(*) FROM inline_lt_st")
        .execute(&mut *reader)
        .await
        .unwrap();
    db.execute("INSERT INTO inline_lt_src VALUES (2, 20)").await;

    let failed = "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                  JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                  WHERE s.pgt_name = 'inline_lt_st' AND h.status = 'FAILED')";
    assert!(
        db.wait_for_condition(
            "scheduled FULL refresh fails on lock timeout",
            failed,
            Duration::from_secs(60),
            Duration::from_millis(100)
        )
        .await
    );

    // Verify SQLSTATE 55P03 and retryable LOCK_TIMEOUT classification are
    // preserved across the FFI boundary.
    let (error_code, error_sqlstate, retryable): (Option<String>, Option<String>, Option<bool>) =
        sqlx::query_as(
            "SELECT h.error_code, h.error_sqlstate, h.retryable \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_name = 'inline_lt_st' AND h.status = 'FAILED' \
             ORDER BY h.refresh_id DESC \
             LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        error_sqlstate.as_deref(),
        Some("55P03"),
        "expected lock_timeout SQLSTATE 55P03 to be preserved"
    );
    assert_eq!(
        error_code.as_deref(),
        Some("LOCK_TIMEOUT"),
        "expected LOCK_TIMEOUT failure classification"
    );
    assert_eq!(
        retryable,
        Some(true),
        "expected lock timeout failure to be classified as retryable"
    );

    // A crash of the scheduler makes the postmaster terminate every backend,
    // so both the reader connection and the scheduler PID must survive.
    sqlx::query("SELECT 1")
        .execute(&mut *reader)
        .await
        .expect("the reader connection must survive the failed scheduled refresh");
    let scheduler_pid_after: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE backend_type = 'pg_trickle scheduler' \
               AND datname = current_database() \
             LIMIT 1",
        )
        .await;
    assert_eq!(
        scheduler_pid_after, scheduler_pid_before,
        "scheduler PID must remain unchanged after inline lock_timeout failure"
    );

    reader.rollback().await.unwrap();

    let converged = "SELECT count(*) = 2 FROM inline_lt_st";
    assert!(
        db.wait_for_condition(
            "scheduled FULL refresh succeeds once the lock is released",
            converged,
            Duration::from_secs(60),
            Duration::from_millis(100)
        )
        .await
    );

    let rows: Vec<(i32, i32)> = sqlx::query_as("SELECT id, amount FROM inline_lt_st ORDER BY id")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 10), (2, 20)]);
}

/// An ERROR during the INSERT phase after TRUNCATE in a sequential scheduled
/// FULL refresh must not crash the scheduler and must roll back the
/// subtransaction so pre-existing materialized rows are preserved.
#[tokio::test]
async fn test_scheduler_inline_full_refresh_insert_error_rolls_back_partial_refresh() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.execute("CREATE TABLE inline_err_src (id INT PRIMARY KEY, divisor INT NOT NULL)")
        .await;
    db.execute("INSERT INTO inline_err_src VALUES (1, 10)")
        .await;
    db.create_st(
        "inline_err_st",
        "SELECT id, 100 / divisor AS ratio FROM inline_err_src",
        "1s",
        "FULL",
    )
    .await;

    let initial_rows: Vec<(i32, i32)> =
        sqlx::query_as("SELECT id, ratio FROM inline_err_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(initial_rows, vec![(1, 10)]);

    let scheduler_pid_before: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE backend_type = 'pg_trickle scheduler' \
               AND datname = current_database() \
             LIMIT 1",
        )
        .await;

    // Trigger a division_by_zero (22012) during the INSERT that follows
    // TRUNCATE inside with_stream_owner.
    db.execute("INSERT INTO inline_err_src VALUES (2, 0)").await;

    let failed = "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                  JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                  WHERE s.pgt_name = 'inline_err_st' AND h.status = 'FAILED')";
    assert!(
        db.wait_for_condition(
            "scheduled FULL refresh fails on division_by_zero during INSERT",
            failed,
            Duration::from_secs(60),
            Duration::from_millis(100)
        )
        .await
    );

    let (error_sqlstate, retryable): (Option<String>, Option<bool>) = sqlx::query_as(
        "SELECT h.error_sqlstate, h.retryable \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'inline_err_st' AND h.status = 'FAILED' \
         ORDER BY h.refresh_id DESC \
         LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        error_sqlstate.as_deref(),
        Some("22012"),
        "expected division_by_zero SQLSTATE 22012 to be preserved"
    );
    assert_eq!(
        retryable,
        Some(false),
        "expected division_by_zero to be classified as non-retryable"
    );

    // The subtransaction rollback must undo TRUNCATE so row (1, 10) remains.
    let rows_after_failure: Vec<(i32, i32)> =
        sqlx::query_as("SELECT id, ratio FROM inline_err_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        rows_after_failure,
        vec![(1, 10)],
        "TRUNCATE must be rolled back when INSERT raises an error"
    );

    let scheduler_pid_after: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE backend_type = 'pg_trickle scheduler' \
               AND datname = current_database() \
             LIMIT 1",
        )
        .await;
    assert_eq!(
        scheduler_pid_after, scheduler_pid_before,
        "scheduler PID must remain unchanged after inline INSERT error"
    );

    // Fix the offending row, reactivate the stream table from ERROR state,
    // and verify the scheduler converges to the exact expected rows.
    db.execute("UPDATE inline_err_src SET divisor = 5 WHERE id = 2")
        .await;
    db.alter_st("inline_err_st", "status => 'ACTIVE'").await;
    let converged = "SELECT count(*) = 2 FROM inline_err_st";
    assert!(
        db.wait_for_condition(
            "scheduled FULL refresh converges after fixing bad source row",
            converged,
            Duration::from_secs(60),
            Duration::from_millis(100)
        )
        .await
    );
    let final_rows: Vec<(i32, i32)> =
        sqlx::query_as("SELECT id, ratio FROM inline_err_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(final_rows, vec![(1, 10), (2, 20)]);
}

async fn assert_clock_dependent_refresh(mode: &str, schedule_kind: &str) {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.execute("CREATE TABLE clock_src (id INT PRIMARY KEY, expires_at TIMESTAMPTZ NOT NULL)")
        .await;
    db.execute("INSERT INTO clock_src VALUES (1, clock_timestamp() + interval '5 seconds')")
        .await;
    let query = "SELECT id FROM clock_src WHERE expires_at > CURRENT_TIMESTAMP";
    let schedule = if schedule_kind == "cron" {
        "0 * * * *"
    } else {
        "1h"
    };
    db.create_st("clock_st", query, schedule, mode).await;
    db.create_st("clock_control", "SELECT id FROM clock_src", "1h", "FULL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['clock_st', 'clock_control'])")
        .await;
    if schedule_kind == "interval" {
        db.alter_st("clock_st", "target_freshness => '1 hour'")
            .await;
    }
    assert_eq!(db.count("clock_st").await, 1);
    assert_eq!(db.pgt_status("clock_st").await.1, "FULL");
    db.execute("DELETE FROM pgtrickle.pgt_refresh_history")
        .await;
    assert!(
        db.wait_for_condition(
            "source row expired without writes",
            "SELECT clock_timestamp() >= expires_at FROM clock_src",
            Duration::from_secs(15),
            Duration::from_millis(50),
        )
        .await
    );
    // Make every schedule observably due after expiry, without source writes.
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours'",
    )
    .await;
    if schedule_kind == "interval" {
        db.execute("UPDATE pgtrickle.pgt_freshness_controller_state SET next_due_at = now() - interval '1 second'")
            .await;
    }
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['clock_st', 'clock_control'])")
        .await;
    assert!(db.wait_for_condition(
        "scheduler due-time witness",
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'clock_control' AND h.status = 'COMPLETED')",
        Duration::from_secs(90),
        Duration::from_millis(50),
    ).await);
    let refreshed = db
        .wait_for_condition(
            "clock-dependent scheduled expiry",
            "SELECT NOT EXISTS(SELECT 1 FROM clock_st)",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await;
    if refreshed && schedule_kind == "interval" {
        // Witness another tick while the controller's original due time is past.
        db.execute("UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours' WHERE pgt_name = 'clock_control'")
            .await;
        assert!(db.wait_for_condition(
            "second scheduler tick before next clock interval",
            "SELECT count(*) >= 2 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'clock_control' AND h.status = 'COMPLETED'",
            Duration::from_secs(90),
            Duration::from_millis(50),
        ).await);
        let refreshes: i64 = db.query_scalar("SELECT count(*) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'clock_st' AND h.status = 'COMPLETED'").await;
        assert_eq!(
            refreshes, 1,
            "clock reevaluation must wait for its next interval"
        );
    }
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['clock_st', 'clock_control'])")
        .await;
    let witness: String = db.query_scalar(
        "SELECT jsonb_build_object('now', clock_timestamp(), 'source', (SELECT jsonb_agg(s) FROM clock_src s), 'materialized', (SELECT count(*) FROM clock_st), 'expected', (SELECT count(*) FROM clock_src WHERE expires_at > CURRENT_TIMESTAMP), 'metadata', (SELECT jsonb_agg(jsonb_build_object('name', pgt_name, 'mode', refresh_mode, 'schedule', schedule, 'target', target_freshness_mode, 'last_refresh_at', last_refresh_at)) FROM pgtrickle.pgt_stream_tables), 'history', (SELECT jsonb_agg(jsonb_build_object('action', action, 'status', status)) FROM pgtrickle.pgt_refresh_history))::text"
    ).await;
    eprintln!("clock refresh witness ({mode}, {schedule_kind}): {witness}");
    assert_eq!(db.count("clock_src").await, 1);
    let control_action: String = db.query_scalar("SELECT h.action FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'clock_control' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(
        control_action, "NO_DATA",
        "source-only FULL must stay cheap"
    );
    assert!(refreshed, "scheduled output stayed stale: {witness}");
    db.assert_st_matches_query("clock_st", query).await;
    let action: String = db.query_scalar("SELECT h.action FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'clock_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id LIMIT 1").await;
    assert_eq!(action, "FULL", "{witness}");
}

#[tokio::test]
async fn test_scheduler_clock_auto_duration_expires_without_writes() {
    assert_clock_dependent_refresh("AUTO", "duration").await;
}

#[tokio::test]
async fn test_scheduler_clock_full_duration_expires_without_writes() {
    assert_clock_dependent_refresh("FULL", "duration").await;
}

#[tokio::test]
async fn test_scheduler_clock_auto_cron_expires_without_writes() {
    assert_clock_dependent_refresh("AUTO", "cron").await;
}

#[tokio::test]
async fn test_scheduler_clock_auto_interval_expires_without_writes() {
    assert_clock_dependent_refresh("AUTO", "interval").await;
}

// Keep schedules long and explicitly make each pass due so observations cannot
// race another refresh. Verify the empty post-baseline cut separately from a
// genuine differential pass driven by a new upstream write.
async fn assert_scheduler_baseline_does_not_replay(baseline: &str, change_upstream: bool) {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    // Keep quiet upstream work in the same tick as load-shed-exempt reinitialization.
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;

    db.execute("CREATE TABLE replay_src (id INT PRIMARY KEY, grp INT NOT NULL)")
        .await;
    db.execute("INSERT INTO replay_src VALUES (1, 1), (2, 1)")
        .await;
    db.create_st("replay_up", "SELECT id, grp FROM replay_src", "1h", "FULL")
        .await;
    let query = "SELECT grp, COUNT(*) AS n FROM replay_up GROUP BY grp";
    for leaf in ["replay_leaf", "replay_sibling"] {
        db.create_st(leaf, query, "1h", "DIFFERENTIAL").await;
    }
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['replay_up', 'replay_leaf', 'replay_sibling'])",
    )
    .await;
    db.execute("DELETE FROM pgtrickle.pgt_refresh_history")
        .await;
    if baseline == "FALLBACK" {
        // Put one eligible delta below the next tick bound so differential
        // execution reaches the configured FULL fallback instead of no-oping.
        db.execute("INSERT INTO replay_src VALUES (4, 1)").await;
        db.refresh_st("replay_up").await;
    }
    if change_upstream {
        db.execute("INSERT INTO replay_src VALUES (3, 1)").await;
    }
    match baseline {
        "FULL" => {
            db.alter_system_set_and_wait("pg_trickle.force_full_refresh", "on", "on")
                .await;
        }
        "FALLBACK" => {
            db.alter_system_set_and_wait("pg_trickle.refresh_strategy", "full", "full")
                .await;
        }
        "REINITIALIZE" => {
            db.execute("UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = true WHERE pgt_name = 'replay_leaf'")
                .await;
        }
        "FRONTIER_MISSING" => {
            db.execute("UPDATE pgtrickle.pgt_stream_tables SET frontier = NULL WHERE pgt_name = 'replay_leaf'")
                .await;
        }
        _ => panic!("unknown baseline {baseline}"),
    }
    db.execute("UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours' WHERE pgt_name IN ('replay_up', 'replay_leaf')")
        .await;
    // A missing-frontier leaf can run its FULL baseline before the upstream
    // refresh has published any CDC rows. If both are resumed together, the
    // test may see only the buffer's 0/0 sentinel instead of the change it
    // intends to verify. Materialize the upstream first in this case; the
    // other baselines still cover same-tick upstream/leaf execution.
    if baseline == "FRONTIER_MISSING" && change_upstream {
        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['replay_up'])")
            .await;
        let upstream_id: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'replay_up'",
            )
            .await;
        let captured = format!(
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle_changes.changes_pgt_{upstream_id}
                WHERE action = 'I' AND lsn > '0/0'::pg_lsn
            )"
        );
        assert!(
            db.wait_for_condition(
                "upstream CDC before missing-frontier baseline",
                &captured,
                Duration::from_secs(60),
                Duration::from_millis(50),
            )
            .await,
            "upstream FULL must publish its change before the leaf baseline"
        );
        db.assert_st_matches_query("replay_up", "SELECT id, grp FROM replay_src")
            .await;
        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['replay_leaf'])")
            .await;
    } else {
        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['replay_up', 'replay_leaf'])")
            .await;
    }
    assert!(
        db.wait_for_condition(
            "scheduled baseline",
            "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'replay_leaf' AND h.status = 'COMPLETED')",
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .await
    );
    db.assert_st_matches_query("replay_leaf", query).await;
    let upstream_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'replay_up'")
        .await;
    let buffer = format!("pgtrickle_changes.changes_pgt_{upstream_id}");
    let diagnostics: String = db
        .query_scalar(&format!(
            "SELECT jsonb_build_object(
                    'baseline', '{baseline}', 'action', h.action,
                    'strategy', h.merge_strategy_used, 'fallback', h.was_full_fallback,
                    'tick_bound', h.tick_watermark_lsn, 'frontier', st.frontier,
                    'buffer_max', (SELECT MAX(lsn)::text FROM {buffer}),
                    'same_transaction', h.visibility_xid = (
                        SELECT visibility_xid FROM pgtrickle.pgt_refresh_history
                        WHERE pgt_id = {upstream_id} AND status = 'COMPLETED'
                        ORDER BY refresh_id DESC LIMIT 1))::text
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
          WHERE st.pgt_name = 'replay_leaf' AND h.status = 'COMPLETED'
          ORDER BY h.refresh_id DESC LIMIT 1"
        ))
        .await;
    eprintln!("scheduler baseline witness: {diagnostics}");
    let witness: serde_json::Value = serde_json::from_str(&diagnostics).expect("baseline witness");
    assert_eq!(
        witness["action"],
        if baseline == "REINITIALIZE" {
            "REINITIALIZE"
        } else {
            "FULL"
        }
    );
    assert_eq!(witness["strategy"], "FULL", "{diagnostics}");
    // visibility_xid is optional freshness telemetry. A baseline can be
    // correct without either side having a recorded visibility XID; in that
    // case SQL equality evaluates to NULL, not false. Assert transaction
    // equality when both IDs are available, and keep the frontier/buffer
    // and exact-result checks below as the mandatory no-replay evidence.
    if change_upstream && baseline != "FRONTIER_MISSING" && !witness["same_transaction"].is_null() {
        assert_eq!(witness["same_transaction"], true, "{diagnostics}");
    }
    if baseline == "FALLBACK" {
        assert_eq!(witness["fallback"], true, "{diagnostics}");
    }
    if change_upstream {
        // The missing-frontier case starts the leaf on a later tick, after the
        // upstream capture was witnessed. Other baselines must still prove
        // that their same-tick capture exceeds the leaf's original tick bound.
        if baseline != "FRONTIER_MISSING" {
            assert!(db.query_scalar::<bool>(&format!(
                "SELECT MAX(lsn) > (SELECT tick_watermark_lsn FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'replay_leaf' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1) FROM {buffer}"
            )).await, "upstream capture must exceed the tick bound: {diagnostics}");
        }
        assert_eq!(
            db.query_scalar::<i64>(&format!("SELECT COUNT(*) FROM {buffer} WHERE action = 'I'"))
                .await,
            if baseline == "FALLBACK" { 2 } else { 1 },
            "FULL must retain the delta for the paused sibling"
        );
    }

    db.alter_system_set_and_wait("pg_trickle.force_full_refresh", "off", "off")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;
    // The FULL baseline already consumed the old changes. Force a fresh
    // scheduled observation with no new writes, while the sibling still
    // retains its original CDC backlog.
    let before_empty: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.execute("UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours' WHERE pgt_name = 'replay_leaf'")
        .await;
    assert!(db.wait_for_condition(
        "empty cut after baseline",
        &format!("SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'replay_leaf' AND h.refresh_id > {before_empty} AND h.status = 'COMPLETED' AND (h.action = 'NO_DATA' OR (h.action = 'DIFFERENTIAL' AND h.merge_strategy_used <> 'FULL')) AND NOT h.was_full_fallback AND h.delta_row_count = 0 AND h.rows_inserted = 0 AND h.rows_deleted = 0)"),
        Duration::from_secs(60),
        Duration::from_millis(50),
    ).await, "the post-baseline cut must do no work: {diagnostics}");
    db.assert_st_matches_query("replay_leaf", query).await;
    let expected_count = if baseline == "FALLBACK" {
        4
    } else if change_upstream {
        3
    } else {
        2
    };
    assert_eq!(
        db.query_scalar::<i64>("SELECT __pgt_count FROM replay_leaf")
            .await,
        expected_count
    );
    assert!(db.query_scalar::<bool>(&format!(
        "SELECT (frontier #>> '{{sources,pgt_{upstream_id},lsn}}')::pg_lsn >= (SELECT COALESCE(MAX(lsn), '0/0'::pg_lsn) FROM {buffer}) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'replay_leaf'"
    )).await, "the baseline frontier must cover all materialized upstream changes");

    // Exercise a real differential pass while the sibling still pins the
    // original backlog. A stale frontier would replay old inserts with this
    // new one and inflate the count.
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['replay_up', 'replay_leaf', 'replay_sibling'])",
    )
    .await;
    db.execute("INSERT INTO replay_src VALUES (5, 1)").await;
    db.refresh_st_with_retry("replay_up").await;
    db.assert_st_matches_query("replay_up", "SELECT id, grp FROM replay_src")
        .await;
    assert_eq!(
        db.query_scalar::<i64>(&format!("SELECT COUNT(*) FROM {buffer} WHERE action = 'I'"))
            .await,
        expected_count - 1,
        "the paused sibling must retain the old and new capture rows"
    );
    let before_diff: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.execute("UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours' WHERE pgt_name = 'replay_leaf'")
        .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['replay_leaf'])")
        .await;
    assert!(db.wait_for_condition(
        "differential after new upstream change",
        &format!("SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'replay_leaf' AND h.refresh_id > {before_diff} AND h.status = 'COMPLETED' AND h.action = 'DIFFERENTIAL' AND h.merge_strategy_used <> 'FULL' AND NOT h.was_full_fallback)"),
        Duration::from_secs(60),
        Duration::from_millis(50),
    ).await, "a real differential pass must follow the new change: {diagnostics}");
    db.assert_st_matches_query("replay_leaf", query).await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT __pgt_count FROM replay_leaf")
            .await,
        expected_count + 1
    );

    // The sibling must independently consume all retained changes, including
    // the new write, without FULL fallback or replay.
    let before_sibling: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.execute("UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours' WHERE pgt_name = 'replay_sibling'")
        .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['replay_sibling'])")
        .await;
    assert!(db.wait_for_condition(
        "sibling catch-up",
        &format!("SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'replay_sibling' AND h.refresh_id > {before_sibling} AND h.status = 'COMPLETED' AND h.action = 'DIFFERENTIAL' AND h.merge_strategy_used <> 'FULL' AND NOT h.was_full_fallback)"),
        Duration::from_secs(120),
        Duration::from_millis(50),
    ).await);
    db.assert_st_matches_query("replay_sibling", query).await;
}

/// #1417: a scheduled REINITIALIZE must not reuse the pre-lock tick LSN.
/// A pending source writer blocks the scheduler's SHARE lock, forcing its FULL
/// snapshot to include a commit that happened *after* the scheduler tick.  The
/// next DIFFERENTIAL must not count that writer's rows a second time.
#[tokio::test]
async fn test_scheduler_reinitialize_after_blocked_writer_does_not_replay() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;

    db.execute(
        "CREATE TABLE scheduler_cut_src (
            id BIGINT NOT NULL,
            day DATE NOT NULL,
            grp INT NOT NULL,
            qty BIGINT NOT NULL,
            PRIMARY KEY (id, day)
        ) PARTITION BY RANGE (day)",
    )
    .await;
    db.execute(
        "CREATE TABLE scheduler_cut_active PARTITION OF scheduler_cut_src
         FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
    )
    .await;
    db.execute(
        "CREATE TABLE scheduler_cut_empty PARTITION OF scheduler_cut_src
         FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
    )
    .await;
    db.execute(
        "INSERT INTO scheduler_cut_src (id, day, grp, qty)
         SELECT i, '2026-11-15', i % 3, 10 FROM generate_series(1, 9) AS i",
    )
    .await;
    let query = "SELECT grp, SUM(qty) AS total, COUNT(*) AS n FROM scheduler_cut_src GROUP BY grp";
    db.execute(
        "SELECT pgtrickle.create_stream_table(
            name => 'scheduler_cut_st',
            query => 'SELECT grp, SUM(qty) AS total, COUNT(*) AS n FROM scheduler_cut_src GROUP BY grp',
            schedule => '1s',
            refresh_mode => 'DIFFERENTIAL',
            cdc_mode => 'trigger'
         )",
    )
    .await;
    db.assert_st_matches_query("scheduler_cut_st", query).await;

    // Keep scheduler work paused while a normal DETACH + DROP requests a
    // protected REINITIALIZE. Partition removal now leaves managed streams
    // ACTIVE with SCHEMA_CHANGED (rather than suspending them); the scheduler
    // must perform the rebuild after it resumes, not a manual refresh.
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['scheduler_cut_st'])")
        .await;
    db.execute("ALTER TABLE scheduler_cut_src DETACH PARTITION scheduler_cut_empty")
        .await;
    db.execute("DROP TABLE scheduler_cut_empty").await;
    let state: String = db
        .query_scalar(
            "SELECT status || ':' || refresh_reason FROM pgtrickle.pgt_stream_tables
             WHERE pgt_name = 'scheduler_cut_st'",
        )
        .await;
    assert_eq!(state, "ACTIVE:SCHEMA_CHANGED");
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables
             WHERE pgt_name = 'scheduler_cut_st'",
        )
        .await;
    assert!(
        needs_reinit,
        "normal partition removal must request REINITIALIZE"
    );

    let source_oid: i64 = db
        .query_scalar("SELECT 'scheduler_cut_src'::regclass::oid::bigint")
        .await;
    let source_buffer: String = db
        .query_scalar(&format!(
            "SELECT format('%I.%I', 'pgtrickle_changes',
                           'changes_' || COALESCE(source_stable_name, {source_oid}::text))
             FROM pgtrickle.pgt_change_tracking
             WHERE source_relid = {source_oid}::oid"
        ))
        .await;
    let mut writer = db.pool.begin().await.expect("open source writer");
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await
        .expect("get source writer PID");
    // Acquire the conflicting source lock without writing yet.  The scheduler
    // must capture its tick and start waiting before the CDC LSN is minted.
    sqlx::query("LOCK TABLE scheduler_cut_src IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .expect("hold source lock before scheduler tick");

    // Resume only after the writer has its source RowExclusiveLock.  The
    // scheduled REINITIALIZE must wait on this transaction's source lock.
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['scheduler_cut_st'])")
        .await;
    let blocked = format!(
        "SELECT EXISTS (
            SELECT 1 FROM pg_locks l
            WHERE l.relation = 'scheduler_cut_src'::regclass
              AND l.mode = 'ShareLock' AND NOT l.granted
              AND {writer_pid} = ANY(pg_blocking_pids(l.pid))
        )"
    );
    assert!(
        db.wait_for_condition(
            "scheduled REINITIALIZE blocked by the source writer",
            &blocked,
            Duration::from_secs(45),
            Duration::from_millis(50),
        )
        .await,
        "the scheduler must capture its tick before the writer commits"
    );
    // This write occurs strictly *after* the scheduler recorded its tick.
    sqlx::query(
        "INSERT INTO scheduler_cut_src (id, day, grp, qty)
         SELECT i, '2026-11-15', i % 3, 100
         FROM generate_series(10, 109) AS i",
    )
    .execute(&mut *writer)
    .await
    .expect("insert rows after the scheduler was blocked");
    // The relation is catalog-derived and SQL-identifier quoted by PostgreSQL
    // format('%I.%I'); no user string is interpolated into this query.
    let delta_sql = format!("SELECT MAX(lsn)::text FROM {source_buffer}");
    let writer_delta_lsn: String = sqlx::query_scalar(sqlx::AssertSqlSafe(delta_sql))
        .fetch_one(&mut *writer)
        .await
        .expect("read uncommitted source CDC LSN");
    writer
        .commit()
        .await
        .expect("commit the blocked source writer");

    assert!(
        db.wait_for_condition(
            "scheduled REINITIALIZE completed after the writer committed",
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'scheduler_cut_st'
                  AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED'
            )",
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .await,
        "the scheduler must complete a real REINITIALIZE"
    );
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['scheduler_cut_st'])")
        .await;
    db.assert_st_matches_query("scheduler_cut_st", query).await;

    // These two witnesses distinguish a repaired frontier from merely having
    // a correct FULL output: the tick was older than the writer's CDC row, but
    // the new per-source frontier must cover that row.
    let tick_is_older: bool = sqlx::query_scalar(
        "SELECT h.tick_watermark_lsn < $1::pg_lsn
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_name = 'scheduler_cut_st'
           AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(&writer_delta_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("read scheduler tick watermark");
    assert!(
        tick_is_older,
        "the test must exercise the stale-tick interleaving"
    );
    let frontier_covers_writer: bool = sqlx::query_scalar(
        "SELECT (frontier #>> ARRAY['sources', $1::text, 'lsn'])::pg_lsn >= $2::pg_lsn
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'scheduler_cut_st'",
    )
    .bind(source_oid.to_string())
    .bind(&writer_delta_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("read protected source frontier");
    assert!(
        frontier_covers_writer,
        "the baseline frontier must cover every change included in the FULL snapshot"
    );

    // Force a genuine differential refresh with one new write; an old frontier
    // would replay the previous 100 inserts as well as this one.
    db.execute(
        "INSERT INTO scheduler_cut_src (id, day, grp, qty)
         VALUES (110, '2026-11-15', 1, 7)",
    )
    .await;
    let before_diff: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.refresh_st("scheduler_cut_st").await;
    let was_differential: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'scheduler_cut_st'
                  AND h.refresh_id > {before_diff}
                  AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED'
                  AND NOT h.was_full_fallback
            )"
        ))
        .await;
    assert!(
        was_differential,
        "the post-rebuild correctness check must actually apply a differential delta"
    );
    db.assert_st_matches_query("scheduler_cut_st", query).await;
}

/// #1455: pause/resume and scheduler REINITIALIZE with a multi-statement
/// writer against a day-partitioned source must preserve SUM, COUNT and MAX.
/// The first writer commits *after* the scheduler's tick while its SHARE lock
/// is blocked.  A second two-statement transaction must then be applied by
/// an actual DIFFERENTIAL refresh, not a skipped call or another FULL.
#[tokio::test]
async fn test_scheduler_reinitialize_partitioned_multistatement_writer_exact() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;

    db.execute(
        "CREATE TABLE issue1455_src (
            id BIGINT NOT NULL,
            day DATE NOT NULL,
            meter INT NOT NULL,
            scope_path TEXT NOT NULL,
            occurred_at TIMESTAMPTZ NOT NULL,
            value BIGINT NOT NULL,
            PRIMARY KEY (id, day)
        ) PARTITION BY RANGE (day)",
    )
    .await;
    db.execute(
        "CREATE TABLE issue1455_day PARTITION OF issue1455_src
         FOR VALUES FROM ('2026-11-20') TO ('2026-11-21')",
    )
    .await;
    db.execute(
        "CREATE TABLE issue1455_empty PARTITION OF issue1455_src
         FOR VALUES FROM ('2026-11-19') TO ('2026-11-20')",
    )
    .await;
    db.execute(
        "INSERT INTO issue1455_src (id, day, meter, scope_path, occurred_at, value)
         SELECT i, '2026-11-20', i % 2, 'tenant',
                TIMESTAMPTZ '2026-11-20 00:00:00+00' + (i % 12) * INTERVAL '1 hour',
                (i % 7 + 1) * 10
         FROM generate_series(1, 24) AS i",
    )
    .await;
    let query = "SELECT meter, scope_path,
                date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                sum(value) AS quantity, count(*) AS events, max(value) AS max_value
         FROM issue1455_src
         GROUP BY meter, scope_path,
                  date_trunc('hour', occurred_at AT TIME ZONE 'UTC')";
    db.execute(
        "SELECT pgtrickle.create_stream_table(
            name => 'issue1455_hourly',
            query => $q$SELECT meter, scope_path,
                               date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                               sum(value) AS quantity, count(*) AS events,
                               max(value) AS max_value
                        FROM issue1455_src
                        GROUP BY meter, scope_path,
                                 date_trunc('hour', occurred_at AT TIME ZONE 'UTC')$q$,
            schedule => '1s',
            refresh_mode => 'DIFFERENTIAL',
            cdc_mode => 'trigger'
        )",
    )
    .await;
    db.assert_st_matches_query("issue1455_hourly", query).await;

    // Pause/resume can preserve CDC and legitimately avoid a rebuild. Detach an
    // empty source partition while the scheduler is paused to explicitly require
    // a protected REINITIALIZE without changing the live source data. This also
    // exercises a protected FULL baseline while a multi-statement source writer
    // holds the lock.
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['issue1455_hourly'])")
        .await;
    db.execute("SELECT pgtrickle.pause_stream_table('issue1455_hourly')")
        .await;
    db.execute("SELECT pgtrickle.resume_stream_table('issue1455_hourly')")
        .await;
    db.execute("ALTER TABLE issue1455_src DETACH PARTITION issue1455_empty")
        .await;
    db.execute("DROP TABLE issue1455_empty").await;
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables
             WHERE pgt_name = 'issue1455_hourly'",
        )
        .await;
    assert!(
        needs_reinit,
        "detaching a partition must require a protected REINITIALIZE"
    );

    let source_oid: i64 = db
        .query_scalar("SELECT 'issue1455_src'::regclass::oid::bigint")
        .await;
    let source_buffer: String = db
        .query_scalar(&format!(
            "SELECT format('%I.%I', 'pgtrickle_changes',
                           'changes_' || COALESCE(source_stable_name, {source_oid}::text))
             FROM pgtrickle.pgt_change_tracking
             WHERE source_relid = {source_oid}::oid"
        ))
        .await;
    let mut writer = db.pool.begin().await.expect("open source writer");
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await
        .expect("read writer PID");
    sqlx::query("LOCK TABLE issue1455_src IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .expect("hold source lock before the tick");

    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['issue1455_hourly'])")
        .await;
    let blocked = format!(
        "SELECT EXISTS (
            SELECT 1 FROM pg_locks l
            WHERE l.relation = 'issue1455_src'::regclass
              AND l.mode = 'ShareLock' AND NOT l.granted
              AND {writer_pid} = ANY(pg_blocking_pids(l.pid))
        )"
    );
    assert!(
        db.wait_for_condition(
            "scheduled #1455 REINITIALIZE blocked behind source writer",
            &blocked,
            Duration::from_secs(45),
            Duration::from_millis(50),
        )
        .await,
        "a real scheduler SHARE-lock wait is required"
    );

    // Two statements, one transaction, overlapping unique keys.  All 12
    // hourly groups must be present in the baseline despite the old tick.
    sqlx::query(
        "INSERT INTO issue1455_src (id, day, meter, scope_path, occurred_at, value)
         SELECT i, '2026-11-20', i % 2, 'tenant',
                TIMESTAMPTZ '2026-11-20 00:00:00+00' + (i % 12) * INTERVAL '1 hour',
                (i % 7 + 1) * 10
         FROM generate_series(1000, 1119) AS i ON CONFLICT DO NOTHING",
    )
    .execute(&mut *writer)
    .await
    .expect("first insert statement");
    sqlx::query(
        "INSERT INTO issue1455_src (id, day, meter, scope_path, occurred_at, value)
         SELECT i, '2026-11-20', i % 2, 'tenant',
                TIMESTAMPTZ '2026-11-20 00:00:00+00' + (i % 12) * INTERVAL '1 hour',
                (i % 7 + 1) * 10
         FROM generate_series(1100, 1259) AS i ON CONFLICT DO NOTHING",
    )
    .execute(&mut *writer)
    .await
    .expect("second insert statement");
    // The buffer relation name is derived and identifier-quoted by PostgreSQL.
    let writer_delta_lsn: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT MAX(lsn)::text FROM {source_buffer}"
    )))
    .fetch_one(&mut *writer)
    .await
    .expect("read captured multi-statement LSN");
    writer.commit().await.expect("commit source transaction");

    assert!(
        db.wait_for_condition(
            "scheduled #1455 REINITIALIZE completed",
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'issue1455_hourly'
                  AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED'
            )",
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .await,
        "the scheduler must perform the REINITIALIZE"
    );
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['issue1455_hourly'])")
        .await;
    db.assert_st_matches_query("issue1455_hourly", query).await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT COUNT(*) FROM issue1455_hourly")
            .await,
        12,
        "all 12 hourly groups must survive the rebuild"
    );

    let tick_is_older: bool = sqlx::query_scalar(
        "SELECT h.tick_watermark_lsn < $1::pg_lsn
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_name = 'issue1455_hourly'
           AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(&writer_delta_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("read scheduler watermark");
    assert!(tick_is_older, "the test must witness the post-tick writer");
    let frontier_covers_writer: bool = sqlx::query_scalar(
        "SELECT (frontier #>> ARRAY['sources', $1::text, 'lsn'])::pg_lsn >= $2::pg_lsn
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'issue1455_hourly'",
    )
    .bind(source_oid.to_string())
    .bind(&writer_delta_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("read source frontier");
    assert!(
        frontier_covers_writer,
        "the FULL baseline must cover the committed multi-statement CDC images"
    );

    // Another multi-statement transaction exercises real DIFFERENTIAL catch-up
    // after the reinitialize.  A skipped manual API call must not pass.
    let mut next_writer = db.pool.begin().await.expect("open catch-up writer");
    for (start, end) in [(2000, 2059), (2040, 2099)] {
        sqlx::query(
            "INSERT INTO issue1455_src (id, day, meter, scope_path, occurred_at, value)
             SELECT i, '2026-11-20', i % 2, 'tenant',
                    TIMESTAMPTZ '2026-11-20 00:00:00+00' + (i % 12) * INTERVAL '1 hour',
                    (i % 7 + 1) * 10
             FROM generate_series($1::int, $2::int) AS i ON CONFLICT DO NOTHING",
        )
        .bind(start)
        .bind(end)
        .execute(&mut *next_writer)
        .await
        .expect("catch-up statement");
    }
    next_writer.commit().await.expect("commit catch-up writer");
    let before_diff: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.refresh_st("issue1455_hourly").await;
    let real_differential: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'issue1455_hourly'
                  AND h.refresh_id > {before_diff}
                  AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED'
                  AND NOT h.was_full_fallback
            )"
        ))
        .await;
    assert!(
        real_differential,
        "the post-reinitialize update must be a completed DIFFERENTIAL refresh"
    );
    db.assert_st_matches_query("issue1455_hourly", query).await;
}

/// #1417: a DIFFERENTIAL-to-FULL fallback also needs to replace its original
/// tick-bounded base-table frontier after the FULL acquires source locks.
#[tokio::test]
async fn test_scheduler_full_fallback_after_blocked_writer_does_not_replay() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;

    db.execute("CREATE TABLE scheduler_fallback_src (id INT PRIMARY KEY, grp INT, qty BIGINT)")
        .await;
    db.execute(
        "INSERT INTO scheduler_fallback_src
         SELECT i, i % 2, 10 FROM generate_series(1, 9) AS i",
    )
    .await;
    let query =
        "SELECT grp, SUM(qty) AS total, COUNT(*) AS n FROM scheduler_fallback_src GROUP BY grp";
    db.execute(
        "SELECT pgtrickle.create_stream_table(
            name => 'scheduler_fallback_st',
            query => 'SELECT grp, SUM(qty) AS total, COUNT(*) AS n FROM scheduler_fallback_src GROUP BY grp',
            schedule => '1s',
            refresh_mode => 'DIFFERENTIAL',
            cdc_mode => 'trigger'
        )",
    )
    .await;
    db.assert_st_matches_query("scheduler_fallback_st", query)
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['scheduler_fallback_st'])")
        .await;

    // One committed change guarantees that a normal differential run is due.
    // Force that run to choose FULL, then block its source lock with another
    // writer whose changes the old scheduler tick cannot safely cover.
    db.execute("INSERT INTO scheduler_fallback_src VALUES (10, 0, 10)")
        .await;
    db.alter_system_set_and_wait("pg_trickle.refresh_strategy", "full", "full")
        .await;
    let source_oid: i64 = db
        .query_scalar("SELECT 'scheduler_fallback_src'::regclass::oid::bigint")
        .await;
    let source_buffer: String = db
        .query_scalar(&format!(
            "SELECT format('%I.%I', 'pgtrickle_changes',
                           'changes_' || COALESCE(source_stable_name, {source_oid}::text))
             FROM pgtrickle.pgt_change_tracking
             WHERE source_relid = {source_oid}::oid"
        ))
        .await;
    // A persisted INTERVAL freshness target is eligible only after its
    // controller's next_due_at, even when the source has pending CDC rows.
    // Make both the controller and legacy timestamp due while the scheduler
    // is paused, then establish the conflicting writer lock. Without this
    // step the test can time out before attempting the protected FULL at all.
    let source_has_pending_cdc: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM {source_buffer} WHERE action <> 'S')"
        ))
        .await;
    assert!(
        source_has_pending_cdc,
        "the committed source update must be present in its trigger buffer"
    );
    let mut due = db
        .pool
        .begin()
        .await
        .expect("begin fallback scheduler due setup");
    sqlx::query(
        "UPDATE pgtrickle.pgt_stream_tables
         SET last_refresh_at = clock_timestamp() - interval '2 hours'
         WHERE pgt_name = 'scheduler_fallback_st'",
    )
    .execute(&mut *due)
    .await
    .expect("make fallback stream overdue");
    sqlx::query(
        "UPDATE pgtrickle.pgt_freshness_controller_state
         SET next_due_at = clock_timestamp() - interval '1 second'
         WHERE pgt_id = (
             SELECT pgt_id FROM pgtrickle.pgt_stream_tables
             WHERE pgt_name = 'scheduler_fallback_st'
         )",
    )
    .execute(&mut *due)
    .await
    .expect("make fallback freshness controller due");
    due.commit().await.expect("commit fallback due setup");

    let mut writer = db.pool.begin().await.expect("open fallback source writer");
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await
        .expect("get fallback writer PID");
    sqlx::query("LOCK TABLE scheduler_fallback_src IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .expect("hold fallback source lock before scheduler tick");

    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['scheduler_fallback_st'])")
        .await;
    let blocked = format!(
        "SELECT EXISTS (
            SELECT 1 FROM pg_locks l
            WHERE l.relation = 'scheduler_fallback_src'::regclass
              AND l.mode = 'ShareLock' AND NOT l.granted
              AND {writer_pid} = ANY(pg_blocking_pids(l.pid))
        )"
    );
    assert!(
        db.wait_for_condition(
            "fallback FULL waiting for the writer's source lock",
            &blocked,
            Duration::from_secs(45),
            Duration::from_millis(50),
        )
        .await,
        "the fallback must reach the FULL source lock under an old tick"
    );
    // Mint the CDC LSN only after the scheduler has captured its old tick.
    sqlx::query(
        "INSERT INTO scheduler_fallback_src
         SELECT i, i % 2, 100 FROM generate_series(11, 110) AS i",
    )
    .execute(&mut *writer)
    .await
    .expect("insert fallback source rows");
    // The relation is catalog-derived and SQL-identifier quoted by PostgreSQL
    // format('%I.%I'); no user string is interpolated into this query.
    let delta_sql = format!("SELECT MAX(lsn)::text FROM {source_buffer}");
    let writer_delta_lsn: String = sqlx::query_scalar(sqlx::AssertSqlSafe(delta_sql))
        .fetch_one(&mut *writer)
        .await
        .expect("read fallback writer's CDC LSN");
    writer
        .commit()
        .await
        .expect("commit the blocked fallback writer");

    assert!(
        db.wait_for_condition(
            "scheduled differential FULL fallback completed",
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'scheduler_fallback_st'
                  AND h.action = 'FULL' AND h.was_full_fallback
                  AND h.status = 'COMPLETED'
            )",
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .await,
        "scheduler must complete the intended FULL fallback"
    );
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['scheduler_fallback_st'])")
        .await;
    db.assert_st_matches_query("scheduler_fallback_st", query)
        .await;

    let frontier_covers_writer: bool = sqlx::query_scalar(
        "SELECT (frontier #>> ARRAY['sources', $1::text, 'lsn'])::pg_lsn >= $2::pg_lsn
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'scheduler_fallback_st'",
    )
    .bind(source_oid.to_string())
    .bind(&writer_delta_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("read fallback source frontier");
    assert!(
        frontier_covers_writer,
        "FULL fallback must replace the tick-bounded base-source frontier"
    );

    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;
    db.execute("INSERT INTO scheduler_fallback_src VALUES (111, 1, 7)")
        .await;
    let before_diff: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.refresh_st("scheduler_fallback_st").await;
    let was_differential: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'scheduler_fallback_st'
                  AND h.refresh_id > {before_diff}
                  AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED'
                  AND NOT h.was_full_fallback
            )"
        ))
        .await;
    assert!(
        was_differential,
        "post-fallback refresh must be differential"
    );
    db.assert_st_matches_query("scheduler_fallback_st", query)
        .await;
}

/// #1417: manual DIFFERENTIAL-to-FULL fallback must not retain a bound taken
/// before its source lock.  The input-boundary advisory barrier lets new source
/// rows commit after the differential frontier but before the FULL snapshot.
#[tokio::test]
async fn test_manual_full_fallback_after_new_commit_does_not_replay() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.execute("CREATE TABLE manual_cut_src (id INT PRIMARY KEY, grp INT, qty BIGINT)")
        .await;
    db.execute(
        "INSERT INTO manual_cut_src
         SELECT i, i % 3, 10 FROM generate_series(1, 9) AS i",
    )
    .await;
    let query = "SELECT grp, SUM(qty) AS total, COUNT(*) AS n FROM manual_cut_src GROUP BY grp";
    db.execute(
        "SELECT pgtrickle.create_stream_table(
            name => 'manual_cut_st',
            query => 'SELECT grp, SUM(qty) AS total, COUNT(*) AS n FROM manual_cut_src GROUP BY grp',
            schedule => '1h',
            refresh_mode => 'DIFFERENTIAL',
            cdc_mode => 'trigger'
        )",
    )
    .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['manual_cut_st'])")
        .await;
    db.assert_st_matches_query("manual_cut_st", query).await;
    db.execute("INSERT INTO manual_cut_src VALUES (10, 1, 10)")
        .await;
    db.alter_system_set_and_wait("pg_trickle.refresh_strategy", "full", "full")
        .await;

    let st_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'manual_cut_st'",
        )
        .await;
    let source_oid: i64 = db
        .query_scalar("SELECT 'manual_cut_src'::regclass::oid::bigint")
        .await;
    let source_buffer: String = db
        .query_scalar(&format!(
            "SELECT format('%I.%I', 'pgtrickle_changes',
                           'changes_' || COALESCE(source_stable_name, {source_oid}::text))
             FROM pgtrickle.pgt_change_tracking
             WHERE source_relid = {source_oid}::oid"
        ))
        .await;

    // The extension pauses at its real differential input boundary after the
    // pre-lock frontier is captured.  It must subsequently do a FULL fallback.
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'input_boundary'",
        "input_boundary",
    )
    .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_for_table",
        "'manual_cut_st'",
        "manual_cut_st",
    )
    .await;
    let mut barrier = db.pool.acquire().await.expect("acquire manual barrier");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier)
        .await
        .expect("get manual barrier PID");
    sqlx::query("SELECT pg_advisory_lock($1::int, 1)")
        .bind(st_id as i32)
        .execute(&mut *barrier)
        .await
        .expect("hold input-boundary advisory lock");

    let pool = db.pool.clone();
    let refresh = tokio::spawn(async move {
        sqlx::query("SELECT pgtrickle.refresh_stream_table('manual_cut_st')")
            .execute(&pool)
            .await
    });
    let blocked = format!(
        "SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity a
            WHERE a.datname = current_database()
              AND a.application_name LIKE 'pgt_atomicity:{st_id}:input_boundary:%'
              AND a.wait_event_type = 'Lock'
              AND {blocker_pid} = ANY(pg_blocking_pids(a.pid))
        )"
    );
    assert!(
        db.wait_for_condition(
            "manual differential blocked after its frontier snapshot",
            &blocked,
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await,
        "manual refresh must reach the witnessed input boundary"
    );
    db.execute(
        "INSERT INTO manual_cut_src
         SELECT i, i % 3, 100 FROM generate_series(11, 110) AS i",
    )
    .await;
    // The relation is catalog-derived and SQL-identifier quoted by PostgreSQL
    // format('%I.%I'); no user string is interpolated into this query.
    let delta_sql = format!("SELECT MAX(lsn)::text FROM {source_buffer}");
    let writer_delta_lsn: String = db.query_scalar(&delta_sql).await;

    let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1::int, 1)")
        .bind(st_id as i32)
        .fetch_one(&mut *barrier)
        .await
        .expect("release the manual barrier");
    assert!(unlocked, "the manual test barrier must be released");
    tokio::time::timeout(Duration::from_secs(90), refresh)
        .await
        .expect("manual FULL fallback timed out")
        .expect("manual refresh task panicked")
        .expect("manual FULL fallback failed");
    db.alter_system_set_and_wait("pg_trickle.test_chaos_for_table", "''", "")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'before_apply'",
        "before_apply",
    )
    .await;

    let fell_back: bool = db
        .query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'manual_cut_st'
                  AND h.action = 'FULL' AND h.was_full_fallback
                  AND h.status = 'COMPLETED'
            )",
        )
        .await;
    assert!(
        fell_back,
        "manual differential must actually fall back to FULL"
    );
    db.assert_st_matches_query("manual_cut_st", query).await;

    let frontier_covers_writer: bool = sqlx::query_scalar(
        "SELECT (frontier #>> ARRAY['sources', $1::text, 'lsn'])::pg_lsn >= $2::pg_lsn
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'manual_cut_st'",
    )
    .bind(source_oid.to_string())
    .bind(&writer_delta_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("read the manually rebuilt source frontier");
    assert!(
        frontier_covers_writer,
        "manual FULL fallback must cover rows committed after its pre-lock cut"
    );

    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;
    db.execute("INSERT INTO manual_cut_src VALUES (111, 0, 7)")
        .await;
    let before_diff: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.refresh_st("manual_cut_st").await;
    let actual_diff: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'manual_cut_st'
                  AND h.refresh_id > {before_diff}
                  AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED'
                  AND NOT h.was_full_fallback
            )"
        ))
        .await;
    assert!(
        actual_diff,
        "manual post-FULL refresh must really be differential"
    );
    db.assert_st_matches_query("manual_cut_st", query).await;
}

#[tokio::test]
async fn test_scheduler_full_baseline_does_not_replay_upstream_changes() {
    assert_scheduler_baseline_does_not_replay("FULL", true).await;
}

#[tokio::test]
async fn test_scheduler_fallback_baseline_does_not_replay_upstream_changes() {
    assert_scheduler_baseline_does_not_replay("FALLBACK", true).await;
}

#[tokio::test]
async fn test_scheduler_reinitialize_baseline_does_not_replay_upstream_changes() {
    assert_scheduler_baseline_does_not_replay("REINITIALIZE", true).await;
}

#[tokio::test]
async fn test_scheduler_missing_frontier_baseline_does_not_replay_upstream_changes() {
    assert_scheduler_baseline_does_not_replay("FRONTIER_MISSING", true).await;
}

#[tokio::test]
async fn test_scheduler_unchanged_upstream_baseline_preserves_counts() {
    assert_scheduler_baseline_does_not_replay("REINITIALIZE", false).await;
}

/// A lossless CDC pause keeps trigger capture active while refresh consumption
/// is stopped, then lets differential refresh catch up after resume.
#[tokio::test]
async fn test_cdc_hold_pause_preserves_dml_until_resume() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "trigger", "trigger")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_capture_mode", "hold", "hold")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_paused", "on", "on")
        .await;

    db.execute("CREATE TABLE cdc_hold_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO cdc_hold_src VALUES (1, 'one')")
        .await;
    db.create_st(
        "cdc_hold_st",
        "SELECT id, val FROM cdc_hold_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    let source_oid = db.table_oid("cdc_hold_src").await;
    let buffer = db.change_buffer_table(source_oid as i64).await;
    db.execute("INSERT INTO cdc_hold_src VALUES (2, 'two')")
        .await;
    db.execute("UPDATE cdc_hold_src SET val = 'updated' WHERE id = 1")
        .await;
    db.execute("DELETE FROM cdc_hold_src WHERE id = 2").await;

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(db.count("public.cdc_hold_st").await, 1);
    assert_eq!(
        db.query_scalar::<String>("SELECT val FROM public.cdc_hold_st WHERE id = 1")
            .await,
        "one"
    );
    assert!(
        db.count(&buffer).await >= 4,
        "hold mode must retain INSERT/UPDATE/DELETE changes in the buffer"
    );

    db.alter_system_set_and_wait("pg_trickle.cdc_paused", "off", "off")
        .await;
    assert!(
        db.wait_for_condition(
            "CDC hold resume catch-up",
            "SELECT count(*) = 1 AND bool_and(val = 'updated') FROM public.cdc_hold_st",
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await,
        "resuming CDC must let the scheduler apply the buffered changes"
    );

    db.alter_system_reset_and_wait("pg_trickle.cdc_capture_mode", "discard")
        .await;
}

#[tokio::test]
async fn test_scheduler_balanced_refresh_does_not_dispatch_calculated_child() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.enable_fused_refresh", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "trigger", "trigger")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;
    db.execute("CREATE TABLE amounts (id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO amounts SELECT i, i / 10, i FROM generate_series(1, 1000) i")
        .await;
    let query = "SELECT g, count(*) AS n, sum(v) AS total FROM amounts GROUP BY g";
    db.create_st("totals", query, "1h", "DIFFERENTIAL").await;
    let child = "SELECT g, n, total FROM totals";
    db.create_st("copy_totals", child, "calculated", "DIFFERENTIAL")
        .await;
    db.refresh_st("copy_totals").await;
    let child_runs = "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
                      JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
                      WHERE t.pgt_name = 'copy_totals' AND h.initiated_by = 'SCHEDULER'";
    let before: i64 = db.query_scalar(child_runs).await;
    let due = "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 days' \
               WHERE pgt_name = 'totals'";
    db.execute("UPDATE amounts SET v = v + CASE id WHEN 1 THEN 1 ELSE -1 END WHERE id IN (1, 2)")
        .await;
    db.execute(due).await;
    let consumed = "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                    JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
                    WHERE t.pgt_name = 'totals' AND h.initiated_by = 'SCHEDULER' \
                    AND h.status = 'COMPLETED' AND h.action = 'DIFFERENTIAL' \
                    AND h.delta_row_count > 0 AND h.rows_inserted + h.rows_updated + h.rows_deleted = 0 \
                    AND t.last_refresh_at > t.data_timestamp)";
    assert!(
        db.wait_for_condition(
            "balanced scheduled refresh",
            consumed,
            Duration::from_secs(60),
            Duration::from_millis(100),
        )
        .await
    );
    // Allow several scheduler ticks to observe the empty upstream buffer.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(db.query_scalar::<i64>(child_runs).await, before);

    db.execute("UPDATE amounts SET v = v + 1 WHERE id = 1")
        .await;
    db.execute(due).await;
    assert!(
        db.wait_for_condition(
            "real change reaches the calculated child",
            "SELECT total = 46 FROM copy_totals WHERE g = 0",
            Duration::from_secs(60),
            Duration::from_millis(100),
        )
        .await
    );
    assert!(db.query_scalar::<i64>(child_runs).await > before);
    db.assert_st_matches_query("copy_totals", child).await;
}

/// Wait until `pgt_name` has at least `min_count` COMPLETED refresh records.
async fn wait_for_n_refreshes(
    db: &E2eDb,
    pgt_name: &str,
    min_count: i64,
    timeout: Duration,
) -> i64 {
    let start = std::time::Instant::now();
    loop {
        let count: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables d ON h.pgt_id = d.pgt_id \
                 WHERE d.pgt_name = '{pgt_name}' AND h.status = 'COMPLETED'"
            ))
            .await;
        if count >= min_count {
            return count;
        }
        if start.elapsed() > timeout {
            return count;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

// ── Tests ──────────────────────────────────────────────────────────────────

/// Snapshot-polled sources must be polled before the fanout cache freezes
/// change visibility, even when their buffers were initially empty.
#[tokio::test]
async fn test_scheduler_fanout_shared_matview_changes_refresh_both_consumers() {
    assert_snapshot_poll_failure_isolated("on").await;
}

#[tokio::test]
async fn test_scheduler_nonfanout_snapshot_poll_failure_isolated() {
    assert_snapshot_poll_failure_isolated("off").await;
}

async fn assert_snapshot_poll_failure_isolated(fanout: &str) {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    // This test asserts scheduled refreshes, so host load must not defer them.
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.alter_system_set_and_wait("pg_trickle.enable_change_buffer_fanout", fanout, fanout)
        .await;
    db.execute("CREATE TABLE fanout_mv_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO fanout_mv_src VALUES (1, 10)").await;
    db.execute("CREATE MATERIALIZED VIEW fanout_mv AS SELECT * FROM fanout_mv_src")
        .await;
    for name in ["fanout_mv_a", "fanout_mv_b"] {
        db.create_st(name, "SELECT id, val FROM fanout_mv", "1s", "FULL")
            .await;
    }

    // A failed remote poll must not starve the independent MATVIEW group.
    db.execute("CREATE EXTENSION postgres_fdw").await;
    let db_name: String = db.query_scalar("SELECT current_database()").await;
    // Keep the deliberately failed poll bounded so the test measures scheduler
    // isolation instead of the runner's TCP connect timeout.
    db.execute(&format!(
        "CREATE SERVER fanout_remote FOREIGN DATA WRAPPER postgres_fdw \
         OPTIONS (dbname '{db_name}', host '127.0.0.1', port '5432', connect_timeout '1')"
    ))
    .await;
    db.execute(
        "CREATE USER MAPPING FOR CURRENT_USER SERVER fanout_remote OPTIONS (user 'postgres')",
    )
    .await;
    db.execute("CREATE TABLE fanout_remote_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO fanout_remote_src VALUES (1, 10)")
        .await;
    db.execute("CREATE FOREIGN TABLE fanout_ft (id INT, val INT) SERVER fanout_remote OPTIONS (table_name 'fanout_remote_src')")
        .await;
    db.create_st(
        "fanout_ft_st",
        "SELECT id, val FROM fanout_ft",
        "1s",
        "FULL",
    )
    .await;
    db.execute("ALTER SERVER fanout_remote OPTIONS (SET port '1')")
        .await;
    db.execute("UPDATE fanout_remote_src SET val = 30").await;

    // Updating and then deleting the only row verifies both nonempty and
    // empty snapshots; no manual ST refresh may supply the missing polling.
    for mutation in [
        "UPDATE fanout_mv_src SET val = 20",
        "DELETE FROM fanout_mv_src",
    ] {
        db.execute(mutation).await;
        db.execute("REFRESH MATERIALIZED VIEW fanout_mv").await;
        let converged = db
            .wait_for_condition(
                "both fanout consumers match the materialized view",
                "SELECT NOT EXISTS (
                    (SELECT id, val FROM fanout_mv_a EXCEPT ALL SELECT id, val FROM fanout_mv)
                    UNION ALL
                    (SELECT id, val FROM fanout_mv EXCEPT ALL SELECT id, val FROM fanout_mv_a)
                    UNION ALL
                    (SELECT id, val FROM fanout_mv_b EXCEPT ALL SELECT id, val FROM fanout_mv)
                    UNION ALL
                    (SELECT id, val FROM fanout_mv EXCEPT ALL SELECT id, val FROM fanout_mv_b)
                )",
                Duration::from_secs(60),
                Duration::from_millis(100),
            )
            .await;
        if !converged {
            let streams: String = db
                .query_scalar(
                    "SELECT COALESCE(jsonb_agg(to_jsonb(t)), '[]'::jsonb)::text
                     FROM pgtrickle.pgt_stream_tables t
                     WHERE t.pgt_name IN ('fanout_mv_a', 'fanout_mv_b', 'fanout_ft_st')",
                )
                .await;
            let history: String = db
                .query_scalar(
                    "SELECT COALESCE(jsonb_agg(to_jsonb(r)), '[]'::jsonb)::text
                     FROM (
                         SELECT t.pgt_name, h.*
                         FROM pgtrickle.pgt_refresh_history h
                         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
                         WHERE t.pgt_name IN ('fanout_mv_a', 'fanout_mv_b', 'fanout_ft_st')
                         ORDER BY h.refresh_id DESC LIMIT 20
                     ) r",
                )
                .await;
            eprintln!(
                "snapshot polling failure (fanout={fanout}): streams={streams}; history={history}"
            );
        }
        assert!(
            converged,
            "snapshot polling must refresh both consumers after {mutation} (fanout={fanout})"
        );
    }
    // The failed source remains retryable and catches up after recovery.
    db.execute("ALTER SERVER fanout_remote OPTIONS (SET port '5432')")
        .await;
    assert!(
        db.wait_for_condition(
            "foreign source recovers after polling failure",
            "SELECT EXISTS (SELECT 1 FROM fanout_ft_st WHERE val = 30)",
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await
    );
}

/// PERF-1: The change-buffer fanout cache must not suppress legitimate refresh
/// triggers.
///
/// Two stream tables share the same source table.  After a DML change, both
/// STs must be refreshed within a reasonable time.  This verifies that the
/// per-tick batched EXISTS query correctly identifies both STs as having
/// pending changes (deduplication of the _source scan_, not the refresh).
#[tokio::test]
async fn test_scheduler_fanout_deduplicates_buffer_scan() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    // Enable fanout explicitly (it should be on by default, but let's be sure).
    db.execute("ALTER SYSTEM SET pg_trickle.enable_change_buffer_fanout = on")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.enable_change_buffer_fanout", "on")
        .await;

    // Create one source table and two stream tables that read from it.
    db.execute("CREATE TABLE fanout_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO fanout_src VALUES (1, 100)").await;

    db.create_st(
        "fanout_st_a",
        "SELECT id, val FROM fanout_src",
        "1s",
        "FULL",
    )
    .await;
    db.create_st(
        "fanout_st_b",
        "SELECT id, val * 2 AS val2 FROM fanout_src",
        "1s",
        "FULL",
    )
    .await;

    // Wait for the initial refresh of both STs.
    let cnt_a = wait_for_n_refreshes(&db, "fanout_st_a", 1, Duration::from_secs(30)).await;
    let cnt_b = wait_for_n_refreshes(&db, "fanout_st_b", 1, Duration::from_secs(30)).await;
    assert!(
        cnt_a >= 1,
        "fanout_st_a must refresh at least once initially"
    );
    assert!(
        cnt_b >= 1,
        "fanout_st_b must refresh at least once initially"
    );

    // Verify initial content.
    assert_eq!(db.count("public.fanout_st_a").await, 1);
    assert_eq!(db.count("public.fanout_st_b").await, 1);

    // Insert a second row to create a CDC event.
    db.execute("INSERT INTO fanout_src VALUES (2, 200)").await;

    // Both STs must pick up the new row within a few seconds.
    let got_a = wait_for_n_refreshes(&db, "fanout_st_a", cnt_a + 1, Duration::from_secs(30)).await;
    let got_b = wait_for_n_refreshes(&db, "fanout_st_b", cnt_b + 1, Duration::from_secs(30)).await;

    assert!(
        got_a > cnt_a,
        "fanout_st_a must refresh after source insert (got {got_a}, expected ≥ {})",
        cnt_a + 1
    );
    assert!(
        got_b > cnt_b,
        "fanout_st_b must refresh after source insert (got {got_b}, expected ≥ {})",
        cnt_b + 1
    );

    assert_eq!(
        db.count("public.fanout_st_a").await,
        2,
        "fanout_st_a must contain 2 rows after refresh"
    );
    assert_eq!(
        db.count("public.fanout_st_b").await,
        2,
        "fanout_st_b must contain 2 rows after refresh"
    );
}

#[tokio::test]
async fn test_scheduler_records_and_cleans_up_effective_full_fallback() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.refresh_strategy", "full", "full")
        .await;

    db.execute("CREATE TABLE effective_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO effective_src VALUES (1, 'initial')")
        .await;
    db.create_st(
        "effective_st",
        "SELECT id, val FROM effective_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    let source_oid = i64::from(db.table_oid("effective_src").await);
    let buffer = db.change_buffer_table(source_oid).await;
    db.execute("INSERT INTO effective_src VALUES (2, 'fallback')")
        .await;
    let pending_changes = format!("SELECT count(*) FROM {buffer} WHERE action IN ('I', 'D')");
    assert!(
        db.query_scalar::<i64>(&pending_changes).await > 0,
        "CDC buffer should contain the insert"
    );

    let completed = db
        .wait_for_condition(
            "scheduler effective FULL fallback",
            "SELECT EXISTS(SELECT 1
               FROM pgtrickle.pgt_refresh_history h
               JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
              WHERE st.pgt_name = 'effective_st'
                AND h.status = 'COMPLETED'
                AND h.refresh_reason = 'CONFIGURED_FULL')",
            Duration::from_secs(60),
            Duration::from_millis(300),
        )
        .await;
    assert!(
        completed,
        "scheduler should complete the configured FULL fallback"
    );

    let (action, strategy, was_fallback): (String, String, bool) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used, h.was_full_fallback
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
          WHERE st.pgt_name = 'effective_st'
            AND h.refresh_reason = 'CONFIGURED_FULL'
          ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read scheduler fallback history");
    assert_eq!(action, "FULL");
    assert_eq!(strategy, "FULL");
    assert!(was_fallback);

    assert_eq!(
        db.query_scalar::<i64>(&pending_changes).await,
        0,
        "effective FULL finalization should remove consumed CDC rows"
    );
    let (full_count, diff_count): (i64, i64) = sqlx::query_as(
        "SELECT total_full_refreshes, total_diff_refreshes
           FROM pgtrickle.pgt_refresh_summary
          WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables
                           WHERE pgt_name = 'effective_st')",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read refresh summary");
    assert!(full_count >= 1);
    assert_eq!(diff_count, 0);

    db.alter_system_reset_and_wait("pg_trickle.refresh_strategy", "auto")
        .await;
}

/// API-1/2: `pause_scheduler` stops the scheduler from dispatching a node;
/// `resume_scheduler` re-enables it.
#[tokio::test]
async fn test_pause_resume_scheduler_basic() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE pause_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO pause_src VALUES (1, 10)").await;
    db.create_st("pause_st", "SELECT id, val FROM pause_src", "1s", "FULL")
        .await;

    // Wait for the initial refresh.
    let baseline = wait_for_n_refreshes(&db, "pause_st", 1, Duration::from_secs(30)).await;
    assert!(
        baseline >= 1,
        "pause_st must refresh at least once initially"
    );
    assert_eq!(db.count("public.pause_st").await, 1);

    // Pause the node.
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.pause_st'])")
        .await;

    // Insert new data — the scheduler should NOT dispatch the node.
    db.execute("INSERT INTO pause_src VALUES (2, 20)").await;

    // Wait two scheduler intervals to give the scheduler time to skip the node.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let after_pause: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables d ON h.pgt_id = d.pgt_id \
             WHERE d.pgt_name = 'pause_st' AND h.status = 'COMPLETED'",
        )
        .await;

    assert_eq!(
        after_pause, baseline,
        "pause_st should not refresh while paused (baseline={baseline}, after={after_pause})"
    );
    // Data should still be stale.
    assert_eq!(
        db.count("public.pause_st").await,
        1,
        "pause_st must still have 1 row while paused"
    );

    // Resume and wait for the scheduler to pick it up.
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['public.pause_st'])")
        .await;

    let after_resume =
        wait_for_n_refreshes(&db, "pause_st", baseline + 1, Duration::from_secs(30)).await;
    assert!(
        after_resume > baseline,
        "pause_st must refresh after resume (got {after_resume}, expected ≥ {})",
        baseline + 1
    );
    assert_eq!(
        db.count("public.pause_st").await,
        2,
        "pause_st must contain 2 rows after resume refresh"
    );
}

#[tokio::test]
async fn test_scheduler_paused_atomic_member_stays_stale_until_resume() {
    for mode in ["off", "dry_run"] {
        let db = E2eDb::new_dedicated().await.with_extension().await;
        configure_fast_scheduler(&db).await;
        db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", mode, mode)
            .await;
        db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
            .await;

        db.execute("CREATE TABLE pause_group_src (id INT PRIMARY KEY, val INT)")
            .await;
        db.execute("INSERT INTO pause_group_src VALUES (1, 10), (2, 20), (3, 30)")
            .await;
        // The 1h schedule leaves an idle window before pause; members become due afterward.
        for (name, query) in [
            (
                "pause_group_b",
                "SELECT id, val FROM pause_group_src WHERE val <= 20",
            ),
            (
                "pause_group_c",
                "SELECT id, val FROM pause_group_src WHERE val >= 20",
            ),
            (
                "pause_group_d",
                "SELECT b.id AS b_id, c.id AS c_id, b.val + c.val AS total \
                 FROM pause_group_b b JOIN pause_group_c c ON b.id = c.id",
            ),
        ] {
            db.execute(&format!(
                "SELECT pgtrickle.create_stream_table('{name}', $${query}$$, \
                 '1h', 'FULL', true, 'atomic')"
            ))
            .await;
        }
        db.create_st(
            "pause_group_control",
            "SELECT id, val FROM pause_group_src",
            "1s",
            "DIFFERENTIAL",
        )
        .await;

        for name in [
            "pause_group_b",
            "pause_group_c",
            "pause_group_d",
            "pause_group_control",
        ] {
            let count = wait_for_n_refreshes(&db, name, 1, Duration::from_secs(60)).await;
            assert!(count >= 1, "{name} did not populate in {mode} mode");
        }
        assert!(
            db.query_scalar::<bool>(
                "SELECT count(*) = 3 AND count(DISTINCT group_id) = 1 \
                   FROM pgtrickle.diamond_groups() \
                  WHERE member_schema = 'public' \
                    AND member_name IN ('pause_group_b', 'pause_group_c', 'pause_group_d')"
            )
            .await,
            "B, C, and D must be members of one atomic diamond group in {mode} mode"
        );

        let group_refresh_baselines = sqlx::query_as::<_, (String, i64, i64)>(
            "SELECT st.pgt_name::text, \
                    count(*) FILTER (WHERE h.status = 'COMPLETED')::bigint, \
                    count(*)::bigint \
               FROM pgtrickle.pgt_stream_tables st \
               LEFT JOIN pgtrickle.pgt_refresh_history h USING (pgt_id) \
              WHERE st.pgt_name IN ('pause_group_b', 'pause_group_c', 'pause_group_d') \
              GROUP BY st.pgt_name",
        )
        .fetch_all(&db.pool)
        .await
        .expect("read atomic group refresh baselines");
        assert_eq!(group_refresh_baselines.len(), 3);
        let group_refreshes: i64 = group_refresh_baselines.iter().map(|row| row.2).sum();
        let control_refresh_baseline =
            wait_for_n_refreshes(&db, "pause_group_control", 1, Duration::from_secs(30)).await;

        assert_eq!(
            db.query_scalar::<String>("SELECT current_setting('pg_trickle.parallel_refresh_mode')")
                .await,
            mode,
            "scheduler must use the requested sequential path"
        );
        assert!(
            db.query_scalar::<bool>(
                "SELECT bool_and(st.last_refresh_at > now() - interval '55 minutes') \
                        AND bool_and(st.status = 'ACTIVE' AND st.consecutive_errors = 0 \
                                     AND st.fuse_mode = 'off' AND st.fuse_state = 'armed') \
                        AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_source_gates g \
                                        WHERE g.source_relid = 'pause_group_src'::regclass) \
                        AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                                        JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                                        WHERE st.pgt_name IN ('pause_group_b', 'pause_group_c', \
                                                              'pause_group_d') \
                                          AND h.status = 'RUNNING') \
                   FROM pgtrickle.pgt_stream_tables st \
                  WHERE st.pgt_name IN ('pause_group_b', 'pause_group_c', 'pause_group_d')"
            )
            .await,
            "group must be idle, healthy, ungated, and not due before pause in {mode} mode"
        );
        assert_eq!(
            db.query_scalar::<String>(
                "SELECT pgtrickle.pause_scheduler(ARRAY['public.pause_group_b'])"
            )
            .await,
            "OK"
        );
        db.execute("INSERT INTO pause_group_src VALUES (4, 20)")
            .await;
        let source_oid = i64::from(db.table_oid("pause_group_src").await);
        let change_buffer = db.change_buffer_table(source_oid).await;
        assert!(
            db.wait_for_condition(
                "control source insert capture",
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {change_buffer} WHERE id = 4 AND action = 'I')"
                ),
                Duration::from_secs(30),
                Duration::from_millis(50),
            )
            .await,
            "source insert was not captured before scheduler progress in {mode} mode"
        );
        db.execute(
            "UPDATE pgtrickle.pgt_stream_tables \
                SET last_refresh_at = now() - interval '2 hours' \
              WHERE pgt_name IN ('pause_group_b', 'pause_group_c', 'pause_group_d', \
                                 'pause_group_control')",
        )
        .await;

        // A completed refresh can have taken its source snapshot before the
        // committed insert. Wait for the observable row as well as new history
        // so scheduler progress proves this source change was applied.
        let control_caught_up = db
            .wait_for_condition(
                "unpaused control consumes committed source row",
                &format!(
                    "SELECT (SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
                              JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                             WHERE st.pgt_name = 'pause_group_control' \
                               AND h.status = 'COMPLETED') > {control_refresh_baseline} \
                        AND EXISTS (SELECT 1 FROM pause_group_control \
                                    WHERE id = 4 AND val = 20)"
                ),
                Duration::from_secs(30),
                Duration::from_millis(50),
            )
            .await;
        assert!(
            control_caught_up,
            "unpaused source consumer did not apply the committed row in {mode} mode"
        );
        db.assert_st_matches_query("pause_group_control", "SELECT id, val FROM pause_group_src")
            .await;

        tokio::time::sleep(Duration::from_secs(2)).await;
        let after_pause: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
                   JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                  WHERE st.pgt_name IN ('pause_group_b', 'pause_group_c', 'pause_group_d')",
            )
            .await;
        assert_eq!(
            after_pause, group_refreshes,
            "atomic group must stay deferred while B is paused in {mode} mode"
        );
        for table in ["pause_group_b", "pause_group_c"] {
            assert_eq!(
                db.query_scalar::<i64>(&format!("SELECT count(*) FROM {table} WHERE id = 4"))
                    .await,
                0,
                "{table} changed while B was paused in {mode} mode"
            );
        }
        assert_eq!(
            db.query_scalar::<i64>("SELECT count(*) FROM pause_group_d WHERE b_id = 4")
                .await,
            0,
            "pause_group_d changed while B was paused in {mode} mode"
        );

        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['public.pause_group_b'])")
            .await;
        for (name, completed, _) in group_refresh_baselines {
            assert!(
                wait_for_n_refreshes(&db, &name, completed + 1, Duration::from_secs(30)).await
                    > completed,
                "{name} did not refresh after resume in {mode} mode"
            );
        }
        db.assert_st_matches_query(
            "pause_group_b",
            "SELECT id, val FROM pause_group_src WHERE val <= 20",
        )
        .await;
        db.assert_st_matches_query(
            "pause_group_c",
            "SELECT id, val FROM pause_group_src WHERE val >= 20",
        )
        .await;
        db.assert_st_matches_query(
            "pause_group_d",
            "SELECT b.id AS b_id, c.id AS c_id, b.val + c.val AS total \
             FROM pause_group_b b JOIN pause_group_c c ON b.id = c.id",
        )
        .await;
    }
}

/// API-1: `pause_scheduler` reports a bounded timeout while an active refresh
/// cannot drain, and the worker can finish after the blocking condition clears.
#[tokio::test]
async fn test_pause_scheduler_drain_timeout() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_drain_timeout", "1", "1")
        .await;

    db.execute("CREATE TABLE drain_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO drain_src VALUES (1, 1)").await;
    db.execute(
        "CREATE FUNCTION public.drain_refresh_gate() RETURNS boolean
         LANGUAGE plpgsql VOLATILE AS $$
         BEGIN
             -- Keep the test barrier beyond pause_scheduler's drain deadline.
             PERFORM set_config('lock_timeout', '30s', true);
             PERFORM pg_advisory_xact_lock(1219001::bigint);
             RETURN true;
         END
         $$",
    )
    .await;
    db.create_st(
        "drain_st",
        "SELECT id, val, public.drain_refresh_gate() AS gate FROM drain_src",
        "1s",
        "FULL",
    )
    .await;
    db.refresh_st("drain_st").await;

    let baseline = wait_for_n_refreshes(&db, "drain_st", 1, Duration::from_secs(30)).await;
    assert!(
        baseline >= 1,
        "drain_st must have a completed baseline refresh"
    );

    let mut barrier = db
        .pool
        .acquire()
        .await
        .expect("failed to acquire scheduler barrier connection");
    let barrier_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier)
        .await
        .expect("failed to get scheduler barrier PID");
    sqlx::query("SELECT pg_advisory_lock(1219001::bigint)")
        .execute(&mut *barrier)
        .await
        .expect("failed to hold scheduler barrier");

    // The 1s schedule reaches this gate while the test holds its advisory lock.
    let blocked_refresh = format!(
        "SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity a
            WHERE a.datname = current_database()
              AND a.backend_type = 'pg_trickle refresh worker'
              AND a.wait_event_type = 'Lock'
              AND {barrier_pid} = ANY(pg_blocking_pids(a.pid))
        )"
    );
    assert!(
        db.wait_for_condition(
            "scheduled refresh blocked on the test barrier",
            &blocked_refresh,
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await,
        "the scheduler must reach the blocked refresh query before pause"
    );

    let start = std::time::Instant::now();
    let error = db
        .try_execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.drain_st'])")
        .await;
    let error = error.expect_err("pause_scheduler must time out while the refresh remains blocked");
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(10),
        "pause_scheduler must complete within 10 s with a 1 s drain_timeout (took {elapsed:?})"
    );
    assert!(
        error.to_string().contains("pause_scheduler timed out"),
        "pause_scheduler returned an unexpected error: {error}"
    );

    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock(1219001::bigint)")
        .fetch_one(&mut *barrier)
        .await
        .expect("failed to release scheduler barrier");
    assert!(released, "test must release the scheduler barrier");

    let after_timeout =
        wait_for_n_refreshes(&db, "drain_st", baseline + 1, Duration::from_secs(30)).await;
    assert!(
        after_timeout > baseline,
        "the in-flight refresh must finish after releasing the barrier"
    );

    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['public.drain_st'])")
        .await;
    db.alter_system_reset_and_wait("pg_trickle.parallel_refresh_mode", "on")
        .await;
    db.alter_system_reset_and_wait("pg_trickle.scheduler_drain_timeout", "30")
        .await;
}

/// #1488: a fused worker's current upstream delta is not the complete history
/// for its downstream member. Drive the real scheduler with an already
/// accumulated upstream backlog and new changes in the same worker tick.
/// The downstream must consume the backlog, not the above-bound new batch.
async fn assert_fused_chain_consumes_complete_cdc_windows(
    aggregate_query: &str,
    legacy_cte_fusion: bool,
) {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;
    // Both the default and legacy opt-in must execute the same safe worker path.
    let setting = if legacy_cte_fusion { "on" } else { "off" };
    db.alter_system_set_and_wait("pg_trickle.enable_fused_refresh", setting, setting)
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "trigger", "trigger")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_trigger_mode", "row", "row")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;

    for name in ["fused_a", "fused_b"] {
        db.execute(&format!(
            "CREATE TABLE {name} (id INT PRIMARY KEY, k INT NOT NULL, v INT NOT NULL)"
        ))
        .await;
    }
    db.execute("INSERT INTO fused_a SELECT g, g % 4, g FROM generate_series(1, 1000) g")
        .await;
    db.execute("INSERT INTO fused_b SELECT g, g % 4, g FROM generate_series(1, 10) g")
        .await;
    let upstream_query = "SELECT 'a'::text AS src, id, k, v FROM fused_a \
                          UNION ALL SELECT 'b'::text AS src, id, k, v FROM fused_b";
    // Long schedules plus explicit pause/drain and due timestamps make each
    // dispatch independent of sleeps or a race with the next periodic tick.
    db.create_st("fused_up", upstream_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("fused_down", aggregate_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fused_up', 'fused_down'])")
        .await;
    db.assert_st_matches_query("fused_down", aggregate_query)
        .await;

    let up_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fused_up'")
        .await;
    let down_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fused_down'",
        )
        .await;
    let buffer = format!("pgtrickle_changes.changes_pgt_{up_id}");
    let members = format!("ARRAY[{up_id}, {down_id}]::bigint[]");

    // Use an independent scheduler job to witness that the database-wide
    // safe watermark has reached the committed fixture writes. A tick may
    // legitimately retain an older watermark while active transactions drain.
    db.execute("CREATE TABLE fused_probe_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO fused_probe_src VALUES (1, 0)")
        .await;
    db.create_st(
        "fused_probe",
        "SELECT id, v FROM fused_probe_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fused_probe'])")
        .await;
    let probe_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fused_probe'",
        )
        .await;

    // Two independent upstream refreshes while the consumer is paused:
    // INSERT, DELETE, and two changes to the same logical row.
    db.execute("INSERT INTO fused_a VALUES (1001, 1, 7), (1002, 2, 8)")
        .await;
    db.execute("UPDATE fused_a SET v = 20 WHERE id = 1").await;
    db.execute("DELETE FROM fused_a WHERE id = 2").await;
    db.refresh_st_with_retry("fused_up").await;
    db.assert_st_matches_query("fused_up", upstream_query).await;
    db.execute("UPDATE fused_a SET k = 3, v = 30 WHERE id = 1")
        .await;
    db.execute("INSERT INTO fused_b VALUES (11, 1, 9)").await;
    db.refresh_st_with_retry("fused_up").await;
    db.assert_st_matches_query("fused_up", upstream_query).await;
    assert!(
        db.query_scalar::<bool>(&format!("SELECT COUNT(DISTINCT lsn) >= 2 FROM {buffer}"))
            .await,
        "the test must accumulate more than one upstream refresh"
    );

    // On each active tick (0 and 1), a multi-LSN upstream backlog already
    // exists before the tick's new writes arrive. A single fused-chain job
    // must consume BOTH the pre-existing backlog and the fresh same-job
    // upstream publication (#1488 + #1637). Tick 2 is a quiet drain tick.
    for tick in 0..3 {
        if tick == 1 {
            db.execute("UPDATE fused_a SET v = v + 1 WHERE id = 1001")
                .await;
            db.refresh_st_with_retry("fused_up").await;
            db.execute("UPDATE fused_a SET v = v + 2 WHERE id = 1002")
                .await;
            db.refresh_st_with_retry("fused_up").await;
        }

        let eligible_lsn: String = db
            .query_scalar(&format!("SELECT MAX(lsn)::text FROM {buffer}"))
            .await;
        if tick < 2 {
            assert!(
                db.query_scalar::<bool>(&format!(
                    "SELECT COALESCE((frontier #>> '{{sources,pgt_{up_id},lsn}}')::pg_lsn, '0/0'::pg_lsn) \
                         < '{eligible_lsn}'::pg_lsn FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {down_id}"
                ))
                .await,
                "tick {tick}: a real unconsumed backlog must exist"
            );
            assert!(
                db.query_scalar::<bool>(&format!(
                    "SELECT COUNT(DISTINCT lsn) >= 2 FROM {buffer} \
                     WHERE lsn > COALESCE((SELECT (frontier #>> '{{sources,pgt_{up_id},lsn}}')::pg_lsn \
                                          FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {down_id}), '0/0'::pg_lsn)"
                ))
                .await,
                "tick {tick}: backlog must span at least two distinct upstream refreshes"
            );
        }

        if tick == 0 {
            db.execute("INSERT INTO fused_a VALUES (1003, 1, 100000), (1004, 2, 12)")
                .await;
            db.execute("UPDATE fused_a SET k = 0, v = -100000 WHERE id = 1")
                .await;
        } else if tick == 1 {
            db.execute("DELETE FROM fused_a WHERE id = 1003").await;
            db.execute("UPDATE fused_a SET v = 42 WHERE id = 1").await;
            db.execute("UPDATE fused_b SET v = 99 WHERE id = 11").await;
        }

        // Capture a WAL position after the fixture writes committed, then
        // keep the chain paused until a real independent job has observed a
        // safe cut at or beyond it. Do not disable the writer holdback.
        let required_cut: String = db
            .query_scalar("SELECT pg_current_wal_insert_lsn()::text")
            .await;
        db.execute("UPDATE fused_probe_src SET v = v + 1 WHERE id = 1")
            .await;
        let before_probe: i64 = db
            .query_scalar("SELECT COALESCE(MAX(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")
            .await;
        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['fused_probe'])")
            .await;
        let probe_ready = format!(
            "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
             WHERE job_id > {before_probe} AND member_pgt_ids = ARRAY[{probe_id}]::bigint[] \
               AND status = 'SUCCEEDED' AND tick_watermark_lsn >= '{required_cut}'::pg_lsn)"
        );
        assert!(
            db.wait_for_condition(
                "scheduler safe watermark covers fixture writes",
                &probe_ready,
                Duration::from_secs(60),
                Duration::from_millis(100),
            )
            .await,
            "tick {tick}: scheduler did not reach required cut {required_cut}"
        );
        db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fused_probe'])")
            .await;

        let before_job: i64 = db
            .query_scalar("SELECT COALESCE(MAX(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")
            .await;
        let before_refresh: i64 = db
            .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
            .await;
        db.execute(
            "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 hours' \
             WHERE pgt_name IN ('fused_up', 'fused_down')",
        )
        .await;
        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['fused_up', 'fused_down'])")
            .await;

        let succeeded = format!(
            "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
             WHERE job_id > {before_job} AND unit_kind = 'fused_chain' \
               AND member_pgt_ids = {members} AND status = 'SUCCEEDED')"
        );
        assert!(
            db.wait_for_condition(
                "fused-chain worker completion",
                &succeeded,
                Duration::from_secs(60),
                Duration::from_millis(50),
            )
            .await,
            "tick {tick}: must execute a real fused worker"
        );
        db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fused_up', 'fused_down'])")
            .await;
        let watermark: String = db
            .query_scalar(&format!(
                "SELECT tick_watermark_lsn::text FROM pgtrickle.pgt_scheduler_jobs \
                 WHERE job_id > {before_job} AND unit_kind = 'fused_chain' \
                   AND member_pgt_ids = {members} AND status = 'SUCCEEDED' \
                 ORDER BY job_id LIMIT 1"
            ))
            .await;
        assert!(
            db.query_scalar::<bool>(&format!(
                "SELECT '{eligible_lsn}'::pg_lsn <= '{watermark}'::pg_lsn"
            ))
            .await,
            "tick {tick}: the earlier backlog ({eligible_lsn}) must be inside the worker's window ({watermark}); probe cut {required_cut}"
        );

        // The old implementation either omitted the eligible backlog or
        // failed when the bounded-source code tried to read change_id from
        // the bypass table. A FULL fallback must not mask either failure.
        assert!(
            !db.query_scalar::<bool>(&format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history \
                 WHERE refresh_id > {before_refresh} AND pgt_id = ANY({members}) \
                   AND initiated_by = 'SCHEDULER_FUSED')"
            ))
            .await,
            "retired CTE fusion must not execute, regardless of the legacy GUC"
        );
        let differential_count: i64 = db
            .query_scalar(&format!(
                "SELECT COUNT(DISTINCT pgt_id) FROM pgtrickle.pgt_refresh_history \
                 WHERE refresh_id > {before_refresh} AND pgt_id = ANY({members}) \
                   AND tick_watermark_lsn = '{watermark}'::pg_lsn \
                   AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED' \
                   AND action = 'DIFFERENTIAL' AND NOT was_full_fallback \
                   AND merge_strategy_used <> 'FULL'"
            ))
            .await;
        if tick < 2 {
            assert_eq!(
                differential_count, 2,
                "tick {tick}: both members must apply deltas in the same job"
            );
        }
        assert!(
            db.query_scalar::<bool>(&format!(
                "SELECT NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id > {before_refresh} AND pgt_id = ANY({members}) \
               AND (action IN ('FULL', 'REINITIALIZE') OR was_full_fallback))"
            ))
            .await,
            "tick {tick}: no full refresh may repair the result"
        );

        let buffer_max_lsn: String = db
            .query_scalar(&format!("SELECT MAX(lsn)::text FROM {buffer}"))
            .await;
        if tick < 2 {
            assert!(
                db.query_scalar::<bool>(&format!(
                    "SELECT '{buffer_max_lsn}'::pg_lsn > '{watermark}'::pg_lsn"
                ))
                .await,
                "tick {tick}: fresh same-job upstream publication ({buffer_max_lsn}) must be above watermark ({watermark})"
            );
            assert!(
                db.query_scalar::<bool>(&format!(
                    "SELECT (frontier #>> '{{sources,pgt_{up_id},lsn}}')::pg_lsn = '{buffer_max_lsn}'::pg_lsn \
                     FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {down_id}"
                ))
                .await,
                "tick {tick}: consumer frontier must advance past the backlog and consume the same-job publication ({buffer_max_lsn})"
            );
        }

        db.assert_st_matches_query("fused_up", upstream_query).await;
        db.assert_st_matches_query("fused_down", aggregate_query)
            .await;
    }

    // Drain without a FULL baseline; the omitted old batches must not
    // survive as permanent drift after the consumer reaches the last cut.
    db.assert_st_matches_query("fused_down", aggregate_query)
        .await;
}

#[tokio::test]
async fn test_scheduler_fused_chain_preserves_backlog_and_frontier() {
    assert_fused_chain_consumes_complete_cdc_windows(
        "SELECT u.k, SUM(u.v) AS total, COUNT(*) AS n \
         FROM (SELECT k, v FROM fused_up) u GROUP BY u.k",
        false,
    )
    .await;
}

#[tokio::test]
async fn test_scheduler_fused_chain_rescans_use_complete_bounded_history() {
    assert_fused_chain_consumes_complete_cdc_windows(
        "SELECT k, SUM(v) AS total, COUNT(*) AS n, MIN(v) AS lo, MAX(v) AS hi \
         FROM fused_up GROUP BY k",
        false,
    )
    .await;
}

/// Legacy PERF-2 opt-in must never route a worker around the normal CDC,
/// auxiliary-state, and frontier finalization protocol.
#[tokio::test]
async fn test_scheduler_legacy_cte_fusion_setting_preserves_cdc() {
    assert_fused_chain_consumes_complete_cdc_windows(
        "SELECT k, SUM(v) AS total, COUNT(*) AS n, MIN(v) AS lo, MAX(v) AS hi \
         FROM fused_up GROUP BY k",
        true,
    )
    .await;
}

/// #1637: In a fused chain s1 (periodic) -> g (CALCULATED), a single fused job
/// must propagate s1's fresh delta to g in the same transaction without a
/// 1-tick lag, and must not trigger a follow-up job that records NO_DATA on s1
/// and shifts s1's schedule.
#[tokio::test]
async fn test_scheduler_fused_chain_same_job_propagation_calculated_consumer() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;

    db.execute("CREATE TABLE fc1637_src (id INT PRIMARY KEY, k INT NOT NULL, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO fc1637_src SELECT g, g % 4, g FROM generate_series(1, 20) g")
        .await;

    let s1_query = "SELECT id, k, v FROM fc1637_src";
    let g_query = "SELECT u.k, SUM(u.v) AS total, COUNT(*) AS n \
                   FROM (SELECT k, v FROM fc1637_s1) u GROUP BY u.k";
    let g_base_query = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM fc1637_src GROUP BY k";

    db.create_st("fc1637_s1", s1_query, "10m", "DIFFERENTIAL")
        .await;
    db.create_st("fc1637_g", g_query, "calculated", "DIFFERENTIAL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fc1637_s1', 'fc1637_g'])")
        .await;

    let s1_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_s1'")
        .await;
    let g_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_g'")
        .await;
    let members = format!("ARRAY[{s1_id}, {g_id}]::bigint[]");

    // Independent probe to ensure the coordinator's safe watermark covers our insert.
    db.execute("CREATE TABLE fc1637_probe_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO fc1637_probe_src VALUES (1, 0)")
        .await;
    db.create_st(
        "fc1637_probe",
        "SELECT id, v FROM fc1637_probe_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fc1637_probe'])")
        .await;
    let probe_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_probe'",
        )
        .await;

    db.execute("INSERT INTO fc1637_src VALUES (21, 1, 100)")
        .await;
    let required_cut: String = db
        .query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .await;
    db.execute("UPDATE fc1637_probe_src SET v = v + 1 WHERE id = 1")
        .await;
    let before_probe: i64 = db
        .query_scalar("SELECT COALESCE(MAX(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")
        .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['fc1637_probe'])")
        .await;
    assert!(
        db.wait_for_condition(
            "probe reaches safe cut",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
                 WHERE job_id > {before_probe} AND member_pgt_ids = ARRAY[{probe_id}]::bigint[] \
                   AND status = 'SUCCEEDED' AND tick_watermark_lsn >= '{required_cut}'::pg_lsn)"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fc1637_probe'])")
        .await;

    let before_job: i64 = db
        .query_scalar("SELECT COALESCE(MAX(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")
        .await;
    let before_refresh: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;

    // Make ONLY s1 due; g is CALCULATED.
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '20 minutes' \
         WHERE pgt_name = 'fc1637_s1'",
    )
    .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['fc1637_s1', 'fc1637_g'])")
        .await;

    assert!(
        db.wait_for_condition(
            "single fused-chain job completes",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
                 WHERE job_id > {before_job} AND unit_kind = 'fused_chain' \
                   AND member_pgt_ids = {members} AND status = 'SUCCEEDED')"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );

    // Wait until g actually converges (which must happen in that same job).
    assert!(
        db.wait_for_condition(
            "g reflects insert in same job",
            "SELECT total = 145 FROM fc1637_g WHERE k = 1",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await
    );
    db.assert_st_matches_query("fc1637_s1", s1_query).await;
    db.assert_st_matches_query("fc1637_g", g_base_query).await;

    let s1_last_refresh: String = db
        .query_scalar(&format!(
            "SELECT last_refresh_at::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {s1_id}"
        ))
        .await;

    // Let several scheduler intervals pass (configure_fast_scheduler uses 100ms).
    // No extra re-run of the fused chain and no NO_DATA shift on s1 may occur.
    tokio::time::sleep(Duration::from_millis(1200)).await;

    let job_count: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_scheduler_jobs \
             WHERE job_id > {before_job} AND unit_kind = 'fused_chain' \
               AND member_pgt_ids = {members}"
        ))
        .await;
    assert_eq!(
        job_count, 1,
        "CALCULATED consumer must not trigger a second fused-chain job"
    );

    let history_rows: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id > {before_refresh} AND pgt_id = ANY({members}) \
               AND action = 'DIFFERENTIAL' AND status = 'COMPLETED' AND delta_row_count > 0"
        ))
        .await;
    assert_eq!(
        history_rows, 2,
        "both s1 and g must run DIFFERENTIAL with delta_row_count > 0 in the single job"
    );

    let extra_no_data: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id > {before_refresh} AND pgt_id = ANY({members}) \
               AND action = 'NO_DATA'"
        ))
        .await;
    assert_eq!(extra_no_data, 0, "no extra NO_DATA runs may occur");

    let s1_last_refresh_later: String = db
        .query_scalar(&format!(
            "SELECT last_refresh_at::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {s1_id}"
        ))
        .await;
    assert_eq!(
        s1_last_refresh, s1_last_refresh_later,
        "s1.last_refresh_at must not be shifted by follow-up jobs"
    );
}

/// #1637: In a fused chain where the consumer has a shorter schedule than the
/// producer (s1=1h -> g=1s), running g on its 1s cadence must skip s1 instead
/// of recording NO_DATA (which would reset s1.last_refresh_at and starve s1)
/// or pulling s1's refresh off its 1h schedule.
#[tokio::test]
async fn test_scheduler_fused_chain_shorter_consumer_preserves_producer_schedule() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;

    db.execute("CREATE TABLE fc1637_short_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO fc1637_short_src VALUES (1, 10)")
        .await;

    db.create_st(
        "fc1637_slow_s1",
        "SELECT id, v FROM fc1637_short_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "fc1637_fast_g",
        "SELECT COUNT(*) AS n, COALESCE(SUM(v), 0) AS total FROM fc1637_slow_s1",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    let s1_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_slow_s1'",
        )
        .await;
    let g_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_fast_g'",
        )
        .await;
    let members = format!("ARRAY[{s1_id}, {g_id}]::bigint[]");

    let initial_s1_refresh_at: String = db
        .query_scalar(&format!(
            "SELECT last_refresh_at::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {s1_id}"
        ))
        .await;
    let before_refresh: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    let before_job: i64 = db
        .query_scalar("SELECT COALESCE(MAX(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")
        .await;

    // Even when the base table has pending changes, s1 (1h) must not run off-schedule.
    db.execute("INSERT INTO fc1637_short_src VALUES (2, 20)")
        .await;

    assert!(
        db.wait_for_condition(
            "fast consumer executes multiple fused-chain jobs",
            &format!(
                "SELECT (SELECT COUNT(*) FROM pgtrickle.pgt_scheduler_jobs \
                  WHERE job_id > {before_job} AND unit_kind = 'fused_chain' \
                    AND member_pgt_ids = {members} AND status = 'SUCCEEDED') >= 3 \
                 AND (SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history \
                  WHERE refresh_id > {before_refresh} AND pgt_id = {g_id} \
                    AND status = 'COMPLETED') >= 3"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await
    );

    let s1_history_after: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id > {before_refresh} AND pgt_id = {s1_id}"
        ))
        .await;
    assert_eq!(
        s1_history_after, 0,
        "producer on 1h schedule must be skipped when shorter-schedule consumer triggers the fused chain"
    );

    let later_s1_refresh_at: String = db
        .query_scalar(&format!(
            "SELECT last_refresh_at::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {s1_id}"
        ))
        .await;
    assert_eq!(
        initial_s1_refresh_at, later_s1_refresh_at,
        "producer last_refresh_at must remain unchanged"
    );
    assert_eq!(
        db.count("fc1637_slow_s1").await,
        1,
        "producer must not pull unscheduled source changes"
    );
}

/// #1637: Equal-schedule fused chains (s1=10m -> g=10m) must propagate s1's
/// delta to g in the same job, while a longer-schedule consumer (s1=1s -> g=1h)
/// must not be forced to refresh on s1's faster cadence.
#[tokio::test]
async fn test_scheduler_fused_chain_equal_and_longer_consumer_schedules() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.refresh_strategy",
        "differential",
        "differential",
    )
    .await;

    // Part 1: Equal schedules (10m -> 10m) propagate in one job.
    db.execute("CREATE TABLE fc1637_eq_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO fc1637_eq_src VALUES (1, 10)").await;
    db.create_st(
        "fc1637_eq_s1",
        "SELECT id, v FROM fc1637_eq_src",
        "10m",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "fc1637_eq_g",
        "SELECT COUNT(*) AS n, COALESCE(SUM(v), 0) AS total FROM fc1637_eq_s1",
        "10m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['fc1637_eq_s1', 'fc1637_eq_g'])")
        .await;

    let eq_s1_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_eq_s1'",
        )
        .await;
    let eq_g_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_eq_g'",
        )
        .await;
    let eq_members = format!("ARRAY[{eq_s1_id}, {eq_g_id}]::bigint[]");

    // Part 2: Longer consumer (1s -> 1h) is not pulled by faster producer.
    db.execute("CREATE TABLE fc1637_long_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO fc1637_long_src VALUES (1, 5)")
        .await;
    db.create_st(
        "fc1637_fast_s1",
        "SELECT id, v FROM fc1637_long_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "fc1637_slow_g",
        "SELECT COUNT(*) AS n, COALESCE(SUM(v), 0) AS total FROM fc1637_fast_s1",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let long_s1_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_fast_s1'",
        )
        .await;
    let long_g_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'fc1637_slow_g'",
        )
        .await;

    let before_long_refresh: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    db.execute("INSERT INTO fc1637_long_src VALUES (2, 15)")
        .await;
    assert!(
        db.wait_for_condition(
            "fast producer refreshes on its 1s schedule",
            &format!(
                "SELECT (SELECT count(*) = 2 FROM fc1637_fast_s1) \
                 AND EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history \
                   WHERE refresh_id > {before_long_refresh} AND pgt_id = {long_s1_id} \
                     AND action = 'DIFFERENTIAL' AND status = 'COMPLETED')"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );
    let slow_g_runs: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id > {before_long_refresh} AND pgt_id = {long_g_id}"
        ))
        .await;
    assert_eq!(
        slow_g_runs, 0,
        "1h consumer must not run when 1s producer refreshes"
    );

    // Complete Part 1 after watermark covers the insert into fc1637_eq_src.
    db.execute("INSERT INTO fc1637_eq_src VALUES (2, 25)").await;
    let required_cut: String = db
        .query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .await;
    // Wait until the active fast_s1 job witnesses a watermark >= required_cut.
    assert!(
        db.wait_for_condition(
            "watermark passes eq insert",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
                 WHERE status = 'SUCCEEDED' AND tick_watermark_lsn >= '{required_cut}'::pg_lsn)"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );
    let before_eq_job: i64 = db
        .query_scalar("SELECT COALESCE(MAX(job_id), 0) FROM pgtrickle.pgt_scheduler_jobs")
        .await;
    let before_eq_refresh: i64 = db
        .query_scalar("SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history")
        .await;
    // Make ONLY eq_s1 due (20 minutes > 10m) while eq_g was refreshed 5 minutes ago
    // (still < 10m, simulating creation/jitter offset), wait: eq_g is 10m <= 10m
    // and s1 publishes a fresh delta, so eq_g must still consume it in the same job!
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '20 minutes' \
         WHERE pgt_name = 'fc1637_eq_s1'",
    )
    .await;
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '5 minutes' \
         WHERE pgt_name = 'fc1637_eq_g'",
    )
    .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['fc1637_eq_s1', 'fc1637_eq_g'])")
        .await;
    assert!(
        db.wait_for_condition(
            "equal-schedule fused job completes",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_scheduler_jobs \
                 WHERE job_id > {before_eq_job} AND unit_kind = 'fused_chain' \
                   AND member_pgt_ids = {eq_members} AND status = 'SUCCEEDED')"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );
    assert!(
        db.wait_for_condition(
            "equal-schedule consumer converges in same job",
            "SELECT total = 35 AND n = 2 FROM fc1637_eq_g",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await
    );
    let eq_diff_count: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(DISTINCT pgt_id) FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id > {before_eq_refresh} AND pgt_id = ANY({eq_members}) \
               AND action = 'DIFFERENTIAL' AND status = 'COMPLETED' AND delta_row_count > 0"
        ))
        .await;
    assert_eq!(
        eq_diff_count, 2,
        "equal-schedule fused chain must run DIFFERENTIAL on both members in one job"
    );
}

#[tokio::test]
async fn test_scheduled_reinitialize_arms_automatic_partition_retention() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "off", "off")
        .await;
    db.execute("CREATE TABLE arm1499_src (id int NOT NULL, d date NOT NULL, amount int NOT NULL, PRIMARY KEY(id,d)) PARTITION BY RANGE(d)").await;
    db.execute("CREATE TABLE arm1499_old PARTITION OF arm1499_src FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')").await;
    db.execute("CREATE TABLE arm1499_live PARTITION OF arm1499_src FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')").await;
    db.execute("CREATE TABLE arm1499_default PARTITION OF arm1499_src DEFAULT")
        .await;
    db.execute("INSERT INTO arm1499_src VALUES (1,'2025-06-01',4),(2,'2026-06-01',8)")
        .await;
    let query = "SELECT d, SUM(amount) AS total, COUNT(*) AS n FROM arm1499_src GROUP BY d";
    db.create_st("arm1499_st", query, "1h", "DIFFERENTIAL")
        .await;
    let policy: serde_json::Value = db
        .query_scalar("SELECT pgtrickle.get_stream_table_partition_retention('arm1499_st')")
        .await;
    assert_ne!(policy["automatic_delete_with_source"], true);

    // Dropping DEFAULT can itself queue reinitialization. Drain the
    // scheduler before both setup operations so it cannot acquire the
    // refresh locks while the fixture is requesting the same rebuild.
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.arm1499_st'])")
        .await;
    db.execute("DROP TABLE arm1499_default").await;
    db.execute("SELECT pgtrickle.reinitialize_stream_table('arm1499_st')")
        .await;
    db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['public.arm1499_st'])")
        .await;
    assert!(
        db.wait_for_condition(
            "scheduler protected reinitialization completed",
            "SELECT EXISTS (
                SELECT 1 FROM pgtrickle.pgt_refresh_history h
                JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
                WHERE st.pgt_name = 'arm1499_st' AND h.action = 'REINITIALIZE'
                  AND h.status = 'COMPLETED' AND h.initiated_by = 'SCHEDULER'
                  AND st.is_populated AND NOT st.needs_reinit
            )",
            Duration::from_secs(90),
            Duration::from_millis(100),
        )
        .await
    );
    let policy: serde_json::Value = db
        .query_scalar("SELECT pgtrickle.get_stream_table_partition_retention('arm1499_st')")
        .await;
    assert_eq!(policy["automatic_delete_with_source"], true, "{policy}");
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.arm1499_st'])")
        .await;
    db.execute("DROP TABLE arm1499_old").await;
    db.assert_st_matches_query("arm1499_st", query).await;
    assert!(
        !db.query_scalar::<bool>(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'arm1499_st'",
        )
        .await
    );
}

#[tokio::test]
async fn test_parallel_long_refresh_does_not_stall_unrelated_stream_table() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    assert_eq!(
        db.show_setting("pg_trickle.adaptive_workers").await,
        "off",
        "pg_trickle.adaptive_workers must default to off"
    );

    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_dynamic_refresh_workers", "4", "4")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_concurrent_refreshes", "4", "4")
        .await;

    db.execute_seq(&[
        "CREATE TABLE slow1565_src (id INT PRIMARY KEY, delay_seconds FLOAT8 NOT NULL)",
        "INSERT INTO slow1565_src VALUES (1, 0)",
        "CREATE TABLE fast1565_src (id SERIAL PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO fast1565_src (val) VALUES (10)",
    ])
    .await;

    db.create_st(
        "slow1565_st",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept, count(*)::bigint AS n FROM slow1565_src",
        "2s",
        "FULL",
    )
    .await;
    db.create_st(
        "slow1565_down",
        "SELECT n FROM slow1565_st",
        "2s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "fast1565_st",
        "SELECT id, val FROM fast1565_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    // Trigger a long refresh on slow1565_st (12 s inside PgSleep).
    db.execute("INSERT INTO slow1565_src VALUES (2, 12)").await;
    assert!(
        db.wait_for_condition(
            "slow1565_st worker enters pg_sleep",
            "SELECT EXISTS (
                SELECT 1 FROM pg_stat_activity
                WHERE datname = current_database()
                  AND backend_type = 'pg_trickle refresh worker'
                  AND wait_event = 'PgSleep'
            )",
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .await
    );

    // While slow1565_st is in flight, an unrelated stream table must be
    // able to complete multiple independent refresh waves on its own schedule.
    db.execute("INSERT INTO fast1565_src (val) VALUES (20)")
        .await;
    assert!(
        db.wait_for_condition(
            "fast1565_st applies first wave during slow refresh",
            "SELECT EXISTS (SELECT 1 FROM fast1565_st WHERE val = 20)",
            Duration::from_secs(8),
            Duration::from_millis(50),
        )
        .await
    );

    db.execute("INSERT INTO fast1565_src (val) VALUES (30)")
        .await;
    assert!(
        db.wait_for_condition(
            "fast1565_st applies second wave during slow refresh",
            "SELECT EXISTS (SELECT 1 FROM fast1565_st WHERE val = 30)",
            Duration::from_secs(8),
            Duration::from_millis(50),
        )
        .await
    );

    let slow_still_sleeping: bool = db
        .query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pg_stat_activity
                WHERE datname = current_database()
                  AND backend_type = 'pg_trickle refresh worker'
                  AND wait_event = 'PgSleep'
            )",
        )
        .await;
    assert!(
        slow_still_sleeping,
        "fast1565_st must complete both waves before slow1565_st finishes its 12s refresh"
    );

    // Clear the artificial delay after the running refresh so downstream catches up cleanly.
    db.execute("UPDATE slow1565_src SET delay_seconds = 0 WHERE id = 2")
        .await;
    assert!(
        db.wait_for_condition(
            "slow1565_down converges after slow1565_st finishes",
            "SELECT EXISTS (SELECT 1 FROM slow1565_down WHERE n = 2)",
            Duration::from_secs(60),
            Duration::from_millis(100),
        )
        .await
    );
}

#[tokio::test]
async fn test_adaptive_workers_scales_up_when_long_refresh_blocks_unrelated_unit() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0", "0")
        .await;
    db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", "'on'", "on")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_dynamic_refresh_workers", "4", "4")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_concurrent_refreshes", "4", "4")
        .await;
    db.alter_system_set_and_wait("pg_trickle.adaptive_workers_min", "1", "1")
        .await;
    db.alter_system_set_and_wait("pg_trickle.adaptive_workers_max", "4", "4")
        .await;
    db.alter_system_set_and_wait("pg_trickle.adaptive_workers", "on", "on")
        .await;

    // Wait until the idle adaptive target shrinks down to adaptive_workers_min = 1.
    assert!(
        db.wait_for_condition(
            "idle adaptive target shrinks to 1",
            "SELECT adaptive_target = 1 FROM pgtrickle.worker_pool_status()",
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );

    db.execute_seq(&[
        "CREATE TABLE adap1565_slow_src (id INT PRIMARY KEY, delay_seconds FLOAT8 NOT NULL)",
        "INSERT INTO adap1565_slow_src VALUES (1, 0)",
        "CREATE TABLE adap1565_fast_src (id SERIAL PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO adap1565_fast_src (val) VALUES (10)",
    ])
    .await;

    db.create_st(
        "adap1565_slow_st",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept, count(*)::bigint AS n FROM adap1565_slow_src",
        "2s",
        "FULL",
    )
    .await;
    db.create_st(
        "adap1565_fast_st",
        "SELECT id, val FROM adap1565_fast_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    // Wait for idle shrinkage again after initial creation activity.
    assert!(
        db.wait_for_condition(
            "idle adaptive target returns to 1",
            "SELECT adaptive_target = 1 FROM pgtrickle.worker_pool_status()",
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await
    );

    // Saturate the single permitted worker with a 12s refresh.
    db.execute("INSERT INTO adap1565_slow_src VALUES (2, 12)")
        .await;
    assert!(
        db.wait_for_condition(
            "adap1565_slow_st worker enters pg_sleep",
            "SELECT EXISTS (
                SELECT 1 FROM pg_stat_activity
                WHERE datname = current_database()
                  AND backend_type = 'pg_trickle refresh worker'
                  AND wait_event = 'PgSleep'
            )",
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .await
    );

    // Introduce due work on the unrelated fast ST; adaptive_target must grow
    // above 1 and let adap1565_fast_st refresh while adap1565_slow_st still sleeps.
    db.execute("INSERT INTO adap1565_fast_src (val) VALUES (99)")
        .await;
    let fast_refreshed = db
        .wait_for_condition(
            "adap1565_fast_st refreshes during slow refresh under adaptive_workers=on",
            "SELECT EXISTS (SELECT 1 FROM adap1565_fast_st WHERE val = 99)",
            Duration::from_secs(8),
            Duration::from_millis(50),
        )
        .await;
    if !fast_refreshed {
        let pool_status: String = db
            .query_scalar("SELECT row_to_json(w)::text FROM pgtrickle.worker_pool_status() w")
            .await;
        let jobs: String = db
            .query_scalar(
                "SELECT COALESCE(json_agg(j)::text, '[]') FROM pgtrickle.pgt_scheduler_jobs j",
            )
            .await;
        panic!(
            "adap1565_fast_st did not refresh within 8s; worker_pool_status={pool_status}, jobs={jobs}"
        );
    }

    let target_after: i32 = db
        .query_scalar("SELECT adaptive_target FROM pgtrickle.worker_pool_status()")
        .await;
    assert!(
        target_after >= 2,
        "adaptive_target must scale up above 1 when waiting units are blocked (got {target_after})"
    );

    let slow_still_sleeping: bool = db
        .query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pg_stat_activity
                WHERE datname = current_database()
                  AND backend_type = 'pg_trickle refresh worker'
                  AND wait_event = 'PgSleep'
            )",
        )
        .await;
    assert!(
        slow_still_sleeping,
        "adap1565_fast_st must finish before adap1565_slow_st finishes its 12s refresh"
    );

    db.execute("UPDATE adap1565_slow_src SET delay_seconds = 0 WHERE id = 2")
        .await;
    assert!(
        db.wait_for_condition(
            "adap1565_slow_st finishes cleanly",
            "SELECT EXISTS (SELECT 1 FROM adap1565_slow_st WHERE n = 2)",
            Duration::from_secs(60),
            Duration::from_millis(100),
        )
        .await
    );
}

#[tokio::test]
async fn test_scheduler_reinitializes_on_inner_nested_view_replace() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA r_sched",
        "CREATE TABLE r_sched.a (id INT PRIMARY KEY, k INT NOT NULL, menge BIGINT NOT NULL)",
        "INSERT INTO r_sched.a SELECT g, g % 10, 1000 FROM generate_series(1, 100) g",
        "CREATE VIEW r_sched.innen AS SELECT id, k, CAST(menge AS numeric) / 1000 AS menge FROM r_sched.a",
        "CREATE VIEW r_sched.aussen AS SELECT id, k, menge FROM r_sched.innen",
    ])
    .await;

    let query = "SELECT k, sum(menge) AS summe, count(*) AS n FROM r_sched.aussen GROUP BY k";
    db.create_st("r_sched.g", query, "1s", "DIFFERENTIAL").await;
    db.assert_st_matches_query("r_sched.g", query).await;

    let baseline_reinit: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_schema = 'r_sched' AND s.pgt_name = 'g'",
        )
        .await;

    // Replace only the inner view with changed logic (same columns and types).
    db.execute(
        "CREATE OR REPLACE VIEW r_sched.innen AS \
         SELECT id, k, CAST(menge AS numeric) / 100 AS menge FROM r_sched.a",
    )
    .await;

    assert!(
        db.wait_for_condition(
            "scheduler automatically reinitializes r_sched.g after inner view replace",
            &format!(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                    JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                    WHERE s.pgt_schema = 'r_sched' AND s.pgt_name = 'g' \
                      AND h.refresh_id > {baseline_reinit} \
                      AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED' \
                      AND h.initiated_by = 'SCHEDULER' \
                      AND NOT s.needs_reinit \
                )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await,
        "Scheduler should automatically reinitialize r_sched.g after inner view replacement"
    );

    db.assert_st_matches_query("r_sched.g", query).await;

    let post_reinit_id: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_schema = 'r_sched' AND s.pgt_name = 'g'",
        )
        .await;

    // Subsequent base table insert must be processed differentially with the new inner view logic
    db.execute("INSERT INTO r_sched.a VALUES (101, 0, 1000)")
        .await;
    assert!(
        db.wait_for_condition(
            "scheduler applies post-reinit insert differentially",
            &format!(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                    JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                    WHERE s.pgt_schema = 'r_sched' AND s.pgt_name = 'g' \
                      AND h.refresh_id > {post_reinit_id} \
                      AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED' \
                      AND NOT h.was_full_fallback \
                )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await,
        "Post-reinit insert should be refreshed differentially by scheduler"
    );
    db.assert_st_matches_query("r_sched.g", query).await;
}

#[tokio::test]
async fn test_scheduler_reinitializes_non_superuser_view_without_crash_loop() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    let start_time_before: String = db
        .query_scalar("SELECT pg_postmaster_start_time()::text")
        .await;

    db.execute_seq(&[
        "CREATE ROLE app_owner NOSUPERUSER NOBYPASSRLS NOLOGIN",
        "CREATE SCHEMA s AUTHORIZATION app_owner",
        "GRANT USAGE ON SCHEMA pgtrickle TO app_owner",
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO app_owner",
    ])
    .await;

    let has_catalog_select: bool = db
        .query_scalar(
            "SELECT has_table_privilege('app_owner', 'pgtrickle.pgt_stream_tables', 'SELECT')",
        )
        .await;
    assert!(
        !has_catalog_select,
        "app_owner must not have SELECT on pgtrickle.pgt_stream_tables"
    );

    let query = "SELECT x.id, x.w FROM (SELECT id, w FROM s.v1) x";

    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        for stmt in [
            "SET ROLE app_owner",
            "CREATE TABLE s.t1 (id int PRIMARY KEY, v int NOT NULL)",
            "INSERT INTO s.t1 SELECT g, g FROM generate_series(1, 50) g",
            "CREATE VIEW s.v1 AS SELECT id, v * 1 AS w FROM s.t1",
            "SELECT pgtrickle.create_stream_table(name => 's.st', \
             query => 'SELECT x.id, x.w FROM (SELECT id, w FROM s.v1) x', \
             schedule => '1s', refresh_mode => 'DIFFERENTIAL')",
            "RESET ROLE",
        ] {
            sqlx::query(stmt)
                .execute(&mut *conn)
                .await
                .unwrap_or_else(|e| panic!("statement failed ({stmt}): {e}"));
        }
    }
    db.assert_st_matches_query("s.st", query).await;

    let baseline_reinit: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_schema = 's' AND s.pgt_name = 'st'",
        )
        .await;

    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        sqlx::query("SET ROLE app_owner")
            .execute(&mut *conn)
            .await
            .expect("SET ROLE app_owner");
        sqlx::query("CREATE OR REPLACE VIEW s.v1 AS SELECT id, v * 2 AS w FROM s.t1")
            .execute(&mut *conn)
            .await
            .expect("replace s.v1 as app_owner");
        sqlx::query("RESET ROLE")
            .execute(&mut *conn)
            .await
            .expect("RESET ROLE");
    }

    assert!(
        db.wait_for_condition(
            "scheduler automatically reinitializes non-superuser s.st after view replace",
            &format!(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                    JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                    WHERE s.pgt_schema = 's' AND s.pgt_name = 'st' \
                      AND h.refresh_id > {baseline_reinit} \
                      AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED' \
                      AND h.initiated_by = 'SCHEDULER' \
                      AND NOT s.needs_reinit \
                )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await,
        "Scheduler must reinitialize non-superuser view stream table without aborting"
    );

    db.assert_st_matches_query("s.st", query).await;

    let post_reinit_id: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_schema = 's' AND s.pgt_name = 'st'",
        )
        .await;

    db.execute("INSERT INTO s.t1 VALUES (51, 51)").await;
    assert!(
        db.wait_for_condition(
            "scheduler applies post-reinit insert differentially",
            &format!(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                    JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                    WHERE s.pgt_schema = 's' AND s.pgt_name = 'st' \
                      AND h.refresh_id > {post_reinit_id} \
                      AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED' \
                      AND NOT h.was_full_fallback \
                )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await,
        "Subsequent write must refresh differentially after scheduled non-superuser reinit"
    );
    db.assert_st_matches_query("s.st", query).await;

    let start_time_after: String = db
        .query_scalar("SELECT pg_postmaster_start_time()::text")
        .await;
    assert_eq!(
        start_time_before, start_time_after,
        "PostgreSQL postmaster must not restart during non-superuser view reinitialization"
    );

    let logs_out = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("inspect dedicated PostgreSQL container logs");
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&logs_out.stdout),
        String::from_utf8_lossy(&logs_out.stderr)
    );
    assert!(
        !logs.contains("non-unwinding panic")
            && !logs.contains("terminated by signal 6")
            && !logs.contains("terminating any other active server processes"),
        "PostgreSQL logs must show no backend crash loop:\n{logs}"
    );
}

#[tokio::test]
async fn test_scheduler_retained_base_rows_are_pending_only_for_slow_consumer() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "trigger", "trigger")
        .await;
    db.execute("CREATE TABLE owed_src (id INT PRIMARY KEY)")
        .await;
    let query = "SELECT id FROM owed_src";
    db.create_st("owed_slow", query, "1h", "DIFFERENTIAL").await;
    db.create_st("owed_fast", query, "1s", "FULL").await;
    let oid = db.table_oid("owed_src").await;
    let buffer = db.change_buffer_table(oid as i64).await;
    db.execute("INSERT INTO owed_src VALUES (1)").await;
    assert!(
        db.wait_for_condition(
            "first fast refresh",
            "SELECT EXISTS (SELECT FROM owed_fast WHERE id = 1)",
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await
    );
    let before: i64 = db
        .query_scalar("SELECT MAX(refresh_id) FROM pgtrickle.pgt_refresh_history")
        .await;
    let idle = format!(
        "SELECT count(*) >= 2 FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
         WHERE s.pgt_name = 'owed_fast' AND h.refresh_id > {before}
           AND h.status = 'COMPLETED' AND h.action = 'NO_DATA'"
    );
    assert!(
        db.wait_for_condition(
            "idle fast refreshes",
            &idle,
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await
    );
    let retained = format!(
        "SELECT EXISTS (SELECT FROM {buffer} b
         WHERE b.action = 'I' AND b.lsn <= (
             SELECT (frontier #>> '{{sources,{oid},lsn}}')::pg_lsn
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'owed_fast')
         AND b.lsn > (
             SELECT (frontier #>> '{{sources,{oid},lsn}}')::pg_lsn
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'owed_slow'))"
    );
    assert!(db.query_scalar::<bool>(&retained).await);
    assert_eq!(db.count("owed_slow").await, 0);
    db.execute("INSERT INTO owed_src VALUES (2)").await;
    assert!(
        db.wait_for_condition(
            "fresh change wakes fast consumer",
            "SELECT EXISTS (SELECT FROM owed_fast WHERE id = 2)",
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await
    );
    db.refresh_st("owed_slow").await;
    db.assert_st_matches_query("owed_slow", query).await;
    db.assert_st_matches_query("owed_fast", query).await;
}
