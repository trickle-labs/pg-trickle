//! E2E tests for the background worker (scheduler) and GUC configuration.
//!
//! These tests verify that:
//! - The extension loads correctly with `shared_preload_libraries`
//! - GUC parameters are registered and queryable
//! - The background scheduler automatically refreshes stale STs
//! - The scheduler respects the `pg_trickle.enabled` GUC
//!
//! **Note:** Background worker tests are timing-dependent. They use generous
//! timeouts and retry loops. The scheduler interval and minimum schedule
//! are lowered via `ALTER SYSTEM` to speed up tests.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;
use std::time::Duration;

// ── Helper ─────────────────────────────────────────────────────────────────

/// Configure the scheduler for fast testing:
/// - `pg_trickle.scheduler_interval_ms = 100` (wake every 100ms)
/// - `pg_trickle.min_schedule_seconds = 1` (allow 1-second schedule)
///
/// Uses `ALTER SYSTEM` + `pg_reload_conf()` so the background worker
/// picks up the changes.
///
/// Also waits for the pg_trickle scheduler BGW to appear in pg_stat_activity.
///
/// ## Why this is needed
///
/// `new_on_postgres_db()` now creates a fresh database for each test while
/// still resetting server-level `ALTER SYSTEM` state up front. That avoids
/// the brittle shared-`postgres` reset/bootstrap path while keeping tests
/// independent of execution order.
///
/// The wait helper nudges the launcher every 10 s via both
/// `pgtrickle._signal_launcher_rescan()` and `pg_reload_conf()`, so stale
/// `last_attempt` entries are re-evaluated and the launcher wakes promptly.
async fn configure_fast_scheduler(db: &E2eDb) {
    db.execute("ALTER SYSTEM SET pg_trickle.scheduler_interval_ms = 100")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.min_schedule_seconds = 1")
        .await;
    // Keep CI load from deferring the scheduler cycles these tests assert.
    db.execute("ALTER SYSTEM SET pg_trickle.load_shed_threshold = 0")
        .await;
    // Disable auto-backoff so 1-second schedules never get stretched in slow
    // CI containers — the default (true since v0.10.0) would double the
    // effective interval once a refresh takes > 950 ms.
    db.execute("ALTER SYSTEM SET pg_trickle.auto_backoff = off")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.scheduler_interval_ms", "100")
        .await;
    db.wait_for_setting("pg_trickle.min_schedule_seconds", "1")
        .await;
    db.wait_for_setting("pg_trickle.load_shed_threshold", "0")
        .await;
    db.wait_for_setting("pg_trickle.auto_backoff", "off").await;

    let sched_running = db.wait_for_scheduler(Duration::from_secs(90)).await;

    if !sched_running {
        // Dump diagnostic info before panicking.
        let launcher_count: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE backend_type = 'pg_trickle launcher'",
            )
            .await;
        let sched_count: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE backend_type = 'pg_trickle scheduler'",
            )
            .await;
        let db_name: String = db.query_scalar("SELECT current_database()").await;
        let enabled: String = db.show_setting("pg_trickle.enabled").await;
        let worker_count: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'background worker'",
            )
            .await;

        panic!(
            "pg_trickle scheduler did not appear in pg_stat_activity within 90 s.\n\
             Diagnostics: database={db_name}, enabled={enabled}, \
             launcher_count={launcher_count}, scheduler_count={sched_count}, \
             total_bgworkers={worker_count}\n\
             Possible causes: \
             (1) the launcher never re-probed the fresh test database after CREATE EXTENSION; \
             (2) launcher retry back-off exceeded the timeout; \
             (3) pg_trickle.enabled GUC is false; \
             (4) max_worker_processes exhausted — E2E image sets it to 128 (rebuild with \
             `just build-e2e-image` if using an older image)."
        );
    }
}

/// Wait until a ST has been auto-refreshed by checking pgt_refresh_history.
/// The scheduler (unlike manual refresh) writes history records.
/// Returns true if a completed record appears within the timeout.
#[allow(dead_code)]
async fn wait_for_scheduler_refresh(db: &E2eDb, pgt_name: &str, timeout: Duration) -> bool {
    let start = std::time::Instant::now();

    loop {
        if start.elapsed() > timeout {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;

        let count: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables d ON h.pgt_id = d.pgt_id \
                 WHERE d.pgt_name = '{pgt_name}' AND h.status = 'COMPLETED'"
            ))
            .await;

        if count > 0 {
            return true;
        }
    }
}

async fn assert_scheduled_differential_refresh(
    db: &E2eDb,
    pgt_name: &str,
    previous_id: i64,
    initial_data_timestamp: Option<String>,
    query: &str,
) {
    let refreshed = db
        .wait_for_auto_refresh_since(pgt_name, initial_data_timestamp, Duration::from_secs(60))
        .await;
    assert!(refreshed, "Scheduler did not refresh {pgt_name}");

    let differential_completed: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS ( \
             SELECT 1 FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = '{pgt_name}' AND h.refresh_id > {previous_id} \
             AND h.initiated_by = 'SCHEDULER' AND h.action = 'DIFFERENTIAL' \
             AND h.status = 'COMPLETED' AND NOT h.was_full_fallback \
             AND COALESCE(UPPER(h.merge_strategy_used), '') NOT IN ('', 'FULL') )"
        ))
        .await;
    assert!(
        differential_completed,
        "{pgt_name}: scheduler did not complete a non-fallback differential refresh"
    );
    db.assert_st_matches_query(pgt_name, query).await;
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_scheduler_idle_catalog_scaling_and_fresh_state() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("ALTER SYSTEM SET shared_preload_libraries = 'pg_trickle', 'pg_stat_statements'")
        .await;
    db.execute("ALTER SYSTEM SET pg_stat_statements.track = 'all'")
        .await;
    let restart = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL");
    assert!(
        restart.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restart.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    db.execute("CREATE EXTENSION pg_stat_statements").await;
    configure_fast_scheduler(&db).await;
    db.execute("CREATE TABLE idle_lookup_src(id int PRIMARY KEY)")
        .await;
    for i in 1..=32 {
        db.create_st(
            &format!("idle_lookup_{i}"),
            "SELECT id FROM idle_lookup_src",
            "1h",
            "DIFFERENTIAL",
        )
        .await;
    }

    for mode in ["off", "on"] {
        db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", mode, mode)
            .await;
        // Wait until at least one sweep runs under the active mode before resetting stats.
        db.execute("SELECT pg_stat_statements_reset()").await;
        let warmed = db
            .wait_for_condition(
                &format!("scheduler warmed in {mode} mode"),
                "SELECT COALESCE(( \
                     SELECT sum(calls) FROM pg_stat_statements \
                     WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
                       AND query LIKE 'SELECT pgt_id FROM pgtrickle.pgt_stream_tables%WHERE refresh_mode = $1 AND status = $2 ORDER BY pgt_id' \
                 ), 0) >= 2",
                Duration::from_secs(30),
                Duration::from_millis(100),
            )
            .await;
        assert!(warmed, "scheduler did not run warmup sweeps in {mode} mode");

        let scheduled_before: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE initiated_by = 'SCHEDULER'",
            )
            .await;
        db.execute("SELECT pg_stat_statements_reset()").await;
        let swept = db
            .wait_for_condition(
                &format!("idle sweeps in {mode} mode"),
                "SELECT COALESCE(( \
                     SELECT sum(calls) FROM pg_stat_statements \
                     WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
                       AND query LIKE 'SELECT pgt_id FROM pgtrickle.pgt_stream_tables%WHERE refresh_mode = $1 AND status = $2 ORDER BY pgt_id' \
                 ), 0) >= 8",
                Duration::from_secs(30),
                Duration::from_millis(100),
            )
            .await;
        assert!(
            swept,
            "scheduler did not complete 8 idle sweeps in {mode} mode"
        );

        let (sweeps, full_point_calls, full_point_rows, full_scan_calls, full_scan_rows, elig_calls, elig_rows): (
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
        ) = sqlx::query_as(
            "WITH st AS ( \
                 SELECT calls, rows, query FROM pg_stat_statements \
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
                   AND query LIKE '%pgtrickle.pgt_stream_tables%' \
             ) \
             SELECT \
                 COALESCE((SELECT sum(calls) FROM st WHERE query LIKE 'SELECT pgt_id FROM pgtrickle.pgt_stream_tables%WHERE refresh_mode = $1 AND status = $2 ORDER BY pgt_id'), 0)::bigint, \
                 COALESCE((SELECT sum(calls) FROM st WHERE query LIKE 'SELECT pgt_id, pgt_relid, pgt_name, pgt_schema, defining_query,%WHERE pgt_id = $1%'), 0)::bigint, \
                 COALESCE((SELECT sum(rows) FROM st WHERE query LIKE 'SELECT pgt_id, pgt_relid, pgt_name, pgt_schema, defining_query,%WHERE pgt_id = $1%'), 0)::bigint, \
                 COALESCE((SELECT sum(calls) FROM st WHERE query LIKE 'SELECT pgt_id, pgt_relid, pgt_name, pgt_schema, defining_query,%WHERE status = %'), 0)::bigint, \
                 COALESCE((SELECT sum(rows) FROM st WHERE query LIKE 'SELECT pgt_id, pgt_relid, pgt_name, pgt_schema, defining_query,%WHERE status = %'), 0)::bigint, \
                 COALESCE((SELECT sum(calls) FROM st WHERE query LIKE 'SELECT pgt_id, status, schedule, refresh_mode, is_populated, needs_reinit,%'), 0)::bigint, \
                 COALESCE((SELECT sum(rows) FROM st WHERE query LIKE 'SELECT pgt_id, status, schedule, refresh_mode, is_populated, needs_reinit,%'), 0)::bigint",
        )
        .fetch_one(&db.pool)
        .await
        .expect("catalog query statistics");
        eprintln!(
            "mode={mode}: sweeps={sweeps}, elig calls={elig_calls} rows={elig_rows}, full point calls={full_point_calls} rows={full_point_rows}, active scan calls={full_scan_calls} rows={full_scan_rows}"
        );
        assert!(
            sweeps >= 8,
            "expected at least 8 complete idle sweeps in {mode} mode, got {sweeps}"
        );
        assert_eq!(
            (full_scan_calls, full_scan_rows),
            (0, 0),
            "active-list full scan in {mode} mode"
        );
        assert_eq!(
            (full_point_calls, full_point_rows),
            (0, 0),
            "idle streams must not trigger full metadata point loads in {mode} mode"
        );
        assert!(
            // The counters are read while the scheduler runs, so the reset or the
            // read can fall between one sweep's two queries.
            elig_calls + 1 >= sweeps && elig_calls <= sweeps + 2,
            "expected ~1 batched eligibility query per sweep in {mode} mode: sweeps={sweeps}, elig_calls={elig_calls}"
        );
        assert!(
            elig_rows <= elig_calls * 32,
            "eligibility query returned more than N rows per call in {mode} mode: calls={elig_calls}, rows={elig_rows}"
        );
        let scheduled: i64 = db
            .query_scalar(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE initiated_by = 'SCHEDULER'",
            )
            .await;
        assert_eq!(
            scheduled, scheduled_before,
            "idle streams unexpectedly dispatched in {mode} mode"
        );

        // Configure idle_lookup_1 as a GENUINELY DUE suspended stream (1s schedule,
        // overdue last_refresh_at, and pending source row).
        let id_1: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'idle_lookup_1'",
            )
            .await;
        let id_2: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'idle_lookup_2'",
            )
            .await;
        db.alter_st("idle_lookup_1", "schedule => '1s', status => 'SUSPENDED'")
            .await;
        db.execute(&format!(
            "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '30 seconds' WHERE pgt_id = {id_1}"
        ))
        .await;
        let id1_hist_before: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {id_1} AND initiated_by = 'SCHEDULER'"
            ))
            .await;
        let id2_hist_before: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {id_2} AND initiated_by = 'SCHEDULER'"
            ))
            .await;

        db.alter_st("idle_lookup_2", "schedule => '1s'").await;
        db.execute("INSERT INTO idle_lookup_src VALUES (1) ON CONFLICT DO NOTHING")
            .await;
        let id2_refreshed = db
            .wait_for_condition(
                &format!("idle_lookup_2 refreshed in {mode} mode"),
                &format!(
                    "SELECT count(*) > {id2_hist_before} AND EXISTS (SELECT 1 FROM idle_lookup_2 WHERE id = 1) \
                     FROM pgtrickle.pgt_refresh_history \
                     WHERE pgt_id = {id_2} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
                ),
                Duration::from_secs(60),
                Duration::from_millis(100),
            )
            .await;
        assert!(
            id2_refreshed,
            "altered stream did not dispatch in {mode} mode"
        );
        db.assert_st_matches_query("idle_lookup_2", "SELECT id FROM idle_lookup_src")
            .await;

        let id1_hist_while_suspended: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {id_1} AND initiated_by = 'SCHEDULER'"
            ))
            .await;
        assert_eq!(
            id1_hist_while_suspended, id1_hist_before,
            "overdue suspended stream unexpectedly refreshed in {mode} mode"
        );
        let suspended_count: i64 = db.query_scalar("SELECT count(*) FROM idle_lookup_1").await;
        assert_eq!(
            suspended_count, 0,
            "overdue suspended stream materialized rows in {mode} mode"
        );

        // Resume WITHOUT changing schedule — it is already 1s and overdue.
        db.execute("SELECT pgtrickle.resume_stream_table('idle_lookup_1')")
            .await;
        let id1_resumed = db
            .wait_for_condition(
                &format!("resumed overdue idle_lookup_1 refreshed in {mode} mode"),
                &format!(
                    "SELECT count(*) > {id1_hist_before} FROM pgtrickle.pgt_refresh_history \
                     WHERE pgt_id = {id_1} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
                ),
                Duration::from_secs(60),
                Duration::from_millis(100),
            )
            .await;
        assert!(
            id1_resumed,
            "resumed overdue stream did not dispatch in {mode} mode"
        );
        db.assert_st_matches_query("idle_lookup_1", "SELECT id FROM idle_lookup_src")
            .await;

        // Drop and recreate: surviving stream continues dispatching, recreated
        // stream gets a new pgt_id and converges.
        db.drop_st("idle_lookup_1").await;
        let id2_hist_before_drop: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {id_2} AND initiated_by = 'SCHEDULER'"
            ))
            .await;
        db.execute("INSERT INTO idle_lookup_src VALUES (2)").await;
        let id2_after_drop = db
            .wait_for_condition(
                &format!("surviving idle_lookup_2 refreshed after drop in {mode} mode"),
                &format!(
                    "SELECT count(*) > {id2_hist_before_drop} AND EXISTS (SELECT 1 FROM idle_lookup_2 WHERE id = 2) \
                     FROM pgtrickle.pgt_refresh_history \
                     WHERE pgt_id = {id_2} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
                ),
                Duration::from_secs(60),
                Duration::from_millis(100),
            )
            .await;
        assert!(
            id2_after_drop,
            "surviving stream did not dispatch after drop in {mode} mode"
        );
        db.assert_st_matches_query("idle_lookup_2", "SELECT id FROM idle_lookup_src")
            .await;
        db.drop_st("idle_lookup_2").await;
        db.execute("DELETE FROM idle_lookup_src").await;
        db.create_st(
            "idle_lookup_1",
            "SELECT id FROM idle_lookup_src",
            "1h",
            "DIFFERENTIAL",
        )
        .await;
        db.create_st(
            "idle_lookup_2",
            "SELECT id FROM idle_lookup_src",
            "1h",
            "DIFFERENTIAL",
        )
        .await;
        let new_id_1: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'idle_lookup_1'",
            )
            .await;
        assert_ne!(
            new_id_1, id_1,
            "recreated stream must receive a distinct pgt_id"
        );
    }
}

/// Issue #1681: Verify two-stage lightweight eligibility preserves fresh
/// authoritative state checks across state changes between eligibility and
/// execution, dependent chains, and atomic diamond consistency groups in both
/// sequential (`off`) and parallel (`on`) scheduler modes.
#[tokio::test]
async fn test_scheduler_eligibility_state_change_and_groups() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE elig_src (id int PRIMARY KEY, val int NOT NULL)")
        .await;
    db.execute("CREATE TABLE elig_peer_src (id int PRIMARY KEY, val int NOT NULL)")
        .await;
    db.execute("CREATE TABLE elig_diamond_src (id int PRIMARY KEY, val int NOT NULL)")
        .await;

    db.create_st(
        "elig_race_st",
        "SELECT id, val FROM elig_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "elig_peer_st",
        "SELECT id, val FROM elig_peer_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "elig_chain_a",
        "SELECT id, val FROM elig_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "elig_chain_b",
        "SELECT id, val * 10 AS scaled FROM public.elig_chain_a",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "elig_d_left",
        "SELECT id, val FROM elig_diamond_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "elig_d_right",
        "SELECT id, val + 1 AS val_r FROM elig_diamond_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "elig_d_join",
        "SELECT l.id, l.val, r.val_r FROM public.elig_d_left l JOIN public.elig_d_right r ON l.id = r.id",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    db.alter_st(
        "elig_d_join",
        "diamond_consistency => 'atomic', diamond_schedule_policy => 'fastest'",
    )
    .await;

    for (idx, mode) in ["off", "on"].iter().enumerate() {
        db.alter_system_set_and_wait("pg_trickle.parallel_refresh_mode", mode, mode)
            .await;
        let seq = (idx as i32 + 1) * 10;

        let race_id: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'elig_race_st'",
            )
            .await;
        let peer_id: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'elig_peer_st'",
            )
            .await;
        let chain_b_id: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'elig_chain_b'",
            )
            .await;
        let d_join_id: i64 = db
            .query_scalar(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'elig_d_join'",
            )
            .await;

        // Hold a FOR UPDATE lock on elig_race_st so eligibility sees it ACTIVE
        // and due, then suspend it inside the transaction before releasing the lock.
        let mut lock_tx = db.pool.begin().await.expect("begin race lock tx");
        sqlx::query("SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1 FOR UPDATE")
            .bind(race_id)
            .execute(&mut *lock_tx)
            .await
            .expect("lock elig_race_st row");
        db.execute(&format!("INSERT INTO elig_src VALUES ({seq}, {seq})"))
            .await;
        db.execute(&format!("INSERT INTO elig_peer_src VALUES ({seq}, {seq})"))
            .await;
        db.execute(&format!(
            "INSERT INTO elig_diamond_src VALUES ({seq}, {seq})"
        ))
        .await;
        // Backdate elig_race_st inside the locked tx so it would be due if not suspended.
        sqlx::query("UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '30 seconds' WHERE pgt_id = $1")
            .bind(race_id)
            .execute(&mut *lock_tx)
            .await
            .expect("backdate elig_race_st");

        // Unrelated peer must progress even while elig_race_st is locked.
        let peer_before: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {peer_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
            ))
            .await;
        let peer_ok = db
            .wait_for_condition(
                &format!("peer stream converged while race stream locked ({mode})"),
                &format!(
                    "SELECT count(*) > {peer_before} FROM pgtrickle.pgt_refresh_history \
                     WHERE pgt_id = {peer_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED' \
                       AND EXISTS (SELECT 1 FROM public.elig_peer_st WHERE id = {seq} AND val = {seq})"
                ),
                Duration::from_secs(45),
                Duration::from_millis(100),
            )
            .await;
        assert!(peer_ok, "peer stream stalled in {mode} mode");

        // Dependent chain and atomic diamond group must converge.
        let chain_ok = db
            .wait_for_condition(
                &format!("chain_b converged ({mode})"),
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM public.elig_chain_b WHERE id = {seq} AND scaled = {}) \
                       AND EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {chain_b_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED')",
                    seq * 10
                ),
                Duration::from_secs(45),
                Duration::from_millis(100),
            )
            .await;
        assert!(chain_ok, "dependent chain did not converge in {mode} mode");
        db.assert_st_matches_query(
            "elig_chain_b",
            "SELECT id, val * 10 AS scaled FROM elig_src",
        )
        .await;

        let diamond_ok = db
            .wait_for_condition(
                &format!("diamond join converged ({mode})"),
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM public.elig_d_join WHERE id = {seq} AND val = {seq} AND val_r = {}) \
                       AND EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {d_join_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED')",
                    seq + 1
                ),
                Duration::from_secs(45),
                Duration::from_millis(100),
            )
            .await;
        assert!(
            diamond_ok,
            "atomic diamond group did not converge in {mode} mode"
        );
        db.assert_st_matches_query(
            "elig_d_join",
            "SELECT id, val, val + 1 AS val_r FROM elig_diamond_src",
        )
        .await;

        // Flip elig_race_st to SUSPENDED right before committing the lock holder.
        let race_hist_before: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {race_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
            ))
            .await;
        sqlx::query("UPDATE pgtrickle.pgt_stream_tables SET status = 'SUSPENDED', updated_at = now() WHERE pgt_id = $1")
            .bind(race_id)
            .execute(&mut *lock_tx)
            .await
            .expect("suspend elig_race_st in lock tx");
        lock_tx.commit().await.expect("commit race lock tx");

        // Trigger a peer cycle so we know the scheduler swept after the suspend commit.
        let seq2 = seq + 1;
        let peer_before2: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {peer_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
            ))
            .await;
        db.execute(&format!(
            "INSERT INTO elig_peer_src VALUES ({seq2}, {seq2})"
        ))
        .await;
        assert!(
            db.wait_for_condition(
                &format!("peer post-suspend sweep ({mode})"),
                &format!(
                    "SELECT count(*) > {peer_before2} FROM pgtrickle.pgt_refresh_history \
                     WHERE pgt_id = {peer_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED' \
                       AND EXISTS (SELECT 1 FROM public.elig_peer_st WHERE id = {seq2})"
                ),
                Duration::from_secs(45),
                Duration::from_millis(100),
            )
            .await,
            "peer post-suspend sweep did not complete in {mode} mode"
        );

        let race_hist_after: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {race_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED'"
            ))
            .await;
        assert_eq!(
            race_hist_after, race_hist_before,
            "elig_race_st must not execute after transitioning to SUSPENDED before lock release ({mode})"
        );
        let race_has_seq: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS (SELECT 1 FROM public.elig_race_st WHERE id = {seq})"
            ))
            .await;
        assert!(
            !race_has_seq,
            "elig_race_st must not materialize row {seq} while suspended ({mode})"
        );

        // Resume and verify convergence.
        db.execute("SELECT pgtrickle.resume_stream_table('elig_race_st')")
            .await;
        assert!(
            db.wait_for_condition(
                &format!("elig_race_st resumed and converged ({mode})"),
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM public.elig_race_st WHERE id = {seq} AND val = {seq}) \
                       AND (SELECT count(*) > {race_hist_before} FROM pgtrickle.pgt_refresh_history \
                            WHERE pgt_id = {race_id} AND initiated_by = 'SCHEDULER' AND status = 'COMPLETED')"
                ),
                Duration::from_secs(45),
                Duration::from_millis(100),
            )
            .await,
            "elig_race_st did not converge after resume in {mode} mode"
        );
        db.assert_st_matches_query("elig_race_st", "SELECT id, val FROM elig_src")
            .await;
    }
}

/// Verify the container starts with `shared_preload_libraries` configured
/// and the extension can be created without errors.
#[tokio::test]
async fn test_extension_loads_with_shared_preload() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    // Verify shared_preload_libraries includes our extension
    let spl: String = db.query_scalar("SHOW shared_preload_libraries").await;
    assert!(
        spl.contains("pg_trickle"),
        "shared_preload_libraries should contain pg_trickle, got: {}",
        spl,
    );

    // Verify the extension is listed in pg_extension
    let ext_exists: bool = db
        .query_scalar("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_trickle')")
        .await;
    assert!(ext_exists, "Extension should be installed");

    // Verify no ERROR-level messages — check that we can use the API
    let st_count: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_stream_tables")
        .await;
    assert_eq!(st_count, 0, "Fresh install should have 0 STs");
}

/// Verify all GUC parameters are registered and return expected defaults.
#[tokio::test]
async fn test_gucs_registered() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    // pg_trickle.enabled — default: on
    let enabled = db.show_setting("pg_trickle.enabled").await;
    assert_eq!(enabled, "on", "pg_trickle.enabled default should be 'on'");

    // pg_trickle.scheduler_interval_ms — default: 1000
    let interval = db.show_setting("pg_trickle.scheduler_interval_ms").await;
    assert_eq!(
        interval, "1000",
        "pg_trickle.scheduler_interval_ms default should be '1000'"
    );

    // pg_trickle.min_schedule_seconds — default: 1
    let min_schedule = db.show_setting("pg_trickle.min_schedule_seconds").await;
    assert_eq!(
        min_schedule, "1",
        "pg_trickle.min_schedule_seconds default should be '1'"
    );

    // pg_trickle.max_consecutive_errors — default: 3
    let max_errors = db.show_setting("pg_trickle.max_consecutive_errors").await;
    assert_eq!(
        max_errors, "3",
        "pg_trickle.max_consecutive_errors default should be '3'"
    );

    // pg_trickle.change_buffer_schema — default: pgtrickle_changes
    let buf_schema = db.show_setting("pg_trickle.change_buffer_schema").await;
    assert_eq!(
        buf_schema, "pgtrickle_changes",
        "pg_trickle.change_buffer_schema default should be 'pgtrickle_changes'"
    );

    // pg_trickle.max_concurrent_refreshes — default: 4
    let max_conc = db.show_setting("pg_trickle.max_concurrent_refreshes").await;
    assert_eq!(
        max_conc, "4",
        "pg_trickle.max_concurrent_refreshes default should be '4'"
    );

    // pg_trickle.slot_lag_warning_threshold_mb — default: 100
    let slot_lag_warning = db
        .show_setting("pg_trickle.slot_lag_warning_threshold_mb")
        .await;
    assert_eq!(
        slot_lag_warning, "100",
        "pg_trickle.slot_lag_warning_threshold_mb default should be '100'"
    );

    // pg_trickle.slot_lag_critical_threshold_mb — default: 1024
    let slot_lag_critical = db
        .show_setting("pg_trickle.slot_lag_critical_threshold_mb")
        .await;
    assert_eq!(
        slot_lag_critical, "1024",
        "pg_trickle.slot_lag_critical_threshold_mb default should be '1024'"
    );
}

/// Verify that GUCs can be changed via ALTER SYSTEM and take effect.
#[tokio::test]
async fn test_gucs_can_be_altered() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    // Change scheduler_interval_ms
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "200", "200")
        .await;

    let interval = db.show_setting("pg_trickle.scheduler_interval_ms").await;
    assert_eq!(
        interval, "200",
        "scheduler_interval_ms should be updated to 200"
    );

    // Change min_schedule_seconds
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "5", "5")
        .await;

    let min_schedule = db.show_setting("pg_trickle.min_schedule_seconds").await;
    assert_eq!(
        min_schedule, "5",
        "min_schedule_seconds should be updated to 5"
    );

    // Change enabled
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;

    let enabled = db.show_setting("pg_trickle.enabled").await;
    assert_eq!(enabled, "off", "pg_trickle.enabled should be 'off'");

    // Change slot_lag_warning_threshold_mb
    db.alter_system_set_and_wait("pg_trickle.slot_lag_warning_threshold_mb", "256", "256")
        .await;

    let slot_lag_warning = db
        .show_setting("pg_trickle.slot_lag_warning_threshold_mb")
        .await;
    assert_eq!(
        slot_lag_warning, "256",
        "slot_lag_warning_threshold_mb should be updated to 256"
    );

    // Reset back
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;
    db.alter_system_set_and_wait("pg_trickle.slot_lag_warning_threshold_mb", "100", "100")
        .await;
}

/// Create a ST with a short schedule (after lowering the minimum),
/// insert source data, and verify the background scheduler automatically
/// refreshes the ST within the expected timeframe.
#[tokio::test]
async fn test_auto_refresh_within_schedule() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    // Speed up the scheduler for testing
    configure_fast_scheduler(&db).await;

    // Create source table and ST with 1-second schedule
    db.execute("CREATE TABLE auto_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO auto_src VALUES (1, 'initial')")
        .await;

    db.create_st("auto_st", "SELECT id, val FROM auto_src", "1s", "FULL")
        .await;

    // Verify initial population
    let count = db.count("public.auto_st").await;
    assert_eq!(count, 1, "ST should be populated initially");

    // Insert new data into source — this should trigger CDC
    db.execute("INSERT INTO auto_src VALUES (2, 'new_data')")
        .await;

    // Wait for the scheduler to auto-refresh
    // The scheduler detects: (now() - data_timestamp) > schedule (1s)
    // With 100ms interval, this should happen within a few seconds.
    // 60s timeout gives CI runners headroom under load.
    let refreshed = db
        .wait_for_auto_refresh("auto_st", Duration::from_secs(60))
        .await;
    assert!(refreshed, "Scheduler should auto-refresh the ST");

    // Verify the new data is materialized
    let count = db.count("public.auto_st").await;
    assert_eq!(count, 2, "ST should contain 2 rows after auto-refresh");

    // Verify refresh history was written by the scheduler
    let history_count: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables d ON h.pgt_id = d.pgt_id \
             WHERE d.pgt_name = 'auto_st' AND h.status = 'COMPLETED'",
        )
        .await;
    assert!(
        history_count >= 1,
        "Scheduler should have written at least 1 refresh history record"
    );

    // Verify data correctness: ST must exactly match source after auto-refresh
    db.assert_st_matches_query("public.auto_st", "SELECT id, val FROM auto_src")
        .await;
}

/// Verify that the scheduler fires differential refresh when the ST
/// is configured with DIFFERENTIAL mode.
#[tokio::test]
async fn test_auto_refresh_differential_mode() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE inc_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO inc_src VALUES (1, 100), (2, 200)")
        .await;

    db.create_st(
        "inc_st",
        "SELECT id, val FROM inc_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.inc_st").await, 2);

    // Insert more data
    db.execute("INSERT INTO inc_src VALUES (3, 300)").await;

    let refreshed = db
        .wait_for_auto_refresh("inc_st", Duration::from_secs(60))
        .await;
    assert!(refreshed, "Scheduler should auto-refresh differential ST");

    assert_eq!(
        db.count("public.inc_st").await,
        3,
        "Differential ST should have 3 rows after auto-refresh"
    );

    // Verify data correctness
    db.assert_st_matches_query("public.inc_st", "SELECT id, val FROM inc_src")
        .await;
}

/// Verify that the scheduler writes refresh history records for
/// successful auto-refreshes (unlike manual refresh which does not).
#[tokio::test]
async fn test_scheduler_writes_refresh_history() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE hist_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO hist_src VALUES (1, 'init')").await;

    db.create_st("hist_st", "SELECT id, val FROM hist_src", "1s", "FULL")
        .await;

    // Initial population does NOT write to history (done by create_stream_table)
    let initial_history: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables d ON h.pgt_id = d.pgt_id \
             WHERE d.pgt_name = 'hist_st'",
        )
        .await;

    // Insert new data to trigger scheduler refresh
    db.execute("INSERT INTO hist_src VALUES (2, 'new')").await;

    // Wait for the scheduler to refresh
    let refreshed = db
        .wait_for_auto_refresh("hist_st", Duration::from_secs(60))
        .await;
    assert!(refreshed, "Scheduler should auto-refresh");

    // Verify refresh history was written
    let new_history: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables d ON h.pgt_id = d.pgt_id \
             WHERE d.pgt_name = 'hist_st' AND h.status = 'COMPLETED'",
        )
        .await;
    assert!(
        new_history > initial_history,
        "Scheduler should write COMPLETED records to pgt_refresh_history \
         (initial={}, after={})",
        initial_history,
        new_history,
    );
}

/// Verify that the scheduler correctly handles differential auto-refresh
/// with CDC change buffers, producing correct results.
#[tokio::test]
async fn test_auto_refresh_differential_with_cdc() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE buf_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO buf_src VALUES (1, 'a')").await;

    db.create_st(
        "buf_st",
        "SELECT id, val FROM buf_src",
        "1s",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.buf_st").await, 1);

    // Insert multiple rows to trigger CDC and differential refresh
    db.execute("INSERT INTO buf_src VALUES (2, 'b')").await;
    db.execute("INSERT INTO buf_src VALUES (3, 'c')").await;

    // Wait for auto-refresh to pick up the new rows
    let _ = db
        .wait_for_condition(
            "buf_st has 3 rows",
            "SELECT (SELECT count(*) FROM public.buf_st) >= 3",
            Duration::from_secs(60),
            Duration::from_millis(200),
        )
        .await;

    assert_eq!(
        db.count("public.buf_st").await,
        3,
        "Differential auto-refresh should pick up all new rows"
    );

    // Verify data correctness between source and ST
    db.assert_st_matches_query("public.buf_st", "SELECT id, val FROM buf_src")
        .await;
}

/// Keep the playground's grouped join/window query correct on scheduler refresh.
#[tokio::test]
async fn test_scheduler_grouped_join_window_refreshes_differential() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    db.execute("CREATE TABLE scheduler_products (id INT PRIMARY KEY, category TEXT, name TEXT)")
        .await;
    db.execute(
        "CREATE TABLE scheduler_orders (id SERIAL PRIMARY KEY, product_id INT REFERENCES scheduler_products(id), quantity INT)",
    )
    .await;
    db.execute(
        "INSERT INTO scheduler_products VALUES \
         (1, 'Hardware', 'Widget'), (2, 'Hardware', 'Gadget'), \
         (3, 'Software', 'License')",
    )
    .await;
    db.execute(
        "INSERT INTO scheduler_orders (product_id, quantity) VALUES \
         (1, 5), (2, 3), (3, 2)",
    )
    .await;

    let query = "SELECT p.category, p.name AS product_name, \
                 SUM(o.quantity) AS total_sold, \
                 RANK() OVER (PARTITION BY category ORDER BY SUM(o.quantity) DESC) AS rnk \
                 FROM public.scheduler_orders o \
                 JOIN public.scheduler_products p ON p.id = o.product_id \
                 GROUP BY p.category, p.name";
    db.create_st("scheduler_top_products", query, "1s", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("scheduler_top_products", query)
        .await;

    let first_id: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'scheduler_top_products'",
        )
        .await;
    let first_timestamp: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'scheduler_top_products'",
        )
        .await;
    db.execute("INSERT INTO scheduler_orders (product_id, quantity) VALUES (2, 8)")
        .await;
    assert_scheduled_differential_refresh(
        &db,
        "scheduler_top_products",
        first_id,
        first_timestamp,
        query,
    )
    .await;

    let second_id: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'scheduler_top_products'",
        )
        .await;
    let second_timestamp: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'scheduler_top_products'",
        )
        .await;
    db.execute("UPDATE scheduler_products SET name = 'Gadget Pro' WHERE id = 2")
        .await;
    assert_scheduled_differential_refresh(
        &db,
        "scheduler_top_products",
        second_id,
        second_timestamp,
        query,
    )
    .await;
}

/// Verify the scheduler correctly handles two healthy STs, refreshing both.
/// The scheduler processes all STs in a single transaction per tick.
#[tokio::test]
async fn test_scheduler_refreshes_multiple_healthy_sts() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    // Create two independent STs
    db.execute("CREATE TABLE h_src1 (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO h_src1 VALUES (1, 10)").await;

    db.execute("CREATE TABLE h_src2 (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO h_src2 VALUES (1, 20)").await;

    db.create_st("h_st1", "SELECT id, val FROM h_src1", "1s", "FULL")
        .await;

    db.create_st("h_st2", "SELECT id, val FROM h_src2", "1s", "DIFFERENTIAL")
        .await;

    assert_eq!(db.count("public.h_st1").await, 1);
    assert_eq!(db.count("public.h_st2").await, 1);

    // Insert data into both sources
    db.execute("INSERT INTO h_src1 VALUES (2, 11)").await;
    db.execute("INSERT INTO h_src2 VALUES (2, 21)").await;

    // Wait for both to be refreshed (poll row counts)
    let _ = db
        .wait_for_condition(
            "h_st1 and h_st2 both have 2 rows",
            "SELECT (SELECT count(*) FROM public.h_st1) = 2 \
             AND (SELECT count(*) FROM public.h_st2) = 2",
            Duration::from_secs(60),
            Duration::from_millis(200),
        )
        .await;

    assert_eq!(
        db.count("public.h_st1").await,
        2,
        "First ST should have 2 rows after auto-refresh"
    );
    assert_eq!(
        db.count("public.h_st2").await,
        2,
        "Second ST should have 2 rows after auto-refresh"
    );

    // Verify data correctness: both STs must exactly match their sources
    db.assert_st_matches_query("public.h_st1", "SELECT id, val FROM h_src1")
        .await;
    db.assert_st_matches_query("public.h_st2", "SELECT id, val FROM h_src2")
        .await;
}

/// Verify the scheduler updates catalog metadata after each refresh:
/// last_refresh_at, data_timestamp, and resets consecutive_errors.
#[tokio::test]
async fn test_auto_refresh_updates_catalog_metadata() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE meta_src (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO meta_src VALUES (1)").await;

    db.create_st("meta_st", "SELECT id FROM meta_src", "1s", "FULL")
        .await;

    // Record initial timestamps
    let _initial_refresh_at: Option<String> = db
        .query_scalar_opt(
            "SELECT last_refresh_at::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'meta_st'",
        )
        .await;
    let initial_data_ts: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'meta_st'",
        )
        .await;

    // Insert data and wait for auto-refresh
    db.execute("INSERT INTO meta_src VALUES (2)").await;

    // The scheduler can refresh between the INSERT and a timestamp-based
    // wait's first read. Wait for the observable post-insert row instead:
    // it proves the committed source change reached the stream table.
    let refreshed = db
        .wait_for_condition(
            "post-insert row reaches meta_st",
            "SELECT EXISTS (SELECT 1 FROM meta_st WHERE id = 2)",
            Duration::from_secs(60),
            Duration::from_millis(250),
        )
        .await;
    assert!(refreshed, "Scheduler should apply the inserted row");

    // Verify timestamps advanced
    let new_refresh_at: Option<String> = db
        .query_scalar_opt(
            "SELECT last_refresh_at::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'meta_st'",
        )
        .await;
    let new_data_ts: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'meta_st'",
        )
        .await;

    assert_ne!(
        initial_data_ts, new_data_ts,
        "data_timestamp should advance after auto-refresh"
    );
    // last_refresh_at should be set (might have been NULL initially if
    // the initial population doesn't set it, or it was set)
    assert!(
        new_refresh_at.is_some(),
        "last_refresh_at should be set after auto-refresh"
    );

    // consecutive_errors should be 0
    let (_, _, _, errors) = db.pgt_status("meta_st").await;
    assert_eq!(errors, 0, "consecutive_errors should be 0 after success");
}

// ── T-A41-4: Pool worker respects pg_trickle.enabled GUC ────────────────────

/// T-A41-4: While pg_trickle.enabled = off the pool worker must not execute
/// any queued refresh jobs.  When enabled is restored the scheduler must
/// resume processing normally.
#[tokio::test]
async fn test_pool_worker_does_not_run_while_disabled() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    // Configure a fast scheduler so timing artefacts don't dominate.
    configure_fast_scheduler(&db).await;

    // Create a source table and a stream table with a short schedule.
    db.execute("CREATE TABLE disabled_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO disabled_src VALUES (1, 'initial')")
        .await;
    db.create_st(
        "disabled_st",
        "SELECT id, val FROM disabled_src",
        "1s",
        "FULL",
    )
    .await;

    // Record the initial refresh count from history.
    let count_before: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'disabled_st') \
             AND status = 'COMPLETED'",
        )
        .await;

    // Disable the extension — pool workers must stop claiming jobs.
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;
    let enabled_off = db.show_setting("pg_trickle.enabled").await;
    assert_eq!(enabled_off, "off", "pg_trickle.enabled should be 'off'");

    // Insert new data to create a pending refresh opportunity.
    db.execute("INSERT INTO disabled_src VALUES (2, 'new_data')")
        .await;

    // Wait long enough for the scheduler to have attempted a refresh IF it
    // were enabled (scheduler_interval_ms=100, so 3 seconds is ~30 wakeups).
    // This is a negative-assertion wait: we're confirming absence of an event.
    // We use wait_for_condition with an always-false SQL to get a deterministic
    // timeout window instead of a bare sleep.
    let _ = db
        .wait_for_condition(
            "no refreshes while disabled (3s stability window)",
            "SELECT false",
            Duration::from_secs(3),
            Duration::from_millis(100),
        )
        .await;

    // Verify: no new successful refreshes should have occurred.
    let count_disabled: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'disabled_st') \
             AND status = 'COMPLETED'",
        )
        .await;
    assert_eq!(
        count_before, count_disabled,
        "no refreshes should execute while pg_trickle.enabled = off; \
         before={count_before}, after_disabled_period={count_disabled}"
    );

    // Re-enable and confirm refreshes resume.
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;
    let enabled_on = db.show_setting("pg_trickle.enabled").await;
    assert_eq!(
        enabled_on, "on",
        "pg_trickle.enabled should be restored to 'on'"
    );

    // After re-enabling the data inserted while disabled should trigger a refresh.
    // We check pgt_refresh_history directly rather than data_timestamp:
    // data_timestamp is set to now() at refresh-transaction start, and on
    // Linux CI the first post-re-enable refresh can complete before
    // initial_ts is captured, so wait_for_auto_refresh would need *two*
    // refreshes to observe a change — an unnecessary timing dependency.
    let resumed = db
        .wait_for_condition(
            "new refresh should complete after re-enabling",
            &format!(
                "SELECT count(*) > {count_before} \
                 FROM pgtrickle.pgt_refresh_history \
                 WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                                 WHERE pgt_name = 'disabled_st') \
                 AND status = 'COMPLETED'"
            ),
            Duration::from_secs(30),
            Duration::from_millis(500),
        )
        .await;
    assert!(
        resumed,
        "scheduler should resume refreshes after re-enabling"
    );
}

// ── #1464: SIGTERM must interrupt a running refresh statement ───────────────

/// Reproduce a refresh worker stuck inside a single SPI statement. SIGTERM
/// must end it promptly rather than waiting for pg_sleep to finish, and the
/// coordinator must reap the orphaned job and retry without losing the last
/// committed stream table contents.
#[tokio::test]
async fn test_refresh_worker_sigterm_interrupts_spi_and_recovers() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    db.execute("CREATE TABLE sigterm_src (id INT PRIMARY KEY, delay_seconds FLOAT8 NOT NULL)")
        .await;
    db.execute("INSERT INTO sigterm_src VALUES (1, 0)").await;
    // FULL refresh executes this as one statement. Initially sleep(0)
    // ensures that creating the stream table does not delay the test.
    db.create_st(
        "sigterm_st",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept, \
         count(*)::bigint AS n FROM sigterm_src",
        "1s",
        "FULL",
    )
    .await;
    let initial_count: i64 = db.query_scalar("SELECT n FROM sigterm_st").await;
    assert_eq!(initial_count, 1);

    // Make the next scheduled refresh spend 30 seconds inside PostgreSQL,
    // where polling BackgroundWorker::sigterm_received() is not possible.
    db.execute("INSERT INTO sigterm_src VALUES (2, 30)").await;
    let worker_pid = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND backend_type = 'pg_trickle refresh worker' \
                   AND wait_event = 'PgSleep' \
                 LIMIT 1",
            )
            .fetch_optional(&db.pool)
            .await
            .expect("query refresh worker activity");
            if let Some(pid) = pid {
                break pid;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("scheduler never started a refresh inside pg_sleep");

    let job_id: i64 = sqlx::query_scalar(
        "SELECT job_id FROM pgtrickle.pgt_scheduler_jobs \
         WHERE worker_pid = $1 AND status = 'RUNNING' \
         ORDER BY job_id DESC LIMIT 1",
    )
    .bind(worker_pid)
    .fetch_one(&db.pool)
    .await
    .expect("find running job for sleeping worker");

    // Quiesce new dispatches so a replacement cannot race the rollback
    // assertion. This does not cancel the already-running SPI statement.
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;

    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(worker_pid)
        .fetch_one(&db.pool)
        .await
        .expect("send SIGTERM to refresh worker");
    assert!(terminated, "SIGTERM must be sent to the witnessed worker");

    // The 8-second bound is deliberately much less than the 30-second
    // statement. Before the fix, SIGTERM only woke the latch and the PID
    // remained in pg_stat_activity until pg_sleep returned.
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let alive: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
                    .bind(worker_pid)
                    .fetch_one(&db.pool)
                    .await
                    .expect("check whether terminated worker exited");
            if !alive {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("SIGTERM did not interrupt the active SPI statement");

    // The aborted FULL refresh must not expose a partially refreshed ST.
    let count_after_term: i64 = db.query_scalar("SELECT n FROM sigterm_st").await;
    assert_eq!(count_after_term, 1, "terminated refresh must roll back");

    // Remove the artificial delay before allowing the scheduler to dispatch
    // another worker. Otherwise the retry could also sleep for 30 seconds.
    db.execute("UPDATE sigterm_src SET delay_seconds = 0 WHERE id = 2")
        .await;
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;

    // The coordinator must reap the dead worker instead of leaving a
    // permanent RUNNING job and an occupied worker slot.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status: String = sqlx::query_scalar(
                "SELECT status FROM pgtrickle.pgt_scheduler_jobs WHERE job_id = $1",
            )
            .bind(job_id)
            .fetch_one(&db.pool)
            .await
            .expect("inspect terminated scheduler job");
            if status == "RETRYABLE_FAILED" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("scheduler did not reap the terminated refresh worker");

    // Verify a replacement worker applies both rows. The stream table
    // should remain usable (not ERROR).
    let recovered = db
        .wait_for_condition(
            "refresh worker restarted after SIGTERM",
            "SELECT n = 2 FROM sigterm_st",
            Duration::from_secs(60),
            Duration::from_millis(250),
        )
        .await;
    assert!(recovered, "a new worker must successfully refresh the ST");
    let st_status: String = db
        .query_scalar(
            "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'sigterm_st'",
        )
        .await;
    assert_eq!(st_status, "ACTIVE", "SIGTERM must not put the ST in ERROR");
}

/// Issue #1603: Visibility settlement must run in periodic scheduler
/// maintenance rather than inside `RefreshRecord::insert()`, so a long-running
/// locked FULL refresh never holds tuple locks on prior `pgt_refresh_history`
/// rows and never stalls unrelated scheduled streams or freshness accounting.
#[tokio::test]
async fn test_scheduler_progresses_and_settles_visibility_while_locked_full_active() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    let track_commit_ts = db.show_setting("track_commit_timestamp").await;
    assert_eq!(
        track_commit_ts, "on",
        "track_commit_timestamp must be enabled to exercise visibility settlement"
    );
    let full_strategy = db.show_setting("pg_trickle.full_refresh_strategy").await;
    assert_eq!(
        full_strategy, "locked",
        "test must exercise the shipping locked FULL strategy"
    );

    db.execute("CREATE TABLE public.prior_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.prior_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'prior_st', \
         $$SELECT id, val FROM public.prior_src$$, \
         target_freshness => '1 hour', \
         refresh_mode => 'DIFFERENTIAL')",
    )
    .await;

    db.execute("CREATE TABLE public.unrelated_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.unrelated_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'unrelated_st', \
         $$SELECT id, val FROM public.unrelated_src$$, \
         target_freshness => '1 second', \
         refresh_mode => 'DIFFERENTIAL')",
    )
    .await;

    db.execute(
        "CREATE FUNCTION public.locked_full_slow_val(v INT) RETURNS INT \
         LANGUAGE plpgsql VOLATILE STRICT AS $$ \
         BEGIN \
             IF v = 10 THEN \
                 PERFORM pg_advisory_xact_lock_shared(991603); \
             END IF; \
             RETURN v; \
         END $$",
    )
    .await;
    db.execute("CREATE TABLE public.locked_full_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.locked_full_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'locked_full_st', \
         $$SELECT id, public.locked_full_slow_val(val) AS val FROM public.locked_full_src$$, \
         target_freshness => '1 hour', \
         refresh_mode => 'FULL')",
    )
    .await;

    // Pause the scheduler long enough to leave an unsettled COMPLETED refresh
    // with exact commit provenance in pgt_refresh_history before the locked FULL
    // refresh begins.
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    db.execute("INSERT INTO public.prior_src VALUES (2, 20)")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('prior_st')")
        .await;

    let prior_refresh_id: i64 = db
        .query_scalar(
            "SELECT h.refresh_id \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'prior_st' \
               AND h.status = 'COMPLETED' \
               AND h.action = 'DIFFERENTIAL' \
             ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .await;
    let prior_ready_unsettled: bool = sqlx::query_scalar(
        "SELECT visible_at IS NULL \
            AND commit_to_visible_ms IS NULL \
            AND visibility_xid IS NOT NULL \
            AND source_commit_at IS NOT NULL \
            AND status = 'COMPLETED' \
         FROM pgtrickle.pgt_refresh_history \
         WHERE refresh_id = $1",
    )
    .bind(prior_refresh_id)
    .fetch_one(&db.pool)
    .await
    .expect("inspect unsettled prior refresh record");
    assert!(
        prior_ready_unsettled,
        "prior_st refresh {prior_refresh_id} must start unsettled with commit provenance"
    );

    // Give locked_full_st a pending source commit too so its own FULL refresh
    // records source_commit_at and settles after completion.
    db.execute("INSERT INTO public.locked_full_src VALUES (2, 20)")
        .await;

    let mut locker_tx = db
        .pool
        .begin()
        .await
        .expect("begin advisory lock holder transaction");
    sqlx::query("SELECT pg_advisory_xact_lock(991603)")
        .execute(&mut *locker_tx)
        .await
        .expect("acquire exclusive advisory lock");

    let refresh_task = {
        let pool = db.pool.clone();
        tokio::spawn(async move {
            sqlx::query("SELECT pgtrickle.refresh_stream_table('locked_full_st')")
                .execute(&pool)
                .await
        })
    };

    let locked_full_waiting = db
        .wait_for_condition(
            "manual locked FULL is active inside materialization",
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND state = 'active' \
                   AND wait_event_type = 'Lock' \
                   AND wait_event = 'advisory' \
                   AND query LIKE '%refresh_stream_table%' \
                   AND query LIKE '%locked_full_st%' \
             )",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await;
    assert!(
        locked_full_waiting,
        "locked_full_st manual refresh did not reach the advisory gate"
    );
    let locked_full_pid: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND state = 'active' \
               AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory' \
               AND query LIKE '%refresh_stream_table%' \
               AND query LIKE '%locked_full_st%' \
             LIMIT 1",
        )
        .await;

    // RefreshRecord::insert() has already executed for locked_full_st.
    // Verify it neither settled nor row-locked the prior history entry.
    {
        let mut probe_tx = db.pool.begin().await.expect("begin history probe tx");
        let unlocked_id: i64 = sqlx::query_scalar(
            "SELECT refresh_id \
             FROM pgtrickle.pgt_refresh_history \
             WHERE refresh_id = $1 \
             FOR UPDATE NOWAIT",
        )
        .bind(prior_refresh_id)
        .fetch_one(&mut *probe_tx)
        .await
        .expect("prior_refresh_id must not be locked by the active locked FULL refresh");
        assert_eq!(unlocked_id, prior_refresh_id);
        let still_unsettled: bool = sqlx::query_scalar(
            "SELECT visible_at IS NULL AND commit_to_visible_ms IS NULL \
             FROM pgtrickle.pgt_refresh_history WHERE refresh_id = $1",
        )
        .bind(prior_refresh_id)
        .fetch_one(&mut *probe_tx)
        .await
        .expect("check prior_refresh_id remains unsettled before scheduler resumes");
        assert!(
            still_unsettled,
            "refresh transaction must not settle prior history rows"
        );
        probe_tx.rollback().await.expect("rollback probe tx");
    }

    // Re-enable the scheduler while locked_full_st remains active.
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;

    let prior_settled_while_locked = db
        .wait_for_condition(
            "scheduler settled prior history row while locked FULL active",
            &format!(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_refresh_history \
                     WHERE refresh_id = {prior_refresh_id} \
                       AND visible_at IS NOT NULL \
                       AND commit_to_visible_ms IS NOT NULL \
                 ) AND EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE pid = {locked_full_pid} AND state = 'active' \
                 )"
            ),
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    if !prior_settled_while_locked {
        let diag: String = db
            .query_scalar(&format!(
                "SELECT jsonb_build_object( \
                    'enabled', current_setting('pg_trickle.enabled', true), \
                    'track_commit_timestamp', current_setting('track_commit_timestamp', true), \
                    'history', (SELECT to_jsonb(h) FROM pgtrickle.pgt_refresh_history h WHERE refresh_id = {prior_refresh_id}), \
                    'activity', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', pid, 'backend_type', backend_type, 'state', state, \
                        'wait_event_type', wait_event_type, 'wait_event', wait_event, \
                        'blocking', pg_blocking_pids(pid), 'query', left(query, 120) \
                    )) FROM pg_stat_activity WHERE datname = current_database() OR backend_type LIKE 'pg_trickle%'), \
                    'blocked_locks', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', l.pid, 'locktype', l.locktype, 'mode', l.mode, 'granted', l.granted, \
                        'relation', l.relation::regclass::text, 'page', l.page, 'tuple', l.tuple, \
                        'transactionid', l.transactionid::text, 'objid', l.objid \
                    )) FROM pg_locks l WHERE l.pid IN (SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND wait_event_type = 'Lock')), \
                    'commit_ts', pg_xact_commit_timestamp((SELECT visibility_xid FROM pgtrickle.pgt_refresh_history WHERE refresh_id = {prior_refresh_id}))::text, \
                    'sched_dbs', (SELECT jsonb_agg(jsonb_build_object('pid', pid, 'datname', datname, 'wait', wait_event)) FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler') \
                )::text"
            ))
            .await;
        panic!(
            "periodic scheduler settlement must settle prior_refresh_id while locked FULL holds its transaction; diag={diag}"
        );
    }

    // An unrelated scheduled stream must progress and have its visibility and
    // freshness accounting settled while the locked FULL remains active.
    db.execute("INSERT INTO public.unrelated_src VALUES (2, 20)")
        .await;

    let unrelated_progressed_and_settled = db
        .wait_for_condition(
            "unrelated stream refreshed and settled while locked FULL active",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM public.unrelated_st WHERE id = 2) \
                 AND EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                     JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                     WHERE st.pgt_name = 'unrelated_st' \
                       AND h.action = 'DIFFERENTIAL' \
                       AND h.status = 'COMPLETED' \
                       AND h.visible_at IS NOT NULL \
                       AND h.commit_to_visible_ms IS NOT NULL \
                 ) \
                 AND EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_freshness_controller_state f \
                     JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                     WHERE st.pgt_name = 'unrelated_st' \
                       AND f.sample_count >= 1 \
                       AND f.last_settled_refresh_id IS NOT NULL \
                       AND f.last_sample_ms IS NOT NULL \
                 ) \
                 AND EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE pid = {locked_full_pid} AND state = 'active' \
                 )"
            ),
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    if !unrelated_progressed_and_settled {
        let diag: String = db
            .query_scalar(
                "SELECT jsonb_build_object( \
                    'unrelated_rows', (SELECT count(*) FROM public.unrelated_st), \
                    'all_sts', (SELECT jsonb_agg(jsonb_build_object('pgt_id', pgt_id, 'name', pgt_name, 'mode', target_freshness_mode, 'status', status)) FROM pgtrickle.pgt_stream_tables), \
                    'all_controllers', (SELECT jsonb_agg(jsonb_build_object('pgt_id', pgt_id, 'last_decision_at', last_decision_at, 'updated_at', updated_at, 'last_settled_refresh_id', last_settled_refresh_id)) FROM pgtrickle.pgt_freshness_controller_state), \
                    'unrelated_history', (SELECT jsonb_agg(to_jsonb(h)) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'unrelated_st'), \
                    'activity', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', pid, 'backend_type', backend_type, 'state', state, \
                        'wait_event_type', wait_event_type, 'wait_event', wait_event, \
                        'blocking', pg_blocking_pids(pid), 'query', left(query, 120) \
                    )) FROM pg_stat_activity WHERE datname = current_database() OR backend_type LIKE 'pg_trickle%'), \
                    'blocked_locks', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', l.pid, 'locktype', l.locktype, 'mode', l.mode, 'granted', l.granted, \
                        'relation', l.relation::regclass::text, 'page', l.page, 'tuple', l.tuple, \
                        'transactionid', l.transactionid::text, 'objid', l.objid \
                    )) FROM pg_locks l WHERE l.pid IN (SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND wait_event_type = 'Lock')) \
                )::text",
            )
            .await;
        panic!(
            "unrelated scheduled stream must complete and settle freshness metrics while locked FULL is active; diag={diag}"
        );
    }

    let stats_count_while_locked: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.commit_latency_stats() \
             WHERE pgt_name IN ('prior_st', 'unrelated_st') AND samples >= 1",
        )
        .await;
    assert_eq!(
        stats_count_while_locked, 2,
        "commit_latency_stats() must report settled samples for prior_st and unrelated_st during locked FULL"
    );

    // Release the locked FULL refresh and verify it completes and settles too.
    locker_tx
        .commit()
        .await
        .expect("release advisory lock transaction");
    let refresh_result = tokio::time::timeout(Duration::from_secs(30), refresh_task)
        .await
        .expect("locked FULL refresh did not finish after releasing advisory lock")
        .expect("locked FULL refresh task panicked");
    refresh_result.expect("locked FULL refresh failed");
    assert_eq!(db.count("public.locked_full_st").await, 2);

    let locked_full_settled = db
        .wait_for_condition(
            "locked FULL visibility and freshness settled after commit",
            "SELECT EXISTS ( \
                 SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                 WHERE st.pgt_name = 'locked_full_st' \
                   AND h.action = 'FULL' \
                   AND h.initiated_by = 'MANUAL' \
                   AND h.status = 'COMPLETED' \
                   AND h.visible_at IS NOT NULL \
                   AND h.commit_to_visible_ms IS NOT NULL \
             ) AND EXISTS ( \
                 SELECT 1 FROM pgtrickle.pgt_freshness_controller_state f \
                 JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                 WHERE st.pgt_name = 'locked_full_st' \
                   AND f.sample_count >= 1 \
                   AND f.last_settled_refresh_id IS NOT NULL \
                   AND f.last_sample_ms IS NOT NULL \
             ) AND EXISTS ( \
                 SELECT 1 FROM pgtrickle.commit_latency_stats() \
                 WHERE pgt_name = 'locked_full_st' AND samples >= 1 \
             )",
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        locked_full_settled,
        "locked_full_st visibility and freshness measurements must settle via periodic scheduler maintenance"
    );
}

/// Issue #1602: A manual locked FULL refresh holds a row lock on
/// `pgtrickle.pgt_capture_instance` via `assert_capture_ready()`. Neither
/// `drain_retired_replication_slots()` nor `advance_wal_transitions_phase1()`
/// may block on that owner row: pending slot retirements stay durably queued
/// and WAL transition admission defers cleanly while unrelated scheduled streams
/// continue refreshing, and once the FULL transaction commits the deferred
/// retirement and WAL transition complete.
#[tokio::test]
async fn test_scheduler_defers_pending_slot_retirement_and_progresses_while_locked_full_active() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    let wal_level: String = db.query_scalar("SHOW wal_level").await;
    assert_eq!(
        wal_level, "logical",
        "E2E container must have wal_level = logical"
    );
    let full_strategy = db.show_setting("pg_trickle.full_refresh_strategy").await;
    assert_eq!(
        full_strategy, "locked",
        "test must exercise the shipping locked FULL strategy"
    );

    // 1. Create a WAL-backed stream whose slot will be queued for retirement.
    db.execute("CREATE TABLE public.retire_wal_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("ALTER TABLE public.retire_wal_src REPLICA IDENTITY FULL")
        .await;
    db.execute("INSERT INTO public.retire_wal_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'retire_wal_st', \
         $$SELECT id, val FROM public.retire_wal_src$$, \
         schedule => '24h', \
         refresh_mode => 'DIFFERENTIAL', \
         cdc_mode => 'wal')",
    )
    .await;

    let retire_src_oid = db.table_oid("public.retire_wal_src").await;
    let wal_ready = db
        .wait_for_condition(
            "retire_wal_src reaches WAL CDC mode",
            &format!(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_dependencies \
                     WHERE source_relid = {retire_src_oid}::oid \
                       AND cdc_mode = 'WAL' \
                       AND slot_name IS NOT NULL \
                 )"
            ),
            Duration::from_secs(60),
            Duration::from_millis(100),
        )
        .await;
    assert!(wal_ready, "retire_wal_src did not transition to WAL mode");

    let retired_slot: String = db
        .query_scalar(&format!(
            "SELECT slot_name FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = {retire_src_oid}::oid LIMIT 1"
        ))
        .await;
    let slot_exists_before: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = '{retired_slot}')"
        ))
        .await;
    assert!(
        slot_exists_before,
        "replication slot {retired_slot} must exist before retirement"
    );

    // 2. Create an unrelated scheduled DIFFERENTIAL stream and a slow FULL stream.
    db.execute("CREATE TABLE public.unrelated_1602_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.unrelated_1602_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'unrelated_1602_st', \
         $$SELECT id, val FROM public.unrelated_1602_src$$, \
         schedule => '1s', \
         refresh_mode => 'DIFFERENTIAL')",
    )
    .await;

    db.execute(
        "CREATE FUNCTION public.locked_full_slow_val_1602(v INT) RETURNS INT \
         LANGUAGE plpgsql VOLATILE STRICT AS $$ \
         BEGIN \
             IF v = 10 THEN \
                 PERFORM pg_advisory_xact_lock_shared(991602); \
             END IF; \
             RETURN v; \
         END $$",
    )
    .await;
    db.execute("CREATE TABLE public.locked_full_1602_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.locked_full_1602_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'locked_full_1602_st', \
         $$SELECT id, public.locked_full_slow_val_1602(val) AS val FROM public.locked_full_1602_src$$, \
         target_freshness => '1 hour', \
         refresh_mode => 'FULL')",
    )
    .await;

    // 3. Pause the scheduler so the retirement intent and a second WAL-eligible
    // source stay pending while we start the locked FULL transaction.
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;
    let slot_idle = db
        .wait_for_condition(
            "replication slot idle while scheduler disabled",
            &format!(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_replication_slots \
                     WHERE slot_name = '{retired_slot}' AND NOT active \
                 )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await;
    assert!(
        slot_idle,
        "replication slot {retired_slot} did not become idle"
    );

    db.execute("SELECT pgtrickle.drop_stream_table('retire_wal_st')")
        .await;
    let pending_queued: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS( \
                 SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements \
                 WHERE slot_name = '{retired_slot}' \
             ) AND EXISTS( \
                 SELECT 1 FROM pg_replication_slots \
                 WHERE slot_name = '{retired_slot}' \
             )"
        ))
        .await;
    assert!(
        pending_queued,
        "dropping retire_wal_st must enqueue a durable retirement intent while preserving the slot"
    );

    // Also create a WAL-eligible stream that stays in TRIGGER mode until the
    // scheduler runs Phase 1, verifying Phase 1 defers without blocking on the
    // locked capture-owner row either.
    db.execute("CREATE TABLE public.defer_wal_1602_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("ALTER TABLE public.defer_wal_1602_src REPLICA IDENTITY FULL")
        .await;
    db.execute("INSERT INTO public.defer_wal_1602_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'defer_wal_1602_st', \
         $$SELECT id, val FROM public.defer_wal_1602_src$$, \
         schedule => '24h', \
         refresh_mode => 'DIFFERENTIAL', \
         cdc_mode => 'wal')",
    )
    .await;
    let defer_src_oid = db.table_oid("public.defer_wal_1602_src").await;
    let defer_initial_trigger: bool = db
        .query_scalar(&format!(
            "SELECT cdc_mode = 'TRIGGER' FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = {defer_src_oid}::oid LIMIT 1"
        ))
        .await;
    assert!(
        defer_initial_trigger,
        "defer_wal_1602_src must start in TRIGGER mode while scheduler is paused"
    );

    // 4. Start a manual locked FULL refresh and hold it inside materialization
    // so it retains its row lock on pgtrickle.pgt_capture_instance.
    db.execute("INSERT INTO public.locked_full_1602_src VALUES (2, 20)")
        .await;

    let mut locker_tx = db
        .pool
        .begin()
        .await
        .expect("begin advisory lock holder transaction");
    sqlx::query("SELECT pg_advisory_xact_lock(991602)")
        .execute(&mut *locker_tx)
        .await
        .expect("acquire exclusive advisory lock");

    let refresh_task = {
        let pool = db.pool.clone();
        tokio::spawn(async move {
            sqlx::query("SELECT pgtrickle.refresh_stream_table('locked_full_1602_st')")
                .execute(&pool)
                .await
        })
    };

    let locked_full_waiting = db
        .wait_for_condition(
            "manual locked FULL 1602 is active inside materialization",
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND state = 'active' \
                   AND wait_event_type = 'Lock' \
                   AND wait_event = 'advisory' \
                   AND query LIKE '%refresh_stream_table%' \
                   AND query LIKE '%locked_full_1602_st%' \
             )",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await;
    assert!(
        locked_full_waiting,
        "locked_full_1602_st manual refresh did not reach the advisory gate"
    );
    let locked_full_pid: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND state = 'active' \
               AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory' \
               AND query LIKE '%refresh_stream_table%' \
               AND query LIKE '%locked_full_1602_st%' \
             LIMIT 1",
        )
        .await;

    // Confirm that locked_full_pid genuinely holds the capture-owner row lock.
    {
        let mut probe_tx = db
            .pool
            .begin()
            .await
            .expect("begin capture owner lock probe tx");
        let probe_err = sqlx::query(
            "SELECT singleton FROM pgtrickle.pgt_capture_instance WHERE singleton FOR SHARE NOWAIT",
        )
        .execute(&mut *probe_tx)
        .await
        .expect_err("pgt_capture_instance singleton row must be locked by the active FULL refresh");
        let is_lock_not_available = probe_err
            .as_database_error()
            .and_then(|e| e.code())
            .is_some_and(|code| code == "55P03");
        assert!(
            is_lock_not_available,
            "expected SQLSTATE 55P03 lock_not_available on pgt_capture_instance, got: {probe_err}"
        );
        probe_tx.rollback().await.expect("rollback probe tx");
    }

    // 5. Re-enable the scheduler while locked_full_pid holds pgt_capture_instance.
    // Unrelated scheduled refreshes must progress without blocking on capture
    // ownership, while the pending retirement remains durably queued.
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;

    for (id, val) in [(2, 20), (3, 30)] {
        db.execute(&format!(
            "INSERT INTO public.unrelated_1602_src VALUES ({id}, {val})"
        ))
        .await;

        let progressed = db
            .wait_for_condition(
                "unrelated stream refreshed while locked FULL active",
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM public.unrelated_1602_st WHERE id = {id}) \
                     AND EXISTS ( \
                         SELECT 1 FROM pg_stat_activity \
                         WHERE pid = {locked_full_pid} AND state = 'active' \
                     )"
                ),
                Duration::from_secs(15),
                Duration::from_millis(100),
            )
            .await;
        if !progressed {
            let diag: String = db
                .query_scalar(
                    "SELECT jsonb_build_object( \
                        'unrelated_rows', (SELECT jsonb_agg(to_jsonb(u)) FROM public.unrelated_1602_st u), \
                        'retirements', (SELECT jsonb_agg(to_jsonb(r)) FROM pgtrickle.pgt_wal_slot_retirements r), \
                        'activity', (SELECT jsonb_agg(jsonb_build_object( \
                            'pid', pid, 'backend_type', backend_type, 'state', state, \
                            'wait_event_type', wait_event_type, 'wait_event', wait_event, \
                            'blocking', pg_blocking_pids(pid), 'query', left(query, 120) \
                        )) FROM pg_stat_activity WHERE datname = current_database() OR backend_type LIKE 'pg_trickle%'), \
                        'blocked_locks', (SELECT jsonb_agg(jsonb_build_object( \
                            'pid', l.pid, 'locktype', l.locktype, 'mode', l.mode, 'granted', l.granted, \
                            'relation', l.relation::regclass::text, 'transactionid', l.transactionid::text \
                        )) FROM pg_locks l WHERE l.pid IN (SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND wait_event_type = 'Lock')) \
                    )::text",
                )
                .await;
            panic!(
                "unrelated_1602_st must progress while locked FULL holds pgt_capture_instance; id={id}, diag={diag}"
            );
        }
    }

    let scheduler_blocked_by_full: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND backend_type = 'pg_trickle scheduler' \
                   AND {locked_full_pid} = ANY(pg_blocking_pids(pid)) \
             )"
        ))
        .await;
    assert!(
        !scheduler_blocked_by_full,
        "pg_trickle scheduler must not block on locked_full_pid"
    );

    let still_queued_while_locked: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS( \
                 SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements \
                 WHERE slot_name = '{retired_slot}' \
             ) AND EXISTS( \
                 SELECT 1 FROM pg_replication_slots \
                 WHERE slot_name = '{retired_slot}' \
             )"
        ))
        .await;
    assert!(
        still_queued_while_locked,
        "pending retirement intent and slot must remain intact while capture owner row is locked"
    );

    let defer_still_trigger: bool = db
        .query_scalar(&format!(
            "SELECT cdc_mode = 'TRIGGER' FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = {defer_src_oid}::oid LIMIT 1"
        ))
        .await;
    assert!(
        defer_still_trigger,
        "defer_wal_1602_src transition must defer cleanly while capture owner row is locked"
    );

    // 6. Release the locked FULL transaction and verify that both the deferred
    // slot retirement and the deferred WAL transition complete on subsequent ticks.
    locker_tx
        .commit()
        .await
        .expect("release advisory lock transaction");
    let refresh_result = tokio::time::timeout(Duration::from_secs(30), refresh_task)
        .await
        .expect("locked FULL refresh did not finish after releasing advisory lock")
        .expect("locked FULL refresh task panicked");
    refresh_result.expect("locked FULL refresh failed");
    assert_eq!(db.count("public.locked_full_1602_st").await, 2);

    let retired_after_unlock = db
        .wait_for_condition(
            "deferred slot retirement processed after capture owner lock released",
            &format!(
                "SELECT NOT EXISTS( \
                     SELECT 1 FROM pg_replication_slots \
                     WHERE slot_name = '{retired_slot}' \
                 ) AND NOT EXISTS( \
                     SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements \
                     WHERE slot_name = '{retired_slot}' \
                 )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        retired_after_unlock,
        "pending slot retirement {retired_slot} must be processed after locked FULL commits"
    );

    let defer_transitioned = db
        .wait_for_condition(
            "deferred WAL transition completed after capture owner lock released",
            &format!(
                "SELECT EXISTS( \
                     SELECT 1 FROM pgtrickle.pgt_dependencies \
                     WHERE source_relid = {defer_src_oid}::oid \
                       AND cdc_mode = 'WAL' \
                 )"
            ),
            Duration::from_secs(60),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        defer_transitioned,
        "defer_wal_1602_src must complete WAL transition after locked FULL commits"
    );
}

async fn respawn_scheduler_for_test(db: &E2eDb, context: &str) {
    let sched_pid: Option<i32> = db
        .query_scalar_opt(
            "SELECT pid FROM pg_stat_activity \
             WHERE backend_type = 'pg_trickle scheduler' AND datname = current_database() LIMIT 1",
        )
        .await;
    if let Some(pid) = sched_pid {
        db.execute(&format!("SELECT pg_terminate_backend({pid})"))
            .await;
        let gone = db
            .wait_for_condition(
                &format!("scheduler exited ({context})"),
                &format!("SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = {pid})"),
                Duration::from_secs(10),
                Duration::from_millis(50),
            )
            .await;
        assert!(gone, "scheduler pid {pid} did not terminate ({context})");
    }
    assert!(
        db.wait_for_scheduler(Duration::from_secs(30)).await,
        "fresh scheduler did not respawn ({context})"
    );
}

/// Issue #1605: Periodic cost-model backfill and load-shedding change-buffer
/// size scans must never block behind a manual locked FULL refresh:
/// 1. Unrelated scheduled streams continue refreshing during locked FULL (R1).
/// 2. Cost-model backfill skips a locked `pgt_stream_tables` row (`FOR KEY SHARE
///    SKIP LOCKED`), backfills unlocked streams immediately, and retries once
///    the row lock is released — even if the lock holder rolls back (R2).
/// 3. The change-buffer size scan (`load_shed_buffer_guard_ids`) avoids waiting
///    on a target relation locked by a FULL (or an individually locked change
///    buffer) without missing overflow handling (R3).
/// 4. Locked stream work is not run concurrently and summaries/history remain
///    accurate (R4), while `pg_trickle.full_refresh_strategy` remains `locked`
///    by default (R6).
#[tokio::test]
async fn test_scheduler_backfills_cost_model_and_scans_buffer_guard_while_locked_full_active() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;

    let full_strategy = db.show_setting("pg_trickle.full_refresh_strategy").await;
    assert_eq!(
        full_strategy, "locked",
        "test must exercise the shipping locked FULL strategy"
    );

    // Enable load-shedding with minimum memory budget (16 MiB) so lock-waiter
    // pressure activates load_shed_buffer_guard_ids() while the locked FULL
    // holds AccessExclusiveLock on its target stream table.
    db.alter_system_set_and_wait("pg_trickle.load_shed_threshold", "0.05", "0.05")
        .await;
    db.alter_system_set_and_wait("pg_trickle.memory_budget_mb", "16", "16")
        .await;

    // 1. Unrelated scheduled stream (target_freshness keeps it exempt from load shedding).
    db.execute("CREATE TABLE public.unrelated_1605_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.unrelated_1605_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'unrelated_1605_st', \
         $$SELECT id, val FROM public.unrelated_1605_src$$, \
         target_freshness => '1 second', \
         refresh_mode => 'DIFFERENTIAL')",
    )
    .await;

    // 2. Overflow stream without target_freshness: ONLY buffer-guard detection
    // exempts it from load shedding when its change buffer reaches 16 MiB.
    db.execute("CREATE TABLE public.overflow_1605_src (id INT PRIMARY KEY, payload TEXT)")
        .await;
    db.execute("INSERT INTO public.overflow_1605_src VALUES (1, 'seed')")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'overflow_1605_st', \
         $$SELECT id, payload FROM public.overflow_1605_src$$, \
         schedule => '1s', \
         refresh_mode => 'DIFFERENTIAL')",
    )
    .await;

    // 3. Locked FULL stream whose defining query pauses inside materialization
    // after TRUNCATE has already acquired AccessExclusiveLock on the target.
    db.execute(
        "CREATE FUNCTION public.locked_full_slow_val_1605(v INT) RETURNS INT \
         LANGUAGE plpgsql VOLATILE STRICT AS $$ \
         BEGIN \
             IF v = 10 THEN \
                 PERFORM pg_advisory_xact_lock_shared(991605); \
             END IF; \
             RETURN v; \
         END $$",
    )
    .await;
    db.execute("CREATE TABLE public.locked_full_1605_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.locked_full_1605_src VALUES (1, 10)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         'locked_full_1605_st', \
         $$SELECT id, public.locked_full_slow_val_1605(val) AS val FROM public.locked_full_1605_src$$, \
         target_freshness => '1 hour', \
         refresh_mode => 'FULL')",
    )
    .await;

    // Seed an initial COMPLETED refresh on each ST so pgt_refresh_summary exists.
    db.execute("INSERT INTO public.unrelated_1605_src VALUES (2, 20)")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('unrelated_1605_st')")
        .await;
    db.execute("INSERT INTO public.overflow_1605_src VALUES (2, 'seed2')")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('overflow_1605_st')")
        .await;
    db.execute("INSERT INTO public.locked_full_1605_src VALUES (2, 20)")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('locked_full_1605_st')")
        .await;

    // Pause the scheduler, clear cost-model summaries, and respawn the scheduler
    // so its next enabled tick has last_auto_apply_ms = 0 and immediately runs
    // backfill_cost_model_summary_nonblocking().
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;
    db.execute("SELECT pgtrickle.stat_reset_all()").await;
    let summary_rows_after_reset: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_cost_model_summary")
        .await;
    assert_eq!(
        summary_rows_after_reset, 0,
        "stat_reset_all() must clear pgt_cost_model_summary before test"
    );

    respawn_scheduler_for_test(&db, "initial backfill").await;

    // Grow overflow_1605_src's change buffer past the 16 MiB guard using
    // incompressible md5 text, and queue new writes for unrelated_1605_src.
    db.execute(
        "INSERT INTO public.overflow_1605_src \
         SELECT g, repeat(md5(g::text), 20) FROM generate_series(3, 35002) g",
    )
    .await;
    let overflow_buf_bytes: i64 = db
        .query_scalar(
            "SELECT buffer_bytes FROM pgtrickle.change_buffer_sizes() \
             WHERE stream_table = 'public.overflow_1605_st' LIMIT 1",
        )
        .await;
    assert!(
        overflow_buf_bytes >= 16 * 1024 * 1024,
        "overflow buffer must exceed 16 MiB guard (got {overflow_buf_bytes} bytes)"
    );
    db.execute("INSERT INTO public.unrelated_1605_src VALUES (3, 30)")
        .await;
    db.execute("INSERT INTO public.locked_full_1605_src VALUES (3, 30)")
        .await;

    // 4. Start the manual locked FULL refresh and hold it inside materialization
    // so it holds both FOR UPDATE on pgt_stream_tables and AccessExclusiveLock
    // on public.locked_full_1605_st.
    let mut locker_tx = db
        .pool
        .begin()
        .await
        .expect("begin advisory lock holder transaction");
    sqlx::query("SELECT pg_advisory_xact_lock(991605)")
        .execute(&mut *locker_tx)
        .await
        .expect("acquire exclusive advisory lock");

    let refresh_task = {
        let pool = db.pool.clone();
        tokio::spawn(async move {
            sqlx::query("SELECT pgtrickle.refresh_stream_table('locked_full_1605_st')")
                .execute(&pool)
                .await
        })
    };

    let locked_full_waiting = db
        .wait_for_condition(
            "manual locked FULL 1605 active inside materialization",
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND state = 'active' \
                   AND wait_event_type = 'Lock' \
                   AND wait_event = 'advisory' \
                   AND query LIKE '%refresh_stream_table%' \
                   AND query LIKE '%locked_full_1605_st%' \
             )",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await;
    assert!(
        locked_full_waiting,
        "locked_full_1605_st manual refresh did not reach the advisory gate"
    );
    let locked_full_pid: i32 = db
        .query_scalar(
            "SELECT pid FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND state = 'active' \
               AND wait_event_type = 'Lock' \
               AND wait_event = 'advisory' \
               AND query LIKE '%refresh_stream_table%' \
               AND query LIKE '%locked_full_1605_st%' \
             LIMIT 1",
        )
        .await;

    // Confirm both lock surfaces held by locked_full_pid.
    {
        let mut probe_tx = db.pool.begin().await.expect("begin lock probe tx");
        let st_row_err = sqlx::query(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'locked_full_1605_st' FOR KEY SHARE NOWAIT",
        )
        .execute(&mut *probe_tx)
        .await
        .expect_err("pgt_stream_tables row must be locked by locked FULL");
        assert_eq!(
            st_row_err
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("55P03")
        );
        probe_tx.rollback().await.expect("rollback st row probe");

        let mut target_probe_tx = db.pool.begin().await.expect("begin target lock probe tx");
        let target_err =
            sqlx::query("LOCK TABLE public.locked_full_1605_st IN ACCESS SHARE MODE NOWAIT")
                .execute(&mut *target_probe_tx)
                .await
                .expect_err(
                    "public.locked_full_1605_st must hold AccessExclusiveLock after TRUNCATE",
                );
        assert_eq!(
            target_err
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("55P03")
        );
        target_probe_tx
            .rollback()
            .await
            .expect("rollback target probe");
    }

    // 5. Re-enable scheduler while locked_full_pid holds both locks and load
    // shedding is active. Verify:
    // - unrelated_1605_st refreshes and backfills pgt_cost_model_summary (R1, R2)
    // - overflow_1605_st refreshes via buffer-guard exemption (R3)
    // - locked_full_1605_st stays absent from pgt_cost_model_summary while locked (R2)
    // - no concurrent refresh runs on locked_full_1605_st (R4)
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;

    let progressed_while_locked = db
        .wait_for_condition(
            "unrelated and overflow streams progressed and backfilled while locked FULL active",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM public.unrelated_1605_st WHERE id = 3) \
                 AND (SELECT count(*) FROM public.overflow_1605_st) = 35002 \
                 AND EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_cost_model_summary c \
                     JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                     WHERE st.pgt_name = 'unrelated_1605_st' \
                 ) \
                 AND EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_cost_model_summary c \
                     JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                     WHERE st.pgt_name = 'overflow_1605_st' \
                 ) \
                 AND EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE pid = {locked_full_pid} AND state = 'active' \
                 )"
            ),
            Duration::from_secs(30),
            Duration::from_millis(100),
        )
        .await;
    if !progressed_while_locked {
        let diag: String = db
            .query_scalar(
                "SELECT jsonb_build_object( \
                    'unrelated_count', (SELECT count(*) FROM public.unrelated_1605_st), \
                    'overflow_count', (SELECT count(*) FROM public.overflow_1605_st), \
                    'cost_summaries', (SELECT jsonb_agg(to_jsonb(c)) FROM pgtrickle.pgt_cost_model_summary c), \
                    'activity', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', pid, 'backend_type', backend_type, 'state', state, \
                        'wait_event_type', wait_event_type, 'wait_event', wait_event, \
                        'blocking', pg_blocking_pids(pid), 'query', left(query, 120) \
                    )) FROM pg_stat_activity WHERE datname = current_database() OR backend_type LIKE 'pg_trickle%'), \
                    'blocked_locks', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', l.pid, 'locktype', l.locktype, 'mode', l.mode, 'granted', l.granted, \
                        'relation', l.relation::regclass::text, 'transactionid', l.transactionid::text \
                    )) FROM pg_locks l WHERE l.pid IN (SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND wait_event_type = 'Lock')) \
                )::text",
            )
            .await;
        panic!(
            "unrelated_1605_st and overflow_1605_st must progress and backfill while locked FULL is active; diag={diag}"
        );
    }

    // Exercise a second differential cycle on unrelated_1605_st while locked FULL continues.
    db.execute("INSERT INTO public.unrelated_1605_src VALUES (4, 40)")
        .await;
    let second_cycle_ok = db
        .wait_for_condition(
            "second unrelated refresh during locked FULL",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM public.unrelated_1605_st WHERE id = 4) \
                 AND EXISTS ( \
                     SELECT 1 FROM pg_stat_activity \
                     WHERE pid = {locked_full_pid} AND state = 'active' \
                 )"
            ),
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        second_cycle_ok,
        "unrelated_1605_st second cycle stalled during locked FULL"
    );

    let scheduler_blocked_by_full: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND backend_type = 'pg_trickle scheduler' \
                   AND {locked_full_pid} = ANY(pg_blocking_pids(pid)) \
             )"
        ))
        .await;
    assert!(
        !scheduler_blocked_by_full,
        "pg_trickle scheduler must not block on locked_full_pid"
    );

    let locked_summary_exists_while_locked: bool = db
        .query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pgtrickle.pgt_cost_model_summary c \
                 JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                 WHERE st.pgt_name = 'locked_full_1605_st' \
             )",
        )
        .await;
    assert!(
        !locked_summary_exists_while_locked,
        "cost-model backfill must skip locked_full_1605_st while its catalog row is locked"
    );

    let locked_scheduler_rows: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'locked_full_1605_st' \
               AND h.initiated_by = 'SCHEDULER'",
        )
        .await;
    assert_eq!(
        locked_scheduler_rows, 0,
        "scheduler must not run concurrent refreshes for locked_full_1605_st while manual FULL holds the lock"
    );

    let locked_queued_jobs: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_scheduler_jobs j \
             JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = j.root_pgt_id \
             WHERE st.pgt_name = 'locked_full_1605_st' \
               AND j.status IN ('QUEUED', 'RUNNING')",
        )
        .await;
    assert_eq!(
        locked_queued_jobs, 0,
        "locked_full_1605_st must not enqueue concurrent worker jobs while manual FULL is active"
    );

    // 6. Release locked FULL and verify completion and accurate accounting.
    locker_tx
        .commit()
        .await
        .expect("release advisory lock transaction");
    let refresh_result = tokio::time::timeout(Duration::from_secs(30), refresh_task)
        .await
        .expect("locked FULL refresh did not finish after releasing advisory lock")
        .expect("locked FULL refresh task panicked");
    refresh_result.expect("locked FULL refresh failed");
    assert_eq!(db.count("public.locked_full_1605_st").await, 3);

    let manual_full_recorded: bool = db
        .query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                 WHERE st.pgt_name = 'locked_full_1605_st' \
                   AND h.action = 'FULL' \
                   AND h.initiated_by = 'MANUAL' \
                   AND h.status = 'COMPLETED' \
                   AND h.rows_inserted = 3 \
             )",
        )
        .await;
    assert!(
        manual_full_recorded,
        "manual locked FULL refresh must record accurate completed history"
    );

    // 7. Dedicated R2 retry witness (independent of refresh finalize_success):
    // clear locked_full_1605_st's summary again, respawn the scheduler while
    // holding FOR UPDATE on its catalog row, confirm the scheduler skips it
    // without blocking unrelated progress, then ROLLBACK the lock and verify
    // the scheduler retries backfill automatically.
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;
    let locked_pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'locked_full_1605_st'",
        )
        .await;

    respawn_scheduler_for_test(&db, "R2 retry witness").await;

    let mut catalog_lock_tx = db
        .pool
        .begin()
        .await
        .expect("begin catalog row lock tx for R2");
    sqlx::query(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_id = $1 FOR UPDATE",
    )
    .bind(locked_pgt_id)
    .execute(&mut *catalog_lock_tx)
    .await
    .expect("lock pgt_stream_tables row");

    // Clear the summary only after the catalog lock is held so any in-flight
    // refresh or backfill has finished before the retry witness begins.
    db.execute(&format!(
        "DELETE FROM pgtrickle.pgt_cost_model_summary WHERE pgt_id = {locked_pgt_id}"
    ))
    .await;
    let summary_absent_after_lock: bool = db
        .query_scalar(&format!(
            "SELECT NOT EXISTS ( \
                 SELECT 1 FROM pgtrickle.pgt_cost_model_summary WHERE pgt_id = {locked_pgt_id} \
             )"
        ))
        .await;
    assert!(
        summary_absent_after_lock,
        "R2 retry witness must start without a cost-model summary while the catalog row is locked"
    );

    db.execute("INSERT INTO public.unrelated_1605_src VALUES (5, 50)")
        .await;
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;

    let unrelated_tick_ran = db
        .wait_for_condition(
            "unrelated_1605_st progressed while catalog_lock_tx held FOR UPDATE",
            "SELECT EXISTS (SELECT 1 FROM public.unrelated_1605_st WHERE id = 5)",
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        unrelated_tick_ran,
        "scheduler blocked on FOR UPDATE during R2 retry witness"
    );
    let skipped_while_catalog_locked: bool = db
        .query_scalar(&format!(
            "SELECT NOT EXISTS ( \
                 SELECT 1 FROM pgtrickle.pgt_cost_model_summary WHERE pgt_id = {locked_pgt_id} \
             )"
        ))
        .await;
    assert!(
        skipped_while_catalog_locked,
        "locked_full_1605_st must remain un-backfilled while catalog row lock is held"
    );

    // Roll back the lock (no refresh finalization occurs!) and verify the
    // scheduler retries backfill on a subsequent tick.
    catalog_lock_tx
        .rollback()
        .await
        .expect("rollback catalog row lock tx");

    let retried_after_unlock = db
        .wait_for_condition(
            "scheduler retried cost-model backfill after FOR UPDATE lock released",
            &format!(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pgtrickle.pgt_cost_model_summary \
                     WHERE pgt_id = {locked_pgt_id} \
                       AND p95_ms IS NOT NULL \
                       AND p99_ms IS NOT NULL \
                 )"
            ),
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    assert!(
        retried_after_unlock,
        "scheduler must retry skipped cost-model backfill after catalog row lock releases"
    );

    // 8. Also verify load_shed_buffer_guard_ids() never blocks when an individual
    // change buffer itself holds AccessExclusiveLock while load shedding is active.
    db.alter_system_set_and_wait("pg_trickle.enabled", "false", "off")
        .await;
    respawn_scheduler_for_test(&db, "locked-change-buffer probe").await;

    let locked_cb_fqn: String = db
        .query_scalar(
            "SELECT pg_catalog.format('%I.%I', \
                    COALESCE(current_setting('pg_trickle.change_buffer_schema', true), 'pgtrickle_changes'), \
                    'changes_' || COALESCE(NULLIF(ct.source_stable_name, ''), ct.source_relid::text)) \
             FROM pgtrickle.pgt_change_tracking ct \
             JOIN pgtrickle.pgt_dependencies d USING (source_relid) \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'locked_full_1605_st' \
             LIMIT 1",
        )
        .await;

    let mut cb_lock_tx = db.pool.begin().await.expect("begin change buffer lock tx");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {locked_cb_fqn} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(&mut *cb_lock_tx)
    .await
    .expect("acquire AccessExclusiveLock on locked_full_1605_src change buffer");

    // Hold a lock-waiter client backend so load_deferred activates immediately.
    let mut waiter_adv_tx = db
        .pool
        .begin()
        .await
        .expect("begin advisory lock holder for load_deferred");
    sqlx::query("SELECT pg_advisory_xact_lock(991606)")
        .execute(&mut *waiter_adv_tx)
        .await
        .expect("acquire advisory lock 991606");
    let waiter_task = {
        let pool = db.pool.clone();
        tokio::spawn(async move {
            sqlx::query("SELECT pg_advisory_xact_lock(991606)")
                .execute(&pool)
                .await
        })
    };
    let waiter_active = db
        .wait_for_condition(
            "lock waiter active to trigger load_deferred",
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND state = 'active' \
                   AND wait_event_type = 'Lock' \
                   AND wait_event = 'advisory' \
                   AND query LIKE '%991606%' \
             )",
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await;
    assert!(waiter_active, "lock waiter 991606 did not enter Lock wait");

    db.execute("INSERT INTO public.unrelated_1605_src VALUES (6, 60)")
        .await;
    db.alter_system_set_and_wait("pg_trickle.enabled", "true", "on")
        .await;

    let progressed_with_locked_cb = db
        .wait_for_condition(
            "unrelated_1605_st progressed while a change buffer held AccessExclusiveLock",
            "SELECT EXISTS (SELECT 1 FROM public.unrelated_1605_st WHERE id = 6)",
            Duration::from_secs(15),
            Duration::from_millis(100),
        )
        .await;
    if !progressed_with_locked_cb {
        let diag: String = db
            .query_scalar(
                "SELECT jsonb_build_object( \
                    'unrelated_rows', (SELECT jsonb_agg(to_jsonb(u)) FROM public.unrelated_1605_st u), \
                    'activity', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', pid, 'backend_type', backend_type, 'state', state, \
                        'wait_event_type', wait_event_type, 'wait_event', wait_event, \
                        'blocking', pg_blocking_pids(pid), 'query', left(query, 150) \
                    )) FROM pg_stat_activity WHERE datname = current_database() OR backend_type LIKE 'pg_trickle%'), \
                    'blocked_locks', (SELECT jsonb_agg(jsonb_build_object( \
                        'pid', l.pid, 'locktype', l.locktype, 'mode', l.mode, 'granted', l.granted, \
                        'relation', l.relation::regclass::text, 'transactionid', l.transactionid::text \
                    )) FROM pg_locks l WHERE l.pid IN (SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND wait_event_type = 'Lock')) \
                )::text",
            )
            .await;
        panic!(
            "load_shed_buffer_guard_ids() must not block on an AccessExclusiveLock'd change buffer; diag={diag}"
        );
    }

    cb_lock_tx.rollback().await.expect("release cb_lock_tx");
    waiter_adv_tx.commit().await.expect("release waiter_adv_tx");
    let _ = tokio::time::timeout(Duration::from_secs(10), waiter_task)
        .await
        .expect("waiter_task did not finish")
        .expect("waiter_task panicked");
}

#[tokio::test]
async fn test_backpressure_alert_preserves_consecutive_cycle_contract() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;

    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "1000", "1000")
        .await;
    db.alter_system_set_and_wait("pg_trickle.buffer_alert_threshold", "1000", "1000")
        .await;
    db.alter_system_set_and_wait("pg_trickle.backpressure_consecutive_limit", "4", "4")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "'trigger'", "trigger")
        .await;
    assert!(
        db.wait_for_scheduler(Duration::from_secs(90)).await,
        "pg_trickle scheduler did not appear within 90 s"
    );

    db.execute("CREATE TABLE bp_src (id int PRIMARY KEY)").await;
    db.create_st("bp_st", "SELECT id FROM bp_src", "1h", "DIFFERENTIAL")
        .await;

    let mut listener = sqlx::postgres::PgListener::connect(db.connection_string())
        .await
        .expect("connect alert listener");
    listener
        .listen("pg_trickle_alert")
        .await
        .expect("listen on pg_trickle_alert");

    // 1) Transient pressure (< 4 cycles): triggers buffer_growth_warning on
    //    the first scheduler tick, then clearing the buffer via manual refresh
    //    resets the consecutive-cycle counter without firing backpressure.
    db.execute("INSERT INTO bp_src SELECT generate_series(1, 1050)")
        .await;

    let first_warn_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut saw_warning = false;
    while tokio::time::Instant::now() < first_warn_deadline {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_secs(2), listener.recv()).await {
            let payload: serde_json::Value =
                serde_json::from_str(notif.payload()).expect("alert payload must be valid JSON");
            if payload["event"] == "change_buffer_backpressure" {
                panic!("unexpected early backpressure alert during transient burst: {payload}");
            }
            if payload["event"] == "buffer_growth_warning" {
                saw_warning = true;
                break;
            }
        }
    }
    assert!(
        saw_warning,
        "expected buffer_growth_warning on first 1s scheduler tick"
    );

    db.execute("SELECT pgtrickle.refresh_stream_table('bp_st')")
        .await;

    // Drain notifications across two clean 1s scheduler ticks so any in-flight
    // warning drains cleanly and the consecutive counter resets to 0.
    let quiet_until = tokio::time::Instant::now() + Duration::from_millis(1_800);
    while tokio::time::Instant::now() < quiet_until {
        if let Ok(Ok(notif)) =
            tokio::time::timeout(Duration::from_millis(400), listener.recv()).await
        {
            let payload: serde_json::Value =
                serde_json::from_str(notif.payload()).expect("alert payload must be valid JSON");
            assert_ne!(
                payload["event"], "change_buffer_backpressure",
                "transient pressure cleared before limit must not emit backpressure alert: {payload}"
            );
        }
    }

    // 2) Persistent pressure (>= 4 consecutive 1s scheduler cycles): under the
    //    1s scheduler contract, 4 cycles must fire change_buffer_backpressure in
    //    under 8s (whereas a 5s scan interval would take >= 15s).
    db.execute("INSERT INTO bp_src SELECT generate_series(1051, 2100)")
        .await;

    let persistent_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut saw_backpressure = None;
    while tokio::time::Instant::now() < persistent_deadline {
        if let Ok(Ok(notif)) =
            tokio::time::timeout(Duration::from_millis(500), listener.recv()).await
        {
            let payload: serde_json::Value =
                serde_json::from_str(notif.payload()).expect("alert payload must be valid JSON");
            if payload["event"] == "change_buffer_backpressure" {
                saw_backpressure = Some(payload);
                break;
            }
        }
    }

    let alert = saw_backpressure.expect(
        "expected change_buffer_backpressure alert within 8s (4 x 1s consecutive scheduler cycles)",
    );
    assert_eq!(alert["threshold"], 1000);
    assert!(
        alert["consecutive_cycles"].as_i64().unwrap_or(0) >= 4,
        "expected >= 4 consecutive cycles in payload: {alert}"
    );
    assert!(
        alert["pending_rows"].as_i64().unwrap_or(0) >= 1050,
        "expected >= 1050 pending rows in payload: {alert}"
    );
}

/// #1918: let the real maintenance loop observe each settlement repeatedly.
/// Wait for committed decisions instead of inferring tick counts from sleeps.
#[tokio::test]
async fn test_scheduler_sla_counts_each_settlement_once() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    configure_fast_scheduler(&db).await;
    assert_eq!(db.show_setting("track_commit_timestamp").await, "on");
    db.execute("CREATE TABLE sla_src (id int PRIMARY KEY)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table('sla_st', 'SELECT id FROM sla_src',
             target_freshness => '1 hour', refresh_mode => 'DIFFERENTIAL')",
    )
    .await;
    let mut listener = sqlx::postgres::PgListener::connect(db.connection_string())
        .await
        .unwrap();
    listener.listen("pg_trickle_alert").await.unwrap();

    // Roll the window forward atomically at the start of each phase. The
    // other observations each add one settled row with a greater refresh ID.
    for (step, (status, breach, recovery, infeasible, feasible)) in [
        ("AT_RISK", 1, 0, 0, 1),
        ("AT_RISK", 2, 0, 0, 2),
        ("BREACHING", 3, 0, 0, 3),
        ("BREACHING", 0, 1, 0, 3),
        ("BREACHING", 0, 2, 0, 3),
        ("MEETING", 0, 3, 0, 3),
        ("AT_RISK", 1, 0, 1, 0),
        ("AT_RISK", 2, 0, 2, 0),
        ("INFEASIBLE", 3, 0, 3, 0),
        ("INFEASIBLE", 0, 1, 0, 1),
        ("INFEASIBLE", 0, 2, 0, 2),
        ("MEETING", 0, 3, 0, 3),
    ]
    .into_iter()
    .enumerate()
    {
        let mut tx = db.pool.begin().await.unwrap();
        let count = if step % 3 == 0 {
            sqlx::query(
                "UPDATE pgtrickle.pgt_refresh_history SET start_time = '2000-01-01'
                  WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables
                                  WHERE pgt_name = 'sla_st')",
            )
            .execute(&mut *tx)
            .await
            .unwrap();
            20
        } else {
            1
        };
        let token: i64 = sqlx::query_scalar(
            "WITH added AS (
                 INSERT INTO pgtrickle.pgt_refresh_history
                     (pgt_id, data_timestamp, start_time, action, status, plan_identity,
                      commit_to_visible_ms, duration_ms)
                 SELECT pgt_id, now(), now(), 'DIFFERENTIAL', 'COMPLETED', defining_query_hash,
                        $2, $3
                   FROM pgtrickle.pgt_stream_tables CROSS JOIN generate_series(1, $1)
                  WHERE pgt_name = 'sla_st' RETURNING refresh_id
             ) SELECT max(refresh_id) FROM added",
        )
        .bind(count)
        .bind(if recovery > 0 { 10.0 } else { 5_000_000.0 })
        .bind(if infeasible > 0 { 4_000_000.0 } else { 1.0 })
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let mut last_update = 0_i64;
        for tick in 0..3 {
            let condition = format!(
                "SELECT EXISTS (SELECT FROM pgtrickle.pgt_freshness_controller_state
                  WHERE last_settled_refresh_id = {token}
                    AND (extract(epoch FROM updated_at) * 1000000)::bigint > {last_update})"
            );
            let observed = db
                .wait_for_condition(
                    "new SLA maintenance decision",
                    &condition,
                    Duration::from_secs(20),
                    Duration::from_millis(50),
                )
                .await;
            assert!(observed, "step {step}, tick {tick}");
            type Decision = (String, i16, i16, i16, i16, bool, i64);
            let (actual, b, r, i, f, timed, timestamp): Decision = sqlx::query_as(
                "SELECT sla_status, breach_streak, recovery_streak, infeasibility_streak,
                        feasibility_recovery_streak, infeasible_since IS NOT NULL,
                        (extract(epoch FROM updated_at) * 1000000)::bigint
                   FROM pgtrickle.pgt_freshness_controller_state WHERE last_settled_refresh_id = $1",
            )
            .bind(token)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            let timed_expected = status == "INFEASIBLE";
            assert_eq!(
                (actual.as_str(), b, r, i, f, timed),
                (
                    status,
                    breach,
                    recovery,
                    infeasible,
                    feasible,
                    timed_expected
                ),
                "step {step}, tick {tick}"
            );
            last_update = timestamp;
        }
    }

    // A marker on the same channel bounds the read and catches duplicate alerts.
    db.execute("NOTIFY pg_trickle_alert, 'end-sla-trace'").await;
    let alerts = tokio::time::timeout(Duration::from_secs(10), async {
        let mut alerts = Vec::new();
        loop {
            let notice = listener.recv().await.unwrap();
            if notice.payload() == "end-sla-trace" {
                return alerts;
            }
            let payload: serde_json::Value = serde_json::from_str(notice.payload()).unwrap();
            let event = payload["event"].as_str().unwrap();
            if payload["pgt_name"] == "sla_st" && event.starts_with("freshness_") {
                alerts.push(event.to_owned());
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        alerts,
        [
            "freshness_breach",
            "freshness_recovered",
            "freshness_infeasible",
            "freshness_recovered"
        ]
    );
}
