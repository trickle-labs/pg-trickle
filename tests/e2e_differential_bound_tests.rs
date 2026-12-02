//! Regression for #1437: the CDC upper LSN and every live source read
//! must represent the same logical input boundary.
//!
//! The existing input_boundary test barrier pauses a manual refresh *after*
//! it chooses the new frontier and *before* its staged CDC / MERGE. Writers
//! commit in that gap. The first refresh must exclude those changes, and
//! subsequent bounded refreshes must converge without FULL fallback.
//!
//! Run: cargo test --test e2e_differential_bound_tests -- --nocapture

mod e2e;

use e2e::E2eDb;
use sqlx::{PgPool, Postgres, pool::PoolConnection};
use std::time::Duration;

const INPUT_BOUNDARY: i32 = 1;

async fn refresh_with_optional_barrier(pool: &PgPool, st: &'static str, barrier: bool) {
    // Use a tracked transaction so a failed assertion rolls back instead of
    // returning a pooled connection with an open refresh transaction.
    let mut connection = pool.begin().await.expect("begin refresh transaction");
    sqlx::query("SET LOCAL statement_timeout = '60s'")
        .execute(&mut *connection)
        .await
        .expect("bound refresh statement");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *connection)
        .await
        .expect("force differential strategy");
    if st == "bound_poll_st" {
        sqlx::query("SET LOCAL pg_trickle.matview_polling = on")
            .execute(&mut *connection)
            .await
            .expect("enable materialized-view polling in refresh session");
    }
    if barrier {
        sqlx::query("SET LOCAL pg_trickle.test_chaos_phase = 'input_boundary'")
            .execute(&mut *connection)
            .await
            .expect("set input boundary test phase");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL pg_trickle.test_chaos_for_table = '{st}'"
        )))
        .execute(&mut *connection)
        .await
        .expect("enable input boundary test barrier");
    }
    // Keep the transaction open after the function returns so a regression
    // can inspect the exact pg_temp bounded source used by its MERGE.
    sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
        .bind(st)
        .execute(&mut *connection)
        .await
        .expect("differential refresh");

    if matches!(st, "bound_delete_st" | "bound_update_st") && barrier {
        let stage: String = sqlx::query_scalar(
            "SELECT relname::text FROM pg_catalog.pg_class
             WHERE relnamespace = pg_my_temp_schema()
               AND relname LIKE '__pgt_bound_%'
             ORDER BY relname LIMIT 1",
        )
        .fetch_one(&mut *connection)
        .await
        .expect("find frontier-bounded source stage");
        let stages: Vec<(i32, i32)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, v FROM pg_temp.\"{stage}\" WHERE id = 27",
        )))
        .fetch_all(&mut *connection)
        .await
        .expect("inspect bounded source row");
        assert_eq!(
            stages,
            vec![(27, 27)],
            "post-bound D image must restore the pre-frontier row in {stage}",
        );
    }
    if matches!(st, "bound_bag_down" | "bound_bag_delete_down") && barrier {
        let stage: String = sqlx::query_scalar(
            "SELECT relname::text FROM pg_catalog.pg_class
             WHERE relnamespace = pg_my_temp_schema()
               AND relname LIKE '__pgt_bound_%'
             ORDER BY relname LIMIT 1",
        )
        .fetch_one(&mut *connection)
        .await
        .expect("find bounded upstream stream-table stage");
        let copies: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM pg_temp.\"{stage}\" WHERE v = 20",
        )))
        .fetch_one(&mut *connection)
        .await
        .expect("count exact duplicate occurrences in the bounded stage");
        assert_eq!(copies, if st == "bound_bag_down" { 2 } else { 3 });
    }
    connection.commit().await.expect("commit bounded refresh");
}

async fn pgt_id(db: &E2eDb, st: &'static str) -> i32 {
    let id: i64 =
        sqlx::query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1")
            .bind(st)
            .fetch_one(&db.pool)
            .await
            .expect("read stream pgt id");
    i32::try_from(id).expect("fixture pgt id fits advisory lock key")
}

async fn hold_boundary(db: &E2eDb, id: i32) -> (PoolConnection<Postgres>, i32) {
    let mut connection = db.pool.acquire().await.expect("acquire barrier connection");
    // Session advisory locks survive transaction rollback. Never return a
    // session that might still hold the barrier to the pool on test failure.
    connection.close_on_drop();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await
        .expect("read blocker backend pid");
    sqlx::query("SELECT pg_advisory_lock($1, $2)")
        .bind(id)
        .bind(INPUT_BOUNDARY)
        .execute(&mut *connection)
        .await
        .expect("hold input boundary");
    (connection, pid)
}

async fn wait_for_input_boundary(db: &E2eDb, id: i32, blocker_pid: i32) {
    let pattern = format!("pgt_atomicity:{id}:input_boundary:%");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let observed: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity a \
                 WHERE a.application_name LIKE $1 AND a.wait_event_type = 'Lock' \
                   AND $2 = ANY(pg_blocking_pids(a.pid)))",
            )
            .bind(&pattern)
            .bind(blocker_pid)
            .fetch_one(&db.pool)
            .await
            .expect("inspect advisory barrier");
            if observed {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("manual refresh did not stop after its input LSN bound");
}

async fn release_boundary(connection: &mut PoolConnection<Postgres>, id: i32) {
    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1, $2)")
        .bind(id)
        .bind(INPUT_BOUNDARY)
        .fetch_one(&mut **connection)
        .await
        .expect("release input boundary");
    assert!(released, "advisory barrier must have been held");
}

async fn start_bounded_refresh(
    db: &E2eDb,
    st: &'static str,
) -> (PoolConnection<Postgres>, i32, tokio::task::JoinHandle<()>) {
    let id = pgt_id(db, st).await;
    let (blocker, pid) = hold_boundary(db, id).await;
    let pool = db.pool.clone();
    let task = tokio::spawn(async move {
        refresh_with_optional_barrier(&pool, st, true).await;
    });
    wait_for_input_boundary(db, id, pid).await;
    (blocker, id, task)
}

async fn finish_bounded_refresh(
    blocker: &mut PoolConnection<Postgres>,
    id: i32,
    mut task: tokio::task::JoinHandle<()>,
) {
    release_boundary(blocker, id).await;
    match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
        Ok(result) => result.expect("bounded refresh task panicked"),
        Err(_) => {
            task.abort();
            panic!("bounded refresh timed out");
        }
    }
}

async fn refresh_normally(db: &E2eDb, st: &'static str) {
    refresh_with_optional_barrier(&db.pool, st, false).await;
}

async fn assert_no_full_fallback(db: &E2eDb, st: &'static str) {
    let fallbacks: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM pgtrickle.pgt_refresh_history \
         WHERE was_full_fallback = true \
           AND pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1)",
    )
    .bind(st)
    .fetch_one(&db.pool)
    .await
    .expect("read refresh history");
    assert_eq!(fallbacks, 0, "race must not be hidden by a FULL fallback");
}

async fn extremum_case(minimum: bool) {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_src(id int PRIMARY KEY, g int, v numeric)")
        .await;
    db.execute("INSERT INTO bound_src SELECT i, i % 3, i FROM generate_series(1, 30) i")
        .await;
    let function = if minimum { "min" } else { "max" };
    let query = format!(
        "SELECT g, {function}(v) AS ex, sum(v) AS s, count(*) AS n \
         FROM bound_src GROUP BY g"
    );
    db.create_st("bound_ext_st", &query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_ext_st'])")
        .await;
    // First window deletes a real old extremum (the rescan is required).
    if minimum {
        db.execute("DELETE FROM bound_src WHERE id = 3").await;
    } else {
        db.execute("DELETE FROM bound_src WHERE id = 30").await;
    }

    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_ext_st").await;
    // Committed after the new frontier but before DVM executes.
    let future = if minimum { -1000 } else { 1000 };
    sqlx::query("INSERT INTO bound_src VALUES (9999, 0, $1)")
        .bind(future)
        .execute(&db.pool)
        .await
        .expect("commit future extreme");
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    // Even though the source now contains a future extreme, this materialized
    // result corresponds to the earlier NEW frontier, not the live source.
    let ex: i64 = sqlx::query_scalar("SELECT ex::bigint FROM bound_ext_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read bounded extreme");
    assert_eq!(ex, if minimum { 6 } else { 27 });

    // In the next window that temporary row is both inserted and deleted.
    // No further delta will repair a wrongly included extremum.
    db.execute("DELETE FROM bound_src WHERE id = 9999").await;
    refresh_normally(&db, "bound_ext_st").await;
    refresh_normally(&db, "bound_ext_st").await;
    db.assert_st_matches_query("bound_ext_st", &query).await;
    assert_no_full_fallback(&db, "bound_ext_st").await;
}

#[tokio::test]
async fn max_excludes_future_insert_and_converges() {
    extremum_case(false).await;
}

#[tokio::test]
async fn min_excludes_future_insert_and_converges() {
    extremum_case(true).await;
}

/// An admitted BYPASSRLS owner must receive the eligible insert even when
/// the row no longer exists in the live table at CDC staging time.
#[tokio::test]
async fn test_rls_bypass_preserves_insert_deleted_after_bound() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_rls_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO bound_rls_src VALUES (1, 1, 10)")
        .await;
    db.execute("ALTER TABLE bound_rls_src ENABLE ROW LEVEL SECURITY")
        .await;
    db.execute("ALTER TABLE bound_rls_src FORCE ROW LEVEL SECURITY")
        .await;
    db.execute("CREATE POLICY deny_all ON bound_rls_src USING (false)")
        .await;
    let query = "SELECT g, sum(v) AS total, count(*) AS n FROM bound_rls_src GROUP BY g";
    db.create_st("bound_rls_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_rls_st'])")
        .await;
    db.execute("INSERT INTO bound_rls_src VALUES (2, 1, 20)")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_rls_st").await;
    db.execute("DELETE FROM bound_rls_src WHERE id = 2").await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let bounded: (i64, i64) = sqlx::query_as("SELECT total, n FROM bound_rls_st WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read owner-visible bounded aggregate");
    assert_eq!(bounded, (30, 2));
    refresh_normally(&db, "bound_rls_st").await;
    db.assert_st_matches_query("bound_rls_st", query).await;
    assert_no_full_fallback(&db, "bound_rls_st").await;
}

#[tokio::test]
async fn max_restores_future_deleted_row_in_current_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_del_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO bound_del_src SELECT i, i % 3, i FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT g, max(v) AS ex, sum(v) AS s, count(*) AS n \
                 FROM bound_del_src GROUP BY g";
    db.create_st("bound_delete_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_delete_st'])")
        .await;
    db.execute("DELETE FROM bound_del_src WHERE id = 30").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_delete_st").await;

    // The next largest value is deleted *after* the new frontier. A bounded
    // rescan must restore its D image even though the live table lacks it.
    db.execute("DELETE FROM bound_del_src WHERE id = 27").await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let ex: i32 = sqlx::query_scalar("SELECT ex FROM bound_delete_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read bounded max after future delete");
    assert_eq!(ex, 27);

    refresh_normally(&db, "bound_delete_st").await;
    db.assert_st_matches_query("bound_delete_st", query).await;
    assert_no_full_fallback(&db, "bound_delete_st").await;
}

#[tokio::test]
async fn max_undoes_future_update_before_replaying_it() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_upd_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO bound_upd_src SELECT i, i % 3, i FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT g, max(v) AS ex, sum(v) AS s, count(*) AS n \
                 FROM bound_upd_src GROUP BY g";
    db.create_st("bound_update_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_update_st'])")
        .await;
    db.execute("DELETE FROM bound_upd_src WHERE id = 30").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_update_st").await;
    db.execute("UPDATE bound_upd_src SET v = 1000 WHERE id = 27")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let max_before: i32 = sqlx::query_scalar("SELECT ex FROM bound_update_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read as-of max before update");
    assert_eq!(max_before, 27);
    refresh_normally(&db, "bound_update_st").await;
    db.assert_st_matches_query("bound_update_st", query).await;
    let max_after: i32 = sqlx::query_scalar("SELECT ex FROM bound_update_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read max after update replay");
    assert_eq!(max_after, 1000);
    assert_no_full_fallback(&db, "bound_update_st").await;
}

#[tokio::test]
async fn join_counts_future_partner_only_in_next_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_a(id int PRIMARY KEY, k int, g int)")
        .await;
    db.execute("CREATE TABLE bound_b(id int PRIMARY KEY, k int, w int)")
        .await;
    db.execute("INSERT INTO bound_a SELECT i, i, i % 3 FROM generate_series(1, 30) i")
        .await;
    db.execute("INSERT INTO bound_b SELECT i, i, 1 FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT a.g, count(*) AS n, sum(b.w) AS sw \
                 FROM bound_a a JOIN bound_b b ON a.k = b.k GROUP BY a.g";
    db.create_st("bound_join_st", query, "1h", "DIFFERENTIAL")
        .await;
    // Only the manual refresh may choose the first window in this test.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_join_st'])")
        .await;

    db.execute("INSERT INTO bound_a VALUES (100, 100, 0)").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_join_st").await;
    db.execute("INSERT INTO bound_b VALUES (100, 100, 5)").await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    // A had no partner at new_bound. Its partner is not counted early.
    let before: (i64, i64) = sqlx::query_as("SELECT n, sw::bigint FROM bound_join_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read as-of join");
    assert_eq!(before, (10, 10));

    refresh_normally(&db, "bound_join_st").await;
    refresh_normally(&db, "bound_join_st").await;
    let after: (i64, i64) = sqlx::query_as("SELECT n, sw::bigint FROM bound_join_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read final join");
    assert_eq!(after, (11, 15));
    db.assert_st_matches_query("bound_join_st", query).await;
    assert_no_full_fallback(&db, "bound_join_st").await;
}

#[tokio::test]
async fn exists_grouped_count_excludes_future_partner_until_next_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE bound_q04_orders(\
           o_orderkey int PRIMARY KEY, o_orderdate date NOT NULL, o_orderpriority text NOT NULL)",
    )
    .await;
    db.execute(
        "CREATE TABLE bound_q04_lineitem(\
           l_orderkey int NOT NULL, l_commitdate date NOT NULL, l_receiptdate date NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO bound_q04_orders VALUES \
                (1, DATE '1993-08-01', '1-URGENT'), \
                (2, DATE '1993-08-01', '1-URGENT')",
    )
    .await;
    db.execute(
        "INSERT INTO bound_q04_lineitem VALUES \
                (1, DATE '1993-09-01', DATE '1993-09-02')",
    )
    .await;

    let query = "SELECT o.o_orderpriority, count(*) AS order_count \
                 FROM bound_q04_orders o \
                 WHERE o.o_orderdate >= DATE '1993-07-01' \
                   AND o.o_orderdate < DATE '1993-07-01' + INTERVAL '3 months' \
                   AND EXISTS (SELECT 1 FROM bound_q04_lineitem l \
                               WHERE l.l_orderkey = o.o_orderkey \
                                 AND l.l_commitdate < l.l_receiptdate) \
                 GROUP BY o.o_orderpriority";
    db.create_st("bound_q04_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_q04_st'])")
        .await;

    // The new order is in this window, but its matching EXISTS partner is not.
    db.execute(
        "INSERT INTO bound_q04_orders VALUES \
                (3, DATE '1993-08-01', '1-URGENT')",
    )
    .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_q04_st").await;
    db.execute(
        "INSERT INTO bound_q04_lineitem VALUES \
                (3, DATE '1993-09-01', DATE '1993-09-02')",
    )
    .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    let before: i64 = sqlx::query_scalar(
        "SELECT order_count FROM bound_q04_st WHERE o_orderpriority = '1-URGENT'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read q04 count at the captured frontier");
    assert_eq!(before, 1, "future EXISTS partner must not count early");

    refresh_normally(&db, "bound_q04_st").await;
    refresh_normally(&db, "bound_q04_st").await;
    let after: i64 = sqlx::query_scalar(
        "SELECT order_count FROM bound_q04_st WHERE o_orderpriority = '1-URGENT'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read q04 count after replaying the future partner");
    assert_eq!(after, 2);
    db.assert_st_matches_query("bound_q04_st", query).await;
    assert_no_full_fallback(&db, "bound_q04_st").await;
}

// Regression for #1453: a normal DIFFERENTIAL refresh must ANALYZE the
// materialized CDC window read by the delta query, even without planner hints.
// Inspect the staged table before COMMIT (it is ON COMMIT DROP). The negative
// control also verifies that analyze_before_delta = off still disables ANALYZE.
async fn inspect_issue_1453_stage_statistics(db: &E2eDb, analyze: bool) {
    let mut tx = db
        .pool
        .begin()
        .await
        .expect("begin inspectable CDC refresh");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *tx)
        .await
        .expect("force differential refresh");
    sqlx::query("SET LOCAL pg_trickle.planner_aggressive = off")
        .execute(&mut *tx)
        .await
        .expect("disable planner hints");
    sqlx::query(if analyze {
        "SET LOCAL pg_trickle.analyze_before_delta = on"
    } else {
        "SET LOCAL pg_trickle.analyze_before_delta = off"
    })
    .execute(&mut *tx)
    .await
    .expect("configure pre-delta ANALYZE");

    sqlx::query("SELECT pgtrickle.refresh_stream_table('analyze1453_hourly')")
        .execute(&mut *tx)
        .await
        .expect("refresh staged CDC aggregate");

    let (stage_name, lsn_stats): (String, i64) = sqlx::query_as(
        "SELECT c.relname::text,
                (SELECT count(*)::bigint
                 FROM pg_catalog.pg_statistic s
                 JOIN pg_catalog.pg_attribute a
                   ON a.attrelid = s.starelid AND a.attnum = s.staattnum
                 WHERE s.starelid = c.oid AND a.attname = 'lsn')
         FROM pg_catalog.pg_class c
         WHERE c.relnamespace = pg_catalog.pg_my_temp_schema()
           AND c.relname LIKE '__pgt_cdc_%'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("find the ordinary refresh's staged CDC table");

    assert!(stage_name.starts_with("__pgt_cdc_"));
    let window_rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM pg_temp.\"{stage_name}\""
    )))
    .fetch_one(&mut *tx)
    .await
    .expect("count the bounded CDC rows");
    assert!(window_rows > 0, "test must exercise a nonempty CDC window");

    assert_eq!(
        lsn_stats > 0,
        analyze,
        "staged table {stage_name} ({window_rows} rows) has {lsn_stats} lsn statistics"
    );
    let action: String = sqlx::query_scalar(
        "SELECT h.action::text
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = 'analyze1453_hourly'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read refresh action");
    assert_eq!(
        action, "DIFFERENTIAL",
        "the regression must not fall back to FULL"
    );

    tx.commit().await.expect("commit inspected refresh");
}

#[tokio::test]
async fn test_issue_1453_staged_cdc_analyzed_in_ordinary_refresh() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE analyze1453_usage (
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
        "CREATE TABLE analyze1453_usage_all PARTITION OF analyze1453_usage
         FOR VALUES FROM ('2020-01-01') TO ('2100-01-01')",
    )
    .await;
    let query = "SELECT meter, scope_path,
                        date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                        sum(value) AS quantity, count(*) AS events
                 FROM analyze1453_usage
                 GROUP BY meter, scope_path,
                          date_trunc('hour', occurred_at AT TIME ZONE 'UTC')";
    db.create_st("analyze1453_hourly", query, "1h", "DIFFERENTIAL")
        .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.analyze1453_hourly'])")
        .await;

    db.execute(
        "INSERT INTO analyze1453_usage
         SELECT 'on-' || g, DATE '2025-01-01',
                TIMESTAMPTZ '2025-01-01 10:00+00',
                'scope-' || (g % 20), 'm' || (g % 5), (1 + g % 5)::numeric
         FROM generate_series(1, 1200) g",
    )
    .await;
    inspect_issue_1453_stage_statistics(&db, true).await;
    db.refresh_st_until_converged("analyze1453_hourly").await;
    db.assert_st_matches_query("analyze1453_hourly", query)
        .await;

    // A new CDC copy must not inherit statistics from the previous window.
    db.execute(
        "INSERT INTO analyze1453_usage
         SELECT 'off-' || g, DATE '2025-01-01',
                TIMESTAMPTZ '2025-01-01 10:00+00',
                'scope-' || (g % 20), 'm' || (g % 5), (1 + g % 5)::numeric
         FROM generate_series(1, 120) g",
    )
    .await;
    inspect_issue_1453_stage_statistics(&db, false).await;
    db.refresh_st_until_converged("analyze1453_hourly").await;
    db.assert_st_matches_query("analyze1453_hourly", query)
        .await;
}

#[tokio::test]
async fn polling_rescan_uses_the_captured_matview_image() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_poll_src(id int PRIMARY KEY, v int NOT NULL)")
        .await;
    db.execute("INSERT INTO bound_poll_src VALUES (1, 10), (2, 20), (3, 30)")
        .await;
    db.execute("CREATE MATERIALIZED VIEW bound_poll_mv AS SELECT * FROM bound_poll_src")
        .await;
    db.execute("CREATE UNIQUE INDEX bound_poll_mv_id ON bound_poll_mv(id)")
        .await;
    let query = "SELECT max(v) AS ex, count(*) AS n FROM bound_poll_mv";
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        &format!(
            "SELECT pgtrickle.create_stream_table('bound_poll_st', $${query}$$, \
             '1h', 'DIFFERENTIAL')"
        ),
    )
    .await
    .expect("create stream table with materialized-view polling enabled");
    db.execute("DELETE FROM bound_poll_src WHERE id = 3").await;
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY bound_poll_mv")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_poll_st").await;
    // The local poll has completed. A new matview image is visible, but its
    // insert has not been published to polling CDC.
    db.execute("INSERT INTO bound_poll_src VALUES (4, 1000)")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY bound_poll_mv")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let (ex, n): (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_poll_st")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!((ex, n), (20, 2), "rescan must read the durable poll image");
    refresh_normally(&db, "bound_poll_st").await;
    db.assert_st_matches_query("bound_poll_st", query).await;
    assert_no_full_fallback(&db, "bound_poll_st").await;
}

#[tokio::test]
async fn phantom_reconciliation_does_not_publish_rows_past_its_cut() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_recon_left(k int, v int)")
        .await;
    db.execute("CREATE TABLE bound_recon_right(k int, v int)")
        .await;
    db.execute("INSERT INTO bound_recon_left VALUES (1, 10), (1, 10)")
        .await;
    db.execute("INSERT INTO bound_recon_right VALUES (1, 20)")
        .await;
    let query = "SELECT l.k, l.v AS lv, r.v AS rv FROM bound_recon_left l JOIN bound_recon_right r ON l.k = r.k";
    db.create_st("bound_recon_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("INSERT INTO bound_recon_left VALUES (1, 11)")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_recon_st").await;
    db.execute("INSERT INTO bound_recon_right VALUES (1, 21)")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let fallback: bool = db.query_scalar(
        "SELECT was_full_fallback FROM pgtrickle.pgt_refresh_history WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'bound_recon_st') AND status = 'COMPLETED' ORDER BY refresh_id DESC LIMIT 1",
    ).await;
    assert!(
        fallback,
        "live reconciliation must move to a protected baseline"
    );
    db.assert_st_matches_query("bound_recon_st", query).await;
    refresh_normally(&db, "bound_recon_st").await;
    db.assert_st_matches_query("bound_recon_st", query).await;
}

/// A plain view has no CDC buffer/frontier of its own. Its physical join
/// sources must be fenced without rejecting the ordinary differential path.
#[tokio::test]
async fn phantom_reconciliation_accepts_view_over_synchronous_sources() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_view_left(k int, v int)")
        .await;
    db.execute("CREATE TABLE bound_view_right(k int, v int)")
        .await;
    db.execute("INSERT INTO bound_view_left VALUES (1, 10), (1, 10)")
        .await;
    db.execute("INSERT INTO bound_view_right VALUES (1, 20)")
        .await;
    db.execute(
        "CREATE VIEW bound_join_view AS SELECT l.k, l.v AS lv, r.v AS rv \
         FROM bound_view_left l JOIN bound_view_right r ON l.k = r.k",
    )
    .await;
    let query = "SELECT * FROM bound_join_view";
    db.create_st("bound_view_join_st", query, "1h", "DIFFERENTIAL")
        .await;
    let view_and_leaves: bool = db
        .query_scalar(
            "SELECT count(*) FILTER (WHERE d.source_type = 'VIEW') = 1 \
                 AND count(*) FILTER (WHERE d.source_type = 'TABLE' \
                     AND d.cdc_mode = 'TRIGGER') = 2 \
             FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_name = 'bound_view_join_st'",
        )
        .await;
    assert!(
        view_and_leaves,
        "fixture must register a view and both physical sources"
    );
    db.execute("INSERT INTO bound_view_left VALUES (1, 11)")
        .await;
    refresh_normally(&db, "bound_view_join_st").await;
    db.assert_st_matches_query("bound_view_join_st", query)
        .await;
    assert_no_full_fallback(&db, "bound_view_join_st").await;
}

/// A future replacement of a deferred primary key may publish I(new) before
/// D(old). The old bounded image must still be visible to a MAX rescan.
#[tokio::test]
async fn test_bound_deferred_primary_key_replacement_preserves_old_image() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute(
        "CREATE TABLE bound_deferred_src (
            id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, g int, v int
        )",
    )
    .await;
    db.execute("INSERT INTO bound_deferred_src SELECT i, 1, i FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT g, max(v) AS ex, count(*) AS n FROM bound_deferred_src GROUP BY g";
    db.create_st("bound_deferred_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("DELETE FROM bound_deferred_src WHERE id = 30")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_deferred_st").await;
    let mut writer = db.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO bound_deferred_src VALUES (29, 1, 1000)")
        .execute(&mut *writer)
        .await
        .unwrap();
    sqlx::query("DELETE FROM bound_deferred_src WHERE id = 29 AND v = 29")
        .execute(&mut *writer)
        .await
        .unwrap();
    writer.commit().await.unwrap();
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_deferred_st WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read bounded deferred-key aggregate");
    assert_eq!(bounded, (29, 29));
    refresh_normally(&db, "bound_deferred_st").await;
    db.assert_st_matches_query("bound_deferred_st", query).await;
    assert_no_full_fallback(&db, "bound_deferred_st").await;
}

/// Use the installed synchronous publisher for the racing producer. A second
/// manual refresh can wait on catalog/refresh locks held by the paused reader;
/// that tests refresh coordination rather than historical bag reconstruction.
/// Bound the SQL transaction itself so a broken interleaving never hangs CI.
async fn publish_future_bag_write(db: &E2eDb, sql: &str) -> Result<(), sqlx::Error> {
    let mut writer = db.pool.begin().await?;
    sqlx::query("SET LOCAL lock_timeout = '10s'")
        .execute(&mut *writer)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '20s'")
        .execute(&mut *writer)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut *writer)
        .await?;
    writer.commit().await
}

async fn bag_capture_cut(db: &E2eDb, upstream: &'static str) -> (String, String) {
    let upstream_id = pgt_id(db, upstream).await;
    let buffer = format!("pgtrickle_changes.changes_pgt_{upstream_id}");
    let cut: String = db
        .query_scalar(&format!("SELECT MAX(lsn)::text FROM {buffer}"))
        .await;
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE action = 'D' AND v = 30)"
        ))
        .await,
        "the synchronous publisher must capture the eligible deletion"
    );
    (buffer, cut)
}

/// At the selected downstream cut two equal maxima remain. Publishing one
/// more occurrence after the cut must not remove the earlier copies.
#[tokio::test]
async fn test_bound_duplicate_stream_table_occurrences_preserve_extrema() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE bound_bag_src(g int, v int)").await;
    db.execute("INSERT INTO bound_bag_src VALUES (1, 30), (1, 20), (1, 20), (1, 10)")
        .await;
    let up_query = "SELECT g, v FROM bound_bag_src";
    let down_query = "SELECT g, max(v) AS ex, count(*) AS n FROM bound_bag_up GROUP BY g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('bound_bag_up', '{up_query}', NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("bound_bag_down", down_query, "1h", "DIFFERENTIAL")
        .await;
    assert!(
        db.query_scalar::<bool>(
            "SELECT EXISTS (SELECT 1 FROM bound_bag_up GROUP BY __pgt_row_id HAVING count(*) > 1)"
        )
        .await,
        "fixture must have duplicate stored identities"
    );
    db.execute("DELETE FROM bound_bag_src WHERE v = 30").await;
    db.assert_st_matches_query("bound_bag_up", up_query).await;
    let (buffer, cut) = bag_capture_cut(&db, "bound_bag_up").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_bag_down").await;
    let publication = tokio::time::timeout(
        Duration::from_secs(30),
        publish_future_bag_write(&db, "INSERT INTO bound_bag_src VALUES (1, 20)"),
    )
    .await;
    if !matches!(&publication, Ok(Ok(()))) {
        release_boundary(&mut blocker, id).await;
        refresh.abort();
        panic!(
            "future duplicate insert did not commit during the bounded refresh: {publication:?}"
        );
    }
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    assert_eq!(
        db.query_scalar::<i64>(&format!(
            "SELECT count(*) FROM {buffer} WHERE action = 'I' AND v = 20 AND lsn > '{cut}'::pg_lsn"
        ))
        .await,
        1,
        "one real future insert must be present in persistent CDC"
    );
    db.assert_st_matches_query("bound_bag_up", up_query).await;
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_bag_down WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read downstream at its old cut");
    assert_eq!(bounded, (20, 3));
    refresh_normally(&db, "bound_bag_down").await;
    db.assert_st_matches_query("bound_bag_down", down_query)
        .await;
    assert_no_full_fallback(&db, "bound_bag_down").await;
}

/// Undoing multiple future deletions must restore every missing occurrence,
/// not just the first D image for the logical row identity.
#[tokio::test]
async fn test_bound_duplicate_stream_table_deletes_restore_every_occurrence() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE bound_bag_delete_src(g int, v int)")
        .await;
    db.execute(
        "INSERT INTO bound_bag_delete_src VALUES (1, 30), (1, 20), (1, 20), (1, 20), (1, 10)",
    )
    .await;
    let up_query = "SELECT g, v FROM bound_bag_delete_src";
    let down_query = "SELECT g, max(v) AS ex, count(*) AS n FROM bound_bag_delete_up GROUP BY g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('bound_bag_delete_up', '{up_query}', NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("bound_bag_delete_down", down_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("DELETE FROM bound_bag_delete_src WHERE v = 30")
        .await;
    db.assert_st_matches_query("bound_bag_delete_up", up_query)
        .await;
    let (buffer, cut) = bag_capture_cut(&db, "bound_bag_delete_up").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_bag_delete_down").await;
    let publication = tokio::time::timeout(
        Duration::from_secs(30),
        publish_future_bag_write(
            &db,
            "DELETE FROM bound_bag_delete_src WHERE ctid IN (
                SELECT ctid FROM bound_bag_delete_src WHERE v = 20 LIMIT 2
            )",
        ),
    )
    .await;
    if !matches!(&publication, Ok(Ok(()))) {
        release_boundary(&mut blocker, id).await;
        refresh.abort();
        panic!(
            "future duplicate deletes did not commit during the bounded refresh: {publication:?}"
        );
    }
    // The barrier helper inspects the materialized historical stage:
    // all three copies must be restored there even though live has one.
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    assert_eq!(
        db.query_scalar::<i64>(&format!(
            "SELECT count(*) FROM {buffer} WHERE action = 'D' AND v = 20 AND lsn > '{cut}'::pg_lsn"
        ))
        .await,
        2,
        "both future delete images must be present in persistent CDC"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM bound_bag_delete_up WHERE v = 20")
            .await,
        1
    );
    db.assert_st_matches_query("bound_bag_delete_up", up_query)
        .await;
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_bag_delete_down WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read downstream at its old cut");
    assert_eq!(bounded, (20, 4));
    refresh_normally(&db, "bound_bag_delete_down").await;
    db.assert_st_matches_query("bound_bag_delete_down", down_query)
        .await;
    assert_no_full_fallback(&db, "bound_bag_delete_down").await;
}

/// A writer on an unrelated tracked source must not freeze this stream's
/// manual cut. Keep that transaction open across the refresh.
#[tokio::test]
async fn test_manual_writer_fence_ignores_unrelated_capture_relation() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fence1486_a (id int PRIMARY KEY, v int)")
        .await;
    db.execute("CREATE TABLE fence1486_b (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO fence1486_a VALUES (1,1)").await;
    db.execute("INSERT INTO fence1486_b VALUES (1,1)").await;
    let query = "SELECT id,v FROM fence1486_a";
    db.create_st("fence1486_st_a", query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "fence1486_st_b",
        "SELECT id,v FROM fence1486_b",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['public.fence1486_st_a','public.fence1486_st_b'])",
    )
    .await;
    db.execute("UPDATE fence1486_a SET v=2 WHERE id=1").await;
    let mut writer = db.pool.begin().await.expect("unrelated writer transaction");
    sqlx::query("INSERT INTO fence1486_b VALUES (2,2)")
        .execute(&mut *writer)
        .await
        .expect("hold captured source and buffer locks");
    let has_xid: bool = sqlx::query_scalar("SELECT pg_current_xact_id_if_assigned() IS NOT NULL")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert!(has_xid);
    db.try_execute_with_config(
        &["SET pg_trickle.refresh_strategy = 'differential'"],
        "SELECT pgtrickle.refresh_stream_table('fence1486_st_a')",
    )
    .await
    .expect("unrelated writer does not block manual refresh");
    db.assert_st_matches_query("fence1486_st_a", query).await;
    let value: i32 = db
        .query_scalar("SELECT v FROM fence1486_st_a WHERE id=1")
        .await;
    assert_eq!(value, 2);
    let action: String = db
        .query_scalar(
            "SELECT h.action FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING(pgt_id)
         WHERE t.pgt_name='fence1486_st_a' AND h.initiated_by='MANUAL'
         ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .await;
    assert_eq!(action, "DIFFERENTIAL");
    writer.commit().await.unwrap();
    db.refresh_st_until_converged("fence1486_st_b").await;
    db.assert_st_matches_query("fence1486_st_b", "SELECT id,v FROM fence1486_b")
        .await;
}

/// The ratio threshold is deliberately below 100 events; it must not
/// truncate the cardinality used by a forced differential refresh.
#[tokio::test]
async fn test_issue_1486_forced_diff_counts_the_complete_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE cardinality1486_src (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO cardinality1486_src SELECT g, g FROM generate_series(1, 1000) g")
        .await;
    db.execute("ANALYZE cardinality1486_src").await;
    let query = "SELECT id, v FROM cardinality1486_src";
    db.create_st("cardinality1486_st", query, "1h", "DIFFERENTIAL")
        .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.cardinality1486_st'])")
        .await;
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET auto_threshold = 0.01
          WHERE pgt_name = 'cardinality1486_st'",
    )
    .await;
    // Use UPDATE, not the append-only fast path, to produce cost evidence.
    db.execute("UPDATE cardinality1486_src SET v = -v WHERE id <= 500")
        .await;

    let mut tx = db.pool.begin().await.expect("begin inspectable refresh");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *tx)
        .await
        .expect("force differential");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('cardinality1486_st')")
        .execute(&mut *tx)
        .await
        .expect("apply complete CDC window");

    let stage: String = sqlx::query_scalar(
        "SELECT relname::text FROM pg_catalog.pg_class
          WHERE relnamespace = pg_my_temp_schema() AND relname LIKE '__pgt_cdc_%'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("staged input relation");
    let input_rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM pg_temp.\"{stage}\""
    )))
    .fetch_one(&mut *tx)
    .await
    .expect("count actual staged input");
    let (action, recorded_input, incomplete): (String, i64, bool) = sqlx::query_as(
        "SELECT h.action::text,
                (h.refresh_reason_detail::jsonb->>'input_delta_rows')::bigint,
                (h.refresh_reason_detail::jsonb->>'input_delta_rows_may_be_incomplete')::bool
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = 'cardinality1486_st'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("inspect real refresh evidence");
    assert_eq!(action, "DIFFERENTIAL");
    assert!(input_rows >= 500, "test must exceed the 11-row ratio cap");
    assert_eq!(recorded_input, input_rows);
    assert!(!incomplete);
    tx.commit().await.expect("commit refresh");
    db.assert_st_matches_query("cardinality1486_st", query)
        .await;
}

/// Witness the actual nested MERGE plan, not just the elapsed time or final
/// result. A sparse pipeline batch must probe the indexed large target.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_issue_1486_pipeline_apply_uses_indexed_target_probes() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE plan1486_src (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO plan1486_src SELECT g, g FROM generate_series(1, 100000) g")
        .await;
    db.execute("ANALYZE plan1486_src").await;
    let query = "SELECT id, v FROM plan1486_src";
    db.create_st("plan1486_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.plan1486_st'])")
        .await;
    db.execute("ANALYZE plan1486_st").await;
    db.execute("UPDATE plan1486_src SET v = -v WHERE id <= 600")
        .await;

    let mut tx = db.pool.begin().await.expect("begin inspected refresh");
    for statement in [
        "LOAD 'auto_explain'",
        "SET LOCAL auto_explain.log_min_duration = 0",
        "SET LOCAL auto_explain.log_analyze = on",
        "SET LOCAL auto_explain.log_timing = off",
        "SET LOCAL auto_explain.log_nested_statements = on",
        "SET LOCAL auto_explain.log_format = 'text'",
        "SET LOCAL pg_trickle.refresh_strategy = 'differential'",
        "SET LOCAL pg_trickle.merge_strategy = 'merge'",
        "SET LOCAL pg_trickle.merge_join_strategy = 'auto'",
        "SET LOCAL pg_trickle.planner_aggressive = on",
        "SET LOCAL pg_trickle.analyze_before_delta = on",
        "SET LOCAL pg_trickle.pipeline_batch_size = 128",
        "SET LOCAL pg_trickle.merge_seqscan_threshold = 0.01",
        "SET LOCAL enable_nestloop = on",
        "SET LOCAL enable_seqscan = on",
    ] {
        sqlx::query(statement)
            .execute(&mut *tx)
            .await
            .expect("configure production plan witness");
    }
    sqlx::query("SELECT pgtrickle.refresh_stream_table('plan1486_st')")
        .execute(&mut *tx)
        .await
        .expect("refresh through the bounded pipeline");
    let (action, strategy): (String, String) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
          WHERE t.pgt_name = 'plan1486_st'
          ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("verify actual refresh strategy");
    assert_eq!(action, "DIFFERENTIAL");
    assert_eq!(strategy, "pipeline");
    let settings: (String, String) = sqlx::query_as(
        "SELECT current_setting('enable_nestloop'), current_setting('enable_seqscan')",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read caller planner settings");
    assert_eq!(settings, ("on".to_string(), "on".to_string()));
    tx.commit().await.expect("commit pipeline refresh");
    db.assert_st_matches_query("plan1486_st", query).await;

    let logs = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("read installed PostgreSQL container logs");
    assert!(logs.status.success(), "docker logs failed");
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    let plans: Vec<_> = logs
        .split("Query Text: ")
        .filter(|plan| {
            plan.lines().next().is_some_and(|sql| {
                sql.contains("MERGE INTO")
                    && sql.contains("plan1486_st")
                    && sql.contains("__pgt_pipeline_")
            })
        })
        .collect();
    assert!(
        plans.len() > 1,
        "expected several actual pipeline MERGE plans"
    );
    for plan in plans {
        let indexed_target = plan.lines().any(|line| {
            (line.contains("Index Scan using") || line.contains("Bitmap Heap Scan on"))
                && line.contains("plan1486_st")
        });
        let sequential_target = plan
            .lines()
            .any(|line| line.contains("Seq Scan on") && line.contains("plan1486_st"));
        assert!(
            indexed_target && !sequential_target,
            "sparse batch plan: {plan}"
        );
    }
}
