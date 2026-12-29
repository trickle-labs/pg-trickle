//! E2E tests for view inlining in stream tables.
//!
//! Validates that views referenced in defining queries are transparently
//! inlined as subqueries so CDC triggers land on base tables. Covers
//! simple views, nested views, views with filters/aggregation/joins,
//! materialized view rejection, foreign table rejection, view DDL hooks,
//! and TRUNCATE propagation through views.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

#[tokio::test]
async fn test_view_inline_using_preserves_results_privileges_and_rollback() {
    let db = E2eDb::new().await.with_extension().await;
    // Roles are cluster-wide, even when each attempt uses a fresh database.
    // A failed attempt can commit its roles before reaching the final assertion.
    let database_oid: i64 = db
        .query_scalar("SELECT oid::bigint FROM pg_database WHERE datname = current_database()")
        .await;
    let fixture = include_str!("fixtures/view_using.sql")
        .replace(
            "view_using_owner",
            &format!("view_using_owner_{database_oid}"),
        )
        .replace(
            "view_using_worker",
            &format!("view_using_worker_{database_oid}"),
        );
    sqlx::raw_sql(sqlx::AssertSqlSafe(fixture))
        .execute(&db.pool)
        .await
        .expect("nested USING regression");
}

#[tokio::test]
async fn test_view_inline_using_quoted_key_preserves_outer_join_results() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "SET pg_trickle.differential_max_change_ratio = 1",
        "CREATE TABLE vi_using_left (\"Case Key\" int PRIMARY KEY, value int)",
        "CREATE TABLE vi_using_right (\"Case Key\" int PRIMARY KEY)",
        "INSERT INTO vi_using_left VALUES (1, 10), (2, NULL)",
        "INSERT INTO vi_using_right VALUES (1), (3)",
        "CREATE VIEW vi_using_view AS SELECT * FROM vi_using_left",
    ])
    .await;
    for (name, join) in [
        ("vi_using_inner", "JOIN"),
        ("vi_using_left_st", "LEFT JOIN"),
        ("vi_using_right_st", "RIGHT JOIN"),
        ("vi_using_full", "FULL JOIN"),
    ] {
        let query = format!(
            "SELECT c.\"Case Key\" AS case_key, c.value \
             FROM vi_using_view c {join} vi_using_right s USING (\"Case Key\")"
        );
        db.create_st(name, &query, "1h", "DIFFERENTIAL").await;
        db.assert_st_matches_query(name, &query).await;
        db.execute("UPDATE vi_using_left SET value = value + 1 WHERE \"Case Key\" = 1")
            .await;
        db.refresh_st(name).await;
        db.assert_st_matches_query(name, &query).await;
    }
}

#[tokio::test]
async fn test_view_inline_chained_inner_using_proves_merged_key() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "SET pg_trickle.differential_max_change_ratio = 1",
        "CREATE TABLE vi_chain_cases (id int PRIMARY KEY, join_key int, value text)",
        "CREATE TABLE vi_chain_selected (id int PRIMARY KEY, join_key int)",
        "CREATE TABLE vi_chain_allowed (id int PRIMARY KEY, join_key int)",
        "INSERT INTO vi_chain_cases VALUES (1, 10, 'one'), (2, 20, 'two'), (3, NULL, 'null'), (4, 40, 'four')",
        "INSERT INTO vi_chain_selected VALUES (1, 10), (2, 20), (3, NULL), (4, 40)",
        "INSERT INTO vi_chain_allowed VALUES (2, 20), (3, NULL), (4, 41)",
        "CREATE VIEW vi_chain_projection AS SELECT id, join_key, value FROM vi_chain_cases",
    ])
    .await;

    // Both earlier inputs expose join_key, but their INNER USING condition proves
    // equality. The third JOIN USING must not silently become a cross join.
    let query = "SELECT a.id, a.value FROM vi_chain_projection a \
                 JOIN vi_chain_selected b USING (join_key) \
                 JOIN vi_chain_allowed c USING (join_key)";
    db.create_st("vi_chain_result", query, "1h", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("vi_chain_result", query).await;

    // Nullable keys do not match, and 40 vs. 41 is a mismatched key. A fresh
    // matching row makes id=1 visible only after the third input changes.
    db.execute("INSERT INTO vi_chain_allowed VALUES (1, 10)")
        .await;
    db.refresh_st("vi_chain_result").await;
    db.assert_st_matches_query("vi_chain_result", query).await;

    // Delete a matching row and change the surviving row's payload.
    db.execute("DELETE FROM vi_chain_selected WHERE id = 2")
        .await;
    db.execute("UPDATE vi_chain_cases SET value = 'updated' WHERE id = 1")
        .await;
    db.refresh_st("vi_chain_result").await;
    db.assert_st_matches_query("vi_chain_result", query).await;

    db.execute("DELETE FROM vi_chain_allowed WHERE id = 1")
        .await;
    db.refresh_st("vi_chain_result").await;
    db.assert_st_matches_query("vi_chain_result", query).await;
}

// ── Basic View Inlining (DIFFERENTIAL) ─────────────────────────────────

#[tokio::test]
async fn test_view_inline_diff_basic() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_base (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO vi_base VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;

    db.execute("CREATE VIEW vi_simple AS SELECT id, val FROM vi_base")
        .await;

    // Create a DIFFERENTIAL stream table referencing the view
    db.create_st(
        "vi_st_basic",
        "SELECT id, val FROM vi_simple",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Verify initial population
    let (status, mode, populated, errors) = db.pgt_status("vi_st_basic").await;
    assert_eq!(status, "ACTIVE");
    assert_eq!(mode, "DIFFERENTIAL");
    assert!(populated, "ST should be populated after create");
    assert_eq!(errors, 0);

    let count = db.count("public.vi_st_basic").await;
    assert_eq!(count, 3, "Should have 3 rows from view");

    // Keep the manual witness independent of scheduled refreshes. A completed
    // refresh can also defer a committed insert under writer holdback.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.vi_st_basic'])")
        .await;
    let baseline: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
             WHERE t.pgt_relid = 'public.vi_st_basic'::regclass",
        )
        .await;

    // INSERT into the base table (not the view) → verify CDC captures it.
    db.execute("INSERT INTO vi_base VALUES (4, 'd')").await;
    db.refresh_st_until_converged("vi_st_basic").await;

    let count_after = db.count("public.vi_st_basic").await;
    assert_eq!(
        count_after, 4,
        "Differential refresh should pick up insert on base table"
    );
    db.assert_st_matches_query("vi_st_basic", "SELECT id, val FROM vi_simple")
        .await;

    // A FULL rebuild must not make a broken view-inlining delta test pass.
    let differential_only: bool = sqlx::query_scalar(
        "SELECT COALESCE(bool_or(h.action = 'DIFFERENTIAL'
                    AND h.initiated_by = 'MANUAL' AND NOT h.was_full_fallback), false)
                AND NOT COALESCE(bool_or(h.action IN ('FULL', 'REINITIALIZE')
                    OR h.was_full_fallback), false)
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_relid = 'public.vi_st_basic'::regclass
           AND h.status = 'COMPLETED' AND h.refresh_id > $1",
    )
    .bind(baseline)
    .fetch_one(&db.pool)
    .await
    .expect("inspect completed view-inlining refresh history");
    assert!(
        differential_only,
        "view insert must converge through DIFFERENTIAL"
    );
}

#[tokio::test]
async fn test_view_inline_diff_update_delete() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_ud_base (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO vi_ud_base VALUES (1, 10), (2, 20), (3, 30)")
        .await;

    db.execute("CREATE VIEW vi_ud_view AS SELECT id, val FROM vi_ud_base")
        .await;

    db.create_st(
        "vi_st_ud",
        "SELECT id, val FROM vi_ud_view",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(db.count("public.vi_st_ud").await, 3);

    // UPDATE a row in base table
    db.execute("UPDATE vi_ud_base SET val = 99 WHERE id = 2")
        .await;
    db.refresh_st_with_retry("vi_st_ud").await;

    let updated_val: i32 = db
        .query_scalar("SELECT val FROM public.vi_st_ud WHERE id = 2")
        .await;
    assert_eq!(
        updated_val, 99,
        "Updated value should propagate through view"
    );

    // DELETE a row from base table
    db.execute("DELETE FROM vi_ud_base WHERE id = 3").await;
    db.refresh_st_with_retry("vi_st_ud").await;

    assert_eq!(db.count("public.vi_st_ud").await, 2);
    let has_3: bool = db
        .query_scalar("SELECT EXISTS(SELECT 1 FROM public.vi_st_ud WHERE id = 3)")
        .await;
    assert!(!has_3, "Deleted row should not be in ST");
}

#[tokio::test]
async fn test_view_inline_diff_with_filter() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_filt_base (id INT PRIMARY KEY, status TEXT, amount INT)")
        .await;
    db.execute(
        "INSERT INTO vi_filt_base VALUES (1, 'active', 100), (2, 'inactive', 200), \
         (3, 'active', 300), (4, 'inactive', 50)",
    )
    .await;

    db.execute(
        "CREATE VIEW vi_active AS SELECT id, amount FROM vi_filt_base WHERE status = 'active'",
    )
    .await;

    db.create_st(
        "vi_st_filt",
        "SELECT id, amount FROM vi_active",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Only 'active' rows should be included
    let count = db.count("public.vi_st_filt").await;
    assert_eq!(count, 2, "Only active rows should be in ST");

    // Insert an active row
    db.execute("INSERT INTO vi_filt_base VALUES (5, 'active', 500)")
        .await;
    db.refresh_st_until_converged("vi_st_filt").await;
    assert_eq!(
        db.count("public.vi_st_filt").await,
        3,
        "New active row should appear"
    );

    // Insert an inactive row — should NOT appear in ST
    db.execute("INSERT INTO vi_filt_base VALUES (6, 'inactive', 600)")
        .await;
    db.refresh_st_until_converged("vi_st_filt").await;
    assert_eq!(
        db.count("public.vi_st_filt").await,
        3,
        "Inactive row should not appear"
    );
}

#[tokio::test]
async fn test_view_inline_diff_with_aggregation() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_agg_base (id INT PRIMARY KEY, category TEXT, amount INT)")
        .await;
    db.execute(
        "INSERT INTO vi_agg_base VALUES (1, 'A', 10), (2, 'A', 20), \
         (3, 'B', 30), (4, 'B', 40)",
    )
    .await;

    db.execute("CREATE VIEW vi_agg_view AS SELECT id, category, amount FROM vi_agg_base")
        .await;

    db.create_st(
        "vi_st_agg",
        "SELECT category, SUM(amount) AS total FROM vi_agg_view GROUP BY category",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let count = db.count("public.vi_st_agg").await;
    assert_eq!(count, 2, "Should have 2 category groups");

    let total_a: i64 = db
        .query_scalar("SELECT total::bigint FROM public.vi_st_agg WHERE category = 'A'")
        .await;
    assert_eq!(total_a, 30);

    // Add a new row to category A
    db.execute("INSERT INTO vi_agg_base VALUES (5, 'A', 50)")
        .await;
    db.refresh_st("vi_st_agg").await;

    let total_a_after: i64 = db
        .query_scalar("SELECT total::bigint FROM public.vi_st_agg WHERE category = 'A'")
        .await;
    assert_eq!(total_a_after, 80, "Aggregate should update through view");
}

// ── View with Join ─────────────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_diff_with_join() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_join_orders (id INT PRIMARY KEY, customer_id INT, amount INT)")
        .await;
    db.execute("CREATE TABLE vi_join_customers (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("INSERT INTO vi_join_customers VALUES (1, 'Alice'), (2, 'Bob')")
        .await;
    db.execute("INSERT INTO vi_join_orders VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)")
        .await;

    db.execute(
        "CREATE VIEW vi_order_view AS \
         SELECT o.id, o.customer_id, o.amount FROM vi_join_orders o",
    )
    .await;

    // Join the view with a table
    db.create_st(
        "vi_st_join",
        "SELECT c.name, SUM(v.amount) AS total \
         FROM vi_order_view v \
         JOIN vi_join_customers c ON v.customer_id = c.id \
         GROUP BY c.name",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let count = db.count("public.vi_st_join").await;
    assert_eq!(count, 2);

    let alice_total: i64 = db
        .query_scalar("SELECT total::bigint FROM public.vi_st_join WHERE name = 'Alice'")
        .await;
    assert_eq!(alice_total, 300);

    // Insert a new order for Bob via the base table
    db.execute("INSERT INTO vi_join_orders VALUES (4, 2, 150)")
        .await;
    db.refresh_st("vi_st_join").await;

    let bob_total: i64 = db
        .query_scalar("SELECT total::bigint FROM public.vi_st_join WHERE name = 'Bob'")
        .await;
    assert_eq!(
        bob_total, 450,
        "Join+aggregation through view should update"
    );
}

#[tokio::test]
async fn test_view_inline_diff_two_views() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_two_a (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE vi_two_b (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO vi_two_a VALUES (1, 10), (2, 20)")
        .await;
    db.execute("INSERT INTO vi_two_b VALUES (1, 100), (2, 200)")
        .await;

    db.execute("CREATE VIEW vi_view_a AS SELECT id, val FROM vi_two_a")
        .await;
    db.execute("CREATE VIEW vi_view_b AS SELECT id, val FROM vi_two_b")
        .await;

    db.create_st(
        "vi_st_two",
        "SELECT a.id, a.val AS val_a, b.val AS val_b \
         FROM vi_view_a a JOIN vi_view_b b ON a.id = b.id",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let count = db.count("public.vi_st_two").await;
    assert_eq!(count, 2);

    // Insert into both base tables
    db.execute("INSERT INTO vi_two_a VALUES (3, 30)").await;
    db.execute("INSERT INTO vi_two_b VALUES (3, 300)").await;
    db.refresh_st("vi_st_two").await;

    let count_after = db.count("public.vi_st_two").await;
    assert_eq!(
        count_after, 3,
        "Both views should be inlined and CDC-tracked"
    );
}

// ── Nested Views ───────────────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_nested_view() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_nest_base (id INT PRIMARY KEY, val INT, active BOOLEAN)")
        .await;
    db.execute(
        "INSERT INTO vi_nest_base VALUES (1, 10, true), (2, 20, false), \
         (3, 30, true), (4, 40, true)",
    )
    .await;

    // v1 filters active rows
    db.execute("CREATE VIEW vi_nest_v1 AS SELECT id, val FROM vi_nest_base WHERE active")
        .await;
    // v2 wraps v1 (nested view)
    db.execute("CREATE VIEW vi_nest_v2 AS SELECT id, val FROM vi_nest_v1 WHERE val > 10")
        .await;

    db.create_st(
        "vi_st_nested",
        "SELECT id, val FROM vi_nest_v2",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Should have rows 3 (val=30, active) and 4 (val=40, active)
    let count = db.count("public.vi_st_nested").await;
    assert_eq!(count, 2, "Nested view should be fully inlined");

    // Add a row that passes both filters
    db.execute("INSERT INTO vi_nest_base VALUES (5, 50, true)")
        .await;
    db.refresh_st_until_converged("vi_st_nested").await;

    assert_eq!(
        db.count("public.vi_st_nested").await,
        3,
        "New row should appear through nested views"
    );

    // Add a row that fails the inner filter (active=false)
    db.execute("INSERT INTO vi_nest_base VALUES (6, 60, false)")
        .await;
    db.refresh_st_until_converged("vi_st_nested").await;

    assert_eq!(
        db.count("public.vi_st_nested").await,
        3,
        "Inactive row should not appear"
    );
}

// ── FULL Mode with View ────────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_full_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_full_base (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO vi_full_base VALUES (1, 'x'), (2, 'y')")
        .await;

    db.execute("CREATE VIEW vi_full_view AS SELECT id, val FROM vi_full_base")
        .await;

    db.create_st(
        "vi_st_full",
        "SELECT id, val FROM vi_full_view",
        "1m",
        "FULL",
    )
    .await;

    let (status, mode, populated, _) = db.pgt_status("vi_st_full").await;
    assert_eq!(status, "ACTIVE");
    assert_eq!(mode, "FULL");
    assert!(populated);

    let count = db.count("public.vi_st_full").await;
    assert_eq!(count, 2);

    db.execute("INSERT INTO vi_full_base VALUES (3, 'z')").await;
    db.refresh_st_until_converged("vi_st_full").await;

    assert_eq!(
        db.count("public.vi_st_full").await,
        3,
        "FULL mode with view should also work"
    );
}

// ── Rejection Tests ────────────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_matview_rejected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_mv_base (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO vi_mv_base VALUES (1, 10)").await;

    db.execute("CREATE MATERIALIZED VIEW vi_matview AS SELECT id, val FROM vi_mv_base")
        .await;

    // DIFFERENTIAL mode should reject materialized views
    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('vi_st_mv', \
             $$SELECT id, val FROM vi_matview$$, '1m', 'DIFFERENTIAL')",
        )
        .await;
    assert!(
        result.is_err(),
        "Materialized view should be rejected in DIFFERENTIAL mode"
    );

    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("aterialized view") || err_msg.contains("materialized"),
        "Error should mention materialized view: {}",
        err_msg
    );
}

#[tokio::test]
async fn test_view_inline_matview_allowed_in_full() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_mv_full_base (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO vi_mv_full_base VALUES (1, 10), (2, 20)")
        .await;

    db.execute("CREATE MATERIALIZED VIEW vi_mv_full AS SELECT id, val FROM vi_mv_full_base")
        .await;

    // FULL mode should allow materialized views (no CDC needed)
    db.create_st(
        "vi_st_mv_full",
        "SELECT id, val FROM vi_mv_full",
        "1m",
        "FULL",
    )
    .await;

    let (status, mode, populated, _) = db.pgt_status("vi_st_mv_full").await;
    assert_eq!(status, "ACTIVE");
    assert_eq!(mode, "FULL");
    assert!(populated);
    assert_eq!(db.count("public.vi_st_mv_full").await, 2);
}

// ── View DDL Hooks ─────────────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_view_replaced() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_repl_base (id INT PRIMARY KEY, val INT, extra INT)")
        .await;
    db.execute("INSERT INTO vi_repl_base VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
        .await;

    db.execute("CREATE VIEW vi_repl_view AS SELECT id, val FROM vi_repl_base")
        .await;

    db.create_st(
        "vi_st_repl",
        "SELECT id, val FROM vi_repl_view",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.vi_st_repl").await, 3);

    // Replace the view definition — add a filter
    db.execute(
        "CREATE OR REPLACE VIEW vi_repl_view AS SELECT id, val FROM vi_repl_base WHERE val > 10",
    )
    .await;

    // The DDL event trigger fires synchronously within CREATE OR REPLACE VIEW,
    // setting needs_reinit = true. However, if the background scheduler is
    // active, it may reinitialize the ST (clearing needs_reinit) before we
    // can observe the flag. Instead of racing with the scheduler, verify that
    // the event trigger was effective: either needs_reinit is still true, or
    // the scheduler already reinited (data matches the new view definition).
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_repl'",
        )
        .await;

    if needs_reinit {
        // Event trigger fired; scheduler hasn't acted yet — manually refresh.
        db.refresh_st("vi_st_repl").await;
    } else {
        // Scheduler already reinited. Wait briefly for it to finish if
        // it's still in progress, then verify the data below.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    // After reinit (manual or scheduler-driven), data must match the new view.
    db.assert_st_matches_query("vi_st_repl", "SELECT id, val FROM vi_repl_view")
        .await;
    let (query_rewritten, strategy_hash_matches, runtime_disabled): (bool, bool, bool) =
        sqlx::query_as(
            "SELECT defining_query ILIKE '%val > 10%', \
                    (window_strategy ->> 'query_hash')::bigint = defining_query_hash, \
                    NOT jsonb_path_exists(window_strategy, \
                        '$.nodes[*].functions[*] ? (@.runtime_enabled == true)') \
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_repl'",
        )
        .fetch_one(&db.pool)
        .await
        .expect("load rewritten query and window plan");
    assert!(query_rewritten);
    assert!(strategy_hash_matches);
    assert!(runtime_disabled);
}

/// A protected FULL must not commit against a rewritten view whose physical
/// source set no longer matches the registered CDC dependencies.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_view_reinitialize_rejects_changed_source_before_full_refresh() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "1000", "1000")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(90))
            .await,
        "scheduler failed to start"
    );

    db.execute_seq(&[
        "CREATE TABLE vi_reinit_source_a (id INT PRIMARY KEY, val INT NOT NULL)",
        "CREATE TABLE vi_reinit_source_b (id INT PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO vi_reinit_source_a VALUES (1, 10)",
        "INSERT INTO vi_reinit_source_b VALUES (1, 20), (2, 30)",
        "CREATE VIEW vi_reinit_view AS SELECT id, val FROM vi_reinit_source_a",
        "SELECT pgtrickle.create_stream_table(\
            name => 'vi_reinit_st', query => 'SELECT id, val FROM vi_reinit_view',\
            schedule => '1s', refresh_mode => 'DIFFERENTIAL')",
    ])
    .await;

    let original_frontier: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'vi_reinit_st'",
        )
        .await;
    db.execute(
        "CREATE OR REPLACE VIEW vi_reinit_view AS \
         SELECT id, val FROM vi_reinit_source_b",
    )
    .await;

    assert!(
        db.wait_for_condition(
            "scheduler rejects changed source before committing reinitialization",
            "SELECT EXISTS (\
                SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                WHERE s.pgt_name = 'vi_reinit_st' \
                  AND h.action = 'REINITIALIZE' AND h.status = 'FAILED' \
                  AND h.initiated_by = 'SCHEDULER' \
                  AND h.error_message LIKE \
                      '%changed its registered sources or captured columns%'\
            ) AND (SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
                   WHERE pgt_name = 'vi_reinit_st')",
            std::time::Duration::from_secs(90),
            std::time::Duration::from_millis(100),
        )
        .await,
        "changed source should fail closed and retain the reinitialize requirement"
    );

    let exact: bool = db
        .query_scalar(
            "SELECT NOT EXISTS (\
                (SELECT id, val FROM vi_reinit_st \
                 EXCEPT ALL SELECT id, val FROM vi_reinit_source_a) \
                UNION ALL \
                (SELECT id, val FROM vi_reinit_source_a \
                 EXCEPT ALL SELECT id, val FROM vi_reinit_st)\
            )",
        )
        .await;
    let (frontier, needs_reinit, defining_query_unchanged): (String, bool, bool) = sqlx::query_as(
        "SELECT frontier::text, needs_reinit, \
                defining_query LIKE '%vi_reinit_source_a%' \
                    AND defining_query NOT LIKE '%vi_reinit_source_b%' \
         FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_name = 'vi_reinit_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read stream state after rejected scheduler recovery");
    assert!(exact, "rejected recovery changed the materialized result");
    assert_eq!(
        frontier, original_frontier,
        "rejected recovery advanced frontier"
    );
    assert!(needs_reinit, "rejected recovery cleared needs_reinit");
    assert!(
        defining_query_unchanged,
        "rejected recovery changed the persisted defining query"
    );
    let latest_state: (String, bool) = sqlx::query_as(
        "SELECT h.status, h.action = 'REINITIALIZE' \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'vi_reinit_st' ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read failed protected recovery history");
    assert_eq!(latest_state, ("FAILED".to_string(), true));
}

/// Rewriting a persisted query uses its stream-owner search path for both
/// non-public relation names and unqualified SQL functions.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_view_reinitialize_uses_persisted_search_path() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "1000", "1000")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(90))
            .await,
        "scheduler failed to start"
    );

    db.execute_seq(&[
        "CREATE SCHEMA vi_reinit_data",
        "CREATE SCHEMA vi_reinit_ops",
        "CREATE FUNCTION vi_reinit_ops.decorate(v INT) RETURNS INT \
         LANGUAGE SQL IMMUTABLE AS $$ SELECT v * 2 $$",
        "CREATE TABLE vi_reinit_data.source (id INT PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO vi_reinit_data.source VALUES (1, 4)",
        "CREATE VIEW vi_reinit_data.readings AS \
         SELECT id, val FROM vi_reinit_data.source",
    ])
    .await;
    let mut definition = db.pool.begin().await.expect("begin scoped definition");
    sqlx::query("SELECT set_config('search_path', 'vi_reinit_ops, vi_reinit_data, public', true)")
        .execute(&mut *definition)
        .await
        .expect("set persisted stream search path");
    sqlx::query(
        "SELECT pgtrickle.create_stream_table(\
            name => 'public.vi_reinit_path_st', \
            query => 'SELECT id, decorate(val) AS val FROM readings', \
            schedule => '1s', refresh_mode => 'DIFFERENTIAL')",
    )
    .execute(&mut *definition)
    .await
    .expect("create stream under nondefault persisted search path");
    definition
        .commit()
        .await
        .expect("commit scoped stream definition");

    let persisted_path: String = db
        .query_scalar(
            "SELECT defining_search_path FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'vi_reinit_path_st'",
        )
        .await;
    assert!(
        persisted_path.contains("vi_reinit_ops") && persisted_path.contains("vi_reinit_data"),
        "stream did not persist its defining search path: {persisted_path}"
    );
    db.execute(
        "CREATE OR REPLACE VIEW vi_reinit_data.readings AS \
         SELECT id, val + 1 AS val FROM vi_reinit_data.source",
    )
    .await;
    assert!(
        db.wait_for_condition(
            "scheduler reinitializes under persisted search path",
            "SELECT NOT s.needs_reinit AND EXISTS (\
                SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                WHERE h.pgt_id = s.pgt_id AND h.action = 'REINITIALIZE' \
                  AND h.status = 'COMPLETED' AND h.initiated_by = 'SCHEDULER'\
            ) FROM pgtrickle.pgt_stream_tables s \
            WHERE s.pgt_name = 'vi_reinit_path_st'",
            std::time::Duration::from_secs(90),
            std::time::Duration::from_millis(100),
        )
        .await,
        "view change did not complete protected scheduler reinitialization"
    );

    let exact: bool = db
        .query_scalar(
            "SELECT NOT EXISTS (\
                (SELECT id, val FROM vi_reinit_path_st \
                 EXCEPT ALL \
                 SELECT id, vi_reinit_ops.decorate(val + 1) \
                 FROM vi_reinit_data.source) \
                UNION ALL \
                (SELECT id, vi_reinit_ops.decorate(val + 1) \
                 FROM vi_reinit_data.source \
                 EXCEPT ALL SELECT id, val FROM vi_reinit_path_st)\
            )",
        )
        .await;
    assert!(
        exact,
        "reinitialized function and view identities returned stale rows"
    );
    let latest: (String, String, String, bool, bool, bool, String) = sqlx::query_as(
        "SELECT h.action, h.status, h.merge_strategy_used, h.was_full_fallback, \
                h.plan_identity = s.defining_query_hash, \
                COALESCE(h.contract_generation = s.contract_generation, false), \
                s.requested_refresh_mode \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'vi_reinit_path_st' AND h.action = 'REINITIALIZE' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read successful reinitialization strategy");
    assert_eq!(
        latest,
        (
            "REINITIALIZE".to_string(),
            "COMPLETED".to_string(),
            "FULL".to_string(),
            false,
            true,
            true,
            "DIFFERENTIAL".to_string(),
        )
    );
}

#[tokio::test]
async fn test_view_inline_view_dropped() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_drop_base (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO vi_drop_base VALUES (1, 'a'), (2, 'b')")
        .await;

    db.execute("CREATE VIEW vi_drop_view AS SELECT id, val FROM vi_drop_base")
        .await;

    db.create_st(
        "vi_st_drop_view",
        "SELECT id, val FROM vi_drop_view",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(db.count("public.vi_st_drop_view").await, 2);

    // Drop the view — this should NOT cascade to the ST storage table,
    // but the event trigger should mark the ST as ERROR
    let result = db.try_execute("DROP VIEW vi_drop_view").await;

    if result.is_ok() {
        // Give the event trigger a moment
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let status: String = db
            .query_scalar(
                "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_drop_view'",
            )
            .await;
        assert_eq!(
            status, "ERROR",
            "ST should be in ERROR status after view drop"
        );
    }
    // If DROP fails, the extension is protecting its views — that's valid too
}

// ── TRUNCATE Through View ──────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_truncate_base() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_trunc_base (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO vi_trunc_base VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;

    db.execute("CREATE VIEW vi_trunc_view AS SELECT id, val FROM vi_trunc_base")
        .await;

    db.create_st(
        "vi_st_trunc",
        "SELECT id, val FROM vi_trunc_view",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(db.count("public.vi_st_trunc").await, 3);

    // TRUNCATE the base table — since view was inlined, the TRUNCATE
    // trigger on the base table should fire
    db.execute("TRUNCATE vi_trunc_base").await;
    // A completed refresh can defer TRUNCATE's invalidation under writer
    // holdback. Require eventual exact convergence, not just a successful call.
    db.refresh_st_until_converged("vi_st_trunc").await;

    db.assert_st_matches_query("vi_st_trunc", "SELECT id, val FROM vi_trunc_view")
        .await;
}

// ── Column Renamed View ────────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_column_renamed() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_rename_base (id INT PRIMARY KEY, value INT)")
        .await;
    db.execute("INSERT INTO vi_rename_base VALUES (1, 10), (2, 20)")
        .await;

    // View renames columns
    db.execute(
        "CREATE VIEW vi_rename_view (item_id, item_value) AS SELECT id, value FROM vi_rename_base",
    )
    .await;

    db.create_st(
        "vi_st_rename",
        "SELECT item_id, item_value FROM vi_rename_view",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let count = db.count("public.vi_st_rename").await;
    assert_eq!(count, 2);

    // Verify column names in the ST match the view's column names
    let has_item_id: bool = db
        .query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM information_schema.columns \
                WHERE table_name = 'vi_st_rename' AND column_name = 'item_id' \
            )",
        )
        .await;
    assert!(
        has_item_id,
        "ST should have column 'item_id' from view's renamed column"
    );

    // Insert and verify refresh works with renamed columns
    db.execute("INSERT INTO vi_rename_base VALUES (3, 30)")
        .await;
    db.refresh_st("vi_st_rename").await;

    let val: i32 = db
        .query_scalar("SELECT item_value FROM public.vi_st_rename WHERE item_id = 3")
        .await;
    assert_eq!(val, 30, "Renamed columns should work correctly");
}

// ── Catalog Verification ───────────────────────────────────────────────

#[tokio::test]
async fn test_view_inline_original_query_stored() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_cat_base (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO vi_cat_base VALUES (1, 'test')")
        .await;

    db.execute("CREATE VIEW vi_cat_view AS SELECT id, val FROM vi_cat_base")
        .await;

    let original_query = "SELECT id, val FROM vi_cat_view";
    db.create_st("vi_st_cat", original_query, "1m", "DIFFERENTIAL")
        .await;

    // Verify original_query is stored in catalog
    let stored_original: Option<String> = db
        .query_scalar_opt(
            "SELECT original_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_cat'",
        )
        .await;
    assert!(
        stored_original.is_some(),
        "original_query should be stored when views are inlined"
    );

    // The original query should contain the view name
    let stored = stored_original.unwrap();
    assert!(
        stored.contains("vi_cat_view"),
        "original_query should reference the view name, got: {}",
        stored
    );

    // The defining_query should NOT reference the view as a plain table
    // (the view body is inlined as a subquery, but the alias may still
    // carry the original view name — that's fine).
    let defining: String = db
        .query_scalar(
            "SELECT defining_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_cat'",
        )
        .await;

    // The defining_query should reference the base table
    assert!(
        defining.contains("vi_cat_base"),
        "defining_query should reference base table, got: {}",
        defining
    );
}

// ── View Dependency Registration ───────────────────────────────────────

#[tokio::test]
async fn test_view_inline_dependency_registered() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vi_dep_base (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO vi_dep_base VALUES (1, 10)").await;

    db.execute("CREATE VIEW vi_dep_view AS SELECT id, val FROM vi_dep_base")
        .await;

    db.create_st(
        "vi_st_dep",
        "SELECT id, val FROM vi_dep_view",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Check that view is registered as a soft dependency
    let view_dep_count: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_dependencies \
             WHERE source_type = 'VIEW' \
             AND pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_dep')",
        )
        .await;
    assert!(
        view_dep_count >= 1,
        "View should be registered as a dependency"
    );

    // Check that the base table is also registered (from the rewritten query)
    let table_dep_count: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_dependencies \
             WHERE source_type = 'TABLE' \
             AND pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_st_dep')",
        )
        .await;
    assert!(
        table_dep_count >= 1,
        "Base table should be registered as a dependency"
    );
}

#[tokio::test]
async fn test_view_inline_nested_view_dependency_registered() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE SCHEMA vi_nest_dep",
        "CREATE TABLE vi_nest_dep.base (id INT PRIMARY KEY, k INT NOT NULL, menge BIGINT NOT NULL)",
        "INSERT INTO vi_nest_dep.base VALUES (1, 0, 1000), (2, 1, 2000)",
        "CREATE VIEW vi_nest_dep.tief AS SELECT id, k, CAST(menge AS numeric) / 1000 AS menge FROM vi_nest_dep.base",
        "CREATE VIEW vi_nest_dep.innen AS SELECT id, k, menge FROM vi_nest_dep.tief",
        // Diamond through two outer views both referencing vi_nest_dep.innen
        "CREATE VIEW vi_nest_dep.aussen_a AS SELECT id, k, menge FROM vi_nest_dep.innen",
        "CREATE VIEW vi_nest_dep.aussen_b AS SELECT id, menge AS menge_b FROM vi_nest_dep.innen",
    ])
    .await;

    db.create_st(
        "vi_nest_dep.g",
        "SELECT a.k, sum(a.menge + b.menge_b) AS summe, count(*) AS n \
         FROM vi_nest_dep.aussen_a a JOIN vi_nest_dep.aussen_b b USING (id) GROUP BY a.k",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let deps: Vec<(String, String)> = sqlx::query_as(
        "SELECT d.source_relid::regclass::text, d.source_type \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_schema = 'vi_nest_dep' AND s.pgt_name = 'g' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("query pgt_dependencies");

    assert_eq!(
        deps,
        vec![
            ("vi_nest_dep.aussen_a".to_string(), "VIEW".to_string()),
            ("vi_nest_dep.aussen_b".to_string(), "VIEW".to_string()),
            ("vi_nest_dep.base".to_string(), "TABLE".to_string()),
            ("vi_nest_dep.innen".to_string(), "VIEW".to_string()),
            ("vi_nest_dep.tief".to_string(), "VIEW".to_string()),
        ],
        "All transitive nested views and base table should be registered once each"
    );
}

#[tokio::test]
async fn test_view_inline_nested_view_replaced() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE SCHEMA r",
        "CREATE TABLE r.a (id INT PRIMARY KEY, k INT NOT NULL, menge BIGINT NOT NULL)",
        "INSERT INTO r.a SELECT g, g % 10, 1000 FROM generate_series(1, 100) g",
        "CREATE VIEW r.innen AS SELECT id, k, CAST(menge AS numeric) / 1000 AS menge FROM r.a",
        "CREATE VIEW r.aussen AS SELECT id, k, menge FROM r.innen",
    ])
    .await;

    let query = "SELECT k, sum(menge) AS summe, count(*) AS n FROM r.aussen GROUP BY k";
    db.create_st("r.g", query, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("r.g", query).await;

    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['r.g'])")
        .await;

    // Differential update before replacing the inner view
    db.execute("INSERT INTO r.a VALUES (101, 0, 1000)").await;
    db.refresh_st("r.g").await;
    db.assert_st_matches_query("r.g", query).await;

    // Replace the inner view with changed logic (same columns and types)
    db.execute(
        "CREATE OR REPLACE VIEW r.innen AS \
         SELECT id, k, CAST(menge AS numeric) / 100 AS menge FROM r.a",
    )
    .await;

    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'r' AND pgt_name = 'g'",
        )
        .await;
    assert!(
        needs_reinit,
        "Replacing inner view r.innen must mark r.g with needs_reinit = true"
    );

    // Reinitialize via refresh_st and verify defining_query + stored rows match
    db.refresh_st("r.g").await;
    let needs_reinit_after: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'r' AND pgt_name = 'g'",
        )
        .await;
    assert!(!needs_reinit_after, "needs_reinit must clear after reinit");
    db.assert_st_matches_query("r.g", query).await;

    let baseline: i64 = db
        .query_scalar(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
             WHERE t.pgt_schema = 'r' AND t.pgt_name = 'g'",
        )
        .await;

    // Subsequent DML must apply differentially using the new inner view expression
    db.execute("INSERT INTO r.a VALUES (102, 0, 1000)").await;
    db.refresh_st("r.g").await;
    db.assert_st_matches_query("r.g", query).await;

    let diff_ran: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
            SELECT 1 FROM pgtrickle.pgt_refresh_history h \
            JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
            WHERE t.pgt_schema = 'r' AND t.pgt_name = 'g' \
              AND h.refresh_id > $1 AND h.status = 'COMPLETED' \
              AND h.action = 'DIFFERENTIAL' AND NOT h.was_full_fallback \
        )",
    )
    .bind(baseline)
    .fetch_one(&db.pool)
    .await
    .expect("check differential refresh after inner view reinit");
    assert!(
        diff_ran,
        "Post-reinit insert should converge via DIFFERENTIAL refresh"
    );
}

#[tokio::test]
async fn test_view_inline_nested_view_preexisting_catalog_detected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE SCHEMA pre_up",
        "CREATE TABLE pre_up.base (id INT PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO pre_up.base VALUES (1, 10), (2, 20)",
        "CREATE VIEW pre_up.inner_v AS SELECT id, val * 2 AS val FROM pre_up.base",
        "CREATE VIEW pre_up.outer_v AS SELECT id, val FROM pre_up.inner_v",
    ])
    .await;

    let query = "SELECT id, val FROM pre_up.outer_v";
    db.create_st("pre_up.st", query, "1m", "DIFFERENTIAL").await;

    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['pre_up.st'])")
        .await;

    // Simulate a pre-upgrade catalog where only the top-level view was registered
    db.execute(
        "DELETE FROM pgtrickle.pgt_dependencies \
         WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                         WHERE pgt_schema = 'pre_up' AND pgt_name = 'st') \
           AND source_relid = 'pre_up.inner_v'::regclass",
    )
    .await;

    db.execute(
        "CREATE OR REPLACE VIEW pre_up.inner_v AS \
         SELECT id, val * 3 AS val FROM pre_up.base",
    )
    .await;

    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'pre_up' AND pgt_name = 'st'",
        )
        .await;
    assert!(
        needs_reinit,
        "pg_depend/pg_rewrite transitive lookup must detect inner view change even for pre-existing catalogs"
    );

    db.refresh_st("pre_up.st").await;
    db.assert_st_matches_query("pre_up.st", query).await;

    let inner_backfilled: bool = db
        .query_scalar(
            "SELECT EXISTS ( \
                SELECT 1 FROM pgtrickle.pgt_dependencies d \
                JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                WHERE s.pgt_schema = 'pre_up' AND s.pgt_name = 'st' \
                  AND d.source_relid = 'pre_up.inner_v'::regclass \
                  AND d.source_type = 'VIEW' \
            )",
        )
        .await;
    assert!(
        inner_backfilled,
        "Reinit should backfill the missing inner view dependency"
    );
}

#[tokio::test]
async fn test_view_inline_nested_view_dropped_cascade() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE TABLE vi_drop_nest_base (id INT PRIMARY KEY, val INT)",
        "INSERT INTO vi_drop_nest_base VALUES (1, 10), (2, 20)",
        "CREATE VIEW vi_drop_nest_inner AS SELECT id, val FROM vi_drop_nest_base",
        "CREATE VIEW vi_drop_nest_outer AS SELECT id, val FROM vi_drop_nest_inner",
    ])
    .await;

    db.create_st(
        "vi_drop_nest_st",
        "SELECT id, val FROM vi_drop_nest_outer",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let res = db.try_execute("DROP VIEW vi_drop_nest_inner CASCADE").await;
    if res.is_ok() {
        let status: String = db
            .query_scalar(
                "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_drop_nest_st'",
            )
            .await;
        assert_eq!(
            status, "ERROR",
            "ST should transition to ERROR when inner view is dropped with CASCADE"
        );
    }
}

#[tokio::test]
async fn test_view_inline_outer_view_swaps_inner_view_syncs_deps() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE TABLE vi_swap_base (id INT PRIMARY KEY, val INT)",
        "INSERT INTO vi_swap_base VALUES (1, 10), (2, 20)",
        "CREATE VIEW vi_swap_in1 AS SELECT id, val FROM vi_swap_base",
        "CREATE VIEW vi_swap_in2 AS SELECT id, val * 10 AS val FROM vi_swap_base",
        "CREATE VIEW vi_swap_out AS SELECT id, val FROM vi_swap_in1",
    ])
    .await;

    let query = "SELECT id, val FROM vi_swap_out";
    db.create_st("vi_swap_st", query, "1m", "DIFFERENTIAL")
        .await;

    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.vi_swap_st'])")
        .await;

    // Replace outer view to read vi_swap_in2 instead of vi_swap_in1
    db.execute("CREATE OR REPLACE VIEW vi_swap_out AS SELECT id, val FROM vi_swap_in2")
        .await;
    db.refresh_st("vi_swap_st").await;
    db.assert_st_matches_query("vi_swap_st", query).await;

    let view_deps: Vec<String> = sqlx::query_scalar(
        "SELECT d.source_relid::regclass::text \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'vi_swap_st' AND d.source_type = 'VIEW' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("query synced view deps");
    assert_eq!(
        view_deps,
        vec!["vi_swap_in2".to_string(), "vi_swap_out".to_string()],
        "Reinit must remove stale vi_swap_in1 and register vi_swap_in2"
    );

    // Dropping the now-unused vi_swap_in1 must not affect vi_swap_st
    db.execute("DROP VIEW vi_swap_in1").await;
    let status: String = db
        .query_scalar(
            "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_swap_st'",
        )
        .await;
    assert_eq!(status, "ACTIVE");

    // Replacing vi_swap_in2 must mark vi_swap_st for reinit
    db.execute(
        "CREATE OR REPLACE VIEW vi_swap_in2 AS SELECT id, val * 20 AS val FROM vi_swap_base",
    )
    .await;
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_swap_st'",
        )
        .await;
    assert!(needs_reinit);

    db.refresh_st("vi_swap_st").await;
    db.assert_st_matches_query("vi_swap_st", query).await;
}

#[tokio::test]
async fn test_view_inline_alter_query_nested_view_registers_all_views() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE SCHEMA alt_v",
        "CREATE TABLE alt_v.base (id INT PRIMARY KEY, val INT)",
        "INSERT INTO alt_v.base VALUES (1, 5), (2, 15)",
        "CREATE VIEW alt_v.inner_v AS SELECT id, val FROM alt_v.base",
        "CREATE VIEW alt_v.outer_v AS SELECT id, val FROM alt_v.inner_v",
    ])
    .await;

    db.create_st(
        "alt_v.st",
        "SELECT id, val FROM alt_v.base",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['alt_v.st'])")
        .await;

    // Alter query using unqualified nested view on caller's search_path
    sqlx::raw_sql(
        "BEGIN; \
         SET LOCAL search_path = alt_v, public; \
         SELECT pgtrickle.alter_stream_table('alt_v.st', query => 'SELECT id, val FROM outer_v'); \
         COMMIT;",
    )
    .execute(&db.pool)
    .await
    .expect("alter_stream_table with unqualified nested view");

    let view_deps: Vec<String> = sqlx::query_scalar(
        "SELECT d.source_relid::regclass::text \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_schema = 'alt_v' AND s.pgt_name = 'st' AND d.source_type = 'VIEW' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("query altered view deps");
    assert_eq!(
        view_deps,
        vec!["alt_v.inner_v".to_string(), "alt_v.outer_v".to_string()],
        "alter_stream_table must register both outer and inner views under caller search_path"
    );

    db.execute("CREATE OR REPLACE VIEW alt_v.inner_v AS SELECT id, val + 1 AS val FROM alt_v.base")
        .await;
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'alt_v' AND pgt_name = 'st'",
        )
        .await;
    assert!(needs_reinit);

    db.refresh_st("alt_v.st").await;
    db.assert_st_matches_query("alt_v.st", "SELECT id, val FROM alt_v.outer_v")
        .await;
}

#[tokio::test]
async fn test_view_inline_sublink_nested_view_replace_rejects_uncaptured_column() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE TABLE vi_sub_base (id INT PRIMARY KEY, keep BOOLEAN NOT NULL)",
        "INSERT INTO vi_sub_base VALUES (1, true), (2, false), (3, true)",
        "CREATE VIEW vi_sub_inner AS SELECT id FROM vi_sub_base WHERE keep",
        "CREATE VIEW vi_sub_outer AS SELECT id FROM vi_sub_base WHERE id IN (SELECT id FROM vi_sub_inner)",
    ])
    .await;

    let query = "SELECT id FROM vi_sub_outer";
    db.create_st("vi_sub_st", query, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("vi_sub_st", query).await;
    let stored_query_before: String = db
        .query_scalar(
            "SELECT defining_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_sub_st'",
        )
        .await;
    let captured_columns: Vec<String> = sqlx::query_scalar(
        "SELECT d.source_relid::regclass::text || '=' || \
                COALESCE(array_to_string(d.columns_used, ','), '<all>') \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'vi_sub_st' AND d.source_type <> 'VIEW'",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read captured columns");
    // The nested SubLink leaves `keep` outside the registered capture set.
    assert_eq!(captured_columns, vec!["vi_sub_base=id"]);

    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.vi_sub_st'])")
        .await;

    let view_deps: Vec<String> = sqlx::query_scalar(
        "SELECT d.source_relid::regclass::text \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'vi_sub_st' AND d.source_type = 'VIEW' \
         ORDER BY 1",
    )
    .fetch_all(&db.pool)
    .await
    .expect("query sublink view deps");
    assert_eq!(
        view_deps,
        vec!["vi_sub_inner".to_string(), "vi_sub_outer".to_string()]
    );

    db.execute("CREATE OR REPLACE VIEW vi_sub_inner AS SELECT id FROM vi_sub_base WHERE NOT keep")
        .await;
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_sub_st'",
        )
        .await;
    assert!(needs_reinit);

    let error = sqlx::query("SELECT pgtrickle.refresh_stream_table('vi_sub_st')")
        .execute(&db.pool)
        .await
        .expect_err("reinitialize must reject the uncaptured keep column");
    assert!(
        error
            .to_string()
            .contains("changed its registered sources or captured columns"),
        "unexpected reinitialization error: {error}"
    );

    let needs_reinit_after: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_sub_st'",
        )
        .await;
    assert!(
        needs_reinit_after,
        "failed preflight must remain recoverable"
    );
    let stored_query_after: String = db
        .query_scalar(
            "SELECT defining_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vi_sub_st'",
        )
        .await;
    assert_eq!(stored_query_after, stored_query_before);
    let rows_after: Vec<i32> = sqlx::query_scalar("SELECT id FROM vi_sub_st ORDER BY id")
        .fetch_all(&db.pool)
        .await
        .expect("read stream ids after rejected reinitialization");
    assert_eq!(
        rows_after,
        vec![1, 3],
        "failed preflight must not mutate rows"
    );
}

#[tokio::test]
async fn test_view_inline_non_superuser_reinit_without_catalog_select() {
    let db = E2eDb::new().await.with_extension().await;
    let database_oid: i64 = db
        .query_scalar("SELECT oid::bigint FROM pg_database WHERE datname = current_database()")
        .await;
    let owner_role = format!("vi_reinit_owner_{database_oid}");
    let schema = format!("vi_reinit_s_{database_oid}");

    db.execute_seq(&[
        &format!("CREATE ROLE {owner_role} NOSUPERUSER NOBYPASSRLS NOLOGIN"),
        &format!("CREATE SCHEMA {schema} AUTHORIZATION {owner_role}"),
        &format!("GRANT USAGE ON SCHEMA pgtrickle TO {owner_role}"),
        &format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO {owner_role}"),
    ])
    .await;

    let has_catalog_select: bool = db
        .query_scalar(&format!(
            "SELECT has_table_privilege('{owner_role}', 'pgtrickle.pgt_stream_tables', 'SELECT')"
        ))
        .await;
    assert!(
        !has_catalog_select,
        "Non-superuser owner must not have SELECT on pgtrickle.pgt_stream_tables"
    );

    let query = format!("SELECT x.id, x.w FROM (SELECT id, w FROM {schema}.v1) x");
    let st_name = format!("{schema}.st");

    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        for stmt in [
            format!("SET ROLE {owner_role}"),
            format!("CREATE TABLE {schema}.t1 (id int PRIMARY KEY, v int NOT NULL)"),
            format!("INSERT INTO {schema}.t1 SELECT g, g FROM generate_series(1, 50) g"),
            format!("CREATE VIEW {schema}.v_inner AS SELECT id, v * 1 AS w FROM {schema}.t1"),
            format!("CREATE VIEW {schema}.v1 AS SELECT id, w FROM {schema}.v_inner"),
            format!(
                "SELECT pgtrickle.create_stream_table(name => '{st_name}', \
                 query => '{query}', schedule => '1h', refresh_mode => 'DIFFERENTIAL')"
            ),
            format!(
                "CREATE OR REPLACE VIEW {schema}.v_inner AS SELECT id, v * 2 AS w FROM {schema}.t1"
            ),
            "RESET ROLE".to_string(),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(stmt.clone()))
                .execute(&mut *conn)
                .await
                .unwrap_or_else(|e| panic!("statement failed ({stmt}): {e}"));
        }
    }

    let needs_reinit_before: bool = db
        .query_scalar(&format!(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = '{schema}' AND pgt_name = 'st'"
        ))
        .await;
    assert!(
        needs_reinit_before,
        "Replacing inner view must set needs_reinit = true"
    );

    // Reinitialize while executing refresh_stream_table as the non-superuser owner.
    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        sqlx::query(sqlx::AssertSqlSafe(format!("SET ROLE {owner_role}")))
            .execute(&mut *conn)
            .await
            .expect("SET ROLE owner");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT pgtrickle.refresh_stream_table('{st_name}')"
        )))
        .execute(&mut *conn)
        .await
        .expect("owner-invoked reinitialize refresh must succeed without catalog SELECT");
        sqlx::query("RESET ROLE")
            .execute(&mut *conn)
            .await
            .expect("RESET ROLE");
    }

    let needs_reinit_after: bool = db
        .query_scalar(&format!(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = '{schema}' AND pgt_name = 'st'"
        ))
        .await;
    assert!(
        !needs_reinit_after,
        "needs_reinit must clear after owner reinitialization"
    );
    db.assert_st_matches_query(&st_name, &query).await;

    // Also test superuser-invoked refresh_stream_table() on a non-superuser-owned
    // stream table after another view replacement (explicit #1725 reproduction case).
    {
        let mut conn = db.pool.acquire().await.expect("acquire connection");
        sqlx::query(sqlx::AssertSqlSafe(format!("SET ROLE {owner_role}")))
            .execute(&mut *conn)
            .await
            .expect("SET ROLE owner");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE OR REPLACE VIEW {schema}.v_inner AS SELECT id, v * 3 AS w FROM {schema}.t1"
        )))
        .execute(&mut *conn)
        .await
        .expect("replace inner view");
        sqlx::query("RESET ROLE")
            .execute(&mut *conn)
            .await
            .expect("RESET ROLE");
    }
    db.refresh_st(&st_name).await;
    db.assert_st_matches_query(&st_name, &query).await;

    let view_deps: Vec<String> = sqlx::query_scalar(
        "SELECT d.source_relid::regclass::text \
         FROM pgtrickle.pgt_dependencies d \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_schema = $1 AND s.pgt_name = 'st' AND d.source_type = 'VIEW' \
         ORDER BY 1",
    )
    .bind(&schema)
    .fetch_all(&db.pool)
    .await
    .expect("query view deps");
    assert_eq!(
        view_deps,
        vec![format!("{schema}.v1"), format!("{schema}.v_inner")],
        "View dependencies must remain tracked after non-superuser reinitialization"
    );

    let baseline: i64 = db
        .query_scalar(&format!(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
             WHERE t.pgt_schema = '{schema}' AND t.pgt_name = 'st'"
        ))
        .await;
    db.execute(&format!("INSERT INTO {schema}.t1 VALUES (51, 51)"))
        .await;
    db.refresh_st(&st_name).await;
    db.assert_st_matches_query(&st_name, &query).await;

    let diff_ran: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS ( \
                SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
                WHERE t.pgt_schema = '{schema}' AND t.pgt_name = 'st' \
                  AND h.refresh_id > {baseline} AND h.status = 'COMPLETED' \
                  AND h.action = 'DIFFERENTIAL' AND NOT h.was_full_fallback \
            )"
        ))
        .await;
    assert!(
        diff_ran,
        "Subsequent insert must refresh differentially after reinit"
    );

    let still_no_catalog_select: bool = db
        .query_scalar(&format!(
            "SELECT has_table_privilege('{owner_role}', 'pgtrickle.pgt_stream_tables', 'SELECT')"
        ))
        .await;
    assert!(
        !still_no_catalog_select,
        "Fix must not broaden user permissions on pgtrickle.pgt_stream_tables"
    );
}
