//! E2E tests for the append-only INSERT fast path (Phase 5, A-3a).
//!
//! Validates:
//! - Append-only declaration on CREATE STREAM TABLE
//! - Fast INSERT path bypasses MERGE for insert-only workloads
//! - CDC heuristic fallback: reverts to MERGE when DELETE/UPDATE detected
//! - ALTER STREAM TABLE to enable/disable append_only
//! - Validation: append_only rejected for FULL, IMMEDIATE, keyless sources

mod e2e;

use e2e::E2eDb;

/// Basic append-only creation and INSERT-only refresh.
#[tokio::test]
async fn test_append_only_basic_insert_path() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_src VALUES (1, 'a'), (2, 'b')")
        .await;

    // Create append-only stream table
    db.execute(
        "SELECT pgtrickle.create_stream_table('ao_basic', \
         $$SELECT id, val FROM ao_src$$, '1m', 'DIFFERENTIAL', true, \
         NULL, NULL, NULL, true)",
    )
    .await;

    // Verify catalog flag is set
    let is_ao: bool = sqlx::query_scalar(
        "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_basic'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(is_ao, "is_append_only should be true after creation");

    // Initial data should be present
    let count: i64 = db.count("public.ao_basic").await;
    assert_eq!(count, 2, "initial population should have 2 rows");

    // Insert more data and refresh — should use append-only INSERT path
    db.execute("INSERT INTO ao_src VALUES (3, 'c'), (4, 'd')")
        .await;
    db.refresh_st_until_converged("ao_basic").await;

    let count: i64 = db.count("public.ao_basic").await;
    assert_eq!(count, 4, "after append-only refresh, should have 4 rows");
}

/// Verify append-only refresh produces correct data content.
#[tokio::test]
async fn test_append_only_data_correctness() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_data_src (id INT PRIMARY KEY, amount INT NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_data_src VALUES (1, 100)").await;

    db.execute(
        "SELECT pgtrickle.create_stream_table('ao_data', \
         $$SELECT id, amount FROM ao_data_src$$, '1m', 'DIFFERENTIAL', true, \
         NULL, NULL, NULL, true)",
    )
    .await;

    // Add rows across multiple refresh cycles
    db.execute("INSERT INTO ao_data_src VALUES (2, 200), (3, 300)")
        .await;
    db.refresh_st("ao_data").await;

    db.execute("INSERT INTO ao_data_src VALUES (4, 400)").await;
    db.refresh_st("ao_data").await;

    // Verify all data present
    let sum: i64 =
        sqlx::query_scalar("SELECT COALESCE(SUM(amount), 0)::bigint FROM public.ao_data")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(sum, 1000, "sum of all amounts should be 1000");

    let count: i64 = db.count("public.ao_data").await;
    assert_eq!(count, 4, "should have 4 rows total");
}

/// CDC heuristic fallback: DELETE on source reverts append-only to MERGE.
#[tokio::test]
async fn test_append_only_fallback_on_delete() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_fallback_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_fallback_src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;

    db.execute(
        "SELECT pgtrickle.create_stream_table('ao_fallback', \
         $$SELECT id, val FROM ao_fallback_src$$, '1m', 'DIFFERENTIAL', true, \
         NULL, NULL, NULL, true)",
    )
    .await;

    // Delete a row — should trigger heuristic fallback
    db.execute("DELETE FROM ao_fallback_src WHERE id = 2").await;
    db.refresh_st("ao_fallback").await;

    // Verify the flag was reverted
    let is_ao: bool = sqlx::query_scalar(
        "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_fallback'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        !is_ao,
        "is_append_only should be reverted to false after DELETE detected"
    );

    // Verify data correctness after fallback
    let count: i64 = db.count("public.ao_fallback").await;
    assert_eq!(
        count, 2,
        "should have 2 rows after delete and MERGE fallback"
    );

    // Verify row-level correctness after MERGE fallback — deleted row must be absent
    db.assert_st_matches_query("public.ao_fallback", "SELECT id, val FROM ao_fallback_src")
        .await;
}

/// CDC heuristic fallback: UPDATE on source reverts append-only to MERGE.
#[tokio::test]
async fn test_append_only_fallback_on_update() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_upd_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_upd_src VALUES (1, 'old'), (2, 'old')")
        .await;

    db.execute(
        "SELECT pgtrickle.create_stream_table('ao_upd', \
         $$SELECT id, val FROM ao_upd_src$$, '1m', 'DIFFERENTIAL', true, \
         NULL, NULL, NULL, true)",
    )
    .await;

    // Update a row — should trigger heuristic fallback
    db.execute("UPDATE ao_upd_src SET val = 'new' WHERE id = 1")
        .await;
    db.refresh_st("ao_upd").await;

    // Verify the flag was reverted
    let is_ao: bool = sqlx::query_scalar(
        "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_upd'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        !is_ao,
        "is_append_only should be reverted to false after UPDATE detected"
    );

    // Verify data correctness
    let val: String = sqlx::query_scalar("SELECT val FROM public.ao_upd WHERE id = 1")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        val, "new",
        "updated value should be reflected after MERGE fallback"
    );

    // Verify full multiset: no stale old-value rows and correct updated-value row
    db.assert_st_matches_query("public.ao_upd", "SELECT id, val FROM ao_upd_src")
        .await;
}

/// ALTER STREAM TABLE: enable append_only on existing stream table.
#[tokio::test]
async fn test_alter_enable_append_only() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_alter_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_alter_src VALUES (1, 'x')").await;

    // Create without append_only
    db.create_st(
        "ao_alter",
        "SELECT id, val FROM ao_alter_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Enable append_only via ALTER
    db.alter_st("ao_alter", "append_only => true").await;

    let is_ao: bool = sqlx::query_scalar(
        "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_alter'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(is_ao, "append_only should be true after ALTER");

    // Refresh should work with append-only path
    db.execute("INSERT INTO ao_alter_src VALUES (2, 'y')").await;
    db.refresh_st("ao_alter").await;

    let count: i64 = db.count("public.ao_alter").await;
    assert_eq!(count, 2);

    // Verify data correctness after INSERT via append-only path
    db.assert_st_matches_query("public.ao_alter", "SELECT id, val FROM ao_alter_src")
        .await;
}

/// Validation: append_only rejected for FULL refresh mode.
#[tokio::test]
async fn test_append_only_rejected_for_full_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_full_src (id INT PRIMARY KEY)")
        .await;

    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('ao_full', \
             $$SELECT id FROM ao_full_src$$, '1m', 'FULL', true, \
             NULL, NULL, NULL, true)",
        )
        .await;
    assert!(
        result.is_err(),
        "append_only should be rejected for FULL refresh mode"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("FULL"),
        "error should mention FULL mode: {}",
        err
    );
}

/// Validation: append_only rejected for IMMEDIATE refresh mode.
#[tokio::test]
async fn test_append_only_rejected_for_immediate_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_imm_src (id INT PRIMARY KEY)")
        .await;

    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('ao_imm', \
             $$SELECT id FROM ao_imm_src$$, '1m', 'IMMEDIATE', true, \
             NULL, NULL, NULL, true)",
        )
        .await;
    assert!(
        result.is_err(),
        "append_only should be rejected for IMMEDIATE refresh mode"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("IMMEDIATE"),
        "error should mention IMMEDIATE mode: {}",
        err
    );
}

/// Validation: append_only rejected for keyless sources.
#[tokio::test]
async fn test_append_only_rejected_for_keyless_source() {
    let db = E2eDb::new().await.with_extension().await;

    // Create table without primary key
    db.execute("CREATE TABLE ao_keyless_src (id INT, val TEXT)")
        .await;

    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('ao_keyless', \
             $$SELECT id, val FROM ao_keyless_src$$, '1m', 'DIFFERENTIAL', true, \
             NULL, NULL, NULL, true)",
        )
        .await;
    assert!(
        result.is_err(),
        "append_only should be rejected for keyless sources"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("keyless"),
        "error should mention keyless: {}",
        err
    );
}

/// Validation: ALTER to append_only rejected for FULL mode stream table.
#[tokio::test]
async fn test_alter_append_only_rejected_for_full_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_alt_full_src (id INT PRIMARY KEY)")
        .await;

    db.create_st(
        "ao_alt_full",
        "SELECT id FROM ao_alt_full_src",
        "1m",
        "FULL",
    )
    .await;

    let result = db
        .try_execute("SELECT pgtrickle.alter_stream_table('ao_alt_full', append_only => true)")
        .await;
    assert!(
        result.is_err(),
        "ALTER append_only=true should be rejected for FULL mode"
    );
}

/// No-data cycle: append-only path correctly returns (0, 0) when no changes.
#[tokio::test]
async fn test_append_only_no_data_cycle() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_nodata_src (id INT PRIMARY KEY, val TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_nodata_src VALUES (1, 'a')")
        .await;

    db.execute(
        "SELECT pgtrickle.create_stream_table('ao_nodata', \
         $$SELECT id, val FROM ao_nodata_src$$, '1m', 'DIFFERENTIAL', true, \
         NULL, NULL, NULL, true)",
    )
    .await;

    // Refresh with no changes — should be no-op
    db.refresh_st("ao_nodata").await;

    let count: i64 = db.count("public.ao_nodata").await;
    assert_eq!(count, 1, "no-data cycle should not change row count");
}

/// Issue #1688: append_only => true on a plain projection of a partitioned
/// table with an unbounded (text) primary key must refresh differentially
/// without failing with "no unique or exclusion constraint matching ON CONFLICT".
#[tokio::test]
async fn test_append_only_partitioned_unbounded_pk_projection() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE usage_log (
            request_id text NOT NULL,
            event_day  date NOT NULL,
            occurred_at timestamptz NOT NULL,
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

    let flat_query =
        "SELECT request_id, meter, event_day, occurred_at, value FROM public.usage_log";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table(
            name => 'public.usage_flat',
            query => $q${flat_query}$q$,
            schedule => '1h',
            refresh_mode => 'DIFFERENTIAL',
            append_only => true
        )"
    ))
    .await;

    let (is_ao, is_keyless): (bool, bool) = sqlx::query_as(
        "SELECT is_append_only, has_keyless_source
         FROM pgtrickle.pgt_stream_tables
         WHERE pgt_name = 'usage_flat'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(is_ao, "is_append_only should be true at creation");
    assert!(
        is_keyless,
        "unbounded text PK uses probe-indexed storage (has_keyless_source = true)"
    );

    // Three rounds of 200 rows, including >128-byte request_id values so
    // row_probe_v1 hashing and exact __pgt_row_id checks are both exercised.
    for round in 0..3 {
        let start = round * 200 + 1;
        let end = (round + 1) * 200;
        let prefix = if round == 2 {
            "long-prefix-".repeat(12)
        } else {
            "r".to_string()
        };
        db.execute(&format!(
            "INSERT INTO usage_log
             SELECT '{prefix}' || g, date '2024-01-01' + (g % 7),
                    timestamptz '2024-01-01 00:00+00', 'm' || (g % 2), g
             FROM generate_series({start}, {end}) g"
        ))
        .await;

        db.refresh_st("public.usage_flat").await;

        let (action, status, strategy, fallback): (String, String, Option<String>, bool) =
            sqlx::query_as(
                "SELECT h.action, h.status, h.merge_strategy_used,
                        COALESCE(h.was_full_fallback, false)
                 FROM pgtrickle.pgt_refresh_history h
                 JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
                 WHERE s.pgt_name = 'usage_flat'
                 ORDER BY h.refresh_id DESC
                 LIMIT 1",
            )
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(status, "COMPLETED");
        assert_eq!(action, "DIFFERENTIAL");
        assert_eq!(strategy.as_deref(), Some("APPEND_ONLY"));
        assert!(!fallback);

        let expected_count = (end) as i64;
        let actual_count: i64 = db.count("public.usage_flat").await;
        assert_eq!(actual_count, expected_count);
        db.assert_st_matches_query("public.usage_flat", flat_query)
            .await;
    }

    let still_ao: bool = db
        .query_scalar(
            "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'usage_flat'",
        )
        .await;
    assert!(
        still_ao,
        "is_append_only must remain true for insert-only batches"
    );
}

/// Unbounded (text) PK on a non-partitioned table with append_only => true:
/// insert-only batches use APPEND_ONLY, and a subsequent UPDATE/DELETE reverts
/// cleanly to MERGE and converges to exact query results.
#[tokio::test]
async fn test_append_only_unbounded_pk_delete_update_fallback() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ao_text_pk_src (id text PRIMARY KEY, val text NOT NULL)")
        .await;
    db.execute("INSERT INTO ao_text_pk_src VALUES ('k1', 'v1'), ('k2', 'v2')")
        .await;

    let query = "SELECT id, val FROM public.ao_text_pk_src";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table(
            name => 'public.ao_text_pk_st',
            query => $q${query}$q$,
            schedule => '1h',
            refresh_mode => 'DIFFERENTIAL',
            append_only => true
        )"
    ))
    .await;

    db.execute("INSERT INTO ao_text_pk_src VALUES ('k3', 'v3'), ('k4', 'v4')")
        .await;
    db.refresh_st("public.ao_text_pk_st").await;
    db.assert_st_matches_query("public.ao_text_pk_st", query)
        .await;

    let is_ao_before: bool = db
        .query_scalar(
            "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_text_pk_st'",
        )
        .await;
    assert!(is_ao_before);

    // Mutate existing rows via UPDATE and DELETE -> triggers fallback to MERGE/PH-D1.
    db.execute("UPDATE ao_text_pk_src SET val = 'v1_updated' WHERE id = 'k1'")
        .await;
    db.execute("DELETE FROM ao_text_pk_src WHERE id = 'k2'")
        .await;
    db.refresh_st("public.ao_text_pk_st").await;

    let is_ao_after: bool = db
        .query_scalar(
            "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_text_pk_st'",
        )
        .await;
    assert!(
        !is_ao_after,
        "is_append_only should revert to false after UPDATE/DELETE"
    );
    db.assert_st_matches_query("public.ao_text_pk_st", query)
        .await;

    // Subsequent INSERT after fallback should continue to converge.
    db.execute("INSERT INTO ao_text_pk_src VALUES ('k5', 'v5')")
        .await;
    db.refresh_st("public.ao_text_pk_st").await;
    db.assert_st_matches_query("public.ao_text_pk_st", query)
        .await;
}

/// ALTER STREAM TABLE enabling append_only works on sources with unbounded
/// primary keys, while still rejecting genuinely keyless source tables.
#[tokio::test]
async fn test_alter_enable_append_only_unbounded_pk_and_reject_keyless() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE ao_alt_text_pk_src (
            request_id text NOT NULL,
            meter text NOT NULL,
            event_day date NOT NULL,
            value numeric NOT NULL,
            PRIMARY KEY (request_id, meter, event_day)
        )",
    )
    .await;
    let query = "SELECT request_id, meter, event_day, value FROM public.ao_alt_text_pk_src";
    db.create_st("ao_alt_text_pk_st", query, "1h", "DIFFERENTIAL")
        .await;

    db.alter_st("ao_alt_text_pk_st", "append_only => true")
        .await;
    let is_ao: bool = db
        .query_scalar(
            "SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'ao_alt_text_pk_st'",
        )
        .await;
    assert!(
        is_ao,
        "ALTER append_only => true should succeed for text PK source"
    );

    db.execute(
        "INSERT INTO ao_alt_text_pk_src VALUES
         ('req-1', 'cpu', '2025-01-01', 10),
         ('req-2', 'mem', '2025-01-02', 20)",
    )
    .await;
    db.refresh_st("ao_alt_text_pk_st").await;
    db.assert_st_matches_query("public.ao_alt_text_pk_st", query)
        .await;

    // Truly keyless source must still reject ALTER append_only => true.
    db.execute("CREATE TABLE ao_alt_keyless_src (id int, val text)")
        .await;
    db.create_st(
        "ao_alt_keyless_st",
        "SELECT id, val FROM public.ao_alt_keyless_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let err = db
        .try_execute(
            "SELECT pgtrickle.alter_stream_table('ao_alt_keyless_st', append_only => true)",
        )
        .await
        .expect_err("ALTER append_only => true must still reject truly keyless sources")
        .to_string();
    assert!(err.contains("keyless"), "unexpected error: {err}");
}
