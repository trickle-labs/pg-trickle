//! E2E tests for INTERSECT / EXCEPT FULL-refresh correctness (F19: G2.4).
//!
//! Validates set operations (INTERSECT, INTERSECT ALL, EXCEPT, EXCEPT ALL).
//! INTERSECT differential maintenance is covered for its bounded direct-scan
//! shape. Other set-operation forms remain FULL-only. The REL-101 tests verify
//! durable private multiplicity state, privacy, and cleanup.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

async fn refresh_st_with_expected_action(db: &E2eDb, name: &str, expected_action: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let mut tx = db.pool.begin().await.expect("begin differential refresh");
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *tx)
            .await
            .expect("set differential refresh strategy");
        sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
            .bind(name)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|error| panic!("differential refresh of {name} failed: {error:?}"));
        let completed: Option<(String, bool)> = sqlx::query_as(
            "SELECT action, was_full_fallback FROM pgtrickle.pgt_refresh_history \
             WHERE xmin = pg_current_xact_id()::xid \
               AND initiated_by = 'MANUAL' AND status = 'COMPLETED' \
             ORDER BY refresh_id DESC LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .expect("check differential refresh history");
        tx.commit().await.expect("commit differential refresh");
        if let Some((action, was_full_fallback)) = completed {
            assert_eq!(action, expected_action, "{name}: wrong refresh route");
            assert!(
                !was_full_fallback,
                "{name}: differential refresh fell back to FULL"
            );
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for manual refresh of {name}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

async fn refresh_st_differential(db: &E2eDb, name: &str) {
    refresh_st_with_expected_action(db, name, "DIFFERENTIAL").await;
}

// ═══════════════════════════════════════════════════════════════════════
// INTERSECT
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_full_set_operation_legacy_index_excludes_variable_width_columns() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE wide_set_left (id int PRIMARY KEY, payload text)")
        .await;
    db.execute("CREATE TABLE wide_set_right (id int PRIMARY KEY, payload text)")
        .await;
    db.execute("INSERT INTO wide_set_left VALUES (1, 'small')")
        .await;
    let query = "SELECT payload FROM wide_set_left EXCEPT SELECT payload FROM wide_set_right";
    db.create_st("wide_set_stream", query, "1h", "FULL").await;
    db.execute("DROP INDEX wide_set_stream_row_id_idx").await;
    db.execute("CREATE UNIQUE INDEX wide_set_legacy_idx ON wide_set_stream (__pgt_row_id)")
        .await;
    db.execute("UPDATE wide_set_left SET payload = (SELECT string_agg(md5(n::text), '') FROM generate_series(1, 20) n)")
        .await;
    // A busy manual refresh returns a NOTICE rather than running. Require the
    // FULL refresh to complete and the changed payload to become visible.
    db.refresh_st_until_converged("wide_set_stream").await;
    db.assert_st_matches_query("wide_set_stream", query).await;
    let safe_index: bool = db
        .query_scalar(
            "SELECT bool_or(NOT indisunique AND indnatts = indnkeyatts) \
        FROM pg_index WHERE indrelid = 'wide_set_stream'::regclass",
        )
        .await;
    assert!(
        safe_index,
        "legacy index should be replaced without wide includes"
    );
}

#[tokio::test]
async fn test_intersect_basic_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO isect_a (val) VALUES (1), (2), (3)")
        .await;
    db.execute("INSERT INTO isect_b (val) VALUES (2), (3), (4)")
        .await;

    let q = "SELECT val FROM isect_a INTERSECT SELECT val FROM isect_b";
    db.create_st("isect_st", q, "1m", "FULL").await;
    db.assert_st_matches_query("isect_st", q).await;

    // Add value to both → appears in intersection
    db.execute("INSERT INTO isect_a (val) VALUES (4)").await;
    db.refresh_st("isect_st").await;
    db.assert_st_matches_query("isect_st", q).await;

    // Remove shared value from one side
    db.execute("DELETE FROM isect_b WHERE val = 2").await;
    db.refresh_st("isect_st").await;
    db.assert_st_matches_query("isect_st", q).await;
}

#[tokio::test]
async fn test_intersect_differential_presence_transitions_and_private_counts() {
    #[cfg_attr(feature = "light-e2e", allow(unused_mut))]
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE isect_diff_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_diff_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO isect_diff_a (val) VALUES (7), (7), (8)")
        .await;
    db.execute("INSERT INTO isect_diff_b (val) VALUES (7), (9)")
        .await;

    let query = "SELECT val FROM isect_diff_a INTERSECT SELECT val FROM isect_diff_b";
    db.create_st("isect_diff_st", query, "1m", "DIFFERENTIAL")
        .await;
    let requested_mode: String = db
        .query_scalar(
            "SELECT refresh_mode::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_diff_st'",
        )
        .await;
    assert_eq!(requested_mode, "DIFFERENTIAL", "INTERSECT admission mode");
    let requested_mode: String = db
        .query_scalar(
            "SELECT requested_refresh_mode FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_diff_st'",
        )
        .await;
    assert_eq!(requested_mode, "DIFFERENTIAL", "INTERSECT requested mode");
    db.assert_st_matches_query("isect_diff_st", query).await;
    db.refresh_st_with_retry("isect_diff_st").await;
    let (frontier, source_count): (Option<String>, i64) = sqlx::query_as(
        "SELECT s.frontier::text, count(d.source_relid) \
         FROM pgtrickle.pgt_stream_tables s \
         LEFT JOIN pgtrickle.pgt_dependencies d USING (pgt_id) \
         WHERE s.pgt_name = 'isect_diff_st' GROUP BY s.frontier",
    )
    .fetch_one(&db.pool)
    .await
    .expect("INTERSECT frontier and dependencies");
    assert!(
        source_count >= 2,
        "INTERSECT source dependencies: {source_count}"
    );
    assert!(
        frontier.as_deref().is_some_and(|value| value != "{}"),
        "INTERSECT full baseline did not establish a source frontier: {frontier:?}"
    );
    let pgt_id = setop_pgt_id(&db, "isect_diff_st").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");

    // A left-side multiplicity change updates private state, but does not
    // change the visible set while both counts remain positive.
    db.execute("INSERT INTO isect_diff_a (val) VALUES (7)")
        .await;
    refresh_st_differential(&db, "isect_diff_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_diff_st", query).await;
    let count_l: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM {state_rel} WHERE val = 7"
        ))
        .await;
    let count_r: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_r FROM {state_rel} WHERE val = 7"
        ))
        .await;
    assert_eq!((count_l, count_r), (3, 1));
    let public_count: i64 = db
        .query_scalar("SELECT count(*) FROM isect_diff_st WHERE val = 7")
        .await;
    assert_eq!(public_count, 1, "INTERSECT remains a set");

    // Crossing right count to zero removes the visible row but preserves the
    // left multiplicity for a later zero-to-positive transition.
    db.execute("DELETE FROM isect_diff_b WHERE val = 7").await;
    refresh_st_differential(&db, "isect_diff_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_diff_st", query).await;
    let hidden_count_l: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM {state_rel} WHERE val = 7"
        ))
        .await;
    let hidden_count_r: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_r FROM {state_rel} WHERE val = 7"
        ))
        .await;
    assert_eq!((hidden_count_l, hidden_count_r), (3, 0));
    let public_count: i64 = db
        .query_scalar("SELECT count(*) FROM isect_diff_st WHERE val = 7")
        .await;
    assert_eq!(public_count, 0);

    db.execute("INSERT INTO isect_diff_b (val) VALUES (7)")
        .await;
    refresh_st_differential(&db, "isect_diff_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_diff_st", query).await;
    let restored_count: i64 = db
        .query_scalar("SELECT count(*) FROM isect_diff_st WHERE val = 7")
        .await;
    assert_eq!(
        restored_count, 1,
        "zero-to-positive crossing reinserts once"
    );

    db.execute("SELECT pgtrickle.alter_stream_table('isect_diff_st', refresh_mode => 'FULL')")
        .await;
    db.refresh_st_with_retry("isect_diff_st").await;
    let full_history: (String, bool) = sqlx::query_as(
        "SELECT action, was_full_fallback FROM pgtrickle.pgt_refresh_history \
         WHERE initiated_by = 'MANUAL' ORDER BY refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("FULL refresh history");
    assert_eq!(full_history, ("FULL".to_string(), false));
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_diff_st", "FULL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_diff_st", query).await;

    db.execute(
        "SELECT pgtrickle.alter_stream_table('isect_diff_st', refresh_mode => 'DIFFERENTIAL')",
    )
    .await;

    #[cfg(not(feature = "light-e2e"))]
    {
        db.pool.close().await;
        let restarted = tokio::process::Command::new("docker")
            .args(["restart", db.container_id()])
            .output()
            .await
            .expect("restart INTERSECT E2E container");
        assert!(
            restarted.status.success(),
            "INTERSECT container restart failed"
        );
        db.pool = db.reconnect_after_restart().await;
        db.assert_st_matches_query("isect_diff_st", query).await;
        let after_restart_count: i64 = db
            .query_scalar(&format!(
                "SELECT __pgt_count_l FROM {state_rel} WHERE val = 7"
            ))
            .await;
        assert_eq!(after_restart_count, 3, "restart preserves private state");
    }
    db.execute("INSERT INTO isect_diff_a (val) VALUES (7)")
        .await;
    refresh_st_differential(&db, "isect_diff_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_diff_st", query).await;
}

#[tokio::test]
async fn test_intersect_private_only_refresh_and_statement_trigger_rollback() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE priv_a (id SERIAL PRIMARY KEY, v INT)")
        .await;
    db.execute("CREATE TABLE priv_b (id SERIAL PRIMARY KEY, v INT)")
        .await;
    let query = "SELECT v FROM priv_a INTERSECT SELECT v FROM priv_b";
    db.create_st("priv_st", query, "1h", "DIFFERENTIAL").await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.priv_st'])")
        .await;
    db.refresh_st_with_retry("priv_st").await;
    let id = setop_pgt_id(&db, "priv_st").await;
    let counts =
        format!("SELECT __pgt_count_l FROM pgtrickle.\"__pgt_setop_state_{id}\" WHERE v IS NULL");
    let history = "SELECT merge_strategy_used, delta_row_count FROM pgtrickle.pgt_refresh_history \
                   WHERE pgt_id = $1 AND initiated_by = 'MANUAL' ORDER BY refresh_id DESC LIMIT 1";
    db.execute("INSERT INTO priv_a (v) VALUES (NULL), (1)")
        .await;
    refresh_st_differential(&db, "priv_st").await;
    let first: (String, i64) = sqlx::query_as(history)
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(first, ("intersect_private_only".into(), 0));
    db.assert_st_matches_query("priv_st", query).await;

    // One crossing mixed with a hidden increment, then a visible increment.
    db.execute("INSERT INTO priv_b (v) VALUES (NULL)").await;
    db.execute("INSERT INTO priv_a (v) VALUES (1)").await;
    refresh_st_differential(&db, "priv_st").await;
    db.assert_st_matches_query("priv_st", query).await;
    db.execute("INSERT INTO priv_a (v) VALUES (NULL)").await;
    refresh_st_differential(&db, "priv_st").await;
    let second: (String, i64) = sqlx::query_as(history)
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(db.query_scalar::<i64>(&counts).await, 2);

    db.execute(
        "CREATE FUNCTION reject_empty_merge() RETURNS trigger LANGUAGE plpgsql AS \
         $ BEGIN RAISE EXCEPTION 'observed empty MERGE'; END $",
    )
    .await;
    db.execute(
        "CREATE TRIGGER observe_merge AFTER INSERT ON priv_st \
         FOR EACH STATEMENT EXECUTE FUNCTION reject_empty_merge()",
    )
    .await;
    db.execute("INSERT INTO priv_a (v) VALUES (NULL)").await;
    let error = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('priv_st')")
        .await
        .expect_err("statement trigger must still fire");
    assert!(error.to_string().contains("observed empty MERGE"));
    assert_eq!(db.query_scalar::<i64>(&counts).await, 2);
    db.execute("DROP TRIGGER observe_merge ON priv_st").await;
    refresh_st_differential(&db, "priv_st").await;
    assert_eq!(db.query_scalar::<i64>(&counts).await, 3);
    db.assert_st_matches_query("priv_st", query).await;
}

#[tokio::test]
async fn test_intersect_differential_empty_invisible_rows_simultaneous_changes_and_noop() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_empty_a (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_empty_b (id INT PRIMARY KEY, val INT)")
        .await;
    let query = "SELECT val FROM isect_empty_a INTERSECT SELECT val FROM isect_empty_b";
    db.create_st("isect_empty_st", query, "1m", "DIFFERENTIAL")
        .await;
    // Keep the no-op and subsequent CDC windows under manual control.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.isect_empty_st'])")
        .await;
    db.refresh_st_with_retry("isect_empty_st").await;
    db.assert_st_matches_query("isect_empty_st", query).await;
    let pgt_id = setop_pgt_id(&db, "isect_empty_st").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");

    let state_count_before_noop: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {state_rel}"))
        .await;
    // An empty standalone CDC window is NO_DATA, not a differential sample.
    refresh_st_with_expected_action(&db, "isect_empty_st", "NO_DATA").await;
    db.assert_st_matches_query("isect_empty_st", query).await;
    let (noop_action, noop_delta): (String, i64) = sqlx::query_as(
        "SELECT action, delta_row_count FROM pgtrickle.pgt_refresh_history \
         WHERE initiated_by = 'MANUAL' ORDER BY refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("no-op differential history");
    assert_eq!(noop_action, "NO_DATA");
    assert_eq!(noop_delta, 0, "no-op refresh emits no rows");
    let state_count_after_noop: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {state_rel}"))
        .await;
    assert_eq!(state_count_after_noop, state_count_before_noop);

    db.execute("INSERT INTO isect_empty_a VALUES (1, 1), (2, 1), (3, 2)")
        .await;
    refresh_st_differential(&db, "isect_empty_st").await;
    db.assert_st_matches_query("isect_empty_st", query).await;
    let invisible_count: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM {state_rel} WHERE val = 1 AND __pgt_count_r = 0"
        ))
        .await;
    assert_eq!(
        invisible_count, 2,
        "one empty branch keeps both rows hidden"
    );

    db.execute_seq(&[
        "BEGIN",
        "DELETE FROM isect_empty_a WHERE id = 1",
        "UPDATE isect_empty_a SET val = 3 WHERE id = 3",
        "INSERT INTO isect_empty_b VALUES (10, 1), (11, 3), (12, 9)",
        "COMMIT",
    ])
    .await;
    refresh_st_differential(&db, "isect_empty_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_empty_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_empty_st", query).await;

    db.execute_seq(&[
        "BEGIN",
        "UPDATE isect_empty_a SET val = 4 WHERE id = 2",
        "INSERT INTO isect_empty_a VALUES (4, 5)",
        "DELETE FROM isect_empty_b WHERE id = 11",
        "UPDATE isect_empty_b SET val = 10 WHERE id = 12",
        "INSERT INTO isect_empty_b VALUES (13, 5)",
        "COMMIT",
    ])
    .await;
    refresh_st_differential(&db, "isect_empty_st").await;
    db.assert_st_matches_query("isect_empty_st", query).await;
    let visible: i64 = db
        .query_scalar("SELECT count(*) FROM isect_empty_st WHERE val = 5")
        .await;
    assert_eq!(
        visible, 1,
        "simultaneous changes expose the new shared row once"
    );
}

#[tokio::test]
async fn test_intersect_admission_rejects_other_forms_and_auto_selects_only_bounded_shape() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_admit_a (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_admit_b (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_admit_c (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO isect_admit_a VALUES (1, 1)").await;
    db.execute("INSERT INTO isect_admit_b VALUES (1, 1)").await;

    let explicit_all = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table(\
                 'isect_admit_all_explicit', \
                 $$SELECT val FROM isect_admit_a INTERSECT ALL SELECT val FROM isect_admit_b$$, \
                 '1m', 'DIFFERENTIAL')",
        )
        .await;
    assert!(explicit_all.is_err(), "INTERSECT ALL remains rejected");
    let explicit_except = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table(\
                 'isect_admit_except_explicit', \
                 $$SELECT val FROM isect_admit_a EXCEPT SELECT val FROM isect_admit_b$$, \
                 '1m', 'DIFFERENTIAL')",
        )
        .await;
    assert!(explicit_except.is_err(), "EXCEPT remains rejected");
    let explicit_nested = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table(\
                 'isect_admit_nested_explicit', \
                 $$SELECT val FROM isect_admit_a INTERSECT \
                   (SELECT val FROM isect_admit_b UNION SELECT val FROM isect_admit_c)$$, \
                 '1m', 'DIFFERENTIAL')",
        )
        .await;
    assert!(
        explicit_nested.is_err(),
        "nested set operations remain rejected"
    );

    let ordinary = "SELECT val FROM isect_admit_a INTERSECT SELECT val FROM isect_admit_b";
    db.create_st("isect_admit_auto", ordinary, "1m", "AUTO")
        .await;
    let (auto_requested, auto_effective): (String, String) = sqlx::query_as(
        "SELECT requested_refresh_mode, refresh_mode FROM pgtrickle.pgt_stream_tables \
         WHERE pgt_name = 'isect_admit_auto'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("AUTO INTERSECT admission metadata");
    assert_eq!(auto_requested, "AUTO");
    assert_eq!(auto_effective, "DIFFERENTIAL");
    db.assert_st_matches_query("isect_admit_auto", ordinary)
        .await;
    db.refresh_st_with_retry("isect_admit_auto").await;
    db.execute_seq(&[
        "BEGIN",
        "INSERT INTO isect_admit_a VALUES (2, 2)",
        "INSERT INTO isect_admit_b VALUES (2, 2)",
        "COMMIT",
    ])
    .await;
    refresh_st_differential(&db, "isect_admit_auto").await;
    db.assert_st_matches_query("isect_admit_auto", ordinary)
        .await;

    let all_auto = "SELECT val FROM isect_admit_a INTERSECT ALL SELECT val FROM isect_admit_b";
    db.create_st("isect_admit_all_auto", all_auto, "1m", "AUTO")
        .await;
    let all_mode: String = db
        .query_scalar(
            "SELECT refresh_mode FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_admit_all_auto'",
        )
        .await;
    assert_eq!(all_mode, "FULL", "AUTO keeps INTERSECT ALL on FULL");
    db.assert_st_matches_query("isect_admit_all_auto", all_auto)
        .await;

    let except_auto = "SELECT val FROM isect_admit_a EXCEPT SELECT val FROM isect_admit_b";
    db.create_st("isect_admit_except_auto", except_auto, "1m", "AUTO")
        .await;
    let except_mode: String = db
        .query_scalar(
            "SELECT refresh_mode FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_admit_except_auto'",
        )
        .await;
    assert_eq!(except_mode, "FULL", "AUTO keeps EXCEPT on FULL");
    db.assert_st_matches_query("isect_admit_except_auto", except_auto)
        .await;
}

#[tokio::test]
async fn test_intersect_private_state_rebound_on_alter_query() {
    let db = E2eDb::new().await.with_extension().await;
    for table in [
        "isect_alter_a",
        "isect_alter_b",
        "isect_alter_c",
        "isect_alter_d",
    ] {
        db.execute(&format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, val INT)"
        ))
        .await;
    }
    db.execute("INSERT INTO isect_alter_a VALUES (1, 1)").await;
    db.execute("INSERT INTO isect_alter_b VALUES (1, 1)").await;
    db.execute("INSERT INTO isect_alter_c VALUES (1, 2)").await;
    db.execute("INSERT INTO isect_alter_d VALUES (1, 2)").await;

    let old_query = "SELECT val FROM isect_alter_a INTERSECT SELECT val FROM isect_alter_b";
    let new_query = "SELECT val FROM isect_alter_c INTERSECT SELECT val FROM isect_alter_d";
    db.create_st("isect_alter_st", old_query, "1m", "DIFFERENTIAL")
        .await;
    db.refresh_st_with_retry("isect_alter_st").await;
    let pgt_id = setop_pgt_id(&db, "isect_alter_st").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");
    let old_state_oid: i64 = db
        .query_scalar(&format!("SELECT '{state_rel}'::regclass::oid::bigint"))
        .await;

    db.execute(&format!(
        "SELECT pgtrickle.alter_stream_table('isect_alter_st', query => $$ {new_query} $$)"
    ))
    .await;
    db.assert_st_matches_query("isect_alter_st", new_query)
        .await;
    let new_state_oid: i64 = db
        .query_scalar(&format!("SELECT '{state_rel}'::regclass::oid::bigint"))
        .await;
    assert_ne!(
        new_state_oid, old_state_oid,
        "ALTER rebuilds bound private state"
    );
    let catalogued: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_set_operation_states \
             WHERE pgt_id = {pgt_id} AND operation = 'INTERSECT' AND is_all = false"
        ))
        .await;
    assert_eq!(
        catalogued, 1,
        "ALTER leaves exactly one current state binding"
    );

    db.execute("INSERT INTO isect_alter_c VALUES (2, 3)").await;
    db.execute("INSERT INTO isect_alter_d VALUES (2, 3)").await;
    refresh_st_differential(&db, "isect_alter_st").await;
    db.assert_st_matches_query("isect_alter_st", new_query)
        .await;
}

#[tokio::test]
async fn test_intersect_differential_missing_state_falls_back_to_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_fallback_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_fallback_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO isect_fallback_a (val) VALUES (1)")
        .await;
    db.execute("INSERT INTO isect_fallback_b (val) VALUES (1)")
        .await;

    let query = "SELECT val FROM isect_fallback_a INTERSECT SELECT val FROM isect_fallback_b";
    db.create_st("isect_fallback_st", query, "1m", "DIFFERENTIAL")
        .await;
    let pgt_id = setop_pgt_id(&db, "isect_fallback_st").await;
    db.execute(&format!(
        "DELETE FROM pgtrickle.pgt_set_operation_states WHERE pgt_id = {pgt_id}"
    ))
    .await;

    db.execute("INSERT INTO isect_fallback_a (val) VALUES (2)")
        .await;
    db.execute("INSERT INTO isect_fallback_b (val) VALUES (2)")
        .await;
    db.refresh_st("isect_fallback_st").await;
    db.assert_st_matches_query("isect_fallback_st", query).await;
    let effective_mode: Option<String> = db
        .query_scalar(
            "SELECT effective_refresh_mode FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_fallback_st'",
        )
        .await;
    assert_eq!(
        effective_mode.as_deref(),
        Some("FULL"),
        "missing state forces a safe full refresh"
    );
    let rebuilt_count: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM pgtrickle.\"__pgt_setop_state_{pgt_id}\" WHERE val = 2"
        ))
        .await;
    assert_eq!(rebuilt_count, 1);
}

#[tokio::test]
async fn test_intersect_differential_stale_state_binding_falls_back_and_rebuilds() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_stale_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_stale_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO isect_stale_a (val) VALUES (1)")
        .await;
    db.execute("INSERT INTO isect_stale_b (val) VALUES (1)")
        .await;

    let query = "SELECT val FROM isect_stale_a INTERSECT SELECT val FROM isect_stale_b";
    db.create_st("isect_stale_st", query, "1m", "DIFFERENTIAL")
        .await;
    let pgt_id = setop_pgt_id(&db, "isect_stale_st").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");
    db.execute("CREATE TABLE isect_stale_decoy (value INT)")
        .await;
    let decoy_oid: i64 = db
        .query_scalar("SELECT 'isect_stale_decoy'::regclass::oid::bigint")
        .await;
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_set_operation_states SET state_relid = {decoy_oid} \
         WHERE pgt_id = {pgt_id}"
    ))
    .await;

    db.execute("INSERT INTO isect_stale_a (val) VALUES (2)")
        .await;
    db.execute("INSERT INTO isect_stale_b (val) VALUES (2)")
        .await;
    db.refresh_st("isect_stale_st").await;
    db.assert_st_matches_query("isect_stale_st", query).await;

    let (action, was_full_fallback): (String, bool) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT action, was_full_fallback FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = {pgt_id} AND initiated_by = 'MANUAL' \
             ORDER BY refresh_id DESC LIMIT 1"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read refresh route after stale state fallback");
    assert_eq!((action.as_str(), was_full_fallback), ("FULL", true));

    let (registered_oid, actual_oid): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT state.state_relid::bigint, '{state_rel}'::regclass::oid::bigint \
             FROM pgtrickle.pgt_set_operation_states state WHERE state.pgt_id = {pgt_id}"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read rebuilt state binding");
    assert_eq!(
        registered_oid, actual_oid,
        "rebuilt state binding must be current"
    );
    assert_ne!(
        registered_oid, decoy_oid,
        "a restored stale OID must not bind the decoy"
    );
    let decoy_survived: bool = db
        .query_scalar("SELECT to_regclass('isect_stale_decoy') IS NOT NULL")
        .await;
    assert!(
        decoy_survived,
        "rebuilding set-op state must preserve the unrelated table"
    );
    let (left_count, right_count): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT __pgt_count_l, __pgt_count_r FROM {state_rel} WHERE val = 2"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read rebuilt branch counts");
    assert_eq!((left_count, right_count), (1, 1));
}

#[tokio::test]
async fn test_intersect_differential_public_failure_rolls_back_private_state() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_rollback_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_rollback_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    let query = "SELECT val FROM isect_rollback_a INTERSECT SELECT val FROM isect_rollback_b";
    db.create_st("isect_rollback_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.refresh_st_with_retry("isect_rollback_st").await;
    let pgt_id = setop_pgt_id(&db, "isect_rollback_st").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");

    db.execute("ALTER TABLE isect_rollback_st ADD CONSTRAINT reject_42 CHECK (val <> 42)")
        .await;
    let frontier_before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_rollback_st'",
        )
        .await;
    db.execute("INSERT INTO isect_rollback_a (val) VALUES (42)")
        .await;
    db.execute("INSERT INTO isect_rollback_b (val) VALUES (42)")
        .await;
    let failed = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('isect_rollback_st')")
        .await;
    assert!(
        failed.is_err(),
        "the public MERGE must hit the test constraint"
    );

    let frontier_after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'isect_rollback_st'",
        )
        .await;
    assert_eq!(
        frontier_after, frontier_before,
        "failed public MERGE must not publish the refresh frontier"
    );

    let private_count: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {state_rel} WHERE val = 42"))
        .await;
    assert_eq!(private_count, 0, "private state update must roll back");
    let public_count: i64 = db
        .query_scalar("SELECT count(*) FROM isect_rollback_st WHERE val = 42")
        .await;
    assert_eq!(public_count, 0, "public result remains unchanged");

    db.execute("ALTER TABLE isect_rollback_st DROP CONSTRAINT reject_42")
        .await;
    refresh_st_differential(&db, "isect_rollback_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_rollback_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_rollback_st", query).await;
    let private_count: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM {state_rel} WHERE val = 42"
        ))
        .await;
    assert_eq!(private_count, 1, "retry applies the pending private delta");
}

#[tokio::test]
async fn test_intersect_differential_multicolumn_null_keys() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_null_a (id SERIAL PRIMARY KEY, x INT, y TEXT)")
        .await;
    db.execute("CREATE TABLE isect_null_b (id SERIAL PRIMARY KEY, x INT, y TEXT)")
        .await;
    db.execute("INSERT INTO isect_null_a (x, y) VALUES (1, NULL), (1, NULL), (2, 'b')")
        .await;
    db.execute("INSERT INTO isect_null_b (x, y) VALUES (1, NULL), (2, 'z')")
        .await;

    let query = "SELECT x, y FROM isect_null_a INTERSECT SELECT x, y FROM isect_null_b";
    db.create_st("isect_null_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.refresh_st_with_retry("isect_null_st").await;
    db.assert_st_matches_query("isect_null_st", query).await;
    let pgt_id = setop_pgt_id(&db, "isect_null_st").await;

    db.execute("DELETE FROM isect_null_b WHERE x = 1").await;
    refresh_st_differential(&db, "isect_null_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_null_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_null_st", query).await;
    let hidden_count: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.\"__pgt_setop_state_{pgt_id}\" \
             WHERE x = 1 AND y IS NULL AND __pgt_count_l = 2 AND __pgt_count_r = 0",
        ))
        .await;
    assert_eq!(hidden_count, 1, "NULL tuple remains in private state");

    db.execute("INSERT INTO isect_null_b (x, y) VALUES (1, NULL)")
        .await;
    refresh_st_differential(&db, "isect_null_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_null_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_null_st", query).await;
    let visible_count: i64 = db
        .query_scalar("SELECT count(*) FROM isect_null_st WHERE x = 1 AND y IS NULL")
        .await;
    assert_eq!(visible_count, 1, "NULL tuple is reinserted once");
}

#[tokio::test]
async fn test_intersect_all_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_all_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE isect_all_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO isect_all_a (val) VALUES (1), (1), (2), (3)")
        .await;
    db.execute("INSERT INTO isect_all_b (val) VALUES (1), (2), (2), (3)")
        .await;

    let q = "SELECT val FROM isect_all_a INTERSECT ALL SELECT val FROM isect_all_b";
    db.create_st("isect_all_st", q, "1m", "FULL").await;
    db.assert_st_matches_query("isect_all_st", q).await;

    // Add duplicate in A
    db.execute("INSERT INTO isect_all_a (val) VALUES (2)").await;
    db.refresh_st("isect_all_st").await;
    db.assert_st_matches_query("isect_all_st", q).await;

    // Remove from B
    db.execute("DELETE FROM isect_all_b WHERE val = 1").await;
    db.refresh_st("isect_all_st").await;
    db.assert_st_matches_query("isect_all_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// EXCEPT
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_except_basic_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE exc_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE exc_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO exc_a (val) VALUES (1), (2), (3)")
        .await;
    db.execute("INSERT INTO exc_b (val) VALUES (2), (4)").await;

    let q = "SELECT val FROM exc_a EXCEPT SELECT val FROM exc_b";
    db.create_st("exc_st", q, "1m", "FULL").await;
    db.assert_st_matches_query("exc_st", q).await;

    // Add to B a value that exists in A → shrinks result
    db.execute("INSERT INTO exc_b (val) VALUES (1)").await;
    db.refresh_st("exc_st").await;
    db.assert_st_matches_query("exc_st", q).await;

    // Add to A a new value
    db.execute("INSERT INTO exc_a (val) VALUES (5)").await;
    db.refresh_st("exc_st").await;
    db.assert_st_matches_query("exc_st", q).await;

    // Remove from B → re-exposes value in A
    db.execute("DELETE FROM exc_b WHERE val = 2").await;
    db.refresh_st("exc_st").await;
    db.assert_st_matches_query("exc_st", q).await;
}

#[tokio::test]
async fn test_except_all_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE exc_all_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE exc_all_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO exc_all_a (val) VALUES (1), (1), (1), (2)")
        .await;
    db.execute("INSERT INTO exc_all_b (val) VALUES (1), (2)")
        .await;

    let q = "SELECT val FROM exc_all_a EXCEPT ALL SELECT val FROM exc_all_b";
    db.create_st("exc_all_st", q, "1m", "FULL").await;
    db.assert_st_matches_query("exc_all_st", q).await;

    // Remove duplicate from A
    db.execute("DELETE FROM exc_all_a WHERE id = (SELECT MIN(id) FROM exc_all_a WHERE val = 1)")
        .await;
    db.refresh_st("exc_all_st").await;
    db.assert_st_matches_query("exc_all_st", q).await;

    // Add to B → more subtractions
    db.execute("INSERT INTO exc_all_b (val) VALUES (1)").await;
    db.refresh_st("exc_all_st").await;
    db.assert_st_matches_query("exc_all_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// Multi-way chain (A UNION ALL B EXCEPT C)
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_set_ops_chain_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE so_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE so_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE so_c (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO so_a (val) VALUES (1), (2)").await;
    db.execute("INSERT INTO so_b (val) VALUES (3), (4)").await;
    db.execute("INSERT INTO so_c (val) VALUES (2), (3)").await;

    let q = "(SELECT val FROM so_a UNION ALL SELECT val FROM so_b) \
             EXCEPT SELECT val FROM so_c";
    db.create_st("so_chain_st", q, "1m", "FULL").await;
    db.assert_st_matches_query("so_chain_st", q).await;

    db.execute("INSERT INTO so_c (val) VALUES (1)").await;
    db.refresh_st("so_chain_st").await;
    db.assert_st_matches_query("so_chain_st", q).await;

    db.execute("DELETE FROM so_b WHERE val = 4").await;
    db.refresh_st("so_chain_st").await;
    db.assert_st_matches_query("so_chain_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// Multi-column set operations
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_intersect_multi_column_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE isect_mc_a (id SERIAL PRIMARY KEY, x INT, y TEXT)")
        .await;
    db.execute("CREATE TABLE isect_mc_b (id SERIAL PRIMARY KEY, x INT, y TEXT)")
        .await;
    db.execute("INSERT INTO isect_mc_a (x, y) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;
    db.execute("INSERT INTO isect_mc_b (x, y) VALUES (1, 'a'), (2, 'z'), (4, 'd')")
        .await;

    let q = "SELECT x, y FROM isect_mc_a INTERSECT SELECT x, y FROM isect_mc_b";
    db.create_st("isect_mc_st", q, "1m", "FULL").await;
    db.assert_st_matches_query("isect_mc_st", q).await;

    // A background refresh can hold the lock and make a manual refresh return
    // a NOTICE without doing work. Require a completed manual refresh before
    // checking the exact set-operation result after each source change.
    // Make (2,'b') match by updating B
    db.execute("UPDATE isect_mc_b SET y = 'b' WHERE x = 2")
        .await;
    db.refresh_st_with_retry("isect_mc_st").await;
    db.assert_st_matches_query("isect_mc_st", q).await;

    // Remove matching row from A
    db.execute("DELETE FROM isect_mc_a WHERE x = 1").await;
    db.refresh_st_with_retry("isect_mc_st").await;
    db.assert_st_matches_query("isect_mc_st", q).await;
}

#[tokio::test]
async fn test_set_operation_with_nulls() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE set_null_a (id INT, val TEXT)")
        .await;
    db.execute("CREATE TABLE set_null_b (id INT, val TEXT)")
        .await;

    db.execute("INSERT INTO set_null_a VALUES (1, NULL), (NULL, 'A')")
        .await;
    db.execute("INSERT INTO set_null_b VALUES (1, NULL), (NULL, 'B')")
        .await;

    let q = "SELECT id, val FROM set_null_a UNION ALL SELECT id, val FROM set_null_b";

    db.create_st("set_null_st", q, "1m", "DIFFERENTIAL").await;

    db.assert_st_matches_query("set_null_st", q).await;

    db.execute("INSERT INTO set_null_a VALUES (NULL, NULL)")
        .await;
    db.refresh_st("set_null_st").await;

    db.assert_st_matches_query("set_null_st", q).await;
}

#[tokio::test]
async fn test_union_all_differential_uses_first_branch_column_names() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE union_alias_src (a INT PRIMARY KEY, b TEXT)")
        .await;
    db.execute("INSERT INTO union_alias_src VALUES (1, 'one'), (2, 'two')")
        .await;

    let query = "SELECT a, b || 'x' AS c FROM union_alias_src \
                 UNION ALL SELECT a, b || 'y' FROM union_alias_src \
                 UNION ALL SELECT a, b || 'z' AS another_name FROM union_alias_src";
    db.create_st("union_alias_st", query, "1m", "DIFFERENTIAL")
        .await;
    let output_name: String = db
        .query_scalar(
            "SELECT column_name::text FROM information_schema.columns \
             WHERE table_name = 'union_alias_st' AND column_name::text !~ '^__pgt_' \
             ORDER BY ordinal_position OFFSET 1 LIMIT 1",
        )
        .await;
    assert_eq!(
        output_name, "c",
        "UNION output names come from its first branch"
    );
    db.assert_st_matches_query("union_alias_st", query).await;

    db.execute("INSERT INTO union_alias_src VALUES (3, 'three')")
        .await;
    refresh_st_differential(&db, "union_alias_st").await;
    db.assert_st_matches_query("union_alias_st", query).await;
}

#[tokio::test]
async fn test_union_all_differential_duplicate_columns_by_position() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE union_dup_src (a INT PRIMARY KEY, b TEXT, d TEXT)")
        .await;
    db.execute(
        "INSERT INTO union_dup_src VALUES (1, 'one', 'd1'), (2, 'two', 'd2'), (3, NULL, 'd3')",
    )
    .await;

    // 1. Exact #1613 repro: bare column repeated in later branch + 3rd branch + qualified column refs.
    let q_bare = "SELECT d.a, d.b, d.b AS c FROM union_dup_src d \
                  UNION ALL SELECT d.a, d.b, d.b FROM union_dup_src d \
                  UNION ALL SELECT a, b, b FROM union_dup_src";
    db.create_st("union_dup_bare_st", q_bare, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("union_dup_bare_st", q_bare)
        .await;

    // 2. Different columns with identical explicit aliases in a later branch:
    // ensures positional binding preserves both distinct values rather than reading the first twice.
    let q_aliased = "SELECT a, b, d AS c FROM union_dup_src \
                     UNION ALL SELECT a, b AS x, d AS x FROM union_dup_src \
                     UNION ALL SELECT a, d AS x, b AS x FROM union_dup_src";
    db.create_st("union_dup_alias_st", q_aliased, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("union_dup_alias_st", q_aliased)
        .await;

    // 3. Nested CTE / subquery (with and without column aliases) / UNION (dedup).
    let q_nested = "WITH sub AS (SELECT a, b, b FROM union_dup_src) \
                    SELECT a, b, b AS c FROM union_dup_src \
                    UNION ALL SELECT x, y, z FROM sub AS s(x, y, z) \
                    UNION ALL SELECT x, y, z FROM (SELECT a, b, b FROM union_dup_src) AS r(x, y, z) \
                    UNION ALL SELECT * FROM (SELECT a, b, b FROM union_dup_src) q WHERE a > 0";
    db.create_st("union_dup_nested_st", q_nested, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("union_dup_nested_st", q_nested)
        .await;

    let q_union_dedup = "SELECT a, b, b AS c FROM union_dup_src \
                         UNION SELECT a, b, b FROM union_dup_src";
    db.create_st("union_dedup_dup_st", q_union_dedup, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("union_dedup_dup_st", q_union_dedup)
        .await;

    // 4. IMMEDIATE mode uses the same DVM pipeline via transition tables.
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('union_dup_imm_st', $${q_bare}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.assert_st_matches_query("union_dup_imm_st", q_bare).await;

    // Exercise INSERT, UPDATE (including NULL <-> non-NULL), and DELETE in DIFFERENTIAL & IMMEDIATE modes.
    db.execute("INSERT INTO union_dup_src VALUES (4, 'four', 'd4')")
        .await;
    db.execute("UPDATE union_dup_src SET b = 'two_v2', d = 'd2_v2' WHERE a = 2")
        .await;
    db.execute("UPDATE union_dup_src SET b = 'three_v2' WHERE a = 3")
        .await;
    db.execute("DELETE FROM union_dup_src WHERE a = 1").await;

    db.assert_st_matches_query("union_dup_imm_st", q_bare).await;

    for (st_name, query) in [
        ("union_dup_bare_st", q_bare),
        ("union_dup_alias_st", q_aliased),
        ("union_dup_nested_st", q_nested),
        ("union_dedup_dup_st", q_union_dedup),
    ] {
        refresh_st_differential(&db, st_name).await;
        e2e::oracle::assert_effective_refresh_mode(&db, st_name, "DIFFERENTIAL")
            .await
            .unwrap();
        db.assert_st_matches_query(st_name, query).await;
    }

    // 5. Composite PK where a repeated bare column (`b`) is part of the PRIMARY KEY.
    db.execute("CREATE TABLE union_dup_comp_src (a INT, b TEXT, PRIMARY KEY (a, b))")
        .await;
    db.execute("INSERT INTO union_dup_comp_src VALUES (1, 'x'), (2, 'y')")
        .await;
    let q_comp = "SELECT a, b, b AS c FROM union_dup_comp_src \
                  UNION ALL SELECT a, b, b FROM union_dup_comp_src";
    db.create_st("union_dup_comp_st", q_comp, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("union_dup_comp_st", q_comp)
        .await;

    db.execute("INSERT INTO union_dup_comp_src VALUES (3, 'z')")
        .await;
    db.execute("UPDATE union_dup_comp_src SET b = 'y2' WHERE a = 2")
        .await;
    db.execute("DELETE FROM union_dup_comp_src WHERE a = 1")
        .await;
    refresh_st_differential(&db, "union_dup_comp_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "union_dup_comp_st", "DIFFERENTIAL")
        .await
        .unwrap();
    db.assert_st_matches_query("union_dup_comp_st", q_comp)
        .await;
}

#[tokio::test]
async fn test_intersect_and_except_duplicate_right_branch_columns_auto_mode() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE setop_dup_a (a INT PRIMARY KEY, b TEXT, d TEXT)")
        .await;
    db.execute("CREATE TABLE setop_dup_b (a INT PRIMARY KEY, b TEXT, d TEXT)")
        .await;
    db.execute("INSERT INTO setop_dup_a VALUES (1, 'same', 'same'), (2, 'left_b', 'left_d'), (3, NULL, NULL)")
        .await;
    db.execute("INSERT INTO setop_dup_b VALUES (1, 'same', 'other'), (2, 'left_b', 'left_d'), (3, NULL, 'nonnull')")
        .await;

    let q_isect = "SELECT a, b, b AS c FROM setop_dup_a INTERSECT SELECT a, b, b FROM setop_dup_b";
    let q_except =
        "SELECT a, b, d AS c FROM setop_dup_a EXCEPT SELECT a, b AS x, d AS x FROM setop_dup_b";
    db.create_st("isect_dup_auto_st", q_isect, "1m", "AUTO")
        .await;
    db.create_st("except_dup_auto_st", q_except, "1m", "AUTO")
        .await;
    db.assert_st_matches_query("isect_dup_auto_st", q_isect)
        .await;
    db.assert_st_matches_query("except_dup_auto_st", q_except)
        .await;

    db.execute("INSERT INTO setop_dup_b VALUES (4, 'four', 'four')")
        .await;
    db.execute("INSERT INTO setop_dup_a VALUES (4, 'four', 'four')")
        .await;
    db.execute("UPDATE setop_dup_b SET d = NULL WHERE a = 3")
        .await;
    db.execute("DELETE FROM setop_dup_b WHERE a = 2").await;

    db.refresh_st("isect_dup_auto_st").await;
    db.refresh_st("except_dup_auto_st").await;
    e2e::oracle::assert_effective_refresh_mode(&db, "isect_dup_auto_st", "FULL")
        .await
        .unwrap();
    e2e::oracle::assert_effective_refresh_mode(&db, "except_dup_auto_st", "FULL")
        .await
        .unwrap();
    db.assert_st_matches_query("isect_dup_auto_st", q_isect)
        .await;
    db.assert_st_matches_query("except_dup_auto_st", q_except)
        .await;
}

#[tokio::test]
async fn test_union_all_pk_hidden_behind_duplicate_alias_and_commented_with() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE pk_dup_t (a INT PRIMARY KEY, b INT NOT NULL)")
        .await;
    db.execute("INSERT INTO pk_dup_t VALUES (1, 100), (2, 100)")
        .await;

    // 1. Primary key (`a`) hidden behind the second occurrence of duplicate alias `x`.
    let q_pk_hidden = "SELECT b AS payload, a AS id FROM pk_dup_t \
                       UNION ALL \
                       SELECT b AS x, a AS x FROM pk_dup_t";
    db.create_st("pk_dup_full_st", q_pk_hidden, "1m", "FULL")
        .await;
    db.create_st("pk_dup_diff_st", q_pk_hidden, "1m", "DIFFERENTIAL")
        .await;

    db.assert_st_matches_query("pk_dup_full_st", q_pk_hidden)
        .await;
    db.assert_st_matches_query("pk_dup_diff_st", q_pk_hidden)
        .await;

    // 1b. Nested positional passthrough subquery branch (`SELECT * FROM (SELECT b AS x, a AS x FROM pk_dup_t) AS s`).
    let q_pk_nested = "SELECT b AS payload, a AS id FROM pk_dup_t \
                       UNION ALL \
                       SELECT * FROM ( \
                           SELECT b AS x, a AS x FROM pk_dup_t \
                       ) AS s";
    db.create_st("pk_nested_full_st", q_pk_nested, "1m", "FULL")
        .await;
    db.create_st("pk_nested_diff_st", q_pk_nested, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("pk_nested_full_st", q_pk_nested)
        .await;
    db.assert_st_matches_query("pk_nested_diff_st", q_pk_nested)
        .await;

    async fn assert_full_diff_row_ids_match(db: &E2eDb, full_st: &str, diff_st: &str) {
        let mismatch: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                    (SELECT __pgt_row_id, payload, id FROM {full_st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, payload, id FROM {diff_st})
                    UNION ALL
                    (SELECT __pgt_row_id, payload, id FROM {diff_st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, payload, id FROM {full_st})
                ) diff"
            ))
            .await;
        assert_eq!(
            mismatch, 0,
            "FULL ({full_st}) and DIFFERENTIAL ({diff_st}) must compute identical __pgt_row_id values"
        );
        let total: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM {diff_st}"))
            .await;
        let unique_ids: i64 = db
            .query_scalar(&format!(
                "SELECT count(DISTINCT __pgt_row_id) FROM {diff_st}"
            ))
            .await;
        assert_eq!(
            unique_ids, total,
            "every row in {diff_st} must have a distinct __pgt_row_id even when payload values collide"
        );
    }
    assert_full_diff_row_ids_match(&db, "pk_dup_full_st", "pk_dup_diff_st").await;
    assert_full_diff_row_ids_match(&db, "pk_nested_full_st", "pk_nested_diff_st").await;

    // 2. Leading WITH clause containing block comments between CTE alias list and AS,
    // plus nested block comments, line comments, dollar-quotes, and E-strings.
    let q_with_comments = "WITH c(a, b) /* outer /* inner ) AS ( */ comment */ AS (
            -- line comment with ) AS (
            SELECT a, b FROM pk_dup_t WHERE $q$) AS ($q$ <> E'ok\\\\)'
        )
        SELECT a, b, b AS c FROM c
        UNION ALL
        SELECT a, b, b FROM c";
    db.create_st(
        "with_comment_diff_st",
        q_with_comments,
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.assert_st_matches_query("with_comment_diff_st", q_with_comments)
        .await;

    // Mutate base table across INSERT, UPDATE, and DELETE.
    db.execute("INSERT INTO pk_dup_t VALUES (3, 100)").await;
    db.execute("UPDATE pk_dup_t SET b = 200 WHERE a = 1").await;
    db.execute("DELETE FROM pk_dup_t WHERE a = 2").await;

    db.refresh_st("pk_dup_full_st").await;
    refresh_st_differential(&db, "pk_dup_diff_st").await;
    db.refresh_st("pk_nested_full_st").await;
    refresh_st_differential(&db, "pk_nested_diff_st").await;
    refresh_st_differential(&db, "with_comment_diff_st").await;

    e2e::oracle::assert_effective_refresh_mode(&db, "pk_dup_full_st", "FULL")
        .await
        .unwrap();
    e2e::oracle::assert_effective_refresh_mode(&db, "pk_dup_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();
    e2e::oracle::assert_effective_refresh_mode(&db, "pk_nested_full_st", "FULL")
        .await
        .unwrap();
    e2e::oracle::assert_effective_refresh_mode(&db, "pk_nested_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();
    e2e::oracle::assert_effective_refresh_mode(&db, "with_comment_diff_st", "DIFFERENTIAL")
        .await
        .unwrap();

    db.assert_st_matches_query("pk_dup_full_st", q_pk_hidden)
        .await;
    db.assert_st_matches_query("pk_dup_diff_st", q_pk_hidden)
        .await;
    db.assert_st_matches_query("pk_nested_full_st", q_pk_nested)
        .await;
    db.assert_st_matches_query("pk_nested_diff_st", q_pk_nested)
        .await;
    db.assert_st_matches_query("with_comment_diff_st", q_with_comments)
        .await;
    assert_full_diff_row_ids_match(&db, "pk_dup_full_st", "pk_dup_diff_st").await;
    assert_full_diff_row_ids_match(&db, "pk_nested_full_st", "pk_nested_diff_st").await;
}

// ═══════════════════════════════════════════════════════════════════════
// REL-101-1 / REL-101-3: durable, private per-branch multiplicity state
//
// A FULL refresh of a set-operation stream table always builds a private,
// extension-owned state relation holding the exact left/right branch
// multiplicities keyed by semantic row identity. The state must never leak
// counters or invisible rows into the user-visible stream table, and must be
// cleaned up on drop.
// ═══════════════════════════════════════════════════════════════════════

async fn setop_pgt_id(db: &E2eDb, name: &str) -> i64 {
    db.query_scalar::<i64>(&format!(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = '{name}'"
    ))
    .await
}

#[tokio::test]
async fn test_setop_private_state_intersect_counts_and_privacy() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ps_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE ps_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    // val=2 appears twice on the left, once on the right.
    db.execute("INSERT INTO ps_a (val) VALUES (1), (2), (2), (3)")
        .await;
    db.execute("INSERT INTO ps_b (val) VALUES (2), (3), (3), (4)")
        .await;

    let q = "SELECT val FROM ps_a INTERSECT SELECT val FROM ps_b";
    db.create_st("ps_isect", q, "1m", "FULL").await;

    // User-visible results are exactly the query result (multiset equality).
    db.assert_st_matches_query("ps_isect", q).await;
    let pgt_id = setop_pgt_id(&db, "ps_isect").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");

    // The private state relation exists and is catalogued.
    let exists: bool = db
        .query_scalar(&format!("SELECT to_regclass('{state_rel}') IS NOT NULL"))
        .await;
    assert!(exists, "private set-operation state relation must exist");
    let catalogued: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_set_operation_states \
             WHERE pgt_id = {pgt_id} AND operation = 'INTERSECT' AND is_all = false"
        ))
        .await;
    assert_eq!(
        catalogued, 1,
        "catalog row must describe the state relation"
    );

    // Counters never leak into the user-visible stream table.
    let leaked: i64 = db
        .query_scalar(
            "SELECT count(*) FROM information_schema.columns \
             WHERE table_name = 'ps_isect' AND column_name LIKE '\\_\\_pgt\\_count%'",
        )
        .await;
    assert_eq!(leaked, 0, "multiplicity counters must not leak into the ST");

    // The private state holds the exact per-branch multiplicities.
    let count_l: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM {state_rel} WHERE val = 2"
        ))
        .await;
    let count_r: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_r FROM {state_rel} WHERE val = 2"
        ))
        .await;
    assert_eq!((count_l, count_r), (2, 1), "val=2 has 2 left, 1 right");

    // Rebuild after a source change keeps the state exact.
    db.execute("INSERT INTO ps_b (val) VALUES (2)").await;
    db.refresh_st("ps_isect").await;
    db.assert_st_matches_query("ps_isect", q).await;
    let count_r2: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_r FROM {state_rel} WHERE val = 2"
        ))
        .await;
    assert_eq!(count_r2, 2, "right count for val=2 must rebuild to 2");

    // DROP removes the private relation and its catalog rows.
    db.drop_st("ps_isect").await;
    let exists_after: bool = db
        .query_scalar(&format!("SELECT to_regclass('{state_rel}') IS NOT NULL"))
        .await;
    assert!(
        !exists_after,
        "private state relation must be dropped with ST"
    );
    let catalogued_after: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_set_operation_states WHERE pgt_id = {pgt_id}"
        ))
        .await;
    assert_eq!(catalogued_after, 0, "catalog rows must be cleaned up");
}

#[tokio::test]
async fn test_setop_private_state_except_tracks_invisible_rows() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE pe_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE pe_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    // val=1 only on the left (visible), val=2 on both (invisible under EXCEPT).
    db.execute("INSERT INTO pe_a (val) VALUES (1), (2), (2)")
        .await;
    db.execute("INSERT INTO pe_b (val) VALUES (2)").await;

    let q = "SELECT val FROM pe_a EXCEPT SELECT val FROM pe_b";
    db.create_st("pe_exc", q, "1m", "FULL").await;

    // The visible ST contains only visible rows (val=1) — never the invisible
    // row val=2.
    db.assert_st_matches_query("pe_exc", q).await;
    let visible_has_2: i64 = db
        .query_scalar("SELECT count(*) FROM pe_exc WHERE val = 2")
        .await;
    assert_eq!(
        visible_has_2, 0,
        "invisible EXCEPT rows must not appear in ST"
    );

    let pgt_id = setop_pgt_id(&db, "pe_exc").await;
    let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");

    // The private state DOES track the invisible row's per-branch counts so a
    // future differential path can restore it if the right branch shrinks.
    let l: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_l FROM {state_rel} WHERE val = 2"
        ))
        .await;
    let r: i64 = db
        .query_scalar(&format!(
            "SELECT __pgt_count_r FROM {state_rel} WHERE val = 2"
        ))
        .await;
    assert_eq!((l, r), (2, 1), "val=2 tracked with 2 left, 1 right");

    db.drop_st("pe_exc").await;
    let exists_after: bool = db
        .query_scalar(&format!("SELECT to_regclass('{state_rel}') IS NOT NULL"))
        .await;
    assert!(
        !exists_after,
        "private state relation must be dropped with ST"
    );
}

#[tokio::test]
async fn test_setop_private_state_built_for_all_forms() {
    // Private multiplicity state is built for every set-operation form on FULL
    // refresh, without any configuration. The visible ST stays exact; the
    // counters live only in the private state relation.
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE pd_a (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE pd_b (id SERIAL PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO pd_a (val) VALUES (1), (2), (2)")
        .await;
    db.execute("INSERT INTO pd_b (val) VALUES (2), (3)").await;

    let forms = [
        ("pd_isect", "INTERSECT", "INTERSECT", false),
        ("pd_isect_all", "INTERSECT ALL", "INTERSECT", true),
        ("pd_exc", "EXCEPT", "EXCEPT", false),
        ("pd_exc_all", "EXCEPT ALL", "EXCEPT", true),
    ];

    for (name, op_sql, op_catalog, is_all) in forms {
        let q = format!("SELECT val FROM pd_a {op_sql} SELECT val FROM pd_b");
        db.create_st(name, &q, "1m", "FULL").await;
        // Visible result stays exactly correct.
        db.assert_st_matches_query(name, &q).await;

        let pgt_id = setop_pgt_id(&db, name).await;
        let state_rel = format!("pgtrickle.\"__pgt_setop_state_{pgt_id}\"");
        let exists: bool = db
            .query_scalar(&format!("SELECT to_regclass('{state_rel}') IS NOT NULL"))
            .await;
        assert!(exists, "{name}: private state relation must be built");

        // Catalog row records the operation/is_all classification.
        let catalogued: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_set_operation_states \
                 WHERE pgt_id = {pgt_id} AND operation = '{op_catalog}' AND is_all = {is_all}"
            ))
            .await;
        assert_eq!(catalogued, 1, "{name}: catalog row must classify the form");

        // Counters never leak into the visible stream table.
        let leaked: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM information_schema.columns \
                 WHERE table_name = '{name}' AND column_name LIKE '\\_\\_pgt\\_count%'"
            ))
            .await;
        assert_eq!(leaked, 0, "{name}: counters must not leak into the ST");

        // val=2 has multiplicity 2 on the left and 1 on the right in every form.
        let count_l: i64 = db
            .query_scalar(&format!(
                "SELECT __pgt_count_l FROM {state_rel} WHERE val = 2"
            ))
            .await;
        let count_r: i64 = db
            .query_scalar(&format!(
                "SELECT __pgt_count_r FROM {state_rel} WHERE val = 2"
            ))
            .await;
        assert_eq!(
            (count_l, count_r),
            (2, 1),
            "{name}: val=2 tracked with 2 left, 1 right"
        );

        db.drop_st(name).await;
        let exists_after: bool = db
            .query_scalar(&format!("SELECT to_regclass('{state_rel}') IS NOT NULL"))
            .await;
        assert!(
            !exists_after,
            "{name}: private state must be dropped with ST"
        );
    }
}

#[tokio::test]
async fn test_union_all_noop_cast_preserves_key_row_id_and_size() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE SCHEMA exp_b15").await;
    db.execute("CREATE TABLE exp_b15.a (id integer PRIMARY KEY, txt text, n numeric)")
        .await;
    db.execute("CREATE TABLE exp_b15.b (id integer PRIMARY KEY, txt text, n numeric)")
        .await;
    db.execute("INSERT INTO exp_b15.a SELECT g, repeat('x', 200), g FROM generate_series(1, 3) g")
        .await;
    db.execute("INSERT INTO exp_b15.b SELECT g, repeat('y', 200), g FROM generate_series(1, 3) g")
        .await;

    let q_plain = "SELECT 'A'::varchar(6) AS src, id, txt, n FROM exp_b15.a \
                   UNION ALL SELECT 'B'::varchar(6) AS src, id, txt, n FROM exp_b15.b";
    let q_noop = "SELECT 'A'::varchar(6) AS src, id::integer AS id, txt, n FROM exp_b15.a \
                  UNION ALL SELECT 'B'::varchar(6) AS src, id::integer AS id, txt, n FROM exp_b15.b";
    let q_forms = "SELECT 'A'::varchar(6) AS src, CAST(exp_b15.a.id AS int4) AS id, txt, n FROM exp_b15.a \
                   UNION ALL SELECT 'B'::varchar(6) AS src, (id::integer)::int4 AS id, txt, n FROM exp_b15.b";
    let q_unaliased = "SELECT 'A'::varchar(6) AS src, id::integer, txt, n FROM exp_b15.a \
                       UNION ALL SELECT 'B'::varchar(6) AS src, id::integer, txt, n FROM exp_b15.b";

    db.create_st("exp_b15.plain", q_plain, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("exp_b15.noop_cast", q_noop, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("exp_b15.noop_cast_full", q_noop, "1h", "FULL")
        .await;
    db.create_st("exp_b15.noop_forms", q_forms, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("exp_b15.noop_unaliased", q_unaliased, "1h", "DIFFERENTIAL")
        .await;

    let (plain_min, plain_max): (i32, i32) = sqlx::query_as(
        "SELECT min(length(__pgt_row_id))::int4, max(length(__pgt_row_id))::int4 FROM exp_b15.plain",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    for st in [
        "exp_b15.noop_cast",
        "exp_b15.noop_cast_full",
        "exp_b15.noop_forms",
        "exp_b15.noop_unaliased",
    ] {
        let (min_len, max_len): (i32, i32) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT min(length(__pgt_row_id))::int4, max(length(__pgt_row_id))::int4 FROM {st}"
        )))
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            (min_len, max_len),
            (plain_min, plain_max),
            "{st}: no-op cast must keep key-only __pgt_row_id size ({plain_min}..={plain_max}), not encode txt",
        );
        assert!(
            max_len < 64,
            "{st}: expected compact key-only __pgt_row_id, got {max_len} bytes"
        );
        let mismatch: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                    (SELECT __pgt_row_id, src, id, txt, n FROM exp_b15.plain
                     EXCEPT ALL
                     SELECT __pgt_row_id, src, id, txt, n FROM {st})
                    UNION ALL
                    (SELECT __pgt_row_id, src, id, txt, n FROM {st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, src, id, txt, n FROM exp_b15.plain)
                ) d"
            ))
            .await;
        assert_eq!(
            mismatch, 0,
            "{st}: __pgt_row_id bytes must match exp_b15.plain identically"
        );
    }

    // Mutate both branches (INSERT, non-key UPDATE, key UPDATE, DELETE) and verify differential refresh.
    db.execute("INSERT INTO exp_b15.a VALUES (4, repeat('z', 200), 40)")
        .await;
    db.execute("UPDATE exp_b15.a SET txt = repeat('w', 200) WHERE id = 1")
        .await;
    db.execute("UPDATE exp_b15.b SET id = 99 WHERE id = 2")
        .await;
    db.execute("DELETE FROM exp_b15.b WHERE id = 3").await;

    db.refresh_st("exp_b15.plain").await;
    refresh_st_differential(&db, "exp_b15.noop_cast").await;
    db.refresh_st("exp_b15.noop_cast_full").await;
    refresh_st_differential(&db, "exp_b15.noop_forms").await;
    refresh_st_differential(&db, "exp_b15.noop_unaliased").await;

    for st in [
        "exp_b15.noop_cast",
        "exp_b15.noop_cast_full",
        "exp_b15.noop_forms",
        "exp_b15.noop_unaliased",
    ] {
        db.assert_st_matches_query(st, q_noop).await;
        let mismatch: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                    (SELECT __pgt_row_id, src, id, txt, n FROM exp_b15.plain
                     EXCEPT ALL
                     SELECT __pgt_row_id, src, id, txt, n FROM {st})
                    UNION ALL
                    (SELECT __pgt_row_id, src, id, txt, n FROM {st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, src, id, txt, n FROM exp_b15.plain)
                ) d"
            ))
            .await;
        assert_eq!(
            mismatch, 0,
            "{st}: post-DML __pgt_row_id bytes must still match exp_b15.plain"
        );
    }

    // Also verify typmod-preserving / widening-typmod-less casts, views, and CTEs on wide tables.
    db.execute(
        "CREATE TABLE exp_b15.wide_v (
            k varchar(10) PRIMARY KEY,
            c1 text, c2 text, c3 text, c4 text, c5 text,
            c6 text, c7 text, c8 text, c9 text, c10 text
        )",
    )
    .await;
    db.execute(
        "INSERT INTO exp_b15.wide_v
         SELECT 'K' || g, repeat('a', 100), repeat('b', 100), repeat('c', 100),
                repeat('d', 100), repeat('e', 100), repeat('f', 100),
                repeat('g', 100), repeat('h', 100), repeat('i', 100), repeat('j', 100)
         FROM generate_series(1, 3) g",
    )
    .await;
    db.execute("CREATE VIEW exp_b15.a_view AS SELECT id, txt, n FROM exp_b15.a")
        .await;

    let q_wide_noop = "SELECT 'V'::text AS src, k::varchar(10) AS k, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10 FROM exp_b15.wide_v \
                       UNION ALL \
                       SELECT 'V2'::text AS src, k::varchar AS k, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10 FROM exp_b15.wide_v";
    db.create_st("exp_b15.wide_noop", q_wide_noop, "1h", "DIFFERENTIAL")
        .await;
    let wide_max: i32 = db
        .query_scalar("SELECT max(length(__pgt_row_id))::int4 FROM exp_b15.wide_noop")
        .await;
    assert!(
        wide_max < 64,
        "wide UNION ALL with varchar no-op casts must stay key-sized (< 64B), got {wide_max}B"
    );
    db.execute("DELETE FROM exp_b15.wide_v WHERE k = 'K2'")
        .await;
    refresh_st_differential(&db, "exp_b15.wide_noop").await;
    db.assert_st_matches_query("exp_b15.wide_noop", q_wide_noop)
        .await;

    let q_view = "SELECT 'A'::text AS src, id::integer AS key_id, txt, n FROM exp_b15.a_view \
                  UNION ALL \
                  SELECT 'B'::text AS src, id::integer AS key_id, txt, n FROM exp_b15.b";
    db.create_st("exp_b15.view_noop", q_view, "1h", "DIFFERENTIAL")
        .await;
    let view_max: i32 = db
        .query_scalar("SELECT max(length(__pgt_row_id))::int4 FROM exp_b15.view_noop")
        .await;
    assert!(
        view_max < 64,
        "inlined-view UNION ALL with no-op cast must stay key-sized (< 64B), got {view_max}B"
    );

    let q_view_cte_plain = "WITH c AS (SELECT id, txt, n FROM exp_b15.a_view) \
                            SELECT 'A'::text AS src, id AS key_id, txt, n FROM c \
                            UNION ALL \
                            SELECT 'B'::text AS src, id AS key_id, txt, n FROM exp_b15.b";
    let q_view_cte = "WITH c AS (SELECT id::integer AS id, txt, n FROM exp_b15.a_view) \
                      SELECT 'A'::text AS src, id::integer AS key_id, txt, n FROM c \
                      UNION ALL \
                      SELECT 'B'::text AS src, id::integer AS key_id, txt, n FROM exp_b15.b";
    db.create_st("exp_b15.view_cte_plain", q_view_cte_plain, "1h", "FULL")
        .await;
    db.create_st("exp_b15.view_cte_noop", q_view_cte, "1h", "DIFFERENTIAL")
        .await;
    let cte_mismatch: i64 = db
        .query_scalar(
            "SELECT count(*) FROM (
                (SELECT __pgt_row_id, src, key_id, txt, n FROM exp_b15.view_cte_plain
                 EXCEPT ALL
                 SELECT __pgt_row_id, src, key_id, txt, n FROM exp_b15.view_cte_noop)
                UNION ALL
                (SELECT __pgt_row_id, src, key_id, txt, n FROM exp_b15.view_cte_noop
                 EXCEPT ALL
                 SELECT __pgt_row_id, src, key_id, txt, n FROM exp_b15.view_cte_plain)
            ) d",
        )
        .await;
    assert_eq!(
        cte_mismatch, 0,
        "view+CTE UNION ALL with no-op cast must match plain CTE __pgt_row_id bytes"
    );
    db.execute("DELETE FROM exp_b15.a WHERE id = 4").await;
    refresh_st_differential(&db, "exp_b15.view_noop").await;
    db.assert_st_matches_query("exp_b15.view_noop", q_view)
        .await;
    refresh_st_differential(&db, "exp_b15.view_cte_noop").await;
    db.assert_st_matches_query("exp_b15.view_cte_noop", q_view_cte)
        .await;
}

#[tokio::test]
async fn test_noop_cast_preserves_key_row_id_in_window_aggregate_and_non_noop_casts() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE ncast_t (id integer PRIMARY KEY, grp integer, k varchar(10), d numeric(10, 2), payload text)")
        .await;
    db.execute(
        "INSERT INTO ncast_t VALUES
            (1, 10, 'abcdef', 1.24, repeat('p', 200)),
            (2, 10, 'abcdxy', 1.26, repeat('q', 200)),
            (3, 20, 'zzzzzz', 2.40, repeat('r', 200))",
    )
    .await;

    // 1. Window function query with no-op cast on PK column keeps short WINDOW_KEY identity.
    let q_win = "SELECT id::integer AS id, grp, payload, row_number() OVER (PARTITION BY grp ORDER BY id) AS rn FROM ncast_t";
    db.create_st("ncast_win", q_win, "1h", "DIFFERENTIAL").await;
    let win_max_len: i32 = db
        .query_scalar("SELECT max(length(__pgt_row_id))::int4 FROM ncast_win")
        .await;
    assert!(
        win_max_len < 64,
        "window query with no-op cast on PK must keep short WINDOW_KEY (< 64B), got {win_max_len}B"
    );
    db.execute("UPDATE ncast_t SET payload = repeat('u', 200) WHERE id = 1")
        .await;
    db.execute("DELETE FROM ncast_t WHERE id = 3").await;
    refresh_st_differential(&db, "ncast_win").await;
    db.assert_st_matches_query("ncast_win", q_win).await;

    // 2. Aggregate query with no-op cast in SELECT and GROUP BY works cleanly.
    let q_agg =
        "SELECT grp::integer AS grp, count(*)::bigint AS cnt FROM ncast_t GROUP BY grp::integer";
    db.create_st("ncast_agg", q_agg, "1h", "DIFFERENTIAL").await;
    db.execute("INSERT INTO ncast_t VALUES (4, 30, 'mmmmmm', 3.50, 'x')")
        .await;
    refresh_st_differential(&db, "ncast_agg").await;
    db.assert_st_matches_query("ncast_agg", q_agg).await;

    // 3. Negative controls: narrowing / rounding / type-changing casts must NOT be stripped.
    // 3a. Narrowing varchar(10) -> varchar(4) collides 'abcdef' and 'abcdxy' to 'abcd' -> must keep both rows distinct.
    let q_narrow = "SELECT 'A'::text AS src, k::varchar(4) AS k, payload FROM ncast_t \
                    UNION ALL \
                    SELECT 'B'::text AS src, k::varchar(4) AS k, payload FROM ncast_t";
    db.create_st("ncast_narrow_full", q_narrow, "1h", "FULL")
        .await;
    db.create_st("ncast_narrow_diff", q_narrow, "1h", "DIFFERENTIAL")
        .await;
    let narrow_max: i32 = db
        .query_scalar("SELECT max(length(__pgt_row_id))::int4 FROM ncast_narrow_diff")
        .await;
    assert!(
        narrow_max > 150,
        "narrowing k::varchar(4) must NOT strip cast (must use content fallback, got {narrow_max}B)"
    );
    // 3b. Type-changing int4 -> bigint and chained int4 -> bigint -> int4.
    let q_wide_type = "SELECT 'A'::text AS src, id::bigint AS id, payload FROM ncast_t \
                       UNION ALL \
                       SELECT 'B'::text AS src, (id::bigint)::integer AS id, payload FROM ncast_t";
    db.create_st("ncast_typechange_diff", q_wide_type, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("ncast_typechange_full", q_wide_type, "1h", "FULL")
        .await;

    db.execute("DELETE FROM ncast_t WHERE id = 1").await;
    db.refresh_st("ncast_narrow_full").await;
    refresh_st_differential(&db, "ncast_narrow_diff").await;
    db.refresh_st("ncast_typechange_full").await;
    refresh_st_differential(&db, "ncast_typechange_diff").await;

    db.assert_st_matches_query("ncast_narrow_diff", q_narrow)
        .await;
    db.assert_st_matches_query("ncast_typechange_diff", q_wide_type)
        .await;
}

#[tokio::test]
async fn test_union_all_full_reinit_diff_row_ids_match_for_view_scalar_agg_and_unnamed_expr() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE ufd_a (id int PRIMARY KEY, v text, amt int)")
        .await;
    db.execute("CREATE TABLE ufd_b (id int PRIMARY KEY, v text, amt int)")
        .await;
    db.execute("INSERT INTO ufd_a VALUES (1, 'alpha', 10), (2, 'beta', 20)")
        .await;
    db.execute("INSERT INTO ufd_b VALUES (1, 'gamma', 30), (2, 'delta', 40)")
        .await;
    db.execute("CREATE VIEW ufd_va AS SELECT id, v FROM ufd_a")
        .await;
    db.execute("CREATE VIEW ufd_vb AS SELECT id, v FROM ufd_b")
        .await;

    // 1. UNION ALL over views where PK is dropped (Project returns None from row_id_key_positions).
    let q_view = "SELECT v FROM ufd_va UNION ALL SELECT v FROM ufd_vb";
    db.create_st("ufd_view_full", q_view, "1h", "FULL").await;
    db.create_st("ufd_view_diff", q_view, "1h", "DIFFERENTIAL")
        .await;

    // 2. UNION ALL with scalar aggregates (no GROUP BY).
    let q_agg = "SELECT 'A'::text AS src, sum(amt)::bigint AS total FROM ufd_a \
                 UNION ALL \
                 SELECT 'B'::text AS src, sum(amt)::bigint AS total FROM ufd_b";
    db.create_st("ufd_agg_full", q_agg, "1h", "FULL").await;
    db.create_st("ufd_agg_diff", q_agg, "1h", "DIFFERENTIAL")
        .await;

    // 3. UNION ALL with unnamed expression key column (col_1).
    let q_unnamed = "SELECT 'A'::text AS src, id + 1, v FROM ufd_a \
                     UNION ALL \
                     SELECT 'B'::text AS src, id + 1, v FROM ufd_b";
    db.create_st("ufd_unnamed_full", q_unnamed, "1h", "FULL")
        .await;
    db.create_st("ufd_unnamed_diff", q_unnamed, "1h", "DIFFERENTIAL")
        .await;

    for (full_st, diff_st, cols) in [
        ("ufd_view_full", "ufd_view_diff", "v"),
        ("ufd_agg_full", "ufd_agg_diff", "src, total"),
        (
            "ufd_unnamed_full",
            "ufd_unnamed_diff",
            "src, \"?column?\", v",
        ),
    ] {
        let mismatch: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                    (SELECT __pgt_row_id, {cols} FROM {full_st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, {cols} FROM {diff_st})
                    UNION ALL
                    (SELECT __pgt_row_id, {cols} FROM {diff_st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, {cols} FROM {full_st})
                ) d"
            ))
            .await;
        assert_eq!(
            mismatch, 0,
            "initial FULL ({full_st}) and DIFF ({diff_st}) __pgt_row_id values must match"
        );
    }

    // Reinitialize DIFF STs, execute the pending REINITIALIZE refresh, then
    // delete and update rows to prove differential DELETEs match FULL/REINIT rows.
    db.execute("SELECT pgtrickle.reinitialize_stream_table('ufd_view_diff')")
        .await;
    db.execute("SELECT pgtrickle.reinitialize_stream_table('ufd_agg_diff')")
        .await;
    db.execute("SELECT pgtrickle.reinitialize_stream_table('ufd_unnamed_diff')")
        .await;

    db.refresh_st("ufd_view_diff").await;
    db.refresh_st("ufd_agg_diff").await;
    db.refresh_st("ufd_unnamed_diff").await;

    db.execute("DELETE FROM ufd_a WHERE id = 1").await;
    db.execute("UPDATE ufd_b SET v = 'delta_2', amt = 45 WHERE id = 2")
        .await;

    refresh_st_differential(&db, "ufd_view_diff").await;
    refresh_st_differential(&db, "ufd_agg_diff").await;
    refresh_st_differential(&db, "ufd_unnamed_diff").await;

    db.assert_st_matches_query("ufd_view_diff", q_view).await;
    db.assert_st_matches_query("ufd_agg_diff", q_agg).await;
    db.assert_st_matches_query("ufd_unnamed_diff", q_unnamed)
        .await;
}

#[tokio::test]
async fn test_union_all_numeric_typmod_repro_all_variants() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE SCHEMA repro_1640").await;
    db.execute("CREATE TABLE repro_1640.a (id int PRIMARY KEY, v bigint)")
        .await;
    db.execute("CREATE TABLE repro_1640.b (id int PRIMARY KEY, v bigint)")
        .await;
    db.execute("INSERT INTO repro_1640.a SELECT g, g * 150 FROM generate_series(1, 20) g")
        .await;
    db.execute("INSERT INTO repro_1640.b SELECT g, g * 150 FROM generate_series(1, 20) g")
        .await;

    let q_s1 = "SELECT 'A'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640.a \
                UNION ALL \
                SELECT 'B'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640.b";
    let q_s2 = "SELECT src, id, CAST(w AS numeric(10,2)) AS w FROM (\
                  SELECT 'A'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640.a \
                  UNION ALL \
                  SELECT 'B'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640.b\
                ) sub";
    let q_s2_cte = "WITH u AS (\
                      SELECT 'A'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640.a \
                      UNION ALL \
                      SELECT 'B'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640.b\
                    ) SELECT src, id, CAST(w AS numeric(10,2)) AS w FROM u";
    let q_s3 = "SELECT 'A'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640.a \
                UNION ALL \
                SELECT 'B'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640.b";
    let q_s4 = "SELECT 'A'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640.a";
    let q_s6 = "SELECT 'A'::varchar(2) AS src, id, CAST(round(CAST(v AS numeric) / 100, 2) AS numeric(10,2)) AS w FROM repro_1640.a \
                UNION ALL \
                SELECT 'B'::varchar(2) AS src, id, CAST(round(CAST(v AS numeric) / 100, 2) AS numeric(10,2)) AS w FROM repro_1640.b";

    db.create_st("repro_1640.s1", q_s1, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s2", q_s2, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s2_cte", q_s2_cte, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s3", q_s3, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s3_warm", q_s3, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s3_bigint", q_s3, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s4", q_s4, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s5", q_s3, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("repro_1640.s6", q_s6, "1h", "DIFFERENTIAL")
        .await;

    // Warm caches for s3_warm and s3_bigint before ALTER TABLE ... ALTER COLUMN TYPE.
    db.execute("INSERT INTO repro_1640.a VALUES (21, 21 * 150)")
        .await;
    refresh_st_differential(&db, "repro_1640.s3_warm").await;
    refresh_st_differential(&db, "repro_1640.s3_bigint").await;

    db.execute("ALTER TABLE repro_1640.s3 ALTER COLUMN w TYPE numeric(10,2)")
        .await;
    db.execute("ALTER TABLE repro_1640.s3_warm ALTER COLUMN w TYPE numeric(10,2)")
        .await;
    db.execute("ALTER TABLE repro_1640.s3_bigint ALTER COLUMN id TYPE bigint")
        .await;

    // Also verify mixed branch typmods (numeric(10,2) UNION ALL numeric(10,4)).
    db.execute("CREATE TABLE repro_1640.m1 (id int PRIMARY KEY, w numeric(10,2))")
        .await;
    db.execute("CREATE TABLE repro_1640.m2 (id int PRIMARY KEY, w numeric(10,4))")
        .await;
    db.execute("INSERT INTO repro_1640.m1 VALUES (1, 1.50), (2, 2.00)")
        .await;
    db.execute("INSERT INTO repro_1640.m2 VALUES (1, 1.5000), (2, 2.5000)")
        .await;
    let q_mixed = "SELECT 'M1'::varchar(2) AS src, id, w FROM repro_1640.m1 \
                   UNION ALL \
                   SELECT 'M2'::varchar(2) AS src, id, w FROM repro_1640.m2";
    db.create_st("repro_1640.mixed", q_mixed, "1h", "DIFFERENTIAL")
        .await;

    // Mutate: DELETE id = 7 (10.50 -> 10.5), UPDATE id = 8 (12.00 -> 12.01),
    // UPDATE id = 12 (no-op scale-preserving or value change), INSERT id = 30.
    db.execute("DELETE FROM repro_1640.a WHERE id = 7").await;
    db.execute("UPDATE repro_1640.a SET v = v + 1 WHERE id = 8")
        .await;
    db.execute("DELETE FROM repro_1640.b WHERE id = 10").await;
    db.execute("UPDATE repro_1640.b SET v = v + 25 WHERE id = 12")
        .await;
    db.execute("INSERT INTO repro_1640.a VALUES (30, 4500)")
        .await;

    let q_s3_typed = format!("SELECT src, id, w::numeric(10,2) AS w FROM ({q_s3}) __q_s3");
    let q_s3_bigint = format!("SELECT src, id::bigint AS id, w FROM ({q_s3}) __q_s3_big");

    for (st, query) in [
        ("repro_1640.s1", q_s1),
        ("repro_1640.s2", q_s2),
        ("repro_1640.s2_cte", q_s2_cte),
        ("repro_1640.s3", q_s3_typed.as_str()),
        ("repro_1640.s3_warm", q_s3_typed.as_str()),
        ("repro_1640.s3_bigint", q_s3_bigint.as_str()),
        ("repro_1640.s4", q_s4),
        ("repro_1640.s5", q_s3),
        ("repro_1640.s6", q_s6),
    ] {
        refresh_st_differential(&db, st).await;
        db.assert_st_matches_query(st, query).await;

        let cnt_del: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM {st} WHERE src = 'A' AND id = 7"
            ))
            .await;
        assert_eq!(cnt_del, 0, "{st}: deleted id=7 must be removed");

        let cnt_upd: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM {st} WHERE src = 'A' AND id = 8"
            ))
            .await;
        assert_eq!(cnt_upd, 1, "{st}: updated id=8 must not duplicate");
    }

    db.execute("DELETE FROM repro_1640.m1 WHERE id = 1").await;
    db.execute("UPDATE repro_1640.m2 SET w = 3.2500 WHERE id = 2")
        .await;
    refresh_st_differential(&db, "repro_1640.mixed").await;
    db.assert_st_matches_query("repro_1640.mixed", q_mixed)
        .await;
}

#[tokio::test]
async fn test_union_all_numeric_typmod_cross_session_alter_column_type() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE SCHEMA repro_1640_cross").await;
    db.execute("CREATE TABLE repro_1640_cross.a (id int PRIMARY KEY, v bigint)")
        .await;
    db.execute("CREATE TABLE repro_1640_cross.b (id int PRIMARY KEY, v bigint)")
        .await;
    db.execute("INSERT INTO repro_1640_cross.a VALUES (7, 1050), (8, 1200)")
        .await;
    db.execute("INSERT INTO repro_1640_cross.b VALUES (10, 1500), (12, 1800)")
        .await;

    let q_s3 = "SELECT 'A'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640_cross.a \
                UNION ALL \
                SELECT 'B'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640_cross.b";
    db.create_st("repro_1640_cross.s3_warm", q_s3, "1h", "DIFFERENTIAL")
        .await;

    // Pin Session 1 and warm its process-local L1 delta and MERGE caches.
    let mut session1 = sqlx::postgres::PgConnection::connect(db.connection_string())
        .await
        .expect("connect pinned session 1");
    use sqlx::Connection as _;
    db.execute("INSERT INTO repro_1640_cross.a VALUES (21, 2100)")
        .await;
    {
        let mut tx = session1.begin().await.expect("begin session 1 refresh");
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *tx)
            .await
            .expect("set differential refresh strategy");
        sqlx::query("SELECT pgtrickle.refresh_stream_table('repro_1640_cross.s3_warm')")
            .execute(&mut *tx)
            .await
            .expect("warm refresh on session 1");
        tx.commit().await.expect("commit session 1 warm refresh");
    }

    // Alter storage column type on a separate backend session 2.
    let mut session2 = sqlx::postgres::PgConnection::connect(db.connection_string())
        .await
        .expect("connect separate session 2");
    sqlx::query("ALTER TABLE repro_1640_cross.s3_warm ALTER COLUMN w TYPE numeric(10,2)")
        .execute(&mut session2)
        .await
        .expect("alter storage typmod on session 2");

    // Mutate sources and refresh again on pinned session 1. Without
    // cross-session invalidation (e.g. without shared_preload_libraries),
    // session 1 would reuse stale L1 delta/MERGE caches and leave deleted rows.
    db.execute("DELETE FROM repro_1640_cross.a WHERE id = 7")
        .await;
    db.execute("UPDATE repro_1640_cross.a SET v = v + 1 WHERE id = 8")
        .await;
    db.execute("DELETE FROM repro_1640_cross.b WHERE id = 10")
        .await;
    db.execute("UPDATE repro_1640_cross.b SET v = v + 25 WHERE id = 12")
        .await;
    db.execute("INSERT INTO repro_1640_cross.a VALUES (30, 4500)")
        .await;
    {
        let mut tx = session1.begin().await.expect("begin session 1 refresh 2");
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *tx)
            .await
            .expect("set differential refresh strategy");
        sqlx::query("SELECT pgtrickle.refresh_stream_table('repro_1640_cross.s3_warm')")
            .execute(&mut *tx)
            .await
            .expect("post-alter refresh on session 1");
        tx.commit().await.expect("commit session 1 refresh 2");
    }

    let q_s3_typed = format!("SELECT src, id, w::numeric(10,2) AS w FROM ({q_s3}) __q_s3");
    db.assert_st_matches_query("repro_1640_cross.s3_warm", &q_s3_typed)
        .await;
}

#[tokio::test]
async fn test_union_all_numeric_typmod_keyless_triggers_and_immediate() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE SCHEMA repro_1640_ext").await;

    // 1. Keyless sources (no PRIMARY KEY) with branch cast and ALTER COLUMN TYPE.
    db.execute("CREATE TABLE repro_1640_ext.ka (id int, v bigint)")
        .await;
    db.execute("CREATE TABLE repro_1640_ext.kb (id int, v bigint)")
        .await;
    db.execute("INSERT INTO repro_1640_ext.ka VALUES (7, 1050), (8, 1200), (8, 1200)")
        .await;
    db.execute("INSERT INTO repro_1640_ext.kb VALUES (7, 1050), (9, 1350)")
        .await;

    let q_keyless_cast = "SELECT 'A'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640_ext.ka \
                          UNION ALL \
                          SELECT 'B'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640_ext.kb";
    let q_keyless_alter = "SELECT 'A'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640_ext.ka \
                           UNION ALL \
                           SELECT 'B'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640_ext.kb";

    db.create_st(
        "repro_1640_ext.k_cast",
        q_keyless_cast,
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "repro_1640_ext.k_alter",
        q_keyless_alter,
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("ALTER TABLE repro_1640_ext.k_alter ALTER COLUMN w TYPE numeric(10,2)")
        .await;

    db.execute("DELETE FROM repro_1640_ext.ka WHERE id = 7")
        .await;
    db.execute("UPDATE repro_1640_ext.ka SET v = v + 1 WHERE ctid = (SELECT min(ctid) FROM repro_1640_ext.ka WHERE id = 8)")
        .await;
    refresh_st_differential(&db, "repro_1640_ext.k_cast").await;
    refresh_st_differential(&db, "repro_1640_ext.k_alter").await;
    let q_keyless_alter_typed =
        format!("SELECT src, id, w::numeric(10,2) AS w FROM ({q_keyless_alter}) __q_ka");
    db.assert_st_matches_query("repro_1640_ext.k_cast", q_keyless_cast)
        .await;
    db.assert_st_matches_query("repro_1640_ext.k_alter", &q_keyless_alter_typed)
        .await;

    // 2. Keyed sources with user trigger (forces explicit_dml) + ALTER COLUMN TYPE,
    //    and IMMEDIATE mode.
    db.execute("CREATE TABLE repro_1640_ext.pa (id int PRIMARY KEY, v bigint)")
        .await;
    db.execute("CREATE TABLE repro_1640_ext.pb (id int PRIMARY KEY, v bigint)")
        .await;
    db.execute("INSERT INTO repro_1640_ext.pa SELECT g, g * 150 FROM generate_series(1, 10) g")
        .await;
    db.execute("INSERT INTO repro_1640_ext.pb SELECT g, g * 150 FROM generate_series(1, 10) g")
        .await;

    let q_imm = "SELECT 'A'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640_ext.pa \
                 UNION ALL \
                 SELECT 'B'::varchar(2) AS src, id, CAST((CAST(v AS numeric) / 100) AS numeric(10,2)) AS w FROM repro_1640_ext.pb";
    let q_trig = "SELECT 'A'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640_ext.pa \
                  UNION ALL \
                  SELECT 'B'::varchar(2) AS src, id, CAST(v AS numeric) / 100 AS w FROM repro_1640_ext.pb";

    db.create_st("repro_1640_ext.imm_cast", q_imm, "1h", "IMMEDIATE")
        .await;
    db.create_st("repro_1640_ext.trig_alter", q_trig, "1h", "DIFFERENTIAL")
        .await;
    db.execute("CREATE TABLE repro_1640_ext.trig_log (op text)")
        .await;
    db.execute(
        "CREATE FUNCTION repro_1640_ext.log_fn() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO repro_1640_ext.trig_log VALUES (TG_OP); RETURN NULL; END; $$",
    )
    .await;
    db.execute(
        "CREATE TRIGGER user_audit AFTER INSERT OR UPDATE OR DELETE ON repro_1640_ext.trig_alter \
         FOR EACH ROW EXECUTE FUNCTION repro_1640_ext.log_fn()",
    )
    .await;
    db.execute("ALTER TABLE repro_1640_ext.trig_alter ALTER COLUMN w TYPE numeric(10,2)")
        .await;

    db.execute("DELETE FROM repro_1640_ext.pa WHERE id = 7")
        .await;
    db.execute("UPDATE repro_1640_ext.pa SET v = v + 1 WHERE id = 8")
        .await;
    db.execute("INSERT INTO repro_1640_ext.pb VALUES (11, 1650)")
        .await;

    db.assert_st_matches_query("repro_1640_ext.imm_cast", q_imm)
        .await;

    refresh_st_differential(&db, "repro_1640_ext.trig_alter").await;
    let q_trig_typed = format!("SELECT src, id, w::numeric(10,2) AS w FROM ({q_trig}) __q_ta");
    db.assert_st_matches_query("repro_1640_ext.trig_alter", &q_trig_typed)
        .await;

    let (dels, ins): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE op = 'DELETE'), count(*) FILTER (WHERE op = 'INSERT') \
         FROM repro_1640_ext.trig_log",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read user trigger audit log");
    assert_eq!(dels, 2, "expected 2 deletes (id=7 delete + id=8 old image)");
    assert_eq!(ins, 2, "expected 2 inserts (id=8 new image + id=11 insert)");
}

#[tokio::test]
async fn test_union_all_select_star_view_and_subquery_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE SCHEMA ua_star_1647").await;
    db.execute(
        "CREATE TABLE ua_star_1647.a (k int PRIMARY KEY, v text NOT NULL, n bigint NOT NULL, extra int)",
    )
    .await;
    db.execute("CREATE TABLE ua_star_1647.b (LIKE ua_star_1647.a INCLUDING ALL)")
        .await;
    db.execute(
        "INSERT INTO ua_star_1647.a SELECT g, 'v' || g, g * 137, 0 FROM generate_series(1, 20) g",
    )
    .await;
    db.execute("INSERT INTO ua_star_1647.b SELECT * FROM ua_star_1647.a")
        .await;

    db.execute(
        "CREATE VIEW ua_star_1647.u_plain AS \
         SELECT 'A'::varchar(2) AS src, k, v, n FROM ua_star_1647.a \
         UNION ALL \
         SELECT 'B'::varchar(2) AS src, k, v, n FROM ua_star_1647.b",
    )
    .await;
    let inline_union_expr = "SELECT 'A'::varchar(2) AS src, k, rtrim(v) AS v, (n::numeric / 1000) AS n FROM ua_star_1647.a \
                             UNION ALL \
                             SELECT 'B'::varchar(2) AS src, k, rtrim(v) AS v, (n::numeric / 1000) AS n FROM ua_star_1647.b";
    db.execute(&format!(
        "CREATE VIEW ua_star_1647.u_expr AS {inline_union_expr}"
    ))
    .await;
    db.execute(
        "CREATE VIEW ua_star_1647.one_expr AS \
         SELECT 'A'::varchar(2) AS src, k, rtrim(v) AS v, (n::numeric / 1000) AS n FROM ua_star_1647.a",
    )
    .await;

    let q_star_plain = "SELECT * FROM ua_star_1647.u_plain";
    let q_star_expr = "SELECT * FROM ua_star_1647.u_expr";
    let q_star_subq = format!("SELECT * FROM ({inline_union_expr}) x");
    let q_list_expr = "SELECT src, k, v, n FROM ua_star_1647.u_expr";
    let q_top_union = inline_union_expr;
    let q_star_single = "SELECT * FROM ua_star_1647.one_expr";

    let cases = [
        ("ua_star_1647.star_plain", q_star_plain),
        ("ua_star_1647.star_expr", q_star_expr),
        ("ua_star_1647.star_subq", q_star_subq.as_str()),
        ("ua_star_1647.list_expr", q_list_expr),
        ("ua_star_1647.top_union", q_top_union),
        ("ua_star_1647.star_single", q_star_single),
    ];

    for (name, query) in cases {
        db.create_st(name, query, "1h", "DIFFERENTIAL").await;
    }

    // Initial FULL load for SELECT * over UNION ALL views/subqueries must use the
    // same compact key-based SET_KEY row IDs as top-level UNION ALL.
    for st in ["ua_star_1647.star_expr", "ua_star_1647.star_subq"] {
        let max_bytes: i32 = db
            .query_scalar(&format!(
                "SELECT max(octet_length(__pgt_row_id))::int4 FROM {st}"
            ))
            .await;
        assert!(
            max_bytes < 64,
            "{st}: expected compact key-based __pgt_row_id (< 64B), got {max_bytes}B"
        );
        let row_id_diff: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                    (SELECT __pgt_row_id, src, k, v, n FROM ua_star_1647.top_union
                     EXCEPT ALL
                     SELECT __pgt_row_id, src, k, v, n FROM {st})
                    UNION ALL
                    (SELECT __pgt_row_id, src, k, v, n FROM {st}
                     EXCEPT ALL
                     SELECT __pgt_row_id, src, k, v, n FROM ua_star_1647.top_union)
                ) d"
            ))
            .await;
        assert_eq!(
            row_id_diff, 0,
            "{st}: initial __pgt_row_id values must match top_union identically"
        );
    }

    // Exercise UPDATE, DELETE, INSERT, PK update, and unreferenced-column update.
    db.execute("UPDATE ua_star_1647.a SET n = n + 1 WHERE k IN (1, 2)")
        .await;
    db.execute("DELETE FROM ua_star_1647.b WHERE k = 3").await;
    db.execute("INSERT INTO ua_star_1647.a VALUES (1000, 'new', 5, 0)")
        .await;
    db.execute("UPDATE ua_star_1647.b SET k = 1001 WHERE k = 4")
        .await;
    db.execute("UPDATE ua_star_1647.a SET extra = 99 WHERE k = 5")
        .await;

    for (name, query) in cases {
        refresh_st_differential(&db, name).await;
        e2e::oracle::assert_effective_refresh_mode(&db, name, "DIFFERENTIAL")
            .await
            .unwrap();
        db.assert_st_matches_query(name, query).await;
        let dup_keys: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) - count(DISTINCT (src, k)) FROM {name}"
            ))
            .await;
        assert_eq!(dup_keys, 0, "{name}: duplicate (src, k) rows after DML");
    }

    // Reinitialize, run FULL refresh, then run another DIFFERENTIAL cycle.
    for (name, _) in &cases[..3] {
        db.execute(&format!(
            "SELECT pgtrickle.reinitialize_stream_table('{name}')"
        ))
        .await;
        db.refresh_st(name).await;
    }

    db.execute("UPDATE ua_star_1647.b SET v = 'updated_6' WHERE k = 6")
        .await;
    db.execute("DELETE FROM ua_star_1647.a WHERE k = 7").await;
    db.execute("INSERT INTO ua_star_1647.b VALUES (1002, 'new_b', 99, 1)")
        .await;

    for (name, query) in &cases[..3] {
        refresh_st_differential(&db, name).await;
        db.assert_st_matches_query(name, query).await;
    }
}

#[tokio::test]
async fn test_union_all_select_star_filter_aliases_nested_wide_and_immediate() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE SCHEMA ua_star_edge").await;
    db.execute(
        "CREATE TABLE ua_star_edge.a (k int PRIMARY KEY, v text NOT NULL, n bigint NOT NULL)",
    )
    .await;
    db.execute("CREATE TABLE ua_star_edge.b (LIKE ua_star_edge.a INCLUDING ALL)")
        .await;
    db.execute("CREATE TABLE ua_star_edge.c (LIKE ua_star_edge.a INCLUDING ALL)")
        .await;
    db.execute(
        "INSERT INTO ua_star_edge.a SELECT g, 'a' || g, g * 10 FROM generate_series(1, 10) g",
    )
    .await;
    db.execute(
        "INSERT INTO ua_star_edge.b SELECT g, 'b' || g, g * 20 FROM generate_series(1, 10) g",
    )
    .await;
    db.execute(
        "INSERT INTO ua_star_edge.c SELECT g, 'c' || g, g * 30 FROM generate_series(1, 5) g",
    )
    .await;

    let inline_u = "SELECT 'A'::varchar(2) AS src, k, rtrim(v) AS v, (n::numeric / 100) AS n FROM ua_star_edge.a \
                    UNION ALL \
                    SELECT 'B'::varchar(2) AS src, k, rtrim(v) AS v, (n::numeric / 100) AS n FROM ua_star_edge.b";
    db.execute(&format!("CREATE VIEW ua_star_edge.u_expr AS {inline_u}"))
        .await;
    db.execute("CREATE VIEW ua_star_edge.u_nested AS SELECT * FROM ua_star_edge.u_expr")
        .await;
    db.execute(
        "CREATE VIEW ua_star_edge.u_no_pk AS \
         SELECT 'A'::varchar(2) AS src, rtrim(v) AS v, n FROM ua_star_edge.a \
         UNION ALL \
         SELECT 'B'::varchar(2) AS src, rtrim(v) AS v, n FROM ua_star_edge.b",
    )
    .await;

    let q_filtered = "SELECT * FROM ua_star_edge.u_expr WHERE k > 5 ORDER BY src, k";
    let q_aliased =
        format!("SELECT * FROM ({inline_u}) AS x(c_src, c_k, c_v, c_n) WHERE x.c_k <= 6");
    let q_nested = "SELECT * FROM ua_star_edge.u_nested";
    let q_branch = "SELECT * FROM ua_star_edge.u_expr \
                    UNION ALL \
                    SELECT 'C'::varchar(2) AS src, k, rtrim(v) AS v, (n::numeric / 100) AS n FROM ua_star_edge.c";
    let q_with = "WITH base AS (SELECT k, v, n FROM ua_star_edge.a WHERE k >= 2) \
                  SELECT * FROM ( \
                      SELECT 'A'::varchar(2) AS src, k, v, n FROM base \
                      UNION ALL \
                      SELECT 'B'::varchar(2) AS src, k, v, n FROM ua_star_edge.b \
                  ) u WHERE k <= 8";
    let q_no_pk = "SELECT * FROM ua_star_edge.u_no_pk";

    let diff_cases = [
        ("ua_star_edge.st_filtered", q_filtered),
        ("ua_star_edge.st_aliased", q_aliased.as_str()),
        ("ua_star_edge.st_nested", q_nested),
        ("ua_star_edge.st_branch", q_branch),
        ("ua_star_edge.st_with", q_with),
        ("ua_star_edge.st_no_pk", q_no_pk),
    ];

    for (name, query) in diff_cases {
        db.create_st(name, query, "1h", "DIFFERENTIAL").await;
    }

    // Wide 16-column UNION ALL view read via SELECT * must stay compact key-sized.
    db.execute(
        "CREATE TABLE ua_star_edge.wide_a (
            k int PRIMARY KEY,
            c1 text, c2 text, c3 text, c4 text, c5 text, c6 text, c7 text, c8 text,
            c9 text, c10 text, c11 text, c12 text, c13 text, c14 text, c15 text
        )",
    )
    .await;
    db.execute("CREATE TABLE ua_star_edge.wide_b (LIKE ua_star_edge.wide_a INCLUDING ALL)")
        .await;
    db.execute(
        "INSERT INTO ua_star_edge.wide_a
         SELECT g, repeat('a', 60), repeat('b', 60), repeat('c', 60), repeat('d', 60),
                repeat('e', 60), repeat('f', 60), repeat('g', 60), repeat('h', 60),
                repeat('i', 60), repeat('j', 60), repeat('k', 60), repeat('l', 60),
                repeat('m', 60), repeat('n', 60), repeat('o', 60)
         FROM generate_series(1, 5) g",
    )
    .await;
    db.execute("INSERT INTO ua_star_edge.wide_b SELECT * FROM ua_star_edge.wide_a")
        .await;
    db.execute(
        "CREATE VIEW ua_star_edge.wide_u AS
         SELECT 'A'::varchar(2) AS src, k, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15 FROM ua_star_edge.wide_a
         UNION ALL
         SELECT 'B'::varchar(2) AS src, k, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15 FROM ua_star_edge.wide_b",
    )
    .await;
    let q_wide = "SELECT * FROM ua_star_edge.wide_u";
    db.create_st("ua_star_edge.st_wide", q_wide, "1h", "DIFFERENTIAL")
        .await;
    let wide_max_bytes: i32 = db
        .query_scalar("SELECT max(octet_length(__pgt_row_id))::int4 FROM ua_star_edge.st_wide")
        .await;
    assert!(
        wide_max_bytes < 64,
        "wide SELECT * FROM UNION ALL view must stay key-sized (< 64B), got {wide_max_bytes}B"
    );

    // IMMEDIATE mode including TRUNCATE repopulation + follow-up DELETE.
    let q_imm = "SELECT * FROM ua_star_edge.u_expr";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('ua_star_edge.st_imm', $${q_imm}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.assert_st_matches_query("ua_star_edge.st_imm", q_imm)
        .await;

    // Mutate all sources (including predicate boundary crossings and wide table).
    db.execute("UPDATE ua_star_edge.a SET n = n + 50, v = 'a_mod' WHERE k IN (2, 5, 6)")
        .await;
    db.execute("DELETE FROM ua_star_edge.b WHERE k IN (3, 7)")
        .await;
    db.execute("INSERT INTO ua_star_edge.a VALUES (11, 'a11', 110)")
        .await;
    db.execute("UPDATE ua_star_edge.c SET v = 'c_mod' WHERE k = 1")
        .await;
    db.execute("UPDATE ua_star_edge.wide_a SET c1 = repeat('z', 60) WHERE k = 2")
        .await;
    db.execute("DELETE FROM ua_star_edge.wide_b WHERE k = 4")
        .await;

    for (name, query) in diff_cases {
        refresh_st_differential(&db, name).await;
        db.assert_st_matches_query(name, query).await;
    }
    refresh_st_differential(&db, "ua_star_edge.st_wide").await;
    db.assert_st_matches_query("ua_star_edge.st_wide", q_wide)
        .await;
    db.assert_st_matches_query("ua_star_edge.st_imm", q_imm)
        .await;

    // TRUNCATE one branch in IMMEDIATE mode, then delete from the remaining branch.
    db.execute("TRUNCATE ua_star_edge.a").await;
    db.assert_st_matches_query("ua_star_edge.st_imm", q_imm)
        .await;
    db.execute("DELETE FROM ua_star_edge.b WHERE k = 4").await;
    db.assert_st_matches_query("ua_star_edge.st_imm", q_imm)
        .await;
}
