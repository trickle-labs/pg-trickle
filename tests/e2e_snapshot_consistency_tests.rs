//! E2E tests for cross-source snapshot consistency (Category K).
//!
//! Validates that stream tables built from multiple sources produce
//! consistent snapshots after mutations and refreshes. This includes:
//!
//! - K1: Two STs on overlapping sources produce consistent join results
//! - K2: Diamond topology: two paths from shared source converge correctly
//! - K3: Interleaved mutations across sources + serial refreshes converge
//! - K4: Atomic diamond consistency mode produces a consistent snapshot
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;
#[allow(dead_code)]
#[path = "conformance/reference_clients.rs"]
mod reference_clients;

use e2e::E2eDb;

#[tokio::test]
async fn test_snapshot_restore_same_frontier_preserves_join_baseline_and_downstream() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE snap_join_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE snap_join_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO snap_join_left VALUES (1, 2), (1, 2), (2, 2), (2, 2)",
        "INSERT INTO snap_join_right VALUES (1, 'initial'), (2, 'untouched')",
        "SELECT pgtrickle.create_stream_table(name => 'snap_join', query => 'SELECT l.id, g.value, r.label FROM snap_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN snap_join_right r ON r.id = l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
        "SELECT pgtrickle.create_stream_table(name => 'snap_join_child', query => 'SELECT id, value, label FROM snap_join', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
        "SELECT pgtrickle.create_stream_table(name => 'snap_join_grandchild', query => 'SELECT id, value, label FROM snap_join_child', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ]).await;
    let root = "public.snap_join_grandchild";
    let expected = "SELECT l.id, g.value, r.label FROM snap_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN snap_join_right r ON r.id = l.id";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    for label in ["warm", "baseline"] {
        sqlx::query("UPDATE snap_join_right SET label = $1 WHERE id = 1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("update join source");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    }
    let strategy_sql = "SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'snap_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1";
    let strategy: String = db.query_scalar(strategy_sql).await;
    assert_eq!(strategy, "explicit_dml_exact_join");
    let frontier_sql =
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'";
    let old_frontier: String = db.query_scalar(frontier_sql).await;
    let old_snapshot: String = db
        .query_scalar("SELECT pgtrickle.snapshot_stream_table('snap_join')")
        .await;
    db.execute("UPDATE snap_join_right SET label = 'newer' WHERE id = 1")
        .await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let current_frontier: String = db.query_scalar(frontier_sql).await;
    assert_ne!(
        current_frontier, old_frontier,
        "older snapshot needs a distinct frontier"
    );
    let old_source_advanced: bool = sqlx::query_scalar("SELECT COALESCE(((frontier->'sources'->('snap_join_right'::regclass::oid::text)->>'lsn')::pg_lsn > (($1::jsonb)->'sources'->('snap_join_right'::regclass::oid::text)->>'lsn')::pg_lsn), false) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'")
        .bind(&old_frontier).fetch_one(&db.pool).await.expect("compare older source frontier");
    assert!(
        old_source_advanced,
        "snapshot must precede the changed source frontier"
    );
    let child_frontier_sql =
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join_child'";
    let child_frontier: String = db.query_scalar(child_frontier_sql).await;

    let mut tx = db.pool.begin().await.expect("begin restore rollback");
    sqlx::query("SELECT pgtrickle.restore_from_snapshot('snap_join', $1)")
        .bind(&old_snapshot)
        .execute(&mut *tx)
        .await
        .expect("restore in transaction");
    let snapshot_rows_match: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "WITH actual AS (SELECT pg_catalog.record_send(ROW(id, value, label, __pgt_row_id)) AS image FROM snap_join), \
         archived AS (SELECT pg_catalog.record_send(ROW(id, value, label, __pgt_row_id)) AS image FROM {old_snapshot}) \
         SELECT NOT EXISTS ((SELECT image FROM actual EXCEPT ALL SELECT image FROM archived) \
         UNION ALL (SELECT image FROM archived EXCEPT ALL SELECT image FROM actual))"
    )))
    .fetch_one(&mut *tx)
    .await
    .expect("compare restored rows to the older snapshot");
    assert!(
        snapshot_rows_match,
        "older restore must preserve snapshot row images and multiplicity"
    );
    let child_needs_reinit: bool = sqlx::query_scalar(
        "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join_child'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read downstream invalidation");
    assert!(child_needs_reinit);
    let grandchild_needs_reinit: bool = sqlx::query_scalar(
        "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join_grandchild'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read transitive downstream invalidation");
    assert!(grandchild_needs_reinit);
    let restored_label: String =
        sqlx::query_scalar("SELECT min(label) FROM snap_join WHERE id = 1")
            .fetch_one(&mut *tx)
            .await
            .expect("read restored rows");
    assert_eq!(restored_label, "baseline");
    let restored_frontier: String = sqlx::query_scalar(frontier_sql)
        .fetch_one(&mut *tx)
        .await
        .expect("read restored frontier");
    assert_eq!(restored_frontier, old_frontier);
    let needs_reinit: bool = sqlx::query_scalar(
        "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read restored reinitialization state");
    assert!(needs_reinit);
    tx.rollback().await.expect("roll back restore");
    let parent_needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'",
        )
        .await;
    assert!(
        !parent_needs_reinit,
        "rollback must restore the parent reinitialization state"
    );
    let child_needs_reinit: bool = db.query_scalar("SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join_child'").await;
    assert!(!child_needs_reinit);
    let grandchild_needs_reinit: bool = db.query_scalar("SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join_grandchild'").await;
    assert!(!grandchild_needs_reinit);
    let after_rollback: String = db.query_scalar(frontier_sql).await;
    assert_eq!(after_rollback, current_frontier);
    let after_child_rollback: String = db.query_scalar(child_frontier_sql).await;
    assert_eq!(after_child_rollback, child_frontier);
    for table in ["snap_join", "snap_join_child", "snap_join_grandchild"] {
        let label: String = db
            .query_scalar(&format!("SELECT min(label) FROM {table} WHERE id = 1"))
            .await;
        assert_eq!(label, "newer", "rollback rows in {table}");
        db.assert_st_matches_query(table, expected).await;
    }

    sqlx::query("SELECT pgtrickle.restore_from_snapshot('snap_join', $1)")
        .bind(&old_snapshot)
        .execute(&db.pool)
        .await
        .expect("commit older restore");
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'",
        )
        .await;
    assert!(needs_reinit);
    for table in ["snap_join_child", "snap_join_grandchild"] {
        let downstream_needs_reinit: bool = sqlx::query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1",
        )
        .bind(table)
        .fetch_one(&db.pool)
        .await
        .expect("read committed downstream invalidation");
        assert!(downstream_needs_reinit, "{table} must reinitialize");
    }
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let action_sql = "SELECT action FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = $1 AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1";
    for table in ["snap_join", "snap_join_child", "snap_join_grandchild"] {
        let action: String = sqlx::query_scalar(action_sql)
            .bind(table)
            .fetch_one(&db.pool)
            .await
            .expect("read reinitialization action");
        assert_eq!(action, "REINITIALIZE", "{table} must reinitialize");
    }
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    db.assert_st_matches_query("snap_join", expected).await;
    db.assert_st_matches_query("snap_join_child", expected)
        .await;
    db.assert_st_matches_query("snap_join_grandchild", expected)
        .await;
    for label in ["rewarm", "reestablished"] {
        sqlx::query("UPDATE snap_join_right SET label = $1 WHERE id = 1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("update after reinitialization");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    }
    let strategy: String = db.query_scalar(strategy_sql).await;
    assert_eq!(strategy, "explicit_dml_exact_join");
    let mut frontier: String = db.query_scalar(frontier_sql).await;
    let mut child_frontier: String = db.query_scalar(child_frontier_sql).await;
    let snapshot: String = db
        .query_scalar("SELECT pgtrickle.snapshot_stream_table('snap_join')")
        .await;

    sqlx::query("SELECT pgtrickle.restore_from_snapshot('snap_join', $1)")
        .bind(&snapshot)
        .execute(&db.pool)
        .await
        .expect("restore same-frontier snapshot");
    let snapshot_rows_match: bool = db.query_scalar(&format!(
        "WITH actual AS (SELECT pg_catalog.record_send(ROW(id, value, label, __pgt_row_id)) AS image FROM snap_join), \
         archived AS (SELECT pg_catalog.record_send(ROW(id, value, label, __pgt_row_id)) AS image FROM {snapshot}) \
         SELECT NOT EXISTS ((SELECT image FROM actual EXCEPT ALL SELECT image FROM archived) \
         UNION ALL (SELECT image FROM archived EXCEPT ALL SELECT image FROM actual))"
    )).await;
    assert!(
        snapshot_rows_match,
        "same-frontier restore must preserve snapshot row images and multiplicity"
    );
    let restored_frontier: String = db.query_scalar(frontier_sql).await;
    assert_eq!(restored_frontier, frontier);
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'",
        )
        .await;
    assert!(
        !needs_reinit,
        "protected same-frontier restore should remain replayable"
    );
    for table in ["snap_join_child", "snap_join_grandchild"] {
        let downstream_needs_reinit: bool = sqlx::query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1",
        )
        .bind(table)
        .fetch_one(&db.pool)
        .await
        .expect("read same-frontier downstream invalidation");
        assert!(downstream_needs_reinit, "{table} must reinitialize");
    }
    let source_buffer: String = db.query_scalar("SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), 'changes_' || coalesce(source_stable_name, source_relid::text)) FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'snap_join_right'::regclass").await;

    for label in ["after_restore", "resumed"] {
        let mut source_tx = db.pool.begin().await.expect("begin source mutation");
        sqlx::query("UPDATE snap_join_right SET label = $1 WHERE id = 1")
            .bind(label)
            .execute(&mut *source_tx)
            .await
            .expect("update source after restore");
        let source_lsn: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT max(lsn)::text FROM {source_buffer}"
        )))
        .fetch_one(&mut *source_tx)
        .await
        .expect("record source mutation position");
        source_tx.commit().await.expect("commit source mutation");
        reference_clients::refresh_graph(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar(strategy_sql).await;
        assert_eq!(strategy, "explicit_dml_exact_join", "cycle {label}");
        db.assert_st_matches_query("snap_join", expected).await;
        db.assert_st_matches_query("snap_join_child", expected)
            .await;
        db.assert_st_matches_query("snap_join_grandchild", expected)
            .await;
        for table in ["snap_join", "snap_join_child", "snap_join_grandchild"] {
            let binary_equal: bool = db.query_scalar(&format!(
                "WITH actual AS (SELECT pg_catalog.record_send(ROW(id, value, label)) AS image FROM {table}), \
                 expected AS (SELECT pg_catalog.record_send(ROW(id, value, label)) AS image FROM ({expected}) q) \
                 SELECT NOT EXISTS ((SELECT image FROM actual EXCEPT ALL SELECT image FROM expected) \
                 UNION ALL (SELECT image FROM expected EXCEPT ALL SELECT image FROM actual))"
            )).await;
            assert!(binary_equal, "binary row images in {table}, cycle {label}");
        }
        for table in ["snap_join_child", "snap_join_grandchild"] {
            let rows: i64 = db
                .query_scalar(&format!("SELECT count(*) FROM {table}"))
                .await;
            assert_eq!(rows, 8, "duplicate multiplicity in {table}, cycle {label}");
        }
        let untouched: Vec<(i32, i32, String)> = sqlx::query_as(
            "SELECT id, value, label FROM snap_join_child WHERE id = 2 ORDER BY value, label",
        )
        .fetch_all(&db.pool)
        .await
        .expect("read untouched rows");
        assert_eq!(
            untouched,
            vec![
                (2, 1, "untouched".to_string()),
                (2, 1, "untouched".to_string()),
                (2, 2, "untouched".to_string()),
                (2, 2, "untouched".to_string())
            ]
        );
        let advanced: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources')) AND NOT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources') old LEFT JOIN jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join')) curr USING (key) WHERE curr.value IS NULL OR (curr.value->>'lsn')::pg_lsn < (old.value->>'lsn')::pg_lsn)")
            .bind(&frontier).fetch_one(&db.pool).await.expect("compare committed frontier");
        assert!(advanced, "frontier regressed in cycle {label}");
        let source_advanced: bool = sqlx::query_scalar("SELECT COALESCE(((frontier->'sources'->('snap_join_right'::regclass::oid::text)->>'lsn')::pg_lsn > (($1::jsonb)->'sources'->('snap_join_right'::regclass::oid::text)->>'lsn')::pg_lsn), false) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'")
            .bind(&frontier).fetch_one(&db.pool).await.expect("compare mutated source frontier");
        assert!(
            source_advanced,
            "mutated source frontier did not advance in cycle {label}"
        );
        let includes_source: bool = sqlx::query_scalar("SELECT COALESCE((frontier->'sources'->('snap_join_right'::regclass::oid::text)->>'lsn')::pg_lsn >= $1::pg_lsn, false) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_join'")
            .bind(&source_lsn).fetch_one(&db.pool).await.expect("compare source mutation position");
        assert!(
            includes_source,
            "frontier missed the committed source mutation in cycle {label}"
        );
        let child_preserved: bool = sqlx::query_scalar("SELECT COALESCE(((child.frontier->'sources'->('pgt_' || parent.pgt_id::text)->>'lsn')::pg_lsn >= (($1::jsonb)->'sources'->('pgt_' || parent.pgt_id::text)->>'lsn')::pg_lsn), false) FROM pgtrickle.pgt_stream_tables child CROSS JOIN pgtrickle.pgt_stream_tables parent WHERE child.pgt_name = 'snap_join_child' AND parent.pgt_name = 'snap_join'")
            .bind(&child_frontier).fetch_one(&db.pool).await.expect("compare downstream committed frontier");
        assert!(
            child_preserved,
            "downstream frontier missing or regressed in cycle {label}"
        );
        frontier = db.query_scalar(frontier_sql).await;
        child_frontier = db.query_scalar(child_frontier_sql).await;
    }
}

#[tokio::test]
async fn test_snapshot_restore_after_cdc_cleanup_reinitializes_from_sources() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE snap_restore_source (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO snap_restore_source VALUES (1)")
        .await;
    let query = "SELECT id FROM snap_restore_source";
    db.create_st("snap_restore_st", query, "1m", "DIFFERENTIAL")
        .await;

    let snapshot: String = db
        .query_scalar("SELECT pgtrickle.snapshot_stream_table('snap_restore_st')")
        .await;
    db.execute("INSERT INTO snap_restore_source VALUES (2)")
        .await;
    // A successful full refresh consumes the change and may remove its CDC
    // history, leaving the older snapshot frontier unsafe to restore.
    db.execute_seq(&[
        "SET pg_trickle.internal_refresh = 'true'",
        "UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = true \
         WHERE pgt_name = 'snap_restore_st'",
        "RESET pg_trickle.internal_refresh",
    ])
    .await;
    db.refresh_st("snap_restore_st").await;

    let source_oid = db.table_oid("snap_restore_source").await;
    let buffer: String = db
        .query_scalar(&format!(
            "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), \
             'changes_'||coalesce(source_stable_name,source_relid::text)) \
             FROM pgtrickle.pgt_change_tracking WHERE source_relid={source_oid}"
        ))
        .await;
    let retained_changes: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buffer} WHERE action IN ('I', 'D', 'T')"
        ))
        .await;
    assert_eq!(
        retained_changes, 0,
        "the refresh should have cleaned its CDC rows"
    );

    db.execute(&format!(
        "SELECT pgtrickle.restore_from_snapshot('snap_restore_st', '{snapshot}')"
    ))
    .await;
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'snap_restore_st'",
        )
        .await;
    assert!(
        needs_reinit,
        "restoring behind cleaned CDC history must reinitialize"
    );

    db.refresh_st("snap_restore_st").await;
    db.assert_st_matches_query("public.snap_restore_st", query)
        .await;
    let needs_reinit: bool = db
        .query_scalar(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'snap_restore_st'",
        )
        .await;
    assert!(
        !needs_reinit,
        "the successful full refresh should clear reinit state"
    );
}

#[tokio::test]
async fn test_snapshot_restore_behind_frontier_with_retained_cdc_reinitializes() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE retained_snap_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE retained_snap_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO retained_snap_left VALUES (1, 2), (1, 2), (2, 2), (2, 2)",
        "INSERT INTO retained_snap_right VALUES (1, 'initial'), (2, 'untouched')",
        "SELECT pgtrickle.create_stream_table(name => 'retained_snap_join', query => 'SELECT l.id, g.value, r.label FROM retained_snap_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN retained_snap_right r ON r.id = l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
        "SELECT pgtrickle.create_stream_table(name => 'retained_snap_sibling', query => 'SELECT id, label FROM retained_snap_right', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ])
    .await;
    let root = "public.retained_snap_join";
    let query = "SELECT l.id, g.value, r.label FROM retained_snap_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN retained_snap_right r ON r.id = l.id";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let sibling = "public.retained_snap_sibling";
    let sibling_digest = reference_clients::graph_digest(&db.pool, sibling).await;
    reference_clients::refresh_graph(&db.pool, sibling, &sibling_digest).await;
    for label in ["warm", "exact"] {
        sqlx::query("UPDATE retained_snap_right SET label = $1 WHERE id = 1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("warm the rowwise join baseline");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    }
    let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'retained_snap_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(strategy, "explicit_dml_exact_join");

    let frontier_sql = "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'retained_snap_join'";
    let snapshot_frontier: String = db.query_scalar(frontier_sql).await;
    let snapshot: String = db
        .query_scalar("SELECT pgtrickle.snapshot_stream_table('retained_snap_join')")
        .await;
    sqlx::query("UPDATE retained_snap_right SET label = 'newer' WHERE id = 1")
        .execute(&db.pool)
        .await
        .expect("advance source beyond snapshot");
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;

    let source_oid = db.table_oid("retained_snap_right").await;
    let old_lsn: String = sqlx::query_scalar("SELECT ($1::jsonb->'sources'->$2->>'lsn')::text")
        .bind(&snapshot_frontier)
        .bind(source_oid.to_string())
        .fetch_one(&db.pool)
        .await
        .expect("read snapshot source frontier");
    let source_buffer: String = db
        .query_scalar(&format!(
            "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), \
             'changes_' || coalesce(source_stable_name, source_relid::text)) \
             FROM pgtrickle.pgt_change_tracking WHERE source_relid = {source_oid}"
        ))
        .await;
    let retained_sql = sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {source_buffer} WHERE lsn > $1::pg_lsn"
    ));
    let retained_after_refresh: i64 = sqlx::query_scalar(retained_sql)
        .bind(&old_lsn)
        .fetch_one(&db.pool)
        .await
        .expect("inspect CDC retained for lagging sibling");
    assert!(
        retained_after_refresh > 0,
        "the sibling's old frontier must retain changes beyond the snapshot"
    );

    sqlx::query("SELECT pgtrickle.restore_from_snapshot('retained_snap_join', $1)")
        .bind(&snapshot)
        .execute(&db.pool)
        .await
        .expect("restore the older snapshot");
    let needs_reinit: bool = db
        .query_scalar("SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'retained_snap_join'")
        .await;
    assert!(
        needs_reinit,
        "a backward source frontier requires reinitialization"
    );
    let retained_before_reinit: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {source_buffer} WHERE lsn > $1::pg_lsn"
    )))
    .bind(&old_lsn)
    .fetch_one(&db.pool)
    .await
    .expect("confirm CDC remains available until reinitialization");
    assert!(retained_before_reinit > 0);

    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let action: String = db.query_scalar("SELECT action FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'retained_snap_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(action, "REINITIALIZE");
    db.assert_st_matches_query("retained_snap_join", query)
        .await;
    let row_count: i64 = db
        .query_scalar("SELECT count(*) FROM retained_snap_join")
        .await;
    assert_eq!(row_count, 8, "reinitialization preserves duplicate rows");

    let digest = reference_clients::graph_digest(&db.pool, root).await;
    // The protected REINITIALIZE establishes an exact baseline for this
    // persisted query identity, so the first and later differentials qualify.
    for label in ["rewarm", "resumed"] {
        sqlx::query("UPDATE retained_snap_right SET label = $1 WHERE id = 1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate after snapshot recovery");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'retained_snap_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, "explicit_dml_exact_join");
        db.assert_st_matches_query("retained_snap_join", query)
            .await;
    }
}

/// IMMEDIATE tables have no deferred history with which to replay a rewind.
/// A rejected restore must not replace visible rows or disable future IVM.
#[tokio::test]
async fn test_snapshot_restore_immediate_rejects_rewind_without_mutating_state() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE snap_imm_source (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO snap_imm_source VALUES (1)").await;
    let query = "SELECT id FROM snap_imm_source";
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
         name => 'snap_imm_st', query => 'SELECT id FROM snap_imm_source',\
         schedule => NULL, refresh_mode => 'IMMEDIATE')",
    )
    .await;
    let snapshot: String = db
        .query_scalar("SELECT pgtrickle.snapshot_stream_table('snap_imm_st')")
        .await;

    db.execute("INSERT INTO snap_imm_source VALUES (2)").await;
    db.assert_st_matches_query("snap_imm_st", query).await;
    let before_rows: String = db
        .query_scalar("SELECT array_agg(id ORDER BY id)::text FROM snap_imm_st")
        .await;
    assert_eq!(before_rows, "{1,2}");
    let before_state: String = db
        .query_scalar(
            "SELECT status || ':' || needs_reinit::text
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_imm_st'",
        )
        .await;

    let error = db
        .try_execute(&format!(
            "SELECT pgtrickle.restore_from_snapshot('snap_imm_st', '{snapshot}')"
        ))
        .await
        .expect_err("IMMEDIATE restore must reject an unreplayable historical baseline");
    assert!(
        error.to_string().contains("IMMEDIATE") && error.to_string().contains("reinitialize"),
        "unexpected restore error: {error}"
    );

    let after_rows: String = db
        .query_scalar("SELECT array_agg(id ORDER BY id)::text FROM snap_imm_st")
        .await;
    assert_eq!(
        after_rows, before_rows,
        "rejected restore changed visible rows"
    );
    let after_state: String = db
        .query_scalar(
            "SELECT status || ':' || needs_reinit::text
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'snap_imm_st'",
        )
        .await;
    assert_eq!(after_state, before_state, "rejected restore changed state");

    db.execute("INSERT INTO snap_imm_source VALUES (3)").await;
    db.execute("UPDATE snap_imm_source SET id = 4 WHERE id = 2")
        .await;
    db.execute("DELETE FROM snap_imm_source WHERE id = 1").await;
    db.assert_st_matches_query("snap_imm_st", query).await;
    let rows: String = db
        .query_scalar("SELECT array_agg(id ORDER BY id)::text FROM snap_imm_st")
        .await;
    assert_eq!(rows, "{3,4}");
}

// ══════════════════════════════════════════════════════════════════════
// K1 — Two STs on overlapping sources produce consistent results
// ══════════════════════════════════════════════════════════════════════

/// Two stream tables reading from the same pair of sources via different
/// join paths. After mutations and refresh, both STs must reflect the
/// same underlying data and produce multiset-equal results with their
/// respective defining queries.
#[tokio::test]
async fn test_cross_source_two_st_overlapping_sources() {
    let db = E2eDb::new().await.with_extension().await;

    // Two source tables with a foreign-key relationship
    db.execute("CREATE TABLE ks_orders (id INT PRIMARY KEY, customer TEXT, amount NUMERIC)")
        .await;
    db.execute(
        "CREATE TABLE ks_items (id INT PRIMARY KEY, order_id INT REFERENCES ks_orders(id), \
         product TEXT, qty INT)",
    )
    .await;

    db.execute(
        "INSERT INTO ks_orders VALUES \
         (1, 'Alice', 100), (2, 'Bob', 200), (3, 'Charlie', 300)",
    )
    .await;
    db.execute(
        "INSERT INTO ks_items VALUES \
         (1, 1, 'Widget', 2), (2, 1, 'Gadget', 1), \
         (3, 2, 'Widget', 5), (4, 3, 'Doohickey', 3)",
    )
    .await;

    // ST-A: total amount per customer (from orders only)
    let q_a = "SELECT customer, SUM(amount) AS total FROM ks_orders GROUP BY customer";
    db.create_st("ks_st_a", q_a, "1m", "DIFFERENTIAL").await;

    // ST-B: order details with items (join of both sources)
    let q_b = "SELECT o.id AS order_id, o.customer, i.product, i.qty \
               FROM ks_orders o JOIN ks_items i ON o.id = i.order_id";
    db.create_st("ks_st_b", q_b, "1m", "DIFFERENTIAL").await;

    // Verify initial state
    assert_eq!(db.count("public.ks_st_a").await, 3); // 3 customers
    assert_eq!(db.count("public.ks_st_b").await, 4); // 4 item rows

    // Mutate both sources
    db.execute("UPDATE ks_orders SET amount = 150 WHERE id = 1")
        .await;
    db.execute("INSERT INTO ks_orders VALUES (4, 'Diana', 400)")
        .await;
    db.execute("INSERT INTO ks_items VALUES (5, 4, 'Sprocket', 10)")
        .await;
    db.execute("DELETE FROM ks_items WHERE id = 2").await; // Remove Gadget

    // Refresh both STs
    db.refresh_st("ks_st_a").await;
    db.refresh_st("ks_st_b").await;

    // Both must match their defining queries exactly
    db.assert_st_matches_query("public.ks_st_a", q_a).await;
    db.assert_st_matches_query("public.ks_st_b", q_b).await;

    // Cross-check: the set of customers in ST-A must be a superset of
    // those in ST-B (every order with items has a customer row).
    let orphan_count: i64 = db
        .query_scalar(
            "SELECT count(*) FROM ( \
                SELECT DISTINCT customer FROM public.ks_st_b \
                EXCEPT \
                SELECT customer FROM public.ks_st_a \
             ) x",
        )
        .await;
    assert_eq!(
        orphan_count, 0,
        "Every customer in ST-B must appear in ST-A"
    );
}

// ══════════════════════════════════════════════════════════════════════
// K2 — Diamond topology: two paths from shared source converge
// ══════════════════════════════════════════════════════════════════════

/// Diamond pattern:
///   src_products ──┬── st_expensive (price > 50)
///                  └── st_cheap     (price <= 50)
///
/// After mutations, refreshing both and then checking that the UNION
/// of st_expensive + st_cheap equals the full source.
#[tokio::test]
async fn test_cross_source_diamond_convergence() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ks_products (id INT PRIMARY KEY, name TEXT, price NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO ks_products VALUES \
         (1, 'Pen', 10), (2, 'Notebook', 30), (3, 'Laptop', 999), \
         (4, 'Mouse', 25), (5, 'Monitor', 300)",
    )
    .await;

    let q_exp = "SELECT id, name, price FROM ks_products WHERE price > 50";
    let q_chp = "SELECT id, name, price FROM ks_products WHERE price <= 50";

    db.create_st("ks_expensive", q_exp, "1m", "DIFFERENTIAL")
        .await;
    db.create_st("ks_cheap", q_chp, "1m", "DIFFERENTIAL").await;

    // Initial: 2 expensive (Laptop, Monitor), 3 cheap (Pen, Notebook, Mouse)
    assert_eq!(db.count("public.ks_expensive").await, 2);
    assert_eq!(db.count("public.ks_cheap").await, 3);

    // Mutate: change a cheap item to expensive, add one, delete one
    db.execute("UPDATE ks_products SET price = 75 WHERE id = 2") // Notebook 30→75
        .await;
    db.execute("INSERT INTO ks_products VALUES (6, 'Cable', 5)")
        .await;
    db.execute("DELETE FROM ks_products WHERE id = 4").await; // Remove Mouse

    db.refresh_st("ks_expensive").await;
    db.refresh_st("ks_cheap").await;

    // Each ST must match its defining query
    db.assert_st_matches_query("public.ks_expensive", q_exp)
        .await;
    db.assert_st_matches_query("public.ks_cheap", q_chp).await;

    // Cross-source invariant: UNION ALL of both STs must equal the full source
    let union_matches: bool = db
        .query_scalar(
            "SELECT NOT EXISTS ( \
                (SELECT id, name, price FROM public.ks_expensive \
                 UNION ALL \
                 SELECT id, name, price FROM public.ks_cheap \
                 EXCEPT \
                 SELECT id, name, price FROM ks_products) \
                UNION ALL \
                (SELECT id, name, price FROM ks_products \
                 EXCEPT \
                 (SELECT id, name, price FROM public.ks_expensive \
                  UNION ALL \
                  SELECT id, name, price FROM public.ks_cheap)) \
            )",
        )
        .await;
    assert!(
        union_matches,
        "UNION ALL of expensive + cheap must equal full source"
    );
}

// ══════════════════════════════════════════════════════════════════════
// K3 — Interleaved mutations across sources + serial refreshes converge
// ══════════════════════════════════════════════════════════════════════

/// Three source tables joined in a single ST. Mutations are interleaved
/// across sources in multiple rounds, with a refresh after each round.
/// After every refresh the ST must match its defining query.
#[tokio::test]
async fn test_cross_source_interleaved_mutations_converge() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ks_dept (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("CREATE TABLE ks_emp (id INT PRIMARY KEY, dept_id INT, name TEXT, salary INT)")
        .await;
    db.execute("CREATE TABLE ks_bonus (emp_id INT PRIMARY KEY, bonus INT)")
        .await;

    db.execute("INSERT INTO ks_dept VALUES (1, 'Eng'), (2, 'Sales')")
        .await;
    db.execute(
        "INSERT INTO ks_emp VALUES \
         (1, 1, 'Alice', 100), (2, 1, 'Bob', 120), (3, 2, 'Charlie', 90)",
    )
    .await;
    db.execute("INSERT INTO ks_bonus VALUES (1, 10), (2, 15), (3, 5)")
        .await;

    let query = "SELECT d.name AS dept, e.name AS emp, e.salary + COALESCE(b.bonus, 0) AS total \
                 FROM ks_emp e \
                 JOIN ks_dept d ON e.dept_id = d.id \
                 LEFT JOIN ks_bonus b ON e.id = b.emp_id";

    db.create_st("ks_payroll", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("public.ks_payroll", query).await;

    // Round 1: Add a department and move an employee
    db.execute("INSERT INTO ks_dept VALUES (3, 'HR')").await;
    db.execute("UPDATE ks_emp SET dept_id = 3 WHERE id = 3") // Charlie → HR
        .await;

    db.refresh_st("ks_payroll").await;
    db.assert_st_matches_query("public.ks_payroll", query).await;

    // Round 2: Change salaries and bonuses
    db.execute("UPDATE ks_emp SET salary = 130 WHERE id = 2") // Bob raise
        .await;
    db.execute("UPDATE ks_bonus SET bonus = 20 WHERE emp_id = 1") // Alice bonus up
        .await;
    db.execute("INSERT INTO ks_emp VALUES (4, 2, 'Diana', 95)")
        .await; // No bonus yet

    db.refresh_st("ks_payroll").await;
    db.assert_st_matches_query("public.ks_payroll", query).await;

    // Round 3: Delete across all three sources
    db.execute("DELETE FROM ks_bonus WHERE emp_id = 3").await; // Charlie loses bonus
    db.execute("DELETE FROM ks_emp WHERE id = 2").await; // Bob leaves
    db.execute("DELETE FROM ks_dept WHERE id = 2").await; // Sales dissolved (Diana orphaned from join)

    db.refresh_st("ks_payroll").await;
    db.assert_st_matches_query("public.ks_payroll", query).await;

    // Final count: only employees whose dept still exists
    let final_count = db.count("public.ks_payroll").await;
    let expected: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM ({query}) _q"))
        .await;
    assert_eq!(final_count, expected);
}

// ══════════════════════════════════════════════════════════════════════
// K4 — Atomic diamond consistency: multi-ST snapshot coherence
// ══════════════════════════════════════════════════════════════════════

/// Two STs with `diamond_consistency = 'atomic'` on the same source.
/// After mutations, both are refreshed and must reflect the exact same
/// snapshot of the underlying source (verified by cross-ST invariant).
#[tokio::test]
async fn test_cross_source_atomic_diamond_snapshot() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ks_ledger (id INT PRIMARY KEY, account TEXT, amount INT)")
        .await;
    db.execute(
        "INSERT INTO ks_ledger VALUES \
         (1, 'A', 100), (2, 'A', -30), (3, 'B', 200), (4, 'B', -50)",
    )
    .await;

    // ST for per-account balance (aggregate)
    let q_bal = "SELECT account, SUM(amount) AS balance FROM ks_ledger GROUP BY account";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('ks_balance', \
         $${q_bal}$$, '1m', 'DIFFERENTIAL', true, 'atomic')"
    ))
    .await;

    // ST for total across all accounts (scalar aggregate)
    let q_tot = "SELECT SUM(amount) AS grand_total FROM ks_ledger";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('ks_grand_total', \
         $${q_tot}$$, '1m', 'DIFFERENTIAL', true, 'atomic')"
    ))
    .await;

    // Cross-check invariant: sum of per-account balances == grand total
    async fn check_invariant(db: &E2eDb) {
        let sum_balances: i64 = db
            .query_scalar("SELECT COALESCE(SUM(balance), 0)::bigint FROM public.ks_balance")
            .await;
        let grand_total: i64 = db
            .query_scalar("SELECT COALESCE(grand_total, 0)::bigint FROM public.ks_grand_total")
            .await;
        assert_eq!(
            sum_balances, grand_total,
            "Sum of balances ({}) must equal grand total ({})",
            sum_balances, grand_total,
        );
    }

    check_invariant(&db).await;

    // Mutate: transfer between accounts + new entry
    db.execute("INSERT INTO ks_ledger VALUES (5, 'A', -20), (6, 'B', 20)") // Transfer A→B
        .await;
    db.execute("INSERT INTO ks_ledger VALUES (7, 'C', 500)") // New account
        .await;

    db.refresh_st("ks_balance").await;
    db.refresh_st("ks_grand_total").await;

    // Both STs must match their queries
    db.assert_st_matches_query("public.ks_balance", q_bal).await;
    db.assert_st_matches_query("public.ks_grand_total", q_tot)
        .await;

    // Cross-ST invariant still holds
    check_invariant(&db).await;
}

// ══════════════════════════════════════════════════════════════════════
// K5 — Multi-round stress: repeated mutations + refresh cycles
// ══════════════════════════════════════════════════════════════════════

/// 10 rounds of random-ish mutations on two joined sources, verifying
/// ST correctness after each refresh. Tests that incremental state
/// doesn't accumulate drift over many cycles.
#[tokio::test]
async fn test_cross_source_multi_round_no_drift() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ks_regions (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("CREATE TABLE ks_sales (id SERIAL PRIMARY KEY, region_id INT, revenue INT)")
        .await;

    db.execute("INSERT INTO ks_regions VALUES (1, 'North'), (2, 'South'), (3, 'East')")
        .await;
    db.execute(
        "INSERT INTO ks_sales (region_id, revenue) \
         SELECT (g % 3) + 1, g * 10 FROM generate_series(1, 30) g",
    )
    .await;

    let query = "SELECT r.name AS region, SUM(s.revenue) AS total_revenue \
                 FROM ks_sales s JOIN ks_regions r ON s.region_id = r.id \
                 GROUP BY r.name";

    db.create_st("ks_rev_summary", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("public.ks_rev_summary", query)
        .await;

    for round in 1..=10 {
        // Each round: insert some sales, update some, delete some
        let offset = round * 100;
        db.execute(&format!(
            "INSERT INTO ks_sales (region_id, revenue) \
             SELECT (g % 3) + 1, {offset} + g FROM generate_series(1, 5) g"
        ))
        .await;

        db.execute(&format!(
            "UPDATE ks_sales SET revenue = revenue + 1 WHERE id % 7 = {round}"
        ))
        .await;

        db.execute(&format!(
            "DELETE FROM ks_sales WHERE id IN ( \
                SELECT id FROM ks_sales WHERE region_id = ({round} % 3) + 1 \
                ORDER BY id LIMIT 2 \
             )"
        ))
        .await;

        db.refresh_st("ks_rev_summary").await;
        db.assert_st_matches_query("public.ks_rev_summary", query)
            .await;
    }
}
