//! Graph snapshots must include pending changes from keyless stream-table leaves.

mod e2e;
#[allow(dead_code)]
#[path = "conformance/reference_clients.rs"]
mod reference_clients;

use e2e::E2eDb;

#[tokio::test]
async fn test_graph_no_data_join_uses_defining_owner_search_path() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE ROLE graph_path_owner NOLOGIN",
        "GRANT pgtrickle_admin, pgtrickle_operator TO graph_path_owner",
        "GRANT EXECUTE ON FUNCTION pgtrickle.refresh_graph_strict(regclass[], bytea, text) TO graph_path_owner",
        "CREATE SCHEMA graph_path_private AUTHORIZATION graph_path_owner",
        "CREATE TABLE graph_path_private.path_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE graph_path_private.path_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO graph_path_private.path_left VALUES (1, 2), (1, 2)",
        "INSERT INTO graph_path_private.path_right VALUES (1, 'private')",
        "GRANT SELECT, MAINTAIN ON graph_path_private.path_left, graph_path_private.path_right TO graph_path_owner",
        "CREATE TABLE public.path_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE public.path_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO public.path_left VALUES (9, 1)",
        "INSERT INTO public.path_right VALUES (9, 'decoy')",
    ]).await;
    let mut setup = db.pool.begin().await.expect("begin owner setup");
    sqlx::raw_sql(
        "SET LOCAL ROLE graph_path_owner;
         SET LOCAL search_path = graph_path_private, pg_catalog;
         SELECT pgtrickle.create_stream_table(name => 'graph_path_private.path_join', query => 'SELECT l.id, g.value, r.label FROM path_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN path_right r ON r.id = l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL');
         SELECT pgtrickle.create_stream_table(name => 'graph_path_private.path_child', query => 'SELECT id, value, label FROM path_join', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ).execute(&mut *setup).await.expect("create graph under defining owner path");
    setup.commit().await.expect("commit owner setup");
    let saved_path: String = db.query_scalar("SELECT defining_search_path FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'graph_path_private' AND pgt_name = 'path_join'").await;
    assert_eq!(saved_path, "graph_path_private, pg_catalog");

    let root = "graph_path_private.path_child";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let mut tx = db.pool.begin().await.expect("begin no-data refresh");
    sqlx::raw_sql("SET LOCAL ROLE graph_path_owner; SET LOCAL search_path = public, pg_catalog")
        .execute(&mut *tx)
        .await
        .expect("set caller role and path");
    let no_data: bool = sqlx::query_scalar(
        "SELECT count(*) = 2 AND bool_and(value->>'result_class' = 'NO_DATA') FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR') r CROSS JOIN LATERAL jsonb_each(r.node_results)",
    ).bind(root).bind(&digest).fetch_one(&mut *tx).await.expect("refresh no-data graph with owner path");
    assert!(no_data);
    let (role, path): (String, String) =
        sqlx::query_as("SELECT current_user::text, current_setting('search_path')")
            .fetch_one(&mut *tx)
            .await
            .expect("read caller context after refresh");
    assert_eq!(role, "graph_path_owner");
    assert_eq!(path, "public, pg_catalog");
    tx.commit().await.expect("commit no-data refresh");

    let expected = "SELECT l.id, g.value, r.label FROM graph_path_private.path_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN graph_path_private.path_right r ON r.id = l.id";
    for table in ["graph_path_private.path_join", root] {
        db.assert_st_matches_query(table, expected).await;
        let rows: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM {table}"))
            .await;
        assert_eq!(rows, 4, "duplicate multiplicity in {table}");
    }
    db.execute("UPDATE graph_path_private.path_right SET label = 'changed'")
        .await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    for table in ["graph_path_private.path_join", root] {
        db.assert_st_matches_query(table, expected).await;
    }

    let before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'path_join'",
        )
        .await;
    db.execute("REVOKE SELECT ON graph_path_private.path_right FROM graph_path_owner")
        .await;
    db.execute("UPDATE graph_path_private.path_right SET label = 'denied'")
        .await;
    let mut denied = db.pool.begin().await.expect("begin denied refresh");
    sqlx::raw_sql("SET LOCAL ROLE graph_path_owner; SET LOCAL search_path = public, pg_catalog; SAVEPOINT before_denied")
        .execute(&mut *denied).await.expect("set denied caller context");
    let error = sqlx::query("SELECT graph_refresh_id FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')")
        .bind(root).bind(&digest).execute(&mut *denied).await.expect_err("owner without source access must be rejected");
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("0A000")
    );
    assert!(error.to_string().contains("PGT_EXT_GRAPH_INVALID"));
    sqlx::query("ROLLBACK TO SAVEPOINT before_denied")
        .execute(&mut *denied)
        .await
        .expect("recover denied refresh");
    let (role, path): (String, String) =
        sqlx::query_as("SELECT current_user::text, current_setting('search_path')")
            .fetch_one(&mut *denied)
            .await
            .expect("read caller context after error");
    assert_eq!(role, "graph_path_owner");
    assert_eq!(path, "public, pg_catalog");
    denied
        .commit()
        .await
        .expect("commit denied caller transaction");
    let after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'path_join'",
        )
        .await;
    assert_eq!(after, before, "denied refresh must not advance frontier");
    let label: String = db
        .query_scalar("SELECT min(label) FROM graph_path_private.path_child")
        .await;
    assert_eq!(label, "changed");
}

#[tokio::test]
async fn test_graph_small_projection_delta_preserves_temporal_null_duplicates() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql("CREATE TABLE temporal_rows(value text, day date, local_stamp timestamp, stamp timestamptz);
        INSERT INTO temporal_rows VALUES
        (NULL, '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00'),
        (NULL, '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00'),
        ('old', '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00');
        CREATE TABLE temporal_dim(id int)")
        .execute(&db.pool).await.expect("create temporal sources");
    let query = "SELECT r.value, r.day, r.local_stamp, r.stamp, CASE WHEN r.value IS NULL THEN 0 ELSE 1 END AS priority FROM temporal_leaf r LEFT JOIN temporal_unused d ON false";
    for (name, query) in [
        (
            "temporal_leaf",
            "SELECT value, day, local_stamp, stamp FROM temporal_rows",
        ),
        ("temporal_unused", "SELECT id FROM temporal_dim"),
        ("temporal_project", query),
        (
            "temporal_terminal",
            "SELECT value, day, local_stamp, stamp, priority FROM temporal_project",
        ),
    ] {
        sqlx::query("SELECT pgtrickle.create_stream_table(name => $1, query => $2, schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
            .bind(name).bind(query).execute(&db.pool).await.expect("create temporal graph");
    }
    let root = "public.temporal_terminal";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    db.execute("UPDATE temporal_rows SET value = 'warm' WHERE value = 'old'")
        .await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let contract = reference_clients::stream_contract_digest(&db.pool, root).await;
    let consumer = reference_clients::register(&db.pool, root, root, &contract).await;
    let mut tx = db.pool.begin().await.expect("begin temporal baseline");
    let (token, _) = reference_clients::begin_resnapshot(&mut *tx, &consumer.consumer_id).await;
    reference_clients::ack_resnapshot(&mut *tx, &consumer.consumer_id, &token).await;
    tx.commit().await.expect("commit temporal baseline");
    db.execute("DELETE FROM temporal_rows WHERE ctid IN (SELECT ctid FROM temporal_rows WHERE value IS NULL LIMIT 1)").await;
    db.execute("UPDATE temporal_rows SET value = 'new' WHERE value = 'warm'")
        .await;
    let mut tx = db.pool.begin().await.expect("begin temporal refresh");
    sqlx::query("SET LOCAL TimeZone = 'Pacific/Auckland'")
        .execute(&mut *tx)
        .await
        .expect("change presentation timezone");
    reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
    // Batched source discovery must hold both base relation locks, in
    // addition to the upstream metadata locks, through graph commit.
    let locked_sources: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT relation)::bigint FROM pg_catalog.pg_locks
         WHERE pid = pg_backend_pid() AND locktype = 'relation' AND granted
           AND mode = 'ShareLock'
           AND relation IN ('public.temporal_rows'::regclass, 'public.temporal_dim'::regclass)",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read graph base relation locks");
    assert_eq!(locked_sources, 2);

    // Every upstream metadata row must remain locked until graph commit.
    for name in ["temporal_leaf", "temporal_unused", "temporal_project"] {
        let error = sqlx::query_scalar::<_, i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables
             WHERE pgt_schema = 'public' AND pgt_name = $1 FOR UPDATE NOWAIT",
        )
        .bind(name)
        .fetch_one(&db.pool)
        .await
        .expect_err("graph must hold upstream metadata locks");
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("55P03"),
            "unexpected metadata lock result for {name}: {error}"
        );
    }

    let strategy: String = sqlx::query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'temporal_project' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1")
        .fetch_one(&mut *tx).await.expect("read projection strategy");
    assert_eq!(strategy, "reconciliation_delta");
    let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
    let rows: Vec<(String, Option<String>, String, String, String, i32)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT action, value, day::text, local_stamp::text, (stamp AT TIME ZONE 'UTC')::text, priority FROM {} WHERE batch_token = $1 ORDER BY action, value NULLS FIRST", consumer.delta_relation)))
        .bind(batch.batch_token).fetch_all(&mut *tx).await.expect("read complete temporal delta");
    let expected = [
        ("DELETE", None, 0),
        ("DELETE", Some("warm"), 1),
        ("INSERT", Some("new"), 1),
    ]
    .into_iter()
    .map(|(action, value, priority)| {
        (
            action.to_string(),
            value.map(str::to_string),
            "2026-01-02".to_string(),
            "2026-01-02 03:04:05".to_string(),
            "2026-01-02 03:04:05".to_string(),
            priority,
        )
    })
    .collect::<Vec<_>>();
    assert_eq!(batch.mode, "EXACT");
    assert_eq!(batch.row_count, 3);
    assert_eq!(rows, expected);
    reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await;
    tx.commit()
        .await
        .expect("commit temporal refresh and acknowledgement");
    db.assert_st_matches_query("temporal_project", query).await;
    db.assert_st_matches_query("temporal_terminal", query).await;
}

#[tokio::test]
async fn test_graph_join_keeps_row_security_admission_barrier_after_reconciled_baseline() {
    const QUERY: &str =
        "SELECT l.id, r.label FROM public.rls_left l JOIN public.rls_right r USING (id)";
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE ROLE graph_rls_reader").await;
    sqlx::raw_sql(
        "CREATE TABLE rls_left(id int NOT NULL);
         CREATE TABLE rls_right(id int NOT NULL, label text NOT NULL);
         CREATE TABLE rls_hidden(id int NOT NULL);
         INSERT INTO rls_left VALUES (1), (2);
         INSERT INTO rls_right VALUES (1,'old'), (2,'old');
         ALTER TABLE rls_left ENABLE ROW LEVEL SECURITY;
         CREATE POLICY visible_rows ON rls_left FOR SELECT USING
             (NOT EXISTS (SELECT 1 FROM public.rls_hidden h WHERE h.id = rls_left.id));
         GRANT USAGE ON SCHEMA public, pgtrickle TO graph_rls_reader;
         GRANT SELECT ON rls_left, rls_right, rls_hidden TO graph_rls_reader",
    )
    .execute(&db.pool)
    .await
    .expect("create policy-controlled inputs");
    sqlx::query("SELECT pgtrickle.create_stream_table(name => 'rls_join', query => $1, schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
        .bind(QUERY).execute(&db.pool).await.expect("create row-security graph");
    let root = "public.rls_join";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    db.execute("UPDATE rls_right SET label = 'warm'").await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rls_join'",
        )
        .await;
    db.execute("ALTER TABLE rls_join OWNER TO graph_rls_reader")
        .await;
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    // This policy dependency is absent from the defining SQL's captured delta.
    db.execute("INSERT INTO rls_hidden VALUES (1)").await;
    db.execute("UPDATE rls_right SET label = 'new' WHERE id = 2")
        .await;
    let error = sqlx::query("SELECT graph_refresh_id FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')")
        .bind(root).bind(&digest).execute(&db.pool).await.expect_err("effective RLS must retain its admission barrier");
    assert_eq!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("0A000")
    );
    assert!(error.to_string().contains("row-level security"));
    let actual: Vec<(i32, String)> = sqlx::query_as("SELECT id, label FROM rls_join ORDER BY id")
        .fetch_all(&db.pool)
        .await
        .expect("read materialized policy result");
    let mut tx = db.pool.begin().await.expect("begin owner reference query");
    sqlx::query("SET LOCAL ROLE graph_rls_reader")
        .execute(&mut *tx)
        .await
        .expect("assume defining owner");
    let mut expected: Vec<(i32, String)> = sqlx::query_as(QUERY)
        .fetch_all(&mut *tx)
        .await
        .expect("evaluate complete policy-controlled query");
    expected.sort();
    tx.rollback().await.expect("restore reference role");
    assert_eq!(expected, vec![(2, "new".to_string())]);
    assert_eq!(
        actual,
        vec![(1, "warm".to_string()), (2, "warm".to_string())]
    );
    let after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rls_join'",
        )
        .await;
    assert_eq!(
        after, before,
        "rejected policy change must not advance the frontier"
    );
}

#[tokio::test]
async fn test_graph_rowwise_join_reconciles_stale_contract_baseline() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE baseline_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE baseline_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO baseline_left VALUES (1, 2)",
        "INSERT INTO baseline_right VALUES (1, 'old')",
        "SELECT pgtrickle.create_stream_table(name => 'baseline_join', query => 'SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ]).await;
    let root = "public.baseline_join";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    for (label, stale, expected) in [
        ("warm", false, "explicit_dml_reconciled"),
        ("current", false, "explicit_dml_exact_join"),
        ("after_idle", false, "explicit_dml_exact_join"),
        ("after_many_idle", false, "explicit_dml_exact_join"),
        ("stale", true, "explicit_dml_reconciled"),
        ("restored", false, "explicit_dml_exact_join"),
    ] {
        let idle_passes = match label {
            "after_idle" => 1,
            "after_many_idle" => 50,
            _ => 0,
        };
        for _ in 0..idle_passes {
            reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
            let proof: String = db
                .query_scalar(
                    "SELECT h.action || '/' || h.merge_strategy_used
                     FROM pgtrickle.pgt_refresh_history h
                     JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
                     WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED'
                     ORDER BY h.refresh_id DESC LIMIT 1",
                )
                .await;
            assert_eq!(proof, "DIFFERENTIAL/graph_join_verified");
        }
        if stale {
            db.execute("UPDATE pgtrickle.pgt_refresh_history SET contract_generation = contract_generation - 1 WHERE refresh_id = (SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED')").await;
        }
        sqlx::query("UPDATE baseline_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate source");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected, "label={label}");
        db.assert_st_matches_query("baseline_join", "SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id").await;
    }
    db.execute("DELETE FROM pgtrickle.pgt_refresh_history WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'baseline_join')").await;
    for (label, expected) in [
        ("history_missing", "explicit_dml_reconciled"),
        ("history_restored", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE baseline_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate source after history removal");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected, "label={label}");
        db.assert_st_matches_query("baseline_join", "SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id").await;
    }
    db.execute("UPDATE pgtrickle.pgt_refresh_history SET contract_generation = NULL WHERE refresh_id = (SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED')").await;
    sqlx::query("UPDATE baseline_right SET label = $1")
        .bind("history_legacy")
        .execute(&db.pool)
        .await
        .expect("mutate source after legacy history");
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(strategy, "explicit_dml_reconciled");
    db.assert_st_matches_query("baseline_join", "SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id").await;
    db.execute("UPDATE pgtrickle.pgt_refresh_history SET status = 'FAILED' WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'baseline_join')").await;
    for (label, expected) in [
        ("history_incomplete", "explicit_dml_reconciled"),
        ("history_recovered", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE baseline_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate source after incomplete history");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected, "label={label}");
        db.assert_st_matches_query("baseline_join", "SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id").await;
    }
    db.execute("ALTER TABLE pgtrickle.pgt_refresh_history DROP COLUMN contract_generation")
        .await;
    for label in ["legacy_column_missing_1", "legacy_column_missing_2"] {
        sqlx::query("UPDATE baseline_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate source with legacy history schema");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, "explicit_dml_reconciled", "label={label}");
        db.assert_st_matches_query("baseline_join", "SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id").await;
    }
    db.execute("ALTER TABLE pgtrickle.pgt_refresh_history ADD COLUMN contract_generation bigint")
        .await;
    for (label, expected) in [
        ("history_column_restored", "explicit_dml_reconciled"),
        ("history_column_rebound", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE baseline_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate source after history schema restoration");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'baseline_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected, "label={label}");
        db.assert_st_matches_query("baseline_join", "SELECT l.id, g.value, r.label FROM baseline_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN baseline_right r ON r.id = l.id").await;
    }
}

#[tokio::test]
async fn test_graph_rowwise_join_query_alter_replaces_storage_and_refreshes() {
    async fn refresh_without_full(pool: &sqlx::PgPool) {
        let mut tx = pool.begin().await.expect("begin differential refresh");
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *tx)
            .await
            .expect("forbid FULL fallback");
        sqlx::query("SELECT pgtrickle.refresh_stream_table('alter_join_st')")
            .execute(&mut *tx)
            .await
            .expect("refresh without FULL fallback");
        tx.commit().await.expect("commit differential refresh");
    }

    async fn refresh_graph_without_full(pool: &sqlx::PgPool) {
        let root = "public.alter_join_st";
        let digest = reference_clients::graph_digest(pool, root).await;
        reference_clients::refresh_graph_without_full(pool, root, &digest).await;
    }

    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE alter_join_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE alter_join_old_right (id int NOT NULL, label text NOT NULL)",
        "CREATE TABLE alter_join_new_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO alter_join_left VALUES (1, 2), (1, 2)",
        "INSERT INTO alter_join_old_right VALUES (1, 'old')",
        "INSERT INTO alter_join_new_right VALUES (1, 'new')",
        "SELECT pgtrickle.create_stream_table(name => 'alter_join_st', query => 'SELECT l.id, g.value, r.label FROM alter_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN alter_join_old_right r ON r.id = l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'MANAGED')",
    ])
    .await;
    let old_query = "SELECT l.id, g.value, r.label FROM alter_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN alter_join_old_right r ON r.id = l.id";
    let new_query = "SELECT l.id, g.value, r.label FROM alter_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN alter_join_new_right r ON r.id = l.id";
    db.refresh_st("alter_join_st").await;
    db.assert_st_matches_query("alter_join_st", old_query).await;

    let (old_relid, old_generation): (i64, i64) = sqlx::query_as(
        "SELECT pgt_relid::bigint, contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'alter_join_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read original storage contract");
    db.execute(&format!(
        "SELECT pgtrickle.alter_stream_table('alter_join_st', query => $${new_query}$$)"
    ))
    .await;
    let (new_relid, new_generation): (i64, i64) = sqlx::query_as(
        "SELECT pgt_relid::bigint, contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'alter_join_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read rebuilt storage contract");
    assert_ne!(new_relid, old_relid, "query alter replaces stream storage");
    assert!(
        new_generation > old_generation,
        "query alter advances the contract generation"
    );
    let alter_history_generation: i64 = db.query_scalar("SELECT h.contract_generation FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'alter_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert!(
        alter_history_generation < new_generation,
        "the rebuild history cannot authorize baseline reuse under the new storage generation"
    );
    db.assert_st_matches_query("alter_join_st", new_query).await;
    let row_count: i64 = db
        .query_scalar("SELECT count(*) FROM alter_join_st WHERE label = 'new'")
        .await;
    assert_eq!(row_count, 4, "the rebuilt query preserves duplicate rows");

    // Query alteration requires MANAGED; keep direct-refresh coverage first.
    for label in ["new_warm", "new_exact"] {
        sqlx::query("UPDATE alter_join_new_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate new defining source");
        refresh_without_full(&db.pool).await;
        let strategy: String = db.query_scalar("SELECT h.merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'alter_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        if label == "new_warm" {
            assert_eq!(strategy, "explicit_dml_reconciled");
        }
        let history_generation: i64 = db.query_scalar("SELECT h.contract_generation FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'alter_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(history_generation, new_generation);
        db.assert_st_matches_query("alter_join_st", new_query).await;
    }

    // The public API switches the altered table to graph refresh.
    let mode: String = db
        .query_scalar(
            "SELECT pgtrickle.set_orchestration_mode('public.alter_join_st'::regclass, 'EXTERNAL')",
        )
        .await;
    assert_eq!(mode, "EXTERNAL");
    let mode_generation: i64 = db.query_scalar(
        "SELECT contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'alter_join_st'",
    ).await;
    assert!(
        mode_generation > new_generation,
        "mode transition advances the ownership contract generation"
    );

    for (label, expected_strategy) in [
        ("graph_warm", "explicit_dml_reconciled"),
        ("graph_exact", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE alter_join_new_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate new defining source");
        refresh_graph_without_full(&db.pool).await;
        let strategy: String = db.query_scalar("SELECT h.merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'alter_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected_strategy, "label={label}");
        let history_generation: i64 = db.query_scalar("SELECT h.contract_generation FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'alter_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(history_generation, mode_generation);
        db.assert_st_matches_query("alter_join_st", new_query).await;
    }
}

#[tokio::test]
async fn test_graph_rowwise_join_failed_refresh_rolls_back_and_recovers() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE failed_join_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE failed_join_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO failed_join_left VALUES (1, 2), (1, 2)",
        "INSERT INTO failed_join_right VALUES (1, 'initial')",
        "SELECT pgtrickle.create_stream_table(name => 'failed_join_st', query => 'SELECT l.id, g.value, r.label FROM failed_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN failed_join_right r ON r.id = l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ])
    .await;
    let root = "public.failed_join_st";
    let query = "SELECT l.id, g.value, r.label FROM failed_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN failed_join_right r ON r.id = l.id";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    for (label, expected) in [
        ("warm", "explicit_dml_reconciled"),
        ("committed", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE failed_join_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate source before failure");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'failed_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected);
    }

    let prior_frontier: String = db
        .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'failed_join_st'")
        .await;
    sqlx::query("UPDATE failed_join_right SET label = 'retry'")
        .execute(&db.pool)
        .await
        .expect("commit source change before injected failure");
    let mut tx = db
        .pool
        .begin()
        .await
        .expect("begin failed refresh transaction");
    for (name, value) in [
        ("pg_trickle.test_chaos_phase", "after_apply"),
        ("pg_trickle.test_chaos_for_table", "failed_join_st"),
    ] {
        sqlx::query("SELECT set_config($1, $2, true)")
            .bind(name)
            .bind(value)
            .execute(&mut *tx)
            .await
            .expect("set transaction-local refresh failpoint");
    }
    let failure = sqlx::query(
        "SELECT * FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')",
    )
    .bind(root)
    .bind(&digest)
    .execute(&mut *tx)
    .await
    .expect_err("injected failure after apply must abort the refresh");
    assert!(failure.to_string().contains("PGT_TEST_FAILPOINT_REACHED"));
    assert!(failure.to_string().contains("phase=after_apply"));
    tx.rollback().await.expect("roll back failed refresh");

    let after_failure_frontier: String = db
        .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'failed_join_st'")
        .await;
    assert_eq!(after_failure_frontier, prior_frontier);
    let old_rows: Vec<(i32, i32, String)> =
        sqlx::query_as("SELECT id, value, label FROM failed_join_st ORDER BY id, value, label")
            .fetch_all(&db.pool)
            .await
            .expect("read rows after rollback");
    assert_eq!(
        old_rows,
        vec![
            (1, 1, "committed".into()),
            (1, 1, "committed".into()),
            (1, 2, "committed".into()),
            (1, 2, "committed".into()),
        ]
    );

    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'failed_join_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(strategy, "explicit_dml_exact_join");
    db.assert_st_matches_query("failed_join_st", query).await;
    let new_frontier: String = db
        .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'failed_join_st'")
        .await;
    assert_ne!(
        new_frontier, prior_frontier,
        "recovery advances the committed frontier"
    );
}

#[tokio::test]
async fn test_graph_rowwise_join_delivers_bulk_duplicates_across_mutation_cycles() {
    use std::collections::BTreeMap;
    type Row = (i32, i32, Option<String>);
    const QUERY: &str = "SELECT l.id, g.value, r.label FROM public.point_left l
        CROSS JOIN LATERAL generate_series(1, l.n) g(value)
        JOIN public.point_right r ON r.id = l.id";
    async fn rows(db: &E2eDb, query: &str) -> Vec<Row> {
        let mut rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(query.to_string()))
            .fetch_all(&db.pool)
            .await
            .expect("read complete rowwise result");
        rows.sort();
        rows
    }
    'profiles: for (extra, exact_allowed, reduced_join_limits, nested, three_inputs, predicate) in [
        ("", Some(true), false, false, false, ""),
        // Residual predicate forces endpoint recomputation over a lateral expansion.
        ("", Some(true), false, false, false, " AND l.n > 1"),
        (
            ", current_setting('server_version') AS runtime_setting",
            None,
            false,
            false,
            false,
            "",
        ),
        (
            ", (SELECT 1) AS scalar_guard",
            Some(false),
            false,
            false,
            false,
            "",
        ),
        ("", Some(false), true, false, false, ""),
        ("", Some(false), false, true, false, ""),
        ("", Some(true), false, false, true, ""),
    ] {
        let reference_query = if three_inputs {
            format!(
                "{} JOIN public.point_dim d1 ON d1.id = r.id",
                QUERY.replacen("SELECT l.id", "SELECT r.id + 0 AS id", 1)
            )
        } else if nested {
            "SELECT l.id, l.n AS value, r.label FROM public.point_left l JOIN public.point_right r ON r.id = l.id JOIN public.point_dim d1 ON d1.id = l.id JOIN public.point_dim d2 ON d2.id = l.id".to_string()
        } else {
            format!("{QUERY}{predicate}")
        };
        let query = reference_query.replacen("r.label FROM", &format!("r.label{extra} FROM"), 1);
        let mut db = E2eDb::new().await.with_extension().await;
        if reduced_join_limits {
            let options = db.pool.connect_options().as_ref().clone().options([
                ("pg_trickle.deep_join_l0_scan_threshold", "1"),
                ("pg_trickle.part3_max_scan_count", "1"),
            ]);
            db.pool.close().await;
            db.pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(5)
                .connect_with(options)
                .await
                .expect("connect with reduced join limits");
        }
        sqlx::raw_sql(
            "CREATE TABLE point_left (id int NOT NULL, n int NOT NULL);
        CREATE TABLE point_right (id int NOT NULL, label text);
        CREATE TABLE point_dim (id int NOT NULL);
        INSERT INTO point_left VALUES (1,2), (2,1);
        INSERT INTO point_right VALUES (1,'old'), (2,NULL);
        INSERT INTO point_dim VALUES (1), (2)",
        )
        .execute(&db.pool)
        .await
        .expect("create rowwise sources");
        for (name, query) in [
            ("point_join", query.as_str()),
            (
                "point_terminal",
                "SELECT id, value, label FROM public.point_join",
            ),
        ] {
            let created = sqlx::query("SELECT pgtrickle.create_stream_table(name => $1, query => $2, schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
                .bind(name).bind(query).execute(&db.pool).await;
            if exact_allowed.is_none() {
                assert!(
                    created
                        .expect_err("stable expressions must retain their admission barrier")
                        .to_string()
                        .contains("STABLE")
                );
                continue 'profiles;
            }
            created.expect("create rowwise graph");
        }
        let root = "public.point_terminal";
        let digest = reference_clients::graph_digest(&db.pool, root).await;
        reference_clients::refresh_graph(&db.pool, root, &digest).await;
        let contract = reference_clients::stream_contract_digest(&db.pool, root).await;
        let consumer = reference_clients::register(&db.pool, root, root, &contract).await;
        let mut tx = db.pool.begin().await.expect("begin rowwise baseline");
        let (token, _) = reference_clients::begin_resnapshot(&mut *tx, &consumer.consumer_id).await;
        reference_clients::ack_resnapshot(&mut *tx, &consumer.consumer_id, &token).await;
        tx.commit().await.expect("commit rowwise baseline");
        for (cycle, mutation) in [
        "INSERT INTO point_left VALUES (1,2), (1,2); UPDATE point_right SET label = 'new' WHERE id = 1",
        "DELETE FROM point_right WHERE id = 1",
        "INSERT INTO point_right VALUES (1,NULL), (1,NULL)",
        "DELETE FROM point_left WHERE ctid IN (SELECT ctid FROM point_left WHERE id = 1 LIMIT 2)",
        "UPDATE point_right SET label = 'transient' WHERE id = 1; UPDATE point_right SET label = NULL WHERE id = 1",
    ].into_iter().enumerate() {
        let before = rows(&db, &reference_query).await;
        sqlx::raw_sql(mutation).execute(&db.pool).await.expect("commit simultaneous rowwise changes");
        if (nested || three_inputs) && cycle == 0 {
            db.execute("INSERT INTO point_dim VALUES (1)").await;
        }
        let after = rows(&db, &reference_query).await;
        let mut weights = BTreeMap::<Row, i64>::new();
        for row in before { *weights.entry(row).or_default() -= 1; }
        for row in after.clone() { *weights.entry(row).or_default() += 1; }
        let mut expected = Vec::new();
        for ((id, value, label), weight) in weights {
            for _ in 0..weight.unsigned_abs() {
                expected.push((if weight < 0 { "DELETE".to_string() } else { "INSERT".to_string() }, id, value, label.clone()));
            }
        }
        expected.sort();
        let mut tx = db.pool.begin().await.expect("begin exact rowwise refresh");
        reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
        if exact_allowed == Some(true) && cycle > 0 {
            let pre_snapshot: Option<String> = sqlx::query_scalar(
                "SELECT to_regclass('pg_temp.__pgt_pre_' || pgt_id::text)::text \
                 FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'point_join'",
            )
            .fetch_one(&mut *tx)
            .await
            .expect("inspect pointwise capture staging");
            assert!(pre_snapshot.is_none(), "exact join capture must reuse its normalized delta");
        }
        let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
        let mut actual: Vec<(String, i32, i32, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT action, id, value, label FROM {} WHERE batch_token = $1", consumer.delta_relation
        ))).bind(batch.batch_token).fetch_all(&mut *tx).await.expect("read every rowwise delta occurrence");
        actual.sort();
        assert_eq!(batch.mode, "EXACT");
        assert_eq!(actual, expected, "cycle={cycle}, query={query}, reduced_limits={reduced_join_limits}");
        assert_eq!(batch.row_count, actual.len() as i64);
        reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await;
        tx.commit().await.expect("commit rowwise refresh and exact acknowledgement");
        assert_eq!(rows(&db, "SELECT id, value, label FROM point_join").await, after);
        assert_eq!(rows(&db, "SELECT id, value, label FROM point_terminal").await, after);
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'point_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
            if exact_allowed == Some(true) {
            assert_eq!(strategy, if cycle == 0 { "explicit_dml_reconciled" } else { "explicit_dml_exact_join" }, "cycle={cycle}, three_inputs={three_inputs}");
        } else {
            assert_ne!(strategy, "explicit_dml_exact_join", "extra={extra}, reduced_limits={reduced_join_limits}");
        }
    }
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        assert_eq!(
            rows(&db, "SELECT id, value, label FROM point_terminal").await,
            rows(&db, &reference_query).await
        );
    }
}

#[tokio::test]
async fn test_graph_exact_join_serializes_overlapping_refreshes() {
    use std::time::Duration;

    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE overlap_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE overlap_right (id int NOT NULL, label text)",
        "INSERT INTO overlap_left VALUES (1,2), (1,2), (2,1)",
        "INSERT INTO overlap_right VALUES (1,'initial'), (2,NULL)",
        "SELECT pgtrickle.create_stream_table(name => 'overlap_join', query => 'SELECT l.id, g.value, r.label FROM overlap_left l CROSS JOIN LATERAL generate_series(1,l.n) g(value) JOIN overlap_right r ON r.id=l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
        "SELECT pgtrickle.create_stream_table(name => 'overlap_child', query => 'SELECT id, value, label FROM overlap_join', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ]).await;
    let root = "public.overlap_child";
    let expected = "SELECT l.id, g.value, r.label FROM overlap_left l CROSS JOIN LATERAL generate_series(1,l.n) g(value) JOIN overlap_right r ON r.id=l.id";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    for label in ["warm", "baseline"] {
        sqlx::query("UPDATE overlap_right SET label=$1 WHERE id=1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("warm join baseline");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    }
    let strategy_sql = "SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name='overlap_join' AND h.status='COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1";
    let strategy: String = db.query_scalar(strategy_sql).await;
    assert_eq!(strategy, "explicit_dml_exact_join");
    let baseline_id: i64 = db.query_scalar("SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name='overlap_join' AND h.status='COMPLETED'").await;
    let frontier_sql =
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join'";
    let before: String = db.query_scalar(frontier_sql).await;

    db.execute("UPDATE overlap_right SET label='overlap' WHERE id=1")
        .await;
    let mut first = db.pool.begin().await.expect("begin first graph refresh");
    let first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *first)
        .await
        .expect("first backend pid");
    let first_xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *first)
        .await
        .expect("first transaction identity");
    let first_id = reference_clients::refresh_graph_without_full(&mut *first, root, &digest).await;
    let first_strategy: String = sqlx::query_scalar(strategy_sql)
        .fetch_one(&mut *first)
        .await
        .expect("first refresh strategy");
    assert_eq!(first_strategy, "explicit_dml_exact_join");
    let first_history_id: i64 = sqlx::query_scalar("SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name='overlap_join' AND h.status='COMPLETED'")
        .fetch_one(&mut *first).await.expect("first completed history");
    assert!(
        first_history_id > baseline_id,
        "first refresh must create new completed history"
    );
    let first_frontier: String = sqlx::query_scalar(frontier_sql)
        .fetch_one(&mut *first)
        .await
        .expect("first graph frontier");

    let mut second = db
        .pool
        .acquire()
        .await
        .expect("acquire second graph connection");
    sqlx::query("BEGIN")
        .execute(&mut *second)
        .await
        .expect("begin second graph transaction");
    let second_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *second)
        .await
        .expect("second backend pid");
    let second_xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *second)
        .await
        .expect("second transaction identity");
    let second_digest = digest.clone();
    let mut task = tokio::spawn(async move {
        let result = sqlx::query_as::<_, (i64, String)>("SELECT graph_refresh_id, node_results::text FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')")
            .bind(root).bind(second_digest).fetch_one(&mut *second).await;
        let result = match result {
            Ok(rows) => sqlx::query("COMMIT")
                .execute(&mut *second)
                .await
                .map(|_| rows),
            Err(error) => {
                let _ = sqlx::query("ROLLBACK").execute(&mut *second).await;
                Err(error)
            }
        };
        (result, second)
    });
    let blocked = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let waiting: bool =
                sqlx::query_scalar("SELECT $1::int = ANY(pg_blocking_pids($2::int))")
                    .bind(first_pid)
                    .bind(second_pid)
                    .fetch_one(&db.pool)
                    .await
                    .expect("inspect graph lock wait");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if blocked.is_err() {
        if !task.is_finished() {
            let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 5000)")
                .bind(second_pid)
                .fetch_one(&db.pool)
                .await
                .expect("stop second graph backend");
            assert!(terminated, "second graph backend did not stop");
        }
        first
            .rollback()
            .await
            .expect("release first graph transaction");
        task.abort();
        let _ = task.await;
        panic!("second graph refresh did not wait for the first");
    }
    let lock_rows: String = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object(
             'pid', pid, 'locktype', locktype, 'mode', mode, 'granted', granted,
             'database', database, 'relation', relation, 'page', page, 'tuple', tuple,
             'virtualxid', virtualxid, 'transactionid', transactionid::text,
             'classid', classid, 'objid', objid, 'objsubid', objsubid,
             'virtualtransaction', virtualtransaction
         ) ORDER BY pid, locktype, mode, granted), '[]'::jsonb)::text
         FROM pg_locks WHERE pid IN ($1::int, $2::int)",
    )
    .bind(first_pid)
    .bind(second_pid)
    .fetch_one(&db.pool)
    .await
    .expect("capture graph refresh locks while the waiter is blocked");
    assert_ne!(lock_rows, "[]", "no locks observed for graph transactions");
    let matching_lock: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks waiter JOIN pg_locks owner
               ON waiter.locktype = owner.locktype
              AND waiter.database IS NOT DISTINCT FROM owner.database
              AND waiter.relation IS NOT DISTINCT FROM owner.relation
              AND waiter.page IS NOT DISTINCT FROM owner.page
              AND waiter.tuple IS NOT DISTINCT FROM owner.tuple
              AND waiter.virtualxid IS NOT DISTINCT FROM owner.virtualxid
              AND waiter.transactionid IS NOT DISTINCT FROM owner.transactionid
              AND waiter.classid IS NOT DISTINCT FROM owner.classid
              AND waiter.objid IS NOT DISTINCT FROM owner.objid
              AND waiter.objsubid IS NOT DISTINCT FROM owner.objsubid
             WHERE waiter.pid = $1 AND NOT waiter.granted
               AND owner.pid = $2 AND owner.granted
         )",
    )
    .bind(second_pid)
    .bind(first_pid)
    .fetch_one(&db.pool)
    .await
    .expect("verify PostgreSQL lock rows identify the owner and waiter");
    assert!(
        matching_lock,
        "pg_blocking_pids reported owner {first_pid}/{first_xid}, but no matching granted/ungranted pg_locks tag was observed for waiter {second_pid}/{second_xid}: {lock_rows}"
    );
    assert_ne!(
        first_xid, second_xid,
        "graph refresh backends must have distinct transaction identities"
    );
    eprintln!(
        "graph refresh lock witness: blocker_pid={first_pid} blocker_xid={first_xid} waiter_pid={second_pid} waiter_xid={second_xid} granted_and_waiting_locks={lock_rows}"
    );
    first.commit().await.expect("commit first graph refresh");
    let second_result = match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
        Ok(result) => result,
        Err(_) => {
            let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 5000)")
                .bind(second_pid)
                .fetch_one(&db.pool)
                .await
                .expect("stop second graph backend");
            assert!(terminated, "second graph backend did not stop");
            task.abort();
            let _ = task.await;
            panic!(
                "second graph refresh {second_pid}/{second_xid} timed out after blocker {first_pid}/{first_xid} committed; locks while blocked: {lock_rows}"
            );
        }
    };
    let (second_result, _second_connection) = second_result.expect("second graph task failed");
    let (second_id, node_results) = second_result.expect("second graph refresh failed");
    let second_frontier: String = db.query_scalar(frontier_sql).await;
    eprintln!(
        "graph refresh frontier witness: before={before} first={first_frontier} second={second_frontier}"
    );
    assert_ne!(first_id, second_id);
    let nodes: serde_json::Value = serde_json::from_str(&node_results).expect("parse node results");
    let nodes = nodes.as_object().expect("graph node results object");
    eprintln!("overlapping graph node results: {nodes:?}");
    assert_eq!(nodes.len(), 2);
    assert!(nodes.values().all(|node| node["result_class"] == "NO_DATA"));

    let advanced: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources')) AND NOT EXISTS (SELECT 1 FROM jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join')) entry WHERE entry.value->>'lsn' IS NULL OR NOT (($1::jsonb)->'sources' ? entry.key)) AND NOT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources') old LEFT JOIN jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join')) curr USING (key) WHERE old.value->>'lsn' IS NULL OR curr.value->>'lsn' IS NULL OR (curr.value->>'lsn')::pg_lsn < (old.value->>'lsn')::pg_lsn) AND COALESCE(((frontier->'sources'->('overlap_right'::regclass::oid::text)->>'lsn')::pg_lsn > (($1::jsonb)->'sources'->('overlap_right'::regclass::oid::text)->>'lsn')::pg_lsn), false) FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join'")
        .bind(&before).fetch_one(&db.pool).await.expect("check committed frontier");
    assert!(
        advanced,
        "overlapping refreshes must retain the source frontier"
    );
    let preserved: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources')) AND NOT EXISTS (SELECT 1 FROM jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join')) entry WHERE entry.value->>'lsn' IS NULL OR NOT (($1::jsonb)->'sources' ? entry.key)) AND NOT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources') old LEFT JOIN jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join')) curr USING (key) WHERE old.value->>'lsn' IS NULL OR curr.value->>'lsn' IS NULL OR (curr.value->>'lsn')::pg_lsn < (old.value->>'lsn')::pg_lsn)")
        .bind(&first_frontier).fetch_one(&db.pool).await.expect("compare first and second frontiers");
    assert!(
        preserved,
        "second graph refresh must not regress the first frontier"
    );
    let history: Vec<(i64, String, Option<String>, Option<i64>)> = sqlx::query_as("SELECT h.refresh_id, h.action, h.merge_strategy_used, h.contract_generation FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name='overlap_join' AND h.status='COMPLETED' ORDER BY h.refresh_id DESC LIMIT 3")
        .fetch_all(&db.pool).await.expect("inspect overlapping refresh history");
    eprintln!("overlapping join history: {history:?}");
    let generation: i64 = db.query_scalar("SELECT contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join'").await;
    assert!(
        history[0].0 > first_history_id,
        "second call must create completed history"
    );
    assert_eq!(history[0].3, Some(generation));
    assert!(!matches!(
        history[0].2.as_deref(),
        Some("explicit_dml_reconciled" | "explicit_dml_exact_join" | "reconciliation_delta")
    ));
    assert!(history.iter().any(
        |row| row.0 == first_history_id && row.2.as_deref() == Some("explicit_dml_exact_join")
    ));
    for table in ["overlap_join", "overlap_child"] {
        db.assert_st_matches_query(table, expected).await;
        let binary_equal: bool = db.query_scalar(&format!("WITH actual AS (SELECT pg_catalog.record_send(ROW(id, value, label)) AS image FROM {table}), expected AS (SELECT pg_catalog.record_send(ROW(id, value, label)) AS image FROM ({expected}) q) SELECT NOT EXISTS ((SELECT image FROM actual EXCEPT ALL SELECT image FROM expected) UNION ALL (SELECT image FROM expected EXCEPT ALL SELECT image FROM actual))")).await;
        assert!(binary_equal, "binary row images in {table}");
        let count: i64 = db.count(table).await;
        assert_eq!(count, 5, "duplicate multiplicity in {table}");
    }
    let mut previous_frontier: String = db.query_scalar(frontier_sql).await;
    for (label, expected_strategy) in [
        ("after", "explicit_dml_exact_join"),
        ("resumed", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE overlap_right SET label=$1 WHERE id=1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate after overlapping graph calls");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        let strategy: String = db.query_scalar(strategy_sql).await;
        assert_eq!(strategy, expected_strategy, "cycle {label}");
        let advanced: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources')) AND NOT EXISTS (SELECT 1 FROM jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join')) entry WHERE entry.value->>'lsn' IS NULL OR NOT (($1::jsonb)->'sources' ? entry.key)) AND NOT EXISTS (SELECT 1 FROM jsonb_each(($1::jsonb)->'sources') old LEFT JOIN jsonb_each((SELECT frontier->'sources' FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join')) curr USING (key) WHERE old.value->>'lsn' IS NULL OR curr.value->>'lsn' IS NULL OR (curr.value->>'lsn')::pg_lsn < (old.value->>'lsn')::pg_lsn) AND COALESCE(((frontier->'sources'->('overlap_right'::regclass::oid::text)->>'lsn')::pg_lsn > (($1::jsonb)->'sources'->('overlap_right'::regclass::oid::text)->>'lsn')::pg_lsn), false) FROM pgtrickle.pgt_stream_tables WHERE pgt_name='overlap_join'")
            .bind(&previous_frontier).fetch_one(&db.pool).await.expect("compare later committed frontier");
        assert!(advanced, "frontier must advance in cycle {label}");
        previous_frontier = db.query_scalar(frontier_sql).await;
        for table in ["overlap_join", "overlap_child"] {
            db.assert_st_matches_query(table, expected).await;
            let binary_equal: bool = db.query_scalar(&format!("WITH actual AS (SELECT pg_catalog.record_send(ROW(id, value, label)) AS image FROM {table}), expected AS (SELECT pg_catalog.record_send(ROW(id, value, label)) AS image FROM ({expected}) q) SELECT NOT EXISTS ((SELECT image FROM actual EXCEPT ALL SELECT image FROM expected) UNION ALL (SELECT image FROM expected EXCEPT ALL SELECT image FROM actual))")).await;
            assert!(binary_equal, "binary row images in {table}, cycle {label}");
        }
    }
}

#[tokio::test]
async fn test_graph_exact_join_waiter_rollback_cancel_and_independence() {
    use std::time::Duration;

    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE serialized_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE serialized_right (id int NOT NULL, label text)",
        "INSERT INTO serialized_left VALUES (1,2), (2,1)",
        "INSERT INTO serialized_right VALUES (1,'initial'), (2,'initial')",
        "SELECT pgtrickle.create_stream_table(name => 'serialized_join', query => 'SELECT l.id, g.value, r.label FROM serialized_left l CROSS JOIN LATERAL generate_series(1,l.n) g(value) JOIN serialized_right r ON r.id=l.id', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
        "SELECT pgtrickle.create_stream_table(name => 'serialized_child', query => 'SELECT id, value, label FROM serialized_join', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ])
    .await;
    let root = "public.serialized_child";
    let expected = "SELECT l.id, g.value, r.label FROM serialized_left l CROSS JOIN LATERAL generate_series(1,l.n) g(value) JOIN serialized_right r ON r.id=l.id";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    for label in ["warm", "baseline"] {
        sqlx::query("UPDATE serialized_right SET label=$1 WHERE id=1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("establish verified exact-join baseline");
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    }

    async fn spawn_refresh(
        db: &E2eDb,
        root: String,
        digest: Vec<u8>,
    ) -> (
        i32,
        String,
        tokio::task::JoinHandle<(
            Result<i64, sqlx::Error>,
            sqlx::pool::PoolConnection<sqlx::Postgres>,
        )>,
    ) {
        let mut connection = db.pool.acquire().await.expect("acquire graph waiter");
        sqlx::query("BEGIN")
            .execute(&mut *connection)
            .await
            .expect("begin graph waiter transaction");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("identify graph waiter");
        let xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
            .fetch_one(&mut *connection)
            .await
            .expect("identify graph waiter transaction");
        let task = tokio::spawn(async move {
            let result = sqlx::query_scalar(
                "SELECT graph_refresh_id FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')",
            )
            .bind(root)
            .bind(digest)
            .fetch_one(&mut *connection)
            .await;
            let result = match result {
                Ok(refresh_id) => sqlx::query("COMMIT")
                    .execute(&mut *connection)
                    .await
                    .map(|_| refresh_id),
                Err(error) => {
                    let _ = sqlx::query("ROLLBACK").execute(&mut *connection).await;
                    Err(error)
                }
            };
            (result, connection)
        });
        (pid, xid, task)
    }

    async fn wait_for_blocker(
        db: &E2eDb,
        blocker_pid: i32,
        waiter_pid: i32,
        blocker_xid: &str,
        waiter_xid: &str,
    ) -> String {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let blocked: bool =
                sqlx::query_scalar("SELECT $1::int = ANY(pg_blocking_pids($2::int))")
                    .bind(blocker_pid)
                    .bind(waiter_pid)
                    .fetch_one(&db.pool)
                    .await
                    .expect("inspect graph waiter blocking relationship");
            if blocked {
                let locks: String = sqlx::query_scalar(
                    "SELECT COALESCE(jsonb_agg(jsonb_build_object(
                         'pid', pid, 'locktype', locktype, 'mode', mode, 'granted', granted,
                         'database', database, 'relation', relation, 'page', page, 'tuple', tuple,
                         'virtualxid', virtualxid, 'transactionid', transactionid::text,
                         'classid', classid, 'objid', objid, 'objsubid', objsubid,
                         'virtualtransaction', virtualtransaction
                     ) ORDER BY pid, locktype, mode, granted), '[]'::jsonb)::text
                     FROM pg_locks WHERE pid IN ($1::int, $2::int)",
                )
                .bind(blocker_pid)
                .bind(waiter_pid)
                .fetch_one(&db.pool)
                .await
                .expect("capture graph waiter lock rows");
                assert_ne!(
                    locks, "[]",
                    "no pg_locks rows for blocker {blocker_pid}/{blocker_xid} and waiter {waiter_pid}/{waiter_xid}"
                );
                let matching_lock: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_locks waiter JOIN pg_locks owner
                           ON waiter.locktype = owner.locktype
                          AND waiter.database IS NOT DISTINCT FROM owner.database
                          AND waiter.relation IS NOT DISTINCT FROM owner.relation
                          AND waiter.page IS NOT DISTINCT FROM owner.page
                          AND waiter.tuple IS NOT DISTINCT FROM owner.tuple
                          AND waiter.virtualxid IS NOT DISTINCT FROM owner.virtualxid
                          AND waiter.transactionid IS NOT DISTINCT FROM owner.transactionid
                          AND waiter.classid IS NOT DISTINCT FROM owner.classid
                          AND waiter.objid IS NOT DISTINCT FROM owner.objid
                          AND waiter.objsubid IS NOT DISTINCT FROM owner.objsubid
                         WHERE waiter.pid = $1 AND NOT waiter.granted
                           AND owner.pid = $2 AND owner.granted
                     )",
                )
                .bind(waiter_pid)
                .bind(blocker_pid)
                .fetch_one(&db.pool)
                .await
                .expect("verify PostgreSQL lock tags for graph waiter");
                assert!(
                    matching_lock,
                    "pg_blocking_pids reported blocker {blocker_pid}/{blocker_xid}, but no matching granted/ungranted pg_locks tag was observed for waiter {waiter_pid}/{waiter_xid}: {locks}"
                );
                return locks;
            }
            if tokio::time::Instant::now() >= deadline {
                let activity: String = sqlx::query_scalar(
                    "SELECT COALESCE(jsonb_agg(jsonb_build_object(
                        'pid', pid, 'state', state, 'wait_event', wait_event,
                        'blocking', pg_blocking_pids(pid), 'query', left(query, 200)
                     )), '[]'::jsonb)::text
                     FROM pg_stat_activity WHERE pid IN ($1::int, $2::int)",
                )
                .bind(blocker_pid)
                .bind(waiter_pid)
                .fetch_one(&db.pool)
                .await
                .expect("diagnose graph waiter");
                panic!(
                    "graph waiter {waiter_pid}/{waiter_xid} was not blocked by backend {blocker_pid}/{blocker_xid}: {activity}"
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // A waiting refresh must re-evaluate from durable state when the owner of
    // the first refresh rolls back.
    db.execute("UPDATE serialized_right SET label='rollback' WHERE id=1")
        .await;
    let mut first = db.pool.begin().await.expect("begin rollback witness");
    let first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *first)
        .await
        .expect("identify rollback owner");
    let first_xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *first)
        .await
        .expect("identify rollback transaction");
    reference_clients::refresh_graph_without_full(&mut *first, root, &digest).await;
    let first_history_id: i64 = sqlx::query_scalar(
        "SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
         WHERE s.pgt_name='serialized_join' AND h.status='COMPLETED'",
    )
    .fetch_one(&mut *first)
    .await
    .expect("read uncommitted refresh history");
    let (waiter_pid, waiter_xid, waiter) = spawn_refresh(&db, root.into(), digest.clone()).await;
    let lock_rows = wait_for_blocker(&db, first_pid, waiter_pid, &first_xid, &waiter_xid).await;
    eprintln!(
        "[F1 rollback blocked] owner={first_pid}/{first_xid} waiter={waiter_pid}/{waiter_xid} locks={lock_rows}"
    );
    first
        .rollback()
        .await
        .expect("roll back first graph refresh");
    let (result, _connection) = tokio::time::timeout(Duration::from_secs(30), waiter)
        .await
        .expect("rollback waiter timed out")
        .expect("rollback waiter task failed");
    result.expect("rollback waiter must resume from the committed source frontier");
    let rolled_back_history: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history WHERE refresh_id=$1)",
    )
    .bind(first_history_id)
    .fetch_one(&db.pool)
    .await
    .expect("inspect rolled-back refresh history");
    assert!(
        !rolled_back_history,
        "rolled-back refresh history became durable; transactions {first_pid}/{first_xid}, {waiter_pid}/{waiter_xid}; locks while blocked: {lock_rows}"
    );
    for table in ["serialized_join", "serialized_child"] {
        db.assert_st_matches_query(table, expected).await;
    }
    let rollback_rows: String = sqlx::query_scalar(
        "SELECT jsonb_build_object(
             'join', (SELECT COALESCE(jsonb_agg(to_jsonb(j) ORDER BY j.id, j.value, j.label), '[]'::jsonb) FROM public.serialized_join j),
             'child', (SELECT COALESCE(jsonb_agg(to_jsonb(c) ORDER BY c.id, c.value, c.label), '[]'::jsonb) FROM public.serialized_child c)
         )::text",
    )
    .fetch_one(&db.pool)
    .await
    .expect("record exact rollback recovery rows");
    eprintln!(
        "[F1 rollback recovered] first_history={first_history_id} first_history_durable={rolled_back_history} owner={first_pid}/{first_xid} waiter={waiter_pid}/{waiter_xid} rows={rollback_rows}"
    );

    // Cancel a waiter only after PostgreSQL proves it is blocked by the first
    // transaction; the committed refresh and a later call must remain sound.
    let before_cancel: i64 = db
        .query_scalar(
            "SELECT COALESCE(max(h.refresh_id),0) FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
             WHERE s.pgt_name='serialized_join' AND h.status='COMPLETED'",
        )
        .await;
    db.execute("UPDATE serialized_right SET label='cancelled' WHERE id=1")
        .await;
    let mut first = db.pool.begin().await.expect("begin cancellation witness");
    let first_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *first)
        .await
        .expect("identify cancellation owner");
    let first_xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *first)
        .await
        .expect("identify cancellation transaction");
    reference_clients::refresh_graph_without_full(&mut *first, root, &digest).await;
    let (waiter_pid, waiter_xid, waiter) = spawn_refresh(&db, root.into(), digest.clone()).await;
    let lock_rows = wait_for_blocker(&db, first_pid, waiter_pid, &first_xid, &waiter_xid).await;
    eprintln!(
        "[F1 cancel blocked] owner={first_pid}/{first_xid} waiter={waiter_pid}/{waiter_xid} locks={lock_rows}"
    );
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(waiter_pid)
        .fetch_one(&db.pool)
        .await
        .expect("cancel the witnessed graph waiter");
    assert!(
        cancelled,
        "PostgreSQL did not cancel the blocked graph waiter"
    );
    let (result, _connection) = tokio::time::timeout(Duration::from_secs(15), waiter)
        .await
        .expect("cancelled graph waiter did not return")
        .expect("cancelled graph waiter task failed");
    assert_eq!(
        result
            .expect_err("cancelled graph waiter must not report success")
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("57014"),
        "waiter cancellation must surface PostgreSQL query-cancelled; transactions {first_pid}/{first_xid}, {waiter_pid}/{waiter_xid}; locks while blocked: {lock_rows}"
    );
    first
        .commit()
        .await
        .expect("commit first refresh after waiter cancellation");
    let completed_after_cancel: Vec<i64> = sqlx::query_scalar(
        "SELECT h.refresh_id FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
         WHERE s.pgt_name='serialized_join' AND h.status='COMPLETED'
           AND h.refresh_id > $1 ORDER BY h.refresh_id",
    )
    .bind(before_cancel)
    .fetch_all(&db.pool)
    .await
    .expect("inspect durable cancellation state");
    assert_eq!(
        completed_after_cancel.len(),
        1,
        "cancelled waiter left durable history"
    );
    for table in ["serialized_join", "serialized_child"] {
        db.assert_st_matches_query(table, expected).await;
    }
    let cancelled_rows: String = sqlx::query_scalar(
        "SELECT jsonb_build_object(
             'join', (SELECT COALESCE(jsonb_agg(to_jsonb(j) ORDER BY j.id, j.value, j.label), '[]'::jsonb) FROM public.serialized_join j),
             'child', (SELECT COALESCE(jsonb_agg(to_jsonb(c) ORDER BY c.id, c.value, c.label), '[]'::jsonb) FROM public.serialized_child c)
         )::text",
    )
    .fetch_one(&db.pool)
    .await
    .expect("record exact cancellation recovery rows");
    eprintln!(
        "[F1 cancel recovered] completed_history={completed_after_cancel:?} owner={first_pid}/{first_xid} waiter={waiter_pid}/{waiter_xid} rows={cancelled_rows}"
    );
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;

    // A different graph must complete while the first graph still owns its
    // transaction-scoped refresh protection.
    db.execute_seq(&[
        "CREATE TABLE independent_source (id int PRIMARY KEY, label text)",
        "INSERT INTO independent_source VALUES (1, 'initial')",
        "SELECT pgtrickle.create_stream_table(name => 'independent_st', query => 'SELECT id, label FROM independent_source', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')",
    ])
    .await;
    let independent_root = "public.independent_st";
    let independent_query = "SELECT id, label FROM independent_source";
    let independent_digest = reference_clients::graph_digest(&db.pool, independent_root).await;
    reference_clients::refresh_graph(&db.pool, independent_root, &independent_digest).await;
    db.execute_seq(&[
        "UPDATE independent_source SET label='independent'",
        "UPDATE serialized_right SET label='held' WHERE id=1",
    ])
    .await;
    let mut held = db
        .pool
        .begin()
        .await
        .expect("begin independent-graph witness");
    let held_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *held)
        .await
        .expect("identify held graph backend");
    reference_clients::refresh_graph_without_full(&mut *held, root, &digest).await;
    let (independent_pid, independent_xid, independent) =
        spawn_refresh(&db, independent_root.into(), independent_digest).await;
    let (result, _connection) = tokio::time::timeout(Duration::from_secs(30), independent)
        .await
        .unwrap_or_else(|_| {
            panic!("independent graph waiter {independent_pid} was globally serialized behind {held_pid}")
        })
        .expect("independent graph task failed");
    result.expect("independent graph refresh failed");
    let held_state: String = sqlx::query_scalar("SELECT state FROM pg_stat_activity WHERE pid=$1")
        .bind(held_pid)
        .fetch_one(&db.pool)
        .await
        .expect("inspect still-open first graph transaction");
    assert!(
        held_state.starts_with("idle in transaction"),
        "independent refresh must finish before first transaction commits: {held_state}"
    );
    let independent_rows: String = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY t.id), '[]'::jsonb)::text FROM public.independent_st t",
    )
    .fetch_one(&db.pool)
    .await
    .expect("record independent graph rows");
    eprintln!(
        "[F1 independent completed] held_owner={held_pid} independent={independent_pid}/{independent_xid} held_state={held_state} rows={independent_rows}"
    );
    db.assert_st_matches_query("independent_st", independent_query)
        .await;
    held.commit().await.expect("release held graph transaction");
    for table in ["serialized_join", "serialized_child"] {
        db.assert_st_matches_query(table, expected).await;
    }
}

#[tokio::test]
async fn test_graph_large_join_delta_preserves_null_duplicates_rollback_and_delivery() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE recon_rows (value text, active bool DEFAULT true, level smallint DEFAULT 42, payload bytea DEFAULT decode('00ff', 'hex'), typed_value varchar, key_uuid uuid DEFAULT '00000000-0000-0000-0000-000000000001'::uuid);
         INSERT INTO recon_rows(value) VALUES (NULL), (NULL), ('kept');
         CREATE TABLE recon_dim (id int PRIMARY KEY, label text);
         INSERT INTO recon_dim VALUES (1, 'before')",
    )
    .execute(&db.pool)
    .await
    .expect("create join sources");
    let joins = (1..=8)
        .map(|i| format!(" JOIN dim_leaf d{i} ON d{i}.id = 1"))
        .collect::<String>();
    let columns = (1..=8)
        .map(|i| format!(", d{i}.label AS label{i}"))
        .collect::<String>();
    let query = format!(
        "SELECT r.value AS value{columns}, r.active, r.level, r.payload, r.typed_value, r.key_uuid FROM row_leaf r{joins}"
    );
    let projected_labels = (1..=8)
        .map(|i| format!("p.label{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let query = format!(
        "SELECT p.value, {projected_labels}, p.active, p.level, p.payload, p.typed_value, p.key_uuid FROM ({query}) p LEFT JOIN unused_leaf unused_dependency ON false"
    );
    let count_query =
        format!("SELECT count(r.value IS NULL)::bigint AS total_rows FROM row_leaf r{joins}");
    let group_query =
        format!("SELECT r.value, count(*) AS copies FROM row_leaf r{joins} GROUP BY r.value");
    let terminal_query = format!(
        "SELECT j.value, {}, j.active, j.level, j.payload, j.typed_value, j.key_uuid FROM recon_join j LEFT JOIN recon_count c ON false LEFT JOIN recon_groups g ON false",
        (1..=8)
            .map(|i| format!("j.label{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    for (name, query) in [
        (
            "row_leaf",
            "SELECT value, active, level, payload, typed_value, key_uuid FROM recon_rows",
        ),
        ("dim_leaf", "SELECT id, label FROM recon_dim"),
        ("unused_leaf", "SELECT id FROM recon_dim"),
        ("recon_join", query.as_str()),
        ("recon_count", count_query.as_str()),
        ("recon_groups", group_query.as_str()),
        ("recon_terminal", terminal_query.as_str()),
    ] {
        sqlx::query("SELECT pgtrickle.create_stream_table(name => $1, query => $2, schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
            .bind(name).bind(query).execute(&db.pool).await.expect("create join graph");
    }
    db.execute("CREATE ROLE graph_reconciliation_owner NOLOGIN")
        .await;
    db.execute("GRANT USAGE ON SCHEMA public, pgtrickle TO graph_reconciliation_owner")
        .await;
    db.execute("GRANT SELECT ON row_leaf, dim_leaf, unused_leaf TO graph_reconciliation_owner")
        .await;
    db.execute("ALTER TABLE recon_join OWNER TO graph_reconciliation_owner")
        .await;
    let root = "public.recon_terminal";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    db.execute("INSERT INTO recon_rows(value) VALUES ('bootstrap')")
        .await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    db.assert_st_matches_query("recon_join", &query).await;
    db.assert_st_matches_query("recon_terminal", &query).await;
    db.execute("DELETE FROM recon_rows WHERE value = 'bootstrap'")
        .await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let count_strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'recon_count' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(
        count_strategy, "reconciliation_delta",
        "scalar COUNT bigint projection should reuse comparison"
    );
    sqlx::raw_sql(
        "CREATE UNIQUE INDEX recon_count_rows_key ON recon_count(total_rows);
        CREATE TABLE recon_foreign_ref (id int PRIMARY KEY, total_rows bigint NOT NULL
            REFERENCES recon_count(total_rows) ON UPDATE CASCADE ON DELETE CASCADE);
        INSERT INTO recon_foreign_ref VALUES (1,3)",
    )
    .execute(&db.pool)
    .await
    .expect("install UPDATE-sensitive constraint");
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    let mut consumers = Vec::new();
    for relation in ["public.recon_join", root] {
        let contract = reference_clients::stream_contract_digest(&db.pool, relation).await;
        let consumer = reference_clients::register(&db.pool, relation, relation, &contract).await;
        let mut tx = db.pool.begin().await.expect("begin baseline");
        let (token, _) = reference_clients::begin_resnapshot(&mut *tx, &consumer.consumer_id).await;
        reference_clients::ack_resnapshot(&mut *tx, &consumer.consumer_id, &token).await;
        tx.commit().await.expect("ack baseline");
        consumers.push(consumer);
    }
    db.execute("INSERT INTO recon_rows(value) VALUES (NULL)")
        .await;
    db.execute("UPDATE recon_rows SET active = false, level = 43, payload = decode('ff00', 'hex'), typed_value = 'after', key_uuid = '00000000-0000-0000-0000-000000000002'::uuid").await;
    db.execute("UPDATE recon_dim SET label = 'after'").await;
    let before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_join'",
        )
        .await;
    for commit in [false, true] {
        let mut tx = db.pool.begin().await.expect("begin exact refresh");
        sqlx::query("SET LOCAL enable_nestloop = off")
            .execute(&mut *tx)
            .await
            .expect("set caller planner preference");
        reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
        let no_snapshot: bool = sqlx::query_scalar("SELECT to_regclass(format('pg_temp.__pgt_pre_%s', pgt_id)) IS NULL FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_join'")
            .fetch_one(&mut *tx).await.expect("inspect exact replacement capture");
        assert!(
            no_snapshot,
            "exact bag replacement must reuse its delta for capture"
        );
        let nestloop: String = sqlx::query_scalar("SHOW enable_nestloop")
            .fetch_one(&mut *tx)
            .await
            .expect("read caller planner preference");
        assert_eq!(nestloop, "off");
        let referenced_rows: i64 =
            sqlx::query_scalar("SELECT total_rows FROM recon_foreign_ref WHERE id = 1")
                .fetch_one(&mut *tx)
                .await
                .expect("aggregate UPDATE must preserve the referencing row");
        assert_eq!(referenced_rows, 4);
        for consumer in &consumers {
            let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
            let rows: Vec<(String, Option<String>, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT action, value, label8 FROM {} WHERE batch_token = $1 ORDER BY action, value NULLS FIRST", consumer.delta_relation
            ))).bind(batch.batch_token).fetch_all(&mut *tx).await.expect("read exact join delta");
            assert_eq!(batch.mode, "EXACT");
            assert_eq!(batch.row_count, 7);
            assert_eq!(
                rows,
                vec![
                    ("DELETE".into(), None, "before".into()),
                    ("DELETE".into(), None, "before".into()),
                    ("DELETE".into(), Some("kept".into()), "before".into()),
                    ("INSERT".into(), None, "after".into()),
                    ("INSERT".into(), None, "after".into()),
                    ("INSERT".into(), None, "after".into()),
                    ("INSERT".into(), Some("kept".into()), "after".into()),
                ]
            );
            reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await;
        }
        sqlx::query("UPDATE recon_rows SET active = true WHERE value IS NULL")
            .execute(&mut *tx)
            .await
            .expect("change rows again in the same transaction");
        reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
        for consumer in &consumers {
            let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
            let rows: Vec<(String, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT action, active FROM {} WHERE batch_token = $1 ORDER BY action, active",
                consumer.delta_relation
            )))
            .bind(batch.batch_token)
            .fetch_all(&mut *tx)
            .await
            .expect("read repeated-refresh delta");
            assert_eq!(batch.mode, "EXACT");
            assert_eq!(batch.row_count, 6);
            assert_eq!(
                rows,
                vec![("DELETE".into(), false); 3]
                    .into_iter()
                    .chain(vec![("INSERT".into(), true); 3])
                    .collect::<Vec<_>>()
            );
            reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await;
        }
        if commit {
            tx.commit().await.expect("commit exact delivery");
        } else {
            tx.rollback()
                .await
                .expect("rollback refresh and acknowledgements");
            let after: String = db.query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_join'").await;
            assert_eq!(after, before);
            assert_eq!(db.count("recon_terminal").await, 3);
            assert_eq!(
                db.query_scalar::<i64>("SELECT total_rows FROM recon_foreign_ref WHERE id=1")
                    .await,
                3
            );
        }
    }
    db.assert_st_matches_query("recon_join", &query).await;
    db.assert_st_matches_query("recon_terminal", &query).await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT total_rows FROM recon_count")
            .await,
        4
    );
    let groups: Vec<(Option<String>, i64, i64)> = sqlx::query_as(
        "SELECT value, copies, __pgt_count FROM recon_groups ORDER BY value NULLS FIRST",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read group maintenance state");
    assert_eq!(groups, vec![(None, 3, 3), (Some("kept".into()), 1, 1)]);
    let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'recon_join' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    assert_eq!(strategy, "reconciliation_delta");
    let before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_join'",
        )
        .await;
    db.execute("REVOKE SELECT ON unused_leaf FROM graph_reconciliation_owner")
        .await;
    db.execute("INSERT INTO recon_rows(value) VALUES ('denied')")
        .await;
    let error = sqlx::query("SELECT graph_refresh_id FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')")
        .bind(root).bind(&digest).execute(&db.pool).await.expect_err("unused dependency still requires owner SELECT");
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("42501")
    );
    let after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_join'",
        )
        .await;
    assert_eq!(
        after, before,
        "rejected owner access must not advance the frontier"
    );
}

#[tokio::test]
async fn test_graph_keyless_snapshot_preserves_duplicate_multiplicity() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE source (value INT NOT NULL)").await;
    db.execute("INSERT INTO source VALUES (1), (1)").await;
    db.execute("CREATE TABLE lookup (id INT PRIMARY KEY, label TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO lookup VALUES (1, 'label')").await;
    db.execute("CREATE TABLE categories (id INT PRIMARY KEY, category TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO categories VALUES (1, 'old')").await;
    for (name, query) in [
        (
            "enriched",
            "SELECT n.value, b.label, c.category FROM source n JOIN lookup b ON n.value = b.id JOIN lookup b2 ON b2.id = b.id JOIN lookup b3 ON b3.id = b.id JOIN categories c ON c.id = b.id",
        ),
        ("terminal", "SELECT value, label, category FROM enriched"),
    ] {
        sqlx::query("SELECT pgtrickle.create_stream_table(name => $1, query => $2, schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
            .bind(name).bind(query).execute(&db.pool).await.expect("create graph member");
    }
    let root = "public.terminal";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    let mut consumers = Vec::new();
    for relation in ["public.enriched", root] {
        let contract = reference_clients::stream_contract_digest(&db.pool, relation).await;
        consumers.push(reference_clients::register(&db.pool, relation, relation, &contract).await);
    }
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let mut tx = db.pool.begin().await.expect("begin baseline");
    for consumer in &consumers {
        let (token, _) = reference_clients::begin_resnapshot(&mut *tx, &consumer.consumer_id).await;
        assert_eq!(
            reference_clients::ack_resnapshot(&mut *tx, &consumer.consumer_id, &token).await,
            "ACTIVE"
        );
    }
    tx.commit().await.expect("commit baseline");
    db.execute("INSERT INTO source VALUES (1)").await;
    db.execute("UPDATE categories SET category = 'new'").await;
    let mut tx = db.pool.begin().await.expect("begin mutation refresh");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *tx)
        .await
        .expect("select differential strategy");
    reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
    for consumer in &consumers {
        let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
        let payload: Vec<(String, i32, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT action, value, label, category FROM {} WHERE batch_token = $1 ORDER BY action, category", consumer.delta_relation
        ))).bind(batch.batch_token).fetch_all(&mut *tx).await.expect("read complete duplicate delta");
        assert_eq!(
            (batch.mode.as_str(), batch.row_count, payload),
            (
                "EXACT",
                5,
                vec![
                    ("DELETE".to_owned(), 1, "label".to_owned(), "old".to_owned()),
                    ("DELETE".to_owned(), 1, "label".to_owned(), "old".to_owned()),
                    ("INSERT".to_owned(), 1, "label".to_owned(), "new".to_owned()),
                    ("INSERT".to_owned(), 1, "label".to_owned(), "new".to_owned()),
                    ("INSERT".to_owned(), 1, "label".to_owned(), "new".to_owned()),
                ]
            )
        );
        assert_eq!(
            reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await,
            "APPLIED"
        );
    }
    let rows: Vec<(i32, String, String)> = sqlx::query_as(
        "SELECT value, label, category FROM terminal ORDER BY value, label, category",
    )
    .fetch_all(&mut *tx)
    .await
    .expect("read complete duplicate output");
    assert_eq!(rows, vec![(1, "label".to_owned(), "new".to_owned()); 3]);
    tx.commit()
        .await
        .expect("commit exact refresh and acknowledgement");
}

#[tokio::test]
async fn test_graph_keyless_snapshots_preserve_exact_connect_split_and_delete() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE source (id INT PRIMARY KEY, value TEXT NOT NULL)")
        .await;
    db.execute("INSERT INTO source VALUES (1, 'same'), (2, 'same')")
        .await;
    for (name, query) in [
        ("normalized", "SELECT id, value FROM source"),
        (
            "raw_pairs",
            "SELECT l.id AS left_id, r.id AS right_id FROM normalized l JOIN normalized r ON l.value = r.value AND l.id < r.id",
        ),
        (
            "pair_set",
            "SELECT left_id, right_id FROM raw_pairs GROUP BY left_id, right_id",
        ),
        (
            "enriched",
            "SELECT p.left_id, p.right_id, l.value AS left_value, r.value AS right_value FROM pair_set p LEFT JOIN normalized l ON l.id = p.left_id LEFT JOIN normalized r ON r.id = p.right_id",
        ),
        (
            "terminal",
            "SELECT left_id, right_id, left_value, right_value FROM enriched",
        ),
    ] {
        sqlx::query("SELECT pgtrickle.create_stream_table(name => $1, query => $2, schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
            .bind(name)
            .bind(query)
            .execute(&db.pool)
            .await
            .expect("create graph member");
    }
    let root = "public.terminal";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    let mut consumers = Vec::new();
    for relation in ["public.enriched", root] {
        let contract = reference_clients::stream_contract_digest(&db.pool, relation).await;
        consumers.push(reference_clients::register(&db.pool, relation, relation, &contract).await);
    }
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let mut tx = db.pool.begin().await.expect("begin baseline");
    for consumer in &consumers {
        let (token, _) = reference_clients::begin_resnapshot(&mut *tx, &consumer.consumer_id).await;
        assert_eq!(
            reference_clients::ack_resnapshot(&mut *tx, &consumer.consumer_id, &token).await,
            "ACTIVE"
        );
    }
    tx.commit().await.expect("commit baseline");

    for (mutation, action, expected_rows) in [
        (
            "UPDATE source SET value = 'other' WHERE id = 2",
            Some("DELETE"),
            Vec::new(),
        ),
        (
            "UPDATE source SET value = 'same' WHERE id = 2",
            Some("INSERT"),
            vec![(1, 2, "same".to_owned(), "same".to_owned())],
        ),
        (
            "DELETE FROM source WHERE id = 2",
            Some("DELETE"),
            Vec::new(),
        ),
        ("INSERT INTO source VALUES (3, 'other')", None, Vec::new()),
    ] {
        db.execute(mutation).await;
        let mut tx = db.pool.begin().await.expect("begin mutation refresh");
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *tx)
            .await
            .expect("select differential strategy");
        reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
        for consumer in &consumers {
            let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
            let payload: Vec<(String, i32, i32, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT action, left_id, right_id, left_value, right_value FROM {} WHERE batch_token = $1 ORDER BY ordinal",
                consumer.delta_relation
            ))).bind(batch.batch_token).fetch_all(&mut *tx).await.expect("read full delta payload");
            let expected_payload = action
                .map(|action| {
                    vec![(
                        action.to_owned(),
                        1,
                        2,
                        "same".to_owned(),
                        "same".to_owned(),
                    )]
                })
                .unwrap_or_default();
            assert_eq!(
                (batch.mode.as_str(), batch.row_count, payload),
                ("EXACT", expected_payload.len() as i64, expected_payload),
                "{mutation}"
            );
            assert_eq!(
                reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await,
                "APPLIED"
            );
        }
        let rows: Vec<(i32, i32, String, String)> = sqlx::query_as("SELECT left_id, right_id, left_value, right_value FROM terminal ORDER BY left_id, right_id")
            .fetch_all(&mut *tx).await.expect("read complete terminal output");
        assert_eq!(rows, expected_rows, "{mutation}");
        tx.commit()
            .await
            .expect("commit exact refresh and acknowledgement");
    }
}
