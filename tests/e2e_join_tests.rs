mod e2e;
use e2e::E2eDb;

#[tokio::test]
async fn test_join_endpoint_scope_preserves_throwing_projections_and_unaffected_rows() {
    let mut db = E2eDb::new_dedicated_instance().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.alter_db_set_and_reconnect("pg_trickle.cdc_mode", "'trigger'")
        .await;
    db.execute("CREATE FUNCTION public.endpoint_divide(numeric,numeric) RETURNS numeric LANGUAGE SQL IMMUTABLE AS 'SELECT 100/($1-$2)'").await;
    for mode in ["row", "statement"] {
        db.alter_db_set_and_reconnect("pg_trickle.cdc_trigger_mode", &format!("'{mode}'"))
            .await;
        for (index, (data_type, a, b)) in [
            ("smallint", "1", "2"),
            ("integer", "1", "2"),
            ("bigint", "1", "2"),
            ("boolean", "true", "false"),
            (
                "uuid",
                "'00000000-0000-0000-0000-000000000001'",
                "'00000000-0000-0000-0000-000000000002'",
            ),
            ("bytea", "decode('01','hex')", "decode('02','hex')"),
        ]
        .into_iter()
        .enumerate()
        {
            let prefix = format!("endpoint_{mode}_{index}");
            let left = format!("{prefix}_l");
            let right = format!("{prefix}_r");
            let stream = format!("{prefix}_st");
            for table in [&left, &right] {
                db.execute(&format!("CREATE TABLE {table}(id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED,k {data_type},v NUMERIC)")).await;
            }
            db.execute(&format!(
                "INSERT INTO {left} VALUES(1,{a},1),(2,{a},3),(3,NULL,99),(4,{b},50)"
            ))
            .await;
            db.execute(&format!(
                "INSERT INTO {right} VALUES(10,{a},0),(11,{a},-1),(12,NULL,999),(13,{b},5)"
            ))
            .await;
            let join = if index % 2 == 0 {
                "ON l.k=r.k"
            } else {
                "USING(k)"
            };
            let expression = if index % 2 == 0 {
                "100/(l.v-r.v)"
            } else {
                "public.endpoint_divide(l.v,r.v)"
            };
            let query = format!(
                "SELECT l.id AS lid,r.id AS rid,{expression} AS quotient FROM {left} l JOIN {right} r {join}"
            );
            db.create_st(&stream, &query, "24h", "DIFFERENTIAL").await;
            let untouched: String = db
                .query_scalar(&format!("SELECT xmin::text FROM {stream} WHERE lid=4"))
                .await;
            if index == 0 {
                for isolation in ["REPEATABLE READ", "SERIALIZABLE"] {
                    let mut transaction = db.pool.acquire().await.unwrap();
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "BEGIN ISOLATION LEVEL {isolation}"
                    )))
                    .execute(&mut *transaction)
                    .await
                    .unwrap();
                    sqlx::query("SELECT 1")
                        .execute(&mut *transaction)
                        .await
                        .unwrap();
                    let error = sqlx::query(sqlx::AssertSqlSafe(format!(
                        "SELECT pgtrickle.refresh_stream_table('{stream}')"
                    )))
                    .execute(&mut *transaction)
                    .await
                    .expect_err("late source locks cannot refresh an old transaction snapshot");
                    assert!(
                        error.to_string().contains("requires READ COMMITTED"),
                        "{error}"
                    );
                    sqlx::query("ROLLBACK")
                        .execute(&mut *transaction)
                        .await
                        .unwrap();
                }
            }
            let mut connection = db.pool.acquire().await.unwrap();
            for sql in [
                "SET pg_trickle.refresh_strategy='differential'",
                "SET pg_trickle.differential_max_change_ratio=0",
                "SET pg_trickle.dvm_decision_trace=on",
                "SET pg_trickle.log_delta_sql=on",
                "SET log_min_messages=debug1",
            ] {
                sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
                    .execute(&mut *connection)
                    .await
                    .unwrap();
            }
            let mut mutations = [1, -1]
                .into_iter()
                .map(|change| {
                    format!(
                        "BEGIN; UPDATE {left} SET v=v+({change}) WHERE id IN(1,2); \
                     UPDATE {right} SET v=v+({change}) WHERE id IN(10,11); COMMIT"
                    )
                })
                .collect::<Vec<_>>();
            mutations.push(format!(
                "BEGIN; INSERT INTO {left} VALUES(1,{a},9); DELETE FROM {left} WHERE id=1 AND v=1; \
                 INSERT INTO {left} VALUES(99,{a},0); UPDATE {left} SET v=1 WHERE id=99; \
                 DELETE FROM {left} WHERE id=99; COMMIT"
            ));
            for mutation in mutations {
                let diagnostic_mutation = mutation.clone();
                sqlx::raw_sql(sqlx::AssertSqlSafe(mutation))
                    .execute(&db.pool)
                    .await
                    .unwrap();
                db.try_execute(&query)
                    .await
                    .expect("the coherent native endpoint must remain valid");
                let before: i64 = db.query_scalar(&format!(
                    "SELECT coalesce(max(h.refresh_id),0) FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING(pgt_id) WHERE s.pgt_name='{stream}'"
                )).await;
                let refreshed = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT pgtrickle.refresh_stream_table('{stream}')"
                )))
                .execute(&mut *connection)
                .await;
                if let Err(error) = refreshed {
                    let logs = tokio::process::Command::new("docker")
                        .args(["logs", db.container_id()])
                        .output()
                        .await
                        .unwrap();
                    let directory = std::env::var("PGT_LIFECYCLE_ARTIFACT_DIR")
                        .unwrap_or_else(|_| "artifacts/join-endpoints".into());
                    std::fs::create_dir_all(&directory).unwrap();
                    std::fs::write(
                        std::path::Path::new(&directory).join("join-endpoint-failure.log"),
                        format!(
                            "{prefix}: {diagnostic_mutation}\n{error}\n{}{}",
                            String::from_utf8_lossy(&logs.stdout),
                            String::from_utf8_lossy(&logs.stderr)
                        ),
                    )
                    .unwrap();
                    panic!(
                        "endpoint-valid projection must not evaluate mixed pairs: {prefix}: {diagnostic_mutation}: {error}"
                    );
                }
                e2e::oracle::assert_st_query_exact(
                    &db,
                    &stream,
                    &query,
                    "coherent endpoint/key scope",
                )
                .await;
                let (after,action,fallback): (i64,String,bool) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT h.refresh_id,h.action,coalesce(h.was_full_fallback,false) FROM pgtrickle.pgt_refresh_history h \
                     JOIN pgtrickle.pgt_stream_tables s USING(pgt_id) WHERE s.pgt_name='{stream}' AND h.status='COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1"
                ))).fetch_one(&db.pool).await.unwrap();
                assert!(after > before);
                assert_eq!(action, "DIFFERENTIAL");
                assert!(!fallback);
                let xmin: String = db
                    .query_scalar(&format!("SELECT xmin::text FROM {stream} WHERE lid=4"))
                    .await;
                assert_eq!(xmin, untouched, "unaffected key must retain its stored row");
            }
            let state_sql = format!(
                "SELECT json_build_object('frontier',frontier,'rows',(SELECT json_agg(q ORDER BY lid,rid) \
                 FROM (SELECT lid,rid,quotient FROM {stream}) q))::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='{stream}'"
            );
            let checkpoint: String = db.query_scalar(&state_sql).await;
            db.execute(&format!("UPDATE {left} SET v=0 WHERE id=1"))
                .await;
            for sql in [
                &query,
                &format!("SELECT pgtrickle.refresh_stream_table('{stream}')"),
            ] {
                let error = db
                    .try_execute(sql)
                    .await
                    .expect_err("invalid native endpoint must still fail");
                assert_eq!(
                    error.as_database_error().and_then(|e| e.code()).as_deref(),
                    Some("22012"),
                    "{error}"
                );
            }
            assert_eq!(
                db.query_scalar::<String>(&state_sql).await,
                checkpoint,
                "failed refresh published rows or progress"
            );
        }
    }
    let logs = tokio::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .await
        .unwrap();
    assert!(logs.status.success());
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    assert!(
        logs.contains("\"operator\":\"JoinEndpoint\""),
        "actual endpoint route was not witnessed: {logs}"
    );
}

async fn refresh_differential_and_assert(db: &E2eDb, name: &str, query: &str) {
    refresh_differential_and_assert_with_config(db, name, query, &[]).await;
}

async fn refresh_differential_and_assert_with_config(
    db: &E2eDb,
    name: &str,
    query: &str,
    extra_config: &[&str],
) {
    let refresh = format!("SELECT pgtrickle.refresh_stream_table('{name}')");
    let mut config = vec![
        "SET pg_trickle.refresh_strategy = 'differential'",
        "SET pg_trickle.differential_max_change_ratio = 0",
    ];
    config.extend_from_slice(extra_config);
    db.try_execute_with_config(&config, &refresh)
        .await
        .unwrap_or_else(|error| panic!("{name}: differential refresh failed: {error}"));
    let (action, status, full_fallback): (String, String, bool) = sqlx::query_as(
        "SELECT h.action, h.status, h.was_full_fallback \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = $1 ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(name)
    .fetch_one(&db.pool)
    .await
    .expect("latest refresh history");
    assert_eq!(action, "DIFFERENTIAL", "{name} refresh action");
    assert_eq!(status, "COMPLETED", "{name} refresh status");
    assert!(!full_fallback, "{name} unexpectedly used full fallback");
    db.assert_st_matches_query(name, query).await;
}

#[tokio::test]
async fn test_nested_semijoin_correction_is_emitted_past_scan_threshold() {
    let mut db = E2eDb::new().await.with_extension().await;
    let options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .options([("pg_trickle.part3_max_scan_count", "1")]);
    db.pool.close().await;
    db.pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await
        .expect("connect with low Part 3 scan threshold");

    db.execute("CREATE TABLE deep_corr_a (id INT PRIMARY KEY)")
        .await;
    db.execute("CREATE TABLE deep_corr_b (id INT PRIMARY KEY)")
        .await;
    db.execute("CREATE TABLE deep_corr_c (id INT PRIMARY KEY)")
        .await;
    db.execute("CREATE TABLE deep_corr_gate (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO deep_corr_a VALUES (2)").await;
    let query = "SELECT a.id FROM deep_corr_a a JOIN deep_corr_b b ON b.id = a.id \
                 JOIN deep_corr_c c ON c.id = b.id \
                 WHERE EXISTS (SELECT 1 FROM deep_corr_gate g WHERE g.id = a.id)";
    db.create_st("deep_corr_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("deep_corr_st", query).await;

    db.execute_seq(&[
        "BEGIN",
        "INSERT INTO deep_corr_a VALUES (1)",
        "INSERT INTO deep_corr_b VALUES (1)",
        "INSERT INTO deep_corr_c VALUES (1)",
        "INSERT INTO deep_corr_gate VALUES (1)",
        "DELETE FROM deep_corr_a WHERE id = 2",
        "COMMIT",
    ])
    .await;
    refresh_differential_and_assert(&db, "deep_corr_st", query).await;
}

#[tokio::test]
async fn test_inner_join_erroring_non_equi_uses_coherent_endpoint_snapshots() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE err_join_left (id INT PRIMARY KEY, grp INT NOT NULL, val INT)")
        .await;
    db.execute("CREATE TABLE err_join_right (id INT PRIMARY KEY, grp INT NOT NULL, val INT)")
        .await;
    db.execute("INSERT INTO err_join_left VALUES (1, 1, 2), (2, 1, 4), (3, 2, NULL)")
        .await;
    db.execute("INSERT INTO err_join_right VALUES (10, 1, 1), (11, 1, 1), (12, 2, 5)")
        .await;
    let query = "SELECT l.grp, l.val AS left_val, r.val AS right_val \
                 FROM err_join_left l JOIN err_join_right r \
                   ON l.grp = r.grp AND 10 / (l.val - r.val) > 0";
    db.create_st("err_join_endpoint_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("err_join_endpoint_st", query)
        .await;

    // The old left value equals the new right value, so the algebraic delta
    // would form a zero denominator although both committed endpoints are safe.
    db.execute_seq(&[
        "BEGIN",
        "UPDATE err_join_left SET val = 3 WHERE id = 1",
        "UPDATE err_join_right SET val = 2 WHERE id = 10",
        "COMMIT",
    ])
    .await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;

    // Reverse the transition and update each row twice before the next refresh.
    db.execute_seq(&[
        "BEGIN",
        "UPDATE err_join_left SET val = 4 WHERE id = 1",
        "UPDATE err_join_right SET val = 3 WHERE id = 10",
        "UPDATE err_join_left SET val = 2 WHERE id = 1",
        "UPDATE err_join_right SET val = 1 WHERE id = 10",
        "COMMIT",
    ])
    .await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;

    db.execute("UPDATE err_join_left SET val = 5 WHERE id = 2")
        .await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;

    // Move a row to another equi-key, insert and delete duplicate-key matches,
    // then transition a NULL value into a valid endpoint row.
    db.execute("UPDATE err_join_left SET grp = 2 WHERE id = 1")
        .await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;
    db.execute_seq(&[
        "BEGIN",
        "INSERT INTO err_join_left VALUES (4, 1, 8)",
        "DELETE FROM err_join_right WHERE id = 11",
        "COMMIT",
    ])
    .await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;
    db.execute("UPDATE err_join_left SET val = 7 WHERE id = 3")
        .await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;
    db.execute("DELETE FROM err_join_left WHERE id = 2").await;
    refresh_differential_and_assert(&db, "err_join_endpoint_st", query).await;

    // A real new-endpoint division error must still surface as PostgreSQL 22012.
    db.execute("UPDATE err_join_left SET val = 1 WHERE id = 4")
        .await;
    let error = db
        .try_execute_with_config(
            &[
                "SET pg_trickle.refresh_strategy = 'differential'",
                "SET pg_trickle.differential_max_change_ratio = 0",
            ],
            "SELECT pgtrickle.refresh_stream_table('err_join_endpoint_st')",
        )
        .await
        .expect_err("a genuine invalid new endpoint must fail");
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code());
    assert_eq!(code.as_deref(), Some("22012"), "endpoint SQLSTATE: {error}");
    let stored_rows: Vec<(i32, i32, i32)> = sqlx::query_as(
        "SELECT grp, left_val, right_val FROM err_join_endpoint_st \
         ORDER BY grp, left_val, right_val",
    )
    .fetch_all(&db.pool)
    .await
    .expect("failed refresh preserves the last committed stream-table rows");
    assert_eq!(stored_rows, vec![(1, 8, 1), (2, 7, 5)]);
    db.pool.close().await;
}

#[tokio::test]
async fn test_nested_bytea_equality_keeps_throwing_projection_differential() {
    let mut db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.alter_db_set_and_reconnect("pg_trickle.cdc_mode", "'trigger'")
        .await;
    db.execute(
        "CREATE TABLE nested_bytea_left (id INT PRIMARY KEY, k BYTEA NOT NULL, v INT NOT NULL)",
    )
    .await;
    db.execute("CREATE TABLE nested_bytea_middle (id INT PRIMARY KEY, k BYTEA NOT NULL)")
        .await;
    db.execute(
        "CREATE TABLE nested_bytea_right (id INT PRIMARY KEY, k BYTEA NOT NULL, v INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO nested_bytea_left VALUES (1,decode('01','hex'),2),(2,decode('02','hex'),9)",
    )
    .await;
    db.execute(
        "INSERT INTO nested_bytea_middle VALUES (10,decode('01','hex')),(20,decode('02','hex'))",
    )
    .await;
    db.execute("INSERT INTO nested_bytea_right VALUES (100,decode('01','hex'),1),(200,decode('02','hex'),5)")
        .await;
    let query = "SELECT l.id AS left_id,m.id AS middle_id,r.id AS right_id,100/(l.v-r.v) AS quotient \
                 FROM nested_bytea_left l JOIN nested_bytea_middle m ON l.k=m.k \
                 JOIN nested_bytea_right r ON m.k=r.k";
    db.create_st("nested_bytea_endpoint_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("nested_bytea_endpoint_st", query)
        .await;

    // The old/old and new/new endpoints are valid, while an old-left/new-right
    // pair would divide by zero before signed rows could cancel.
    db.execute_seq(&[
        "BEGIN",
        "UPDATE nested_bytea_left SET v=3 WHERE id=1",
        "UPDATE nested_bytea_right SET v=2 WHERE id=100",
        "COMMIT",
    ])
    .await;
    refresh_differential_and_assert(&db, "nested_bytea_endpoint_st", query).await;
}

#[tokio::test]
async fn test_inner_join_erroring_non_equi_handles_self_and_nested_joins() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE err_noeq_left (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("CREATE TABLE err_noeq_right (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO err_noeq_left VALUES (1, 2), (2, 4)")
        .await;
    db.execute("INSERT INTO err_noeq_right VALUES (10, 1), (11, 7)")
        .await;
    let no_equi_query = "SELECT l.id AS lid, l.val AS lv, r.id AS rid, r.val AS rv \
                         FROM err_noeq_left l JOIN err_noeq_right r \
                           ON 10 / (l.val - r.val) > 0";
    db.create_st("err_noeq_st", no_equi_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute("UPDATE err_noeq_left SET val = 3 WHERE id = 1")
        .await;
    db.execute("UPDATE err_noeq_right SET val = 2 WHERE id = 10")
        .await;
    refresh_differential_and_assert(&db, "err_noeq_st", no_equi_query).await;

    db.execute("CREATE TABLE err_self (id INT PRIMARY KEY, grp INT, val INT)")
        .await;
    db.execute("INSERT INTO err_self VALUES (1, 1, 2), (2, 1, 1), (3, 1, 5)")
        .await;
    let self_query = "SELECT a.id AS aid, b.id AS bid, a.val AS av, b.val AS bv \
                      FROM err_self a JOIN err_self b \
                        ON a.grp = b.grp AND a.id < b.id \
                       AND 10 / (a.val - b.val) > 0";
    db.create_st("err_self_st", self_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute("UPDATE err_self SET val = 3 WHERE id = 1").await;
    db.execute("UPDATE err_self SET val = 2 WHERE id = 2").await;
    refresh_differential_and_assert(&db, "err_self_st", self_query).await;

    db.execute("CREATE TABLE err_nested_a (id INT PRIMARY KEY)")
        .await;
    db.execute("CREATE TABLE err_nested_b (id INT PRIMARY KEY, a_id INT, grp INT, val INT)")
        .await;
    db.execute("CREATE TABLE err_nested_c (id INT PRIMARY KEY, grp INT, val INT)")
        .await;
    db.execute("INSERT INTO err_nested_a VALUES (1)").await;
    db.execute("INSERT INTO err_nested_b VALUES (1, 1, 1, 2)")
        .await;
    db.execute("INSERT INTO err_nested_c VALUES (1, 1, 1)")
        .await;
    let nested_query = "SELECT a.id, b.val AS bv, c.val AS cv \
                        FROM err_nested_a a JOIN err_nested_b b ON a.id = b.a_id \
                        JOIN err_nested_c c ON b.grp = c.grp \
                          AND 10 / (b.val - c.val) > 0";
    db.create_st("err_nested_st", nested_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute("UPDATE err_nested_b SET val = 3 WHERE id = 1")
        .await;
    db.execute("UPDATE err_nested_c SET val = 2 WHERE id = 1")
        .await;
    refresh_differential_and_assert(&db, "err_nested_st", nested_query).await;
}

#[tokio::test]
async fn test_full_join_multi_row_unmatched() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fj_multi_left (id INT, val TEXT)")
        .await;
    db.execute("CREATE TABLE fj_multi_right (id INT, val TEXT)")
        .await;

    db.execute("INSERT INTO fj_multi_left VALUES (1, 'L1'), (2, 'L2')")
        .await;
    db.execute("INSERT INTO fj_multi_right VALUES (3, 'R3'), (4, 'R4'), (5, 'R5')")
        .await;

    let q = "SELECT l.id as lid, r.id as rid FROM fj_multi_left l FULL JOIN fj_multi_right r ON l.id = r.id";

    db.create_st("fj_multi_st", q, "1m", "DIFFERENTIAL").await;

    db.assert_st_matches_query("fj_multi_st", q).await;

    // Add match
    db.execute("INSERT INTO fj_multi_left VALUES (3, 'L3')")
        .await;
    db.refresh_st("fj_multi_st").await;

    db.assert_st_matches_query("fj_multi_st", q).await;
}

// ── TG2-JOIN: Multi-cycle UPDATE/DELETE correctness ──────────────────

/// INNER JOIN: source row updated → stream table reflects new join value.
#[tokio::test]
async fn test_inner_join_update_propagation() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE ij_orders (id INT PRIMARY KEY, customer_id INT, amount INT)")
        .await;
    db.execute("CREATE TABLE ij_customers (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("INSERT INTO ij_customers VALUES (1, 'Alice'), (2, 'Bob')")
        .await;
    db.execute("INSERT INTO ij_orders VALUES (10, 1, 100), (11, 2, 200), (12, 1, 50)")
        .await;

    let q = "SELECT o.id AS oid, c.name, o.amount \
             FROM ij_orders o JOIN ij_customers c ON o.customer_id = c.id";
    db.create_st("ij_upd_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("ij_upd_st", q).await;

    // UPDATE: change customer name → reflected in join result
    db.execute("UPDATE ij_customers SET name = 'ALICE' WHERE id = 1")
        .await;
    db.refresh_st("ij_upd_st").await;
    db.assert_st_matches_query("ij_upd_st", q).await;

    // UPDATE: change join key on order → row moves to different customer
    db.execute("UPDATE ij_orders SET customer_id = 2 WHERE id = 12")
        .await;
    db.refresh_st("ij_upd_st").await;
    db.assert_st_matches_query("ij_upd_st", q).await;

    // DELETE: remove an order → row disappears from join
    db.execute("DELETE FROM ij_orders WHERE id = 10").await;
    db.refresh_st("ij_upd_st").await;
    db.assert_st_matches_query("ij_upd_st", q).await;

    // DELETE: remove a customer with remaining orders → their orders leave join
    db.execute("DELETE FROM ij_customers WHERE id = 2").await;
    db.refresh_st("ij_upd_st").await;
    db.assert_st_matches_query("ij_upd_st", q).await;
}

/// LEFT JOIN: right-side DELETE → stream table row transitions to NULL.
#[tokio::test]
async fn test_left_join_right_delete_null_transition() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE lj_dept (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("CREATE TABLE lj_emp (id INT PRIMARY KEY, dept_id INT, emp_name TEXT)")
        .await;
    db.execute("INSERT INTO lj_dept VALUES (1, 'Engineering'), (2, 'Sales'), (3, 'Marketing')")
        .await;
    db.execute("INSERT INTO lj_emp VALUES (10, 1, 'Alice'), (11, 2, 'Bob'), (12, 1, 'Carol')")
        .await;

    let q = "SELECT d.id AS did, d.name AS dept_name, e.emp_name \
             FROM lj_dept d LEFT JOIN lj_emp e ON e.dept_id = d.id";
    db.create_st("lj_del_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("lj_del_st", q).await;

    // DELETE: remove all employees from Engineering → dept rows get NULL emp_name
    db.execute("DELETE FROM lj_emp WHERE dept_id = 1").await;
    db.refresh_st("lj_del_st").await;
    db.assert_st_matches_query("lj_del_st", q).await;

    // UPDATE: move Bob to Marketing
    db.execute("UPDATE lj_emp SET dept_id = 3 WHERE id = 11")
        .await;
    db.refresh_st("lj_del_st").await;
    db.assert_st_matches_query("lj_del_st", q).await;

    // INSERT: add employee to empty dept
    db.execute("INSERT INTO lj_emp VALUES (13, 2, 'Dave')")
        .await;
    db.refresh_st("lj_del_st").await;
    db.assert_st_matches_query("lj_del_st", q).await;
}

/// FULL JOIN: both-side UPDATE in same cycle → no phantom rows.
#[tokio::test]
async fn test_full_join_both_side_update() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fj_a (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("CREATE TABLE fj_b (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO fj_a VALUES (1, 'A1'), (2, 'A2'), (3, 'A3')")
        .await;
    db.execute("INSERT INTO fj_b VALUES (2, 'B2'), (3, 'B3'), (4, 'B4')")
        .await;

    let q = "SELECT a.id AS aid, a.val AS aval, b.id AS bid, b.val AS bval \
             FROM fj_a a FULL JOIN fj_b b ON a.id = b.id";
    db.create_st("fj_both_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("fj_both_st", q).await;

    // Both-side UPDATE in same cycle: update matched rows on both sides
    db.execute("UPDATE fj_a SET val = 'A2-updated' WHERE id = 2")
        .await;
    db.execute("UPDATE fj_b SET val = 'B2-updated' WHERE id = 2")
        .await;
    db.refresh_st("fj_both_st").await;
    db.assert_st_matches_query("fj_both_st", q).await;

    // DELETE from left side → previously matched row becomes right-only
    db.execute("DELETE FROM fj_a WHERE id = 3").await;
    db.refresh_st("fj_both_st").await;
    db.assert_st_matches_query("fj_both_st", q).await;

    // INSERT + DELETE in same cycle
    db.execute("INSERT INTO fj_a VALUES (4, 'A4')").await;
    db.execute("DELETE FROM fj_b WHERE id = 4").await;
    db.refresh_st("fj_both_st").await;
    db.assert_st_matches_query("fj_both_st", q).await;
}

/// INNER JOIN with large stream table: simultaneous UPDATE on both sides forces
/// PH-D1 strategy (ratio < 1%) and must produce correct results. This is the
/// G17-SOAK soak_join scenario that triggered a duplicate-key constraint error.
#[tokio::test]
async fn test_inner_join_simultaneous_both_sides_update_large() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE ij_big_left (
            id SERIAL PRIMARY KEY,
            category INT NOT NULL,
            value NUMERIC(12,2) NOT NULL,
            label TEXT NOT NULL
        )",
    )
    .await;
    db.execute(
        "CREATE TABLE ij_big_right (
            id SERIAL PRIMARY KEY,
            category INT NOT NULL,
            value NUMERIC(12,2) NOT NULL,
            label TEXT NOT NULL
        )",
    )
    .await;

    // Insert 100 rows per source with 5 categories (20 rows/cat each).
    // Join output: 20×20×5 = 2000 rows. With 10 changes → ratio 0.5% < 1% → PH-D1.
    db.execute(
        "INSERT INTO ij_big_left (category, value, label)
         SELECT (g % 5), (g * 10)::numeric(12,2), 'L' || g
         FROM generate_series(1, 100) g",
    )
    .await;
    db.execute(
        "INSERT INTO ij_big_right (category, value, label)
         SELECT (g % 5), (g * 10)::numeric(12,2), 'R' || g
         FROM generate_series(1, 100) g",
    )
    .await;

    let q = "SELECT l.id, l.category, l.value, r.label AS label_r
             FROM ij_big_left l
             JOIN ij_big_right r ON l.category = r.category";
    let expected_q = q;
    db.create_st("ij_big_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("ij_big_st", expected_q).await;

    // Round 1: UPDATE 5 rows in left AND 5 rows in right simultaneously.
    // Both sources have changes in the same refresh cycle.
    db.execute("UPDATE ij_big_left SET value = value + 100, label = label || '_u' WHERE id <= 5")
        .await;
    db.execute("UPDATE ij_big_right SET value = value + 100, label = label || '_u' WHERE id <= 5")
        .await;
    db.refresh_st("ij_big_st").await;
    db.assert_st_matches_query("ij_big_st", expected_q).await;

    // Round 2: UPDATE different rows simultaneously.
    db.execute(
        "UPDATE ij_big_left SET value = value + 50, label = label || '_v' WHERE id BETWEEN 10 AND 15",
    )
    .await;
    db.execute(
        "UPDATE ij_big_right SET value = value + 50, label = label || '_v' WHERE id BETWEEN 10 AND 15",
    )
    .await;
    db.refresh_st("ij_big_st").await;
    db.assert_st_matches_query("ij_big_st", expected_q).await;

    // Round 3: INSERT new rows into BOTH sources + UPDATE existing rows.
    db.execute(
        "INSERT INTO ij_big_left (category, value, label)
         SELECT (g % 5), (g * 7)::numeric(12,2), 'NewL' || g
         FROM generate_series(1, 10) g",
    )
    .await;
    db.execute(
        "INSERT INTO ij_big_right (category, value, label)
         SELECT (g % 5), (g * 7)::numeric(12,2), 'NewR' || g
         FROM generate_series(1, 10) g",
    )
    .await;
    db.execute("UPDATE ij_big_left SET value = value + 25 WHERE id BETWEEN 20 AND 25")
        .await;
    db.execute("UPDATE ij_big_right SET value = value + 25 WHERE id BETWEEN 20 AND 25")
        .await;
    db.refresh_st("ij_big_st").await;
    db.assert_st_matches_query("ij_big_st", expected_q).await;

    // Round 4: Multi-cycle stress — UPDATE same rows multiple times in sequence.
    for i in 1..=5_u32 {
        db.execute(&format!(
            "UPDATE ij_big_left SET value = value + {i}, label = label || '.{i}'
             WHERE id BETWEEN 1 AND 10"
        ))
        .await;
        db.execute(&format!(
            "UPDATE ij_big_right SET value = value + {i}, label = label || '.{i}'
             WHERE id BETWEEN 1 AND 10"
        ))
        .await;
        db.refresh_st("ij_big_st").await;
        db.assert_st_matches_query("ij_big_st", expected_q).await;
    }
}

/// 3-table join chain: delete from middle table → correct propagation.
#[tokio::test]
async fn test_three_table_join_middle_delete() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE tj_region (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("CREATE TABLE tj_store (id INT PRIMARY KEY, region_id INT, store_name TEXT)")
        .await;
    db.execute("CREATE TABLE tj_sale (id INT PRIMARY KEY, store_id INT, amount INT)")
        .await;
    db.execute("INSERT INTO tj_region VALUES (1, 'North'), (2, 'South')")
        .await;
    db.execute(
        "INSERT INTO tj_store VALUES (10, 1, 'Store-A'), (11, 1, 'Store-B'), (12, 2, 'Store-C')",
    )
    .await;
    db.execute(
        "INSERT INTO tj_sale VALUES (100, 10, 500), (101, 11, 300), (102, 12, 700), (103, 10, 200)",
    )
    .await;

    let q = "SELECT r.name AS region, s.store_name, sa.amount \
             FROM tj_region r \
             JOIN tj_store s ON s.region_id = r.id \
             JOIN tj_sale sa ON sa.store_id = s.id";
    db.create_st("tj_mid_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("tj_mid_st", q).await;

    // DELETE from middle table: remove Store-A → its sales disappear
    db.execute("DELETE FROM tj_store WHERE id = 10").await;
    db.refresh_st("tj_mid_st").await;
    db.assert_st_matches_query("tj_mid_st", q).await;

    // UPDATE middle table: move Store-B to South region
    db.execute("UPDATE tj_store SET region_id = 2 WHERE id = 11")
        .await;
    db.refresh_st("tj_mid_st").await;
    db.assert_st_matches_query("tj_mid_st", q).await;

    // DELETE from leaf: remove a sale
    db.execute("DELETE FROM tj_sale WHERE id = 102").await;
    db.refresh_st("tj_mid_st").await;
    db.assert_st_matches_query("tj_mid_st", q).await;

    // INSERT new chain: new store + sale
    db.execute("INSERT INTO tj_store VALUES (13, 1, 'Store-D')")
        .await;
    db.execute("INSERT INTO tj_sale VALUES (104, 13, 999)")
        .await;
    db.refresh_st("tj_mid_st").await;
    db.assert_st_matches_query("tj_mid_st", q).await;
}

// ── TEST-1: JOIN delta R₀ co-delete tests (CORR-2) ─────────────────────
//
// Validate the co-delete scenario: UPDATE join key + DELETE join partner
// in the same refresh cycle. These verify that the R₀ fix correctly
// handles simultaneous key reassignment and partner removal.

/// TEST-1a: Simultaneous key change + right-side delete in same cycle.
///
/// Scenario: Order 10 changes customer from Alice to Charlie,
/// and Bob (customer 2) is deleted, all before a single refresh.
#[tokio::test]
async fn test_join_r0_key_change_plus_partner_delete() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE r0_orders (id INT PRIMARY KEY, customer_id INT, amount INT)")
        .await;
    db.execute("CREATE TABLE r0_customers (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("INSERT INTO r0_customers VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
        .await;
    db.execute("INSERT INTO r0_orders VALUES (10, 1, 100), (11, 2, 200)")
        .await;

    let q = "SELECT o.id AS oid, c.name, o.amount \
             FROM r0_orders o JOIN r0_customers c ON o.customer_id = c.id";
    db.create_st("r0_codelete_st", q, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("r0_codelete_st", q).await;

    // Same cycle: reassign order 10 to Charlie + delete Bob
    db.execute("UPDATE r0_orders SET customer_id = 3 WHERE id = 10")
        .await;
    db.execute("DELETE FROM r0_customers WHERE id = 2").await;
    db.refresh_st("r0_codelete_st").await;
    db.assert_st_matches_query("r0_codelete_st", q).await;
}

/// TEST-1b: UPDATE key + DELETE multiple right-side rows in same cycle.
///
/// Scenario: An order switches customer while two other customers are
/// deleted simultaneously, removing their associated order rows.
#[tokio::test]
async fn test_join_r0_key_change_plus_multi_partner_delete() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE r0m_orders (id INT PRIMARY KEY, cust_id INT, amt INT)")
        .await;
    db.execute("CREATE TABLE r0m_custs (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("INSERT INTO r0m_custs VALUES (1, 'A'), (2, 'B'), (3, 'C'), (4, 'D')")
        .await;
    db.execute("INSERT INTO r0m_orders VALUES (10, 1, 10), (11, 2, 20), (12, 3, 30), (13, 4, 40)")
        .await;

    let q = "SELECT o.id AS oid, c.name, o.amt \
             FROM r0m_orders o JOIN r0m_custs c ON o.cust_id = c.id";
    db.create_st("r0m_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("r0m_st", q).await;

    // Same cycle: order 10 moves to D, delete customers B and C
    db.execute("UPDATE r0m_orders SET cust_id = 4 WHERE id = 10")
        .await;
    db.execute("DELETE FROM r0m_custs WHERE id IN (2, 3)").await;
    db.refresh_st("r0m_st").await;
    db.assert_st_matches_query("r0m_st", q).await;
}

/// TEST-1c: Multi-cycle correctness after R₀ co-delete scenario.
///
/// Verifies that subsequent refresh cycles remain correct after an
/// initial co-delete cycle (no stale state lingers in change buffers).
#[tokio::test]
async fn test_join_r0_multi_cycle_after_codelete() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE r0c_items (id INT PRIMARY KEY, cat_id INT, val INT)")
        .await;
    db.execute("CREATE TABLE r0c_cats (id INT PRIMARY KEY, label TEXT)")
        .await;
    db.execute("INSERT INTO r0c_cats VALUES (1, 'X'), (2, 'Y'), (3, 'Z')")
        .await;
    db.execute("INSERT INTO r0c_items VALUES (10, 1, 100), (11, 2, 200)")
        .await;

    let q = "SELECT i.id AS iid, c.label, i.val \
             FROM r0c_items i JOIN r0c_cats c ON i.cat_id = c.id";
    db.create_st("r0c_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("r0c_st", q).await;

    // Cycle 1: co-delete — move item 10 to Z, delete Y
    db.execute("UPDATE r0c_items SET cat_id = 3 WHERE id = 10")
        .await;
    db.execute("DELETE FROM r0c_cats WHERE id = 2").await;
    db.refresh_st("r0c_st").await;
    db.assert_st_matches_query("r0c_st", q).await;

    // Cycle 2: normal insert
    db.execute("INSERT INTO r0c_cats VALUES (4, 'W')").await;
    db.execute("INSERT INTO r0c_items VALUES (12, 4, 300)")
        .await;
    db.refresh_st("r0c_st").await;
    db.assert_st_matches_query("r0c_st", q).await;

    // Cycle 3: update + delete again
    db.execute("UPDATE r0c_items SET val = 999 WHERE id = 10")
        .await;
    db.execute("DELETE FROM r0c_items WHERE id = 12").await;
    db.refresh_st("r0c_st").await;
    db.assert_st_matches_query("r0c_st", q).await;
}

#[tokio::test]
async fn test_nested_inner_join_correction_in_semijoin_context_matches_postgres() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE nc_left (id INT PRIMARY KEY)")
        .await;
    db.execute("CREATE TABLE nc_middle (id INT PRIMARY KEY, left_id INT, grp INT)")
        .await;
    db.execute("CREATE TABLE nc_right (id INT PRIMARY KEY, grp INT)")
        .await;
    db.execute("CREATE TABLE nc_gate (left_id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO nc_left VALUES (1)").await;
    db.execute("INSERT INTO nc_middle VALUES (1, 1, 1)").await;
    db.execute("INSERT INTO nc_right VALUES (1, 1)").await;
    db.execute("INSERT INTO nc_gate VALUES (1)").await;

    let query = "SELECT l.id AS left_id, m.id AS middle_id, r.id AS right_id, \
                 m.grp AS middle_group, r.grp AS right_group \
                 FROM nc_left l JOIN nc_middle m ON l.id = m.left_id \
                 JOIN nc_right r ON m.grp = r.grp \
                 WHERE EXISTS (SELECT 1 FROM nc_gate g WHERE g.left_id = l.id)";
    db.create_st("nc_join_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.refresh_st("nc_join_st").await;
    db.assert_st_matches_query("nc_join_st", query).await;

    // Both nested-join inputs change in one window. This semijoin plan splits
    // Part 1 on R₀, so the correction covers left inserts against both right
    // actions; left deletes are already handled by Part 1.
    db.execute("UPDATE nc_middle SET grp = 2 WHERE id = 1")
        .await;
    db.execute("UPDATE nc_right SET grp = 2 WHERE id = 1").await;
    refresh_differential_and_assert_with_config(
        &db,
        "nc_join_st",
        query,
        &["SET pg_trickle.dvm_decision_trace = on"],
    )
    .await;

    let logs = tokio::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .await
        .expect("read PostgreSQL logs for the generated delta witness");
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    assert!(
        logs.contains("Correction for nested join"),
        "the differential refresh did not generate the nested-join correction"
    );
    assert!(
        logs.contains("dl.__pgt_action = 'I'"),
        "the generated correction did not exercise the split Part 1 filter"
    );
}

#[tokio::test]
async fn test_nested_join_throwing_projection_avoids_invalid_mixed_pair() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE njtp_left (id INT PRIMARY KEY, value INT)")
        .await;
    db.execute("CREATE TABLE njtp_middle (id INT PRIMARY KEY, left_id INT, grp INT)")
        .await;
    db.execute("CREATE TABLE njtp_right (id INT PRIMARY KEY, grp INT, value INT)")
        .await;
    db.execute("INSERT INTO njtp_left VALUES (1, 1)").await;
    db.execute("INSERT INTO njtp_middle VALUES (1, 1, 1)").await;
    db.execute("INSERT INTO njtp_right VALUES (1, 1, 0)").await;

    let query = "SELECT l.id AS left_id, r.id AS right_id, \
                 100 / (l.value - r.value) AS quotient \
                 FROM njtp_left l \
                 JOIN njtp_middle m ON l.id = m.left_id \
                 JOIN njtp_right r ON m.grp = r.grp";
    db.create_st("njtp_st", query, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("njtp_st", query).await;

    // Both endpoint results are defined: 100/(1-0) and 100/(2-1).
    // A mixed old-left/new-right pair would divide by zero, so refresh must
    // preserve endpoint semantics through a change-key-scoped recomputation.
    db.execute("UPDATE njtp_left SET value = 2 WHERE id = 1")
        .await;
    db.execute("UPDATE njtp_right SET value = 1 WHERE id = 1")
        .await;
    db.refresh_st("njtp_st").await;
    db.assert_st_matches_query("njtp_st", query).await;
    let (action, full_fallback): (String, bool) = sqlx::query_as(
        "SELECT action, coalesce(was_full_fallback, false) \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'njtp_st' AND h.status = 'COMPLETED' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let operator_tree: String = sqlx::query_scalar(
        "SELECT value FROM pgtrickle.explain_st('njtp_st') WHERE property = 'operator_tree'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        action, "DIFFERENTIAL",
        "safe nested equijoins stay differential; parsed tree: {operator_tree}"
    );
    assert!(
        !full_fallback,
        "the nested endpoint plan must avoid whole-table fallback"
    );

    let storage_xmin_before_noop: String = sqlx::query_scalar(
        "SELECT xmin::text FROM pg_class WHERE oid = 'public.njtp_st'::regclass",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    db.refresh_st("njtp_st").await;
    let storage_xmin_after_noop: String = sqlx::query_scalar(
        "SELECT xmin::text FROM pg_class WHERE oid = 'public.njtp_st'::regclass",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        storage_xmin_after_noop, storage_xmin_before_noop,
        "an unchanged refresh must not rerun the nested-projection FULL fallback"
    );
}

#[tokio::test]
async fn test_nested_left_join_projection_preserves_null_extension_and_endpoints() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE nljp_left (id INT PRIMARY KEY, value INT)")
        .await;
    db.execute("CREATE TABLE nljp_middle (id INT PRIMARY KEY, left_id INT, grp INT)")
        .await;
    db.execute("CREATE TABLE nljp_right (id INT PRIMARY KEY, grp INT, value INT)")
        .await;
    db.execute("INSERT INTO nljp_left VALUES (1, 1), (2, 5)")
        .await;
    db.execute("INSERT INTO nljp_middle VALUES (1, 1, 1), (2, 2, 2)")
        .await;
    db.execute("INSERT INTO nljp_right VALUES (1, 1, 0)").await;

    let query = "SELECT a.id AS left_id, c.id AS right_id, \
                 CASE WHEN c.id IS NULL THEN 0 \
                      ELSE 100::numeric / (a.value - c.value) END::numeric AS quotient \
                 FROM nljp_left a \
                 JOIN nljp_middle b ON a.id = b.left_id \
                 LEFT JOIN nljp_right c ON b.grp = c.grp";
    db.create_st("nljp_st", query, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("nljp_st", query).await;

    // The new endpoints are safe (2 - 1), but an old-left/new-right pair
    // would divide by zero. The second left row also checks NULL extension.
    db.execute("UPDATE nljp_left SET value = 2 WHERE id = 1")
        .await;
    db.execute("UPDATE nljp_right SET value = 1 WHERE id = 1")
        .await;
    refresh_differential_and_assert(&db, "nljp_st", query).await;
}

#[tokio::test]
async fn test_nested_lateral_identity_cast_projection_stays_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE cast_lateral_left (id INT PRIMARY KEY, join_key INT NOT NULL, \
         email TEXT NOT NULL, changed_at TIMESTAMPTZ NOT NULL)",
    )
    .await;
    db.execute(
        "CREATE TABLE cast_lateral_middle (id INT PRIMARY KEY, left_key INT NOT NULL, \
         right_key INT NOT NULL)",
    )
    .await;
    db.execute("CREATE TABLE cast_lateral_right (id INT PRIMARY KEY, join_key INT NOT NULL)")
        .await;
    db.execute(
        "CREATE FUNCTION public.cast_lateral_normalize(value TEXT) RETURNS TEXT \
         LANGUAGE SQL IMMUTABLE PARALLEL SAFE AS 'SELECT lower($1)'",
    )
    .await;
    db.execute("INSERT INTO cast_lateral_left VALUES (1, 10, 'ALPHA', '2026-01-01 00:00:00+00')")
        .await;
    db.execute("INSERT INTO cast_lateral_middle VALUES (2, 10, 20)")
        .await;
    db.execute("INSERT INTO cast_lateral_right VALUES (3, 20)")
        .await;

    let query = "SELECT l.id AS left_id, m.id AS middle_id, r.id AS right_id, \
                 CAST(l.email AS TEXT) AS email, \
                 CAST(l.changed_at AS TIMESTAMPTZ) AS changed_at, \
                 normalized.normalized_email \
                 FROM public.cast_lateral_left l \
                 CROSS JOIN LATERAL public.cast_lateral_normalize(l.email) \
                   AS normalized(normalized_email) \
                 JOIN public.cast_lateral_middle m ON l.join_key = m.left_key \
                 JOIN public.cast_lateral_right r ON m.right_key = r.join_key";
    db.create_st("cast_lateral_nested_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("cast_lateral_nested_st", query)
        .await;

    db.execute_seq(&[
        "BEGIN",
        "UPDATE public.cast_lateral_left SET email = 'BETA', changed_at = '2026-01-02 00:00:00+00' WHERE id = 1",
        "UPDATE public.cast_lateral_middle SET right_key = 21 WHERE id = 2",
        "UPDATE public.cast_lateral_right SET join_key = 21 WHERE id = 3",
        "COMMIT",
    ])
    .await;
    refresh_differential_and_assert(&db, "cast_lateral_nested_st", query).await;

    let (action, full_fallback): (String, bool) = sqlx::query_as(
        "SELECT action, coalesce(was_full_fallback, false) \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'cast_lateral_nested_st' AND h.status = 'COMPLETED' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("refresh history row exists");
    assert_eq!(action, "DIFFERENTIAL");
    assert!(
        !full_fallback,
        "identity casts must not force nested FULL refresh"
    );
}

#[tokio::test]
async fn test_nested_join_long_primary_key_matches_snapshot_name() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE long_a(abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghij int PRIMARY KEY, k int NOT NULL)",
        "CREATE TABLE long_b(id int PRIMARY KEY, k int NOT NULL)",
        "CREATE TABLE long_c(id int PRIMARY KEY, k int NOT NULL)",
        "CREATE TABLE long_d(id int PRIMARY KEY, k int NOT NULL)",
        "INSERT INTO long_a SELECT i,i FROM generate_series(1,30) i",
        "INSERT INTO long_b SELECT * FROM long_a",
        "INSERT INTO long_c SELECT * FROM long_a",
        "INSERT INTO long_d SELECT * FROM long_a",
    ]).await;
    db.create_st("long_st",
        "SELECT a.k AS ak, b.id AS bid, c.id AS cid, d.id AS did FROM long_a a JOIN long_b b ON a.k=b.k \
         JOIN long_c c ON b.k=c.k JOIN long_d d ON c.k=d.k", "1h", "DIFFERENTIAL").await;
    db.execute("UPDATE long_d SET k=8 WHERE id=3").await;
    db.refresh_st("long_st").await;
    let correct: bool = db
        .query_scalar(
            "SELECT count(*)=1 AND bool_and((ak,bid,cid)=(8,8,8)) FROM long_st WHERE did=3",
        )
        .await;
    assert!(correct);
}

#[tokio::test]
async fn test_issue_1693_aggregate_over_join_subquery_and_cte_forms() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE SCHEMA r1693",
        "CREATE TABLE r1693.a (id int PRIMARY KEY, k int NOT NULL)",
        "CREATE TABLE r1693.b (k int PRIMARY KEY, name text)",
        "CREATE TABLE r1693.c (id int PRIMARY KEY, k int, x text)",
    ])
    .await;

    let forms = [
        (
            "r1693_st_f1",
            "SELECT s.k, s.n, c.x \
             FROM (SELECT b.k, count(*) AS n FROM r1693.a JOIN r1693.b ON b.k = a.k GROUP BY b.k) s \
             JOIN r1693.c ON c.id = s.k",
        ),
        (
            "r1693_st_f2",
            "SELECT s.k, s.n, e.x \
             FROM (SELECT b.k, count(*) AS n FROM r1693.a JOIN r1693.b ON b.k = a.k GROUP BY b.k) s \
             LEFT JOIN (SELECT c.k, min(c.x) AS x FROM r1693.c GROUP BY c.k) e ON e.k = s.k",
        ),
        (
            "r1693_st_f3",
            "WITH s AS (SELECT b.k, count(*) AS n FROM r1693.a JOIN r1693.b ON b.k = a.k GROUP BY b.k) \
             SELECT s.k, s.n, c.x FROM s JOIN r1693.c ON c.id = s.k",
        ),
        (
            "r1693_st_f8",
            "SELECT s.k, s.n \
             FROM (SELECT b.k, count(*) AS n FROM r1693.a JOIN r1693.b ON b.k = a.k GROUP BY b.k) s",
        ),
    ];

    // Create on empty tables — matching the original issue reproduction.
    for (name, query) in forms {
        db.create_st(name, query, "1h", "DIFFERENTIAL").await;
        db.assert_st_matches_query(name, query).await;
    }

    // Cycle 1: initial bulk inserts.
    db.execute_seq(&[
        "INSERT INTO r1693.b SELECT g, 'B' || g FROM generate_series(1, 20) g",
        "INSERT INTO r1693.a SELECT g, g % 20 + 1 FROM generate_series(1, 60) g",
        "INSERT INTO r1693.c SELECT g, g % 15 + 1, 'X' || (g % 7) FROM generate_series(1, 40) g",
    ])
    .await;
    for (name, query) in forms {
        refresh_differential_and_assert(&db, name, query).await;
    }

    // Cycle 2: mixed UPDATEs and DELETEs across all three tables.
    db.execute_seq(&[
        "UPDATE r1693.a SET k = 3 WHERE id <= 5",
        "DELETE FROM r1693.a WHERE k = 7",
        "UPDATE r1693.c SET x = 'Y' WHERE id % 3 = 0",
        "UPDATE r1693.b SET name = 'neu' WHERE k = 4",
    ])
    .await;
    for (name, query) in forms {
        refresh_differential_and_assert(&db, name, query).await;
    }

    // Cycle 3: delete a join partner completely and re-insert.
    db.execute_seq(&[
        "DELETE FROM r1693.b WHERE k = 3",
        "DELETE FROM r1693.c WHERE k = 2",
        "INSERT INTO r1693.b VALUES (21, 'B21')",
        "INSERT INTO r1693.a VALUES (101, 21), (102, 21)",
        "INSERT INTO r1693.c VALUES (41, 21, 'X21')",
        "UPDATE r1693.c SET x = 'X21_c' WHERE id = 21",
    ])
    .await;
    for (name, query) in forms {
        refresh_differential_and_assert(&db, name, query).await;
    }
}

#[tokio::test]
async fn test_issue_1693_agg_over_join_where_having_three_way_and_non_algebraic() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE SCHEMA r1693_ext",
        "CREATE TABLE r1693_ext.a (id int PRIMARY KEY, k int NOT NULL, v int NOT NULL)",
        "CREATE TABLE r1693_ext.b (k int PRIMARY KEY, name text)",
        "CREATE TABLE r1693_ext.d (k int PRIMARY KEY, weight int NOT NULL)",
        "CREATE TABLE r1693_ext.c (id int PRIMARY KEY, k int, x text)",
    ])
    .await;

    let cases = [
        // WHERE + HAVING inside aggregate-over-join joined to c.
        (
            "r1693_ext_st_where_having",
            "SELECT s.k, s.n, c.x \
             FROM (SELECT b.k, count(*) AS n FROM r1693_ext.a JOIN r1693_ext.b ON b.k = a.k \
                   WHERE a.v > 0 GROUP BY b.k HAVING count(*) >= 2) s \
             JOIN r1693_ext.c ON c.id = s.k",
        ),
        // 3-way join inside aggregate subquery joined to c.
        (
            "r1693_ext_st_three_way",
            "SELECT s.k, s.total_w, c.x \
             FROM (SELECT b.k, sum(d.weight + a.v) AS total_w \
                   FROM r1693_ext.a \
                   JOIN r1693_ext.b ON b.k = a.k \
                   JOIN r1693_ext.d ON d.k = b.k \
                   GROUP BY b.k) s \
             LEFT JOIN r1693_ext.c ON c.id = s.k",
        ),
        // Non-algebraic MIN/AVG over join in subquery joined to c.
        (
            "r1693_ext_st_min_join",
            "SELECT s.k, s.min_v, s.avg_v, c.x \
             FROM (SELECT b.k, min(a.v) AS min_v, avg(a.v)::numeric(10,2) AS avg_v \
                   FROM r1693_ext.a JOIN r1693_ext.b ON b.k = a.k GROUP BY b.k) s \
             JOIN r1693_ext.c ON c.id = s.k",
        ),
        // Non-algebraic MIN/AVG over join alone in FROM (f8 variant).
        (
            "r1693_ext_st_min_alone",
            "SELECT s.k, s.min_v \
             FROM (SELECT b.k, min(a.v) AS min_v FROM r1693_ext.a JOIN r1693_ext.b ON b.k = a.k GROUP BY b.k) s",
        ),
    ];

    for (name, query) in cases {
        db.create_st(name, query, "1h", "DIFFERENTIAL").await;
    }

    db.execute_seq(&[
        "INSERT INTO r1693_ext.b VALUES (1, 'b1'), (2, 'b2'), (3, 'b3')",
        "INSERT INTO r1693_ext.d VALUES (1, 10), (2, 20), (3, 30)",
        "INSERT INTO r1693_ext.a VALUES (1, 1, 5), (2, 1, 10), (3, 2, 0), (4, 2, 7), (5, 3, 2), (6, 3, 8)",
        "INSERT INTO r1693_ext.c VALUES (1, 1, 'c1'), (2, 2, 'c2'), (3, 3, 'c3')",
    ])
    .await;
    for (name, query) in cases {
        refresh_differential_and_assert(&db, name, query).await;
    }

    // Mutate extremum values, cross HAVING threshold, update 3-way weights, and delete rows.
    db.execute_seq(&[
        "DELETE FROM r1693_ext.a WHERE id = 1",
        "UPDATE r1693_ext.a SET v = 12 WHERE id = 3",
        "UPDATE r1693_ext.d SET weight = 25 WHERE k = 2",
        "DELETE FROM r1693_ext.a WHERE id = 5",
        "INSERT INTO r1693_ext.a VALUES (7, 1, 1), (8, 3, 4)",
        "UPDATE r1693_ext.c SET x = 'c1_upd' WHERE id = 1",
    ])
    .await;
    for (name, query) in cases {
        refresh_differential_and_assert(&db, name, query).await;
    }
}

#[tokio::test]
async fn test_differential_issue_1762_union_all_nested_uuid_join_and_custom_equality() {
    let mut db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.alter_db_set_and_reconnect("pg_trickle.cdc_mode", "'trigger'")
        .await;

    db.execute_seq(&[
        "CREATE TABLE d1762_org (id uuid PRIMARY KEY, name text NOT NULL)",
        "CREATE TABLE d1762_prod (id uuid PRIMARY KEY, meta json)",
        "CREATE TABLE d1762_mem (id uuid PRIMARY KEY, org_id uuid NOT NULL, prod_id uuid)",
        "CREATE TABLE d1762_other (id uuid PRIMARY KEY, meta json)",
        "CREATE SCHEMA d1762_custom_eq",
        "CREATE FUNCTION d1762_custom_eq.uuid_always_false(uuid, uuid) RETURNS boolean \
         LANGUAGE SQL IMMUTABLE AS 'SELECT false'",
        "CREATE OPERATOR d1762_custom_eq.= (\
            LEFTARG = uuid, RIGHTARG = uuid, \
            FUNCTION = d1762_custom_eq.uuid_always_false\
        )",
    ])
    .await;

    let o1 = "30000000-0000-0000-0000-000000000001";
    let o2 = "30000000-0000-0000-0000-000000000002";
    let p1 = "30000000-0000-0000-0000-000000000010";
    let p2 = "30000000-0000-0000-0000-000000000011";
    let m1 = "30000000-0000-0000-0000-000000000100";
    let m2 = "30000000-0000-0000-0000-000000000101";
    let m3 = "30000000-0000-0000-0000-000000000102";
    let x1 = "30000000-0000-0000-0000-000000000200";

    db.execute_seq(&[
        &format!("INSERT INTO d1762_org VALUES ('{o1}', 'acme'), ('{o2}', 'beta')"),
        &format!("INSERT INTO d1762_prod VALUES ('{p1}', '{{\"k\":1}}'), ('{p2}', NULL)"),
        &format!(
            "INSERT INTO d1762_mem VALUES \
             ('{m1}', '{o1}', '{p1}'), \
             ('{m2}', '{o1}', '{p1}'), \
             ('{m3}', '{o1}', NULL)"
        ),
        &format!("INSERT INTO d1762_other VALUES ('{x1}', '{{\"x\":1}}')"),
    ])
    .await;

    let union_query = "
        SELECT o.id::text || ':' || p.id::text AS computed_id,
               p.meta::text AS payload
        FROM d1762_mem m
        JOIN d1762_org o ON o.id = m.org_id
        JOIN d1762_prod p ON p.id = m.prod_id
        UNION ALL
        SELECT x.id::text AS computed_id,
               x.meta::text AS payload
        FROM d1762_other x
    ";

    let cte_union_query = "
        WITH joined AS (
            SELECT o.id::text || ':' || COALESCE(p.id::text, 'none') AS computed_id,
                   p.meta::text AS payload
            FROM d1762_mem m
            JOIN d1762_org o ON o.id = m.org_id
            LEFT JOIN d1762_prod p ON p.id = m.prod_id
            WHERE o.name <> 'excluded'
        )
        SELECT computed_id, payload FROM joined
        UNION ALL
        SELECT x.id::text AS computed_id, x.meta::text AS payload FROM d1762_other x
    ";

    db.create_st("d1762_diff_st", union_query, "1m", "DIFFERENTIAL")
        .await;
    db.create_st("d1762_diff_cte_st", cte_union_query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("d1762_diff_st", union_query)
        .await;
    db.assert_st_matches_query("d1762_diff_cte_st", cte_union_query)
        .await;

    // Cycle 1: zero-row write + inserts + payload updates across all sources.
    let p3 = "30000000-0000-0000-0000-000000000012";
    let m4 = "30000000-0000-0000-0000-000000000103";
    let x2 = "30000000-0000-0000-0000-000000000201";
    db.execute_seq(&[
        "DELETE FROM d1762_other WHERE false",
        &format!("INSERT INTO d1762_prod VALUES ('{p3}', '{{\"k\":3}}')"),
        &format!("INSERT INTO d1762_mem VALUES ('{m4}', '{o2}', '{p3}')"),
        &format!("INSERT INTO d1762_other VALUES ('{x2}', '{{\"x\":2}}')"),
        &format!("UPDATE d1762_prod SET meta = '{{\"k\":10}}' WHERE id = '{p1}'"),
        &format!("UPDATE d1762_org SET name = 'acme-2' WHERE id = '{o1}'"),
    ])
    .await;
    refresh_differential_and_assert(&db, "d1762_diff_st", union_query).await;
    refresh_differential_and_assert(&db, "d1762_diff_cte_st", cte_union_query).await;

    // Cycle 2: join-key changes (NULL <-> non-NULL), duplicate-key delete, and rollback.
    db.execute_seq(&[
        &format!("UPDATE d1762_mem SET prod_id = '{p1}' WHERE id = '{m3}'"),
        &format!("UPDATE d1762_mem SET prod_id = NULL WHERE id = '{m4}'"),
        &format!("DELETE FROM d1762_mem WHERE id = '{m2}'"),
        &format!("DELETE FROM d1762_other WHERE id = '{x1}'"),
    ])
    .await;
    db.execute_seq(&[
        "BEGIN",
        &format!("DELETE FROM d1762_prod WHERE id = '{p1}'"),
        "ROLLBACK",
    ])
    .await;
    refresh_differential_and_assert(&db, "d1762_diff_st", union_query).await;
    refresh_differential_and_assert(&db, "d1762_diff_cte_st", cte_union_query).await;

    // Cycle 3: custom = operator shadowing pg_catalog.= on uuid must fall back cleanly to FULL.
    db.try_execute_with_config(
        &["SET search_path = d1762_custom_eq, pg_catalog, public"],
        &format!(
            "SELECT pgtrickle.create_stream_table('public.d1762_shadow_diff_st', $${union_query}$$, '1m', 'DIFFERENTIAL')"
        ),
    )
    .await
    .expect("create ST with custom uuid = shadow");
    db.execute(&format!(
        "UPDATE public.d1762_prod SET meta = '{{\"k\":99}}' WHERE id = '{p1}'"
    ))
    .await;
    db.try_execute_with_config(
        &[
            "SET pg_trickle.refresh_strategy = 'differential'",
            "SET pg_trickle.differential_max_change_ratio = 0",
        ],
        "SELECT pgtrickle.refresh_stream_table('public.d1762_shadow_diff_st')",
    )
    .await
    .expect("custom equality operator fallback to FULL must succeed");
    let (action, fallback): (String, bool) = sqlx::query_as(
        "SELECT h.action, h.was_full_fallback \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = 'd1762_shadow_diff_st' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read fallback history");
    assert_eq!(action, "FULL");
    assert!(fallback);
    // Validate exact multiset against `union_query` under the stream's own
    // `defining_search_path` (where `d1762_custom_eq.=` returns false on uuid,
    // leaving only the `d1762_other` branch).
    let mut conn = db.pool.acquire().await.expect("acquire pool conn");
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    sqlx::query("SET LOCAL search_path = d1762_custom_eq, pg_catalog, public")
        .execute(&mut *conn)
        .await
        .unwrap();
    let drift: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM (\
            (SELECT computed_id, payload FROM public.d1762_shadow_diff_st EXCEPT ALL ({union_query}))\
            UNION ALL\
            (({union_query}) EXCEPT ALL SELECT computed_id, payload FROM public.d1762_shadow_diff_st)\
        ) diff"
    )))
    .fetch_one(&mut *conn)
    .await
    .expect("compare d1762_shadow_diff_st under defining_search_path");
    let row_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM public.d1762_shadow_diff_st")
            .fetch_one(&mut *conn)
            .await
            .expect("count d1762_shadow_diff_st rows");
    sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    assert_eq!(drift, 0);
    assert_eq!(row_count, 1);
}
