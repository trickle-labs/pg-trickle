//! E2E tests for aggregate function differential correctness (F17: G6.1).
//!
//! Validates that each supported aggregate function produces correct
//! differential results after INSERT, UPDATE, and DELETE operations.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

async fn latest_merge_strategy(db: &E2eDb, stream_table: &str) -> String {
    db.query_scalar(&format!(
        "SELECT COALESCE(h.merge_strategy_used, '') \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = '{stream_table}' \
         ORDER BY h.refresh_id DESC LIMIT 1"
    ))
    .await
}

async fn refresh_differential(db: &E2eDb, stream_table: &str) {
    refresh_differential_with(db, stream_table, &[]).await;
}

async fn refresh_differential_with(db: &E2eDb, stream_table: &str, extra: &[&str]) {
    let previous_id: i64 = db
        .query_scalar(&format!(
            "SELECT COALESCE(MAX(h.refresh_id), 0) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = '{stream_table}'"
        ))
        .await;
    let refresh = format!("SELECT pgtrickle.refresh_stream_table('{stream_table}')");
    let mut settings = vec![
        "SET pg_trickle.refresh_strategy = 'differential'",
        "SET pg_trickle.differential_max_change_ratio = 0",
    ];
    settings.extend_from_slice(extra);
    db.try_execute_with_config(&settings, &refresh)
        .await
        .unwrap_or_else(|error| panic!("{stream_table}: differential refresh failed: {error}"));

    let differential_completed: bool = db
        .query_scalar(&format!(
            "SELECT h.refresh_id > {previous_id} AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED' \
             AND NOT h.was_full_fallback \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = '{stream_table}' \
             ORDER BY h.refresh_id DESC LIMIT 1"
        ))
        .await;
    assert!(
        differential_completed,
        "{stream_table}: no differential refresh"
    );
}

async fn assert_vector_repair(db: &E2eDb, stream_table: &str, requested: u64) -> i64 {
    let detail: String = db
        .query_scalar(&format!(
            "SELECT h.refresh_reason_detail FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = '{stream_table}' ORDER BY h.refresh_id DESC LIMIT 1"
        ))
        .await;
    let evidence: serde_json::Value = serde_json::from_str(&detail).expect("cost evidence");
    let stats = &evidence["vector_agg"];
    assert_eq!(stats["rescan_selected"], requested > 0);
    assert_eq!(stats["rescan_groups_requested"], requested);
    for key in ["rescan_ms", "rescan_rows_read"] {
        let value = stats.get(key).expect("explicit rescan metric");
        if requested > 0 {
            assert!(value.is_null(), "{stats}");
        } else {
            assert_eq!(value.as_f64(), Some(0.0));
        }
    }
    for key in ["finalize_ms", "apply_ms"] {
        assert!(stats[key].as_f64().is_some_and(|ms| ms >= 0.0), "{stats}");
    }
    evidence["output_rows_changed"].as_i64().expect("DML count")
}

async fn refresh_vector_st(db: &E2eDb, stream_table: &str) {
    let refresh = format!("SELECT pgtrickle.refresh_stream_table('{stream_table}')");
    db.execute_seq(&[
        "SET pg_trickle.aggregate_fast_path = on",
        "SET pg_trickle.validate_delta_invariants = on",
        "SET pg_trickle.refresh_strategy = 'differential'",
        &refresh,
    ])
    .await;
}

// ═══════════════════════════════════════════════════════════════════════
// Basic aggregates: SUM, AVG, COUNT, MIN, MAX
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_vector_aggregate_repeated_commits_bound_backend_cache_growth() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE cache_src (id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO cache_src SELECT i, i % 10, 0 FROM generate_series(1, 200) i")
        .await;
    let query =
        "SELECT g, sum(v) AS total, count(*) AS n, avg(v) AS mean FROM cache_src GROUP BY g";
    db.create_st("cache_st", query, "24h", "DIFFERENTIAL").await;

    // Keep the same backend, but drop the scratch tables at every commit.
    let mut conn = db.pool.acquire().await.unwrap();
    sqlx::raw_sql(
        "SET pg_trickle.aggregate_fast_path = on; SET pg_trickle.refresh_strategy = 'differential'",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let mut samples = [0_i64; 3];
    for (batch, sample) in samples.iter_mut().enumerate() {
        // Skip ANALYZE in the final batch so CDC and delta columns also
        // accumulate misses if the refresh only cleans the accumulator.
        if batch == 2 {
            sqlx::query("SET pg_trickle.analyze_before_delta = off")
                .execute(&mut *conn)
                .await
                .unwrap();
        }
        for half in 0..2 {
            sqlx::raw_sql(
                "DO $$ BEGIN FOR i IN 1..64 LOOP
                    UPDATE cache_src SET v = v + 1 WHERE id <= 50;
                    COMMIT;
                    PERFORM pgtrickle.refresh_stream_table('cache_st');
                    COMMIT;
                END LOOP; END $$",
            )
            .execute(&mut *conn)
            .await
            .unwrap();
            if batch == 0 && half == 0 {
                // Warm persistent table statistics before the first sample.
                // Otherwise autoanalyze can first populate them mid-measurement.
                // All scratch tables have already been dropped at COMMIT.
                db.execute("ANALYZE").await;
            }
        }
        *sample = sqlx::query_scalar(
            "SELECT used_bytes FROM pg_backend_memory_contexts WHERE name = 'CacheMemoryContext'",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    }
    drop(conn);
    db.assert_st_matches_query("cache_st", query).await;
    let refreshed: i64 = db.query_scalar(
        "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_name = 'cache_st' AND h.action = 'DIFFERENTIAL'
         AND h.status = 'COMPLETED' AND NOT h.was_full_fallback
         AND h.merge_strategy_used = 'vector_agg' AND h.rows_inserted + h.rows_updated + h.rows_deleted > 0",
    ).await;
    assert_eq!(refreshed, 384);
    // Allow 256 bytes of ordinary catalog churn per cycle after warmup. On
    // PG18 the two scratch TOAST names alone retained 416 bytes per cycle,
    // in addition to over 1.5 KiB of accumulator statistics misses.
    for pair in samples.windows(2) {
        let growth = pair[1] - pair[0];
        assert!(
            growth < 128 * 256,
            "cache grew by {growth} bytes across 128 refreshes: {samples:?}"
        );
    }
}

#[tokio::test]
async fn test_vector_aggregate_selected_for_bounded_mixed_pages_and_text_key_falls_back() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE vector_page_source (id INT PRIMARY KEY, grp INT NOT NULL, val INT)")
        .await;
    db.execute(
        "INSERT INTO vector_page_source SELECT i, i % 37, i % 101 FROM generate_series(1, 3000) i",
    )
    .await;
    let query = "SELECT grp, SUM(val) AS total, COUNT(*) AS rows, AVG(val) AS mean \
                 FROM vector_page_source GROUP BY grp";
    db.create_st("vector_page_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.execute(
        "UPDATE vector_page_source SET grp = CASE WHEN id <= 100 THEN (grp + 1) % 37 ELSE grp END, \
         val = val + 7 WHERE id <= 900",
    )
    .await;
    db.execute("DELETE FROM vector_page_source WHERE id BETWEEN 901 AND 1200")
        .await;
    db.execute(
        "INSERT INTO vector_page_source SELECT i, i % 37, i % 101 FROM generate_series(4001, 4400) i",
    )
    .await;
    refresh_vector_st(&db, "vector_page_st").await;
    db.assert_st_matches_query("vector_page_st", query).await;
    let has_fractional_avg: bool = db
        .query_scalar("SELECT EXISTS (SELECT 1 FROM vector_page_st WHERE mean <> trunc(mean))")
        .await;
    assert!(has_fractional_avg, "AVG must retain its numeric fraction");
    let vector_evidence: String = db
        .query_scalar(
            "SELECT (pgtrickle.explain_delta_plan(pgt_id) -> 'vector_path')::text \
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vector_page_st'",
        )
        .await;
    assert_eq!(
        latest_merge_strategy(&db, "vector_page_st").await,
        "vector_agg",
        "vector evidence: {vector_evidence}"
    );

    db.execute("CREATE TABLE vector_fallback_source (id INT PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO vector_fallback_source VALUES (1, 'a', 1), (2, 'a', 2)")
        .await;
    let fallback_query = "SELECT grp, SUM(val) AS total FROM vector_fallback_source GROUP BY grp";
    db.create_st("vector_fallback_st", fallback_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute("INSERT INTO vector_fallback_source VALUES (3, 'a', 3)")
        .await;
    refresh_vector_st(&db, "vector_fallback_st").await;
    db.assert_st_matches_query("vector_fallback_st", fallback_query)
        .await;
    assert_ne!(
        latest_merge_strategy(&db, "vector_fallback_st").await,
        "vector_agg"
    );

    db.execute("CREATE TABLE vector_extreme_source (id INT PRIMARY KEY, grp INT, val INT)")
        .await;
    db.execute("INSERT INTO vector_extreme_source VALUES (1, 1, 10), (2, 1, 20)")
        .await;
    let extreme_query = "SELECT grp, MIN(val) AS low, MAX(val) AS high \
                         FROM vector_extreme_source GROUP BY grp";
    db.create_st("vector_extreme_st", extreme_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute("INSERT INTO vector_extreme_source VALUES (3, 1, 5), (4, 2, 40)")
        .await;
    refresh_vector_st(&db, "vector_extreme_st").await;
    db.assert_st_matches_query("vector_extreme_st", extreme_query)
        .await;
    assert_eq!(
        latest_merge_strategy(&db, "vector_extreme_st").await,
        "vector_agg"
    );
    assert_vector_repair(&db, "vector_extreme_st", 0).await;

    // The delete image requests repair, but changing a middle value
    // preserves both extrema and the count. No delta row should be applied.
    db.execute("UPDATE vector_extreme_source SET val = 12 WHERE id = 1")
        .await;
    refresh_vector_st(&db, "vector_extreme_st").await;
    db.assert_st_matches_query("vector_extreme_st", extreme_query)
        .await;
    let changed = assert_vector_repair(&db, "vector_extreme_st", 1).await;
    assert_eq!(changed, 0);

    db.execute("DELETE FROM vector_extreme_source WHERE id IN (3, 4)")
        .await;
    refresh_vector_st(&db, "vector_extreme_st").await;
    db.assert_st_matches_query("vector_extreme_st", extreme_query)
        .await;
    assert_eq!(
        latest_merge_strategy(&db, "vector_extreme_st").await,
        "vector_agg"
    );

    // Group 1 loses its minimum. Group 2 disappears but was still requested.
    assert_vector_repair(&db, "vector_extreme_st", 2).await;

    db.execute("CREATE TABLE vector_global_source (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO vector_global_source VALUES (1, NULL), (2, 10), (3, 30)")
        .await;
    let global_query = "SELECT COUNT(val) AS present, SUM(val) AS total, AVG(val) AS mean, \
                        MIN(val) AS low, MAX(val) AS high FROM vector_global_source";
    db.create_st("vector_global_st", global_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute_seq(&[
        "UPDATE vector_global_source SET val = CASE id WHEN 1 THEN 20 WHEN 2 THEN NULL ELSE val END",
        "DELETE FROM vector_global_source WHERE id = 3",
        "INSERT INTO vector_global_source VALUES (4, 40)",
    ])
    .await;
    refresh_vector_st(&db, "vector_global_st").await;
    db.assert_st_matches_query("vector_global_st", global_query)
        .await;
    let global_evidence: String = db
        .query_scalar(
            "SELECT (pgtrickle.explain_delta_plan(pgt_id) -> 'vector_path')::text \
             FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'vector_global_st'",
        )
        .await;
    assert_eq!(
        latest_merge_strategy(&db, "vector_global_st").await,
        "vector_agg",
        "vector evidence: {global_evidence}"
    );
    assert_vector_repair(&db, "vector_global_st", 1).await;
}

#[tokio::test]
async fn test_agg_nonfinite_sum_avg_return_to_finite_after_deletes() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    for (index, sql_type) in ["numeric", "real", "double precision"].iter().enumerate() {
        let source = format!("special_source_{index}");
        db.execute(&format!(
            "CREATE TABLE {source} (id int PRIMARY KEY, grp int, val {sql_type})"
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO {source} VALUES (1,1,'Infinity'),(2,1,1),(3,2,7)"
        ))
        .await;
        let queries = [
            format!("SELECT grp, SUM(val) AS total FROM {source} GROUP BY grp"),
            format!("SELECT grp, AVG(val) AS mean FROM {source} GROUP BY grp"),
            format!("SELECT SUM(val) AS total, AVG(val) AS mean FROM {source}"),
            format!(
                "SELECT grp, SUM(val) FILTER (WHERE id <> 3) AS total, AVG(val) FILTER (WHERE id <> 3) AS mean FROM {source} GROUP BY grp HAVING COUNT(*) > 0"
            ),
        ];
        for (route, query) in queries.iter().enumerate() {
            db.create_st(
                &format!("special_st_{index}_{route}"),
                query,
                "1h",
                "DIFFERENTIAL",
            )
            .await;
        }
        for mutation in [
            "UPDATE $s SET val=4 WHERE id=2",
            "DELETE FROM $s WHERE id=1",
            "UPDATE $s SET val='-Infinity' WHERE id=2",
            "UPDATE $s SET val='NaN' WHERE id=2",
            "UPDATE $s SET val=NULL WHERE id=2",
            "UPDATE $s SET val=-1 WHERE id=2",
            "INSERT INTO $s VALUES (4,1,3)",
            "DELETE FROM $s WHERE grp=1",
        ] {
            db.execute(&mutation.replace("$s", &source)).await;
            for (route, query) in queries.iter().enumerate() {
                let stream = format!("special_st_{index}_{route}");
                refresh_vector_st(&db, &stream).await;
                db.assert_st_matches_query(&stream, query).await;
                let differential: bool = db.query_scalar(&format!(
                    "SELECT h.action='DIFFERENTIAL' AND h.status='COMPLETED' AND NOT h.was_full_fallback FROM pgtrickle.pgt_refresh_history h \
                     JOIN pgtrickle.pgt_stream_tables s USING(pgt_id) WHERE s.pgt_name='{stream}' \
                     ORDER BY refresh_id DESC LIMIT 1"
                )).await;
                assert!(
                    differential,
                    "{stream}: repair must retain differential refresh"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_agg_sum_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_sum (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_sum (grp, val) VALUES ('a', 10), ('a', 20), ('b', 30)")
        .await;

    let q = "SELECT grp, SUM(val) AS total FROM agg_sum GROUP BY grp";
    db.create_st("agg_sum_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_sum_st", q).await;

    // INSERT
    db.execute("INSERT INTO agg_sum (grp, val) VALUES ('a', 5)")
        .await;
    db.refresh_st("agg_sum_st").await;
    db.assert_st_matches_query("agg_sum_st", q).await;

    // UPDATE
    db.execute("UPDATE agg_sum SET val = 100 WHERE grp = 'b'")
        .await;
    db.refresh_st("agg_sum_st").await;
    db.assert_st_matches_query("agg_sum_st", q).await;

    // DELETE
    db.execute("DELETE FROM agg_sum WHERE val = 5").await;
    db.refresh_st("agg_sum_st").await;
    db.assert_st_matches_query("agg_sum_st", q).await;
}

#[tokio::test]
async fn test_agg_sum_special_numeric_values_rescan_affected_groups() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_special_sum (id INT PRIMARY KEY, grp TEXT, val NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO agg_special_sum VALUES \
         (1,'pos','Infinity'),(2,'pos',1), \
         (3,'pos_delete','Infinity'),(4,'pos_delete',1), \
         (5,'neg','-Infinity'),(6,'neg',2), \
         (7,'nan','NaN'),(8,'nan',3), \
         (9,'null',NULL),(10,'null',NULL), \
         (11,'finite',0),(12,'finite',4), \
         (17,'repeat','Infinity'),(18,'repeat','Infinity'),(19,'repeat',1), \
         (20,'to_null','Infinity'),(21,'to_null',NULL), \
         (22,'nan_delete','NaN'),(23,'nan_delete',3), \
         (24,'to_empty','Infinity')",
    )
    .await;

    let queries = [
        (
            "agg_special_sum_numeric",
            "SELECT grp, SUM(val) AS total FROM agg_special_sum GROUP BY grp",
        ),
        (
            "agg_special_sum_expression",
            "SELECT grp, SUM(val + 0::numeric) AS total \
             FROM agg_special_sum GROUP BY grp",
        ),
        (
            "agg_special_sum_float",
            "SELECT grp, SUM(val::double precision) AS total \
             FROM agg_special_sum GROUP BY grp",
        ),
        (
            "agg_special_avg_numeric",
            "SELECT grp, AVG(val) AS average FROM agg_special_sum GROUP BY grp",
        ),
        (
            "agg_special_avg_float",
            "SELECT grp, AVG(val::double precision) AS average \
             FROM agg_special_sum GROUP BY grp",
        ),
    ];
    for (name, query) in queries {
        db.create_st(name, query, "1m", "DIFFERENTIAL").await;
        db.assert_st_matches_query(name, query).await;
    }

    for mutation in [
        "DELETE FROM agg_special_sum WHERE id=2", // finite deletion while +Infinity remains
        "DELETE FROM agg_special_sum WHERE id=3", // +Infinity deletion leaves finite 1
        "UPDATE agg_special_sum SET val=5 WHERE id=1", // +Infinity → finite
        "UPDATE agg_special_sum SET val=3 WHERE id=5", // -Infinity → finite
        "UPDATE agg_special_sum SET val=0 WHERE id=7", // NaN → zero
        "DELETE FROM agg_special_sum WHERE id=22", // NaN deletion leaves finite 3
        "INSERT INTO agg_special_sum VALUES \
         (13,'competing','Infinity'),(14,'competing','-Infinity'),(15,'competing',7)",
        "DELETE FROM agg_special_sum WHERE id=13", // competing infinities → -Infinity
        "DELETE FROM agg_special_sum WHERE id=14", // -Infinity removal recovers 7
        "DELETE FROM agg_special_sum WHERE id=17", // repeated +Infinity still sums to +Infinity
        "DELETE FROM agg_special_sum WHERE id=18", // remaining +Infinity removal recovers 1
        "UPDATE agg_special_sum SET val=NULL WHERE id=20", // +Infinity → all-NULL group
        "DELETE FROM agg_special_sum WHERE id=21", // all-NULL group becomes empty
        "DELETE FROM agg_special_sum WHERE id=24", // special-only group becomes empty
        "UPDATE agg_special_sum SET val=8 WHERE id=12", // finite update
        "UPDATE agg_special_sum SET val=0 WHERE id=12", // zero
        "UPDATE agg_special_sum SET val=NULL WHERE id=12", // zero → NULL
        "DELETE FROM agg_special_sum WHERE grp='null'", // all-NULL group removed
        "DELETE FROM agg_special_sum WHERE grp='finite'", // empty group removed
        "DELETE FROM agg_special_sum",             // empty input
        "INSERT INTO agg_special_sum VALUES (16,'again',0)", // repopulate
    ] {
        db.execute(mutation).await;
        for (name, query) in queries {
            db.try_execute_with_config(
                &[
                    "SET pg_trickle.refresh_strategy = 'differential'",
                    "SET pg_trickle.differential_max_change_ratio = 0",
                ],
                &format!("SELECT pgtrickle.refresh_stream_table('{name}')"),
            )
            .await
            .unwrap_or_else(|error| {
                panic!("{name}: differential refresh failed after {mutation}: {error}")
            });
            db.assert_st_matches_query(name, query).await;
            let differential_completed: bool = db
                .query_scalar(&format!(
                    "SELECT h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED' \
                     AND NOT h.was_full_fallback \
                     FROM pgtrickle.pgt_refresh_history h \
                     JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                     WHERE st.pgt_name = '{name}' \
                     ORDER BY h.refresh_id DESC LIMIT 1"
                ))
                .await;
            assert!(
                differential_completed,
                "{name}: no differential refresh after {mutation}"
            );
        }
    }
}

#[tokio::test]
async fn test_agg_sum_special_numeric_global_and_batched_changes() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_global_special (id INT PRIMARY KEY, val NUMERIC)")
        .await;
    db.execute("INSERT INTO agg_global_special VALUES (1,'Infinity'),(2,1)")
        .await;
    let query = "SELECT SUM(val) AS total FROM agg_global_special";
    db.create_st("agg_global_special_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("agg_global_special_st", query)
        .await;

    db.execute("DELETE FROM agg_global_special WHERE id=1")
        .await;
    refresh_differential(&db, "agg_global_special_st").await;
    db.assert_st_matches_query("agg_global_special_st", query)
        .await;

    db.execute("UPDATE agg_global_special SET val='Infinity' WHERE id=2")
        .await;
    db.execute("UPDATE agg_global_special SET val=2 WHERE id=2")
        .await;
    db.execute("INSERT INTO agg_global_special VALUES (3,5)")
        .await;
    refresh_differential(&db, "agg_global_special_st").await;
    db.assert_st_matches_query("agg_global_special_st", query)
        .await;

    db.execute("DELETE FROM agg_global_special").await;
    refresh_differential(&db, "agg_global_special_st").await;
    db.assert_st_matches_query("agg_global_special_st", query)
        .await;

    db.execute("INSERT INTO agg_global_special VALUES (4,NULL)")
        .await;
    refresh_differential(&db, "agg_global_special_st").await;
    db.assert_st_matches_query("agg_global_special_st", query)
        .await;
}

#[tokio::test]
async fn test_agg_statistical_special_numeric_rescans_auxiliaries() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_stat_special (id INT PRIMARY KEY, grp TEXT, val NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO agg_stat_special VALUES \
         (1,'x','Infinity'),(2,'x',1),(3,'x',3), \
         (4,'y','-Infinity'),(5,'y',2), \
         (6,'all_null','Infinity'),(7,'all_null',NULL)",
    )
    .await;

    let query = "SELECT grp, STDDEV_POP(val) AS sd, VAR_POP(val) AS variance \
                 FROM public.agg_stat_special GROUP BY grp";
    db.create_st("agg_stat_special_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("agg_stat_special_st", query)
        .await;

    db.execute("UPDATE agg_stat_special SET val=NULL WHERE id=6")
        .await;
    refresh_differential(&db, "agg_stat_special_st").await;
    db.assert_st_matches_query("agg_stat_special_st", query)
        .await;

    db.execute("DELETE FROM agg_stat_special WHERE id IN (1,4)")
        .await;
    refresh_differential(&db, "agg_stat_special_st").await;
    db.assert_st_matches_query("agg_stat_special_st", query)
        .await;
}

async fn refresh_sql_aggregate(db: &E2eDb, name: &str) {
    refresh_differential_with(db, name, &["SET pg_trickle.aggregate_fast_path = off"]).await;
    assert_ne!(latest_merge_strategy(db, name).await, "vector_agg");
}

#[tokio::test]
async fn test_sql_aggregate_preserves_hidden_changes_without_publishing_them() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE aux_src (id int PRIMARY KEY, g int, v int, z int)")
        .await;
    db.execute("INSERT INTO aux_src VALUES (1,1,10,0),(2,1,NULL,0),(3,2,10,0),(4,2,10,NULL)")
        .await;
    let query = "SELECT g, AVG(v) AS mean, SUM(z) AS total FROM aux_src GROUP BY g";
    db.create_st("aux_st", query, "24h", "DIFFERENTIAL").await;
    db.create_st(
        "aux_reader",
        "SELECT g, mean, total FROM aux_st",
        "24h",
        "DIFFERENTIAL",
    )
    .await;
    let id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'aux_st'")
        .await;
    let buffer = format!("pgtrickle_changes.changes_pgt_{id}");
    let before = db.count(&buffer).await;
    let state_matches = "SELECT bool_and(ROW(__pgt_aux_sum_mean, __pgt_aux_count_mean, \
                             __pgt_aux_nonnull_total) IS NOT DISTINCT FROM ROW(s, n, nz)) \
                         FROM aux_st JOIN (SELECT g, SUM(v) s, COUNT(v) n, COUNT(z) nz \
                             FROM aux_src GROUP BY g) fresh USING (g)";

    // Only AVG's state changes in group 1, only SUM's in group 2.
    db.execute("UPDATE aux_src SET v = 10, z = 0 WHERE id IN (2, 4)")
        .await;
    refresh_sql_aggregate(&db, "aux_st").await;
    db.assert_st_matches_query("aux_st", query).await;
    assert!(db.query_scalar::<bool>(state_matches).await);
    assert_eq!(db.count(&buffer).await, before);

    // The next refresh needs both repaired counts to produce 15 and 0.
    db.execute("UPDATE aux_src SET v = 20 WHERE id = 1").await;
    db.execute("UPDATE aux_src SET z = NULL WHERE id = 3").await;
    refresh_sql_aggregate(&db, "aux_st").await;
    db.assert_st_matches_query("aux_st", query).await;
    assert!(db.query_scalar::<bool>(state_matches).await);
    assert!(db.count(&buffer).await > before);

    // Swap the two values. Both the visible result and the accumulators match.
    let row = "SELECT ctid::text FROM aux_st WHERE g = 1";
    let previous = db.query_scalar::<String>(row).await;
    db.execute("UPDATE aux_src SET v = 30 - v WHERE g = 1")
        .await;
    refresh_sql_aggregate(&db, "aux_st").await;
    assert_eq!(db.query_scalar::<String>(row).await, previous);
}

#[tokio::test]
async fn test_sql_aggregate_preserves_moments_after_translation() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE moments (id int PRIMARY KEY, g int, v float8, x float8, y float8)")
        .await;
    db.execute("INSERT INTO moments VALUES (1,1,1,1,2),(2,1,3,3,4),(3,2,1,1,2),(4,2,3,3,4)")
        .await;
    let query = "SELECT g, VAR_POP(v) AS vp, COVAR_POP(y, x) AS cp FROM moments GROUP BY g";
    db.create_st("moments_st", query, "24h", "DIFFERENTIAL")
        .await;
    // Translation preserves variance and covariance. A later edit needs the new moments.
    for change in [
        "UPDATE moments SET v = v + (2 - g), x = x + (g - 1)",
        "UPDATE moments SET v = v + 2, y = y + 2 WHERE id IN (1, 3)",
    ] {
        db.execute(change).await;
        refresh_sql_aggregate(&db, "moments_st").await;
        db.assert_st_matches_query("moments_st", query).await;
        assert!(
            db.query_scalar::<bool>(
                "SELECT bool_and(ROW(__pgt_aux_sum_vp, __pgt_aux_sum2_vp, __pgt_aux_count_vp, \
                     __pgt_aux_sumx_cp, __pgt_aux_sumy_cp, __pgt_aux_sumxy_cp, \
                     __pgt_aux_sumx2_cp, __pgt_aux_sumy2_cp, __pgt_aux_count_cp) \
                 IS NOT DISTINCT FROM ROW(s, s2, n, sx, sy, sxy, sx2, sy2, n)) \
                 FROM moments_st JOIN (SELECT g, SUM(v) s, SUM(v*v) s2, COUNT(*) n, \
                     SUM(x) sx, SUM(y) sy, SUM(x*y) sxy, SUM(x*x) sx2, SUM(y*y) sy2 \
                     FROM moments GROUP BY g) fresh USING (g)",
            )
            .await
        );
    }
}

#[tokio::test]
async fn test_agg_avg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_avg (id SERIAL PRIMARY KEY, grp TEXT, val NUMERIC)")
        .await;
    db.execute("INSERT INTO agg_avg (grp, val) VALUES ('x', 10), ('x', 20), ('y', 30)")
        .await;

    let q = "SELECT grp, AVG(val) AS avg_val FROM agg_avg GROUP BY grp";
    db.create_st("agg_avg_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_avg_st", q).await;

    db.execute("INSERT INTO agg_avg (grp, val) VALUES ('x', 30)")
        .await;
    db.refresh_st("agg_avg_st").await;
    db.assert_st_matches_query("agg_avg_st", q).await;

    db.execute("DELETE FROM agg_avg WHERE val = 10 AND grp = 'x'")
        .await;
    db.refresh_st("agg_avg_st").await;
    db.assert_st_matches_query("agg_avg_st", q).await;
}

#[tokio::test]
async fn test_agg_count_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_cnt (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_cnt (grp, val) VALUES ('a', 1), ('a', 2), ('b', 3)")
        .await;

    let q = "SELECT grp, COUNT(*) AS cnt FROM agg_cnt GROUP BY grp";
    db.create_st("agg_cnt_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_cnt_st", q).await;

    db.execute("INSERT INTO agg_cnt (grp, val) VALUES ('a', 4), ('c', 5)")
        .await;
    db.refresh_st("agg_cnt_st").await;
    db.assert_st_matches_query("agg_cnt_st", q).await;

    db.execute("DELETE FROM agg_cnt WHERE grp = 'a' AND val = 1")
        .await;
    db.refresh_st("agg_cnt_st").await;
    db.assert_st_matches_query("agg_cnt_st", q).await;
}

#[tokio::test]
async fn test_agg_min_max_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_mm (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_mm (grp, val) VALUES ('a', 10), ('a', 20), ('a', 30)")
        .await;

    let q = "SELECT grp, MIN(val) AS lo, MAX(val) AS hi FROM agg_mm GROUP BY grp";
    db.create_st("agg_mm_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_mm_st", q).await;

    db.execute("INSERT INTO agg_mm (grp, val) VALUES ('a', 5)")
        .await;
    db.refresh_st("agg_mm_st").await;
    db.assert_st_matches_query("agg_mm_st", q).await;

    db.execute("DELETE FROM agg_mm WHERE val = 30").await;
    db.refresh_st("agg_mm_st").await;
    db.assert_st_matches_query("agg_mm_st", q).await;
}

#[tokio::test]
async fn test_agg_having_visible_group_seeds_min_max_from_rescan() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_having_extrema (id INT PRIMARY KEY, grp TEXT, val INT NOT NULL)")
        .await;
    db.execute(
        "INSERT INTO agg_having_extrema VALUES
         (1, 'a', 55), (3, 'b', 120), (4, 'b', 130), (5, 'c', 25)",
    )
    .await;

    let query = "SELECT grp, COUNT(*) AS n, SUM(val) AS total, MIN(val) AS lo, MAX(val) AS hi \
                 FROM agg_having_extrema GROUP BY grp HAVING SUM(val) >= 100";
    db.create_st("agg_having_extrema_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;

    db.execute("INSERT INTO agg_having_extrema VALUES (2, 'a', 80)")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let extrema: (i32, i32, i32, i32) = sqlx::query_as(
        "SELECT a.lo, a.hi, b.lo, b.hi
         FROM agg_having_extrema_st a JOIN agg_having_extrema_st b ON a.grp = 'a' AND b.grp = 'b'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read visible extrema groups after the hidden group crosses HAVING");
    assert_eq!(extrema, (55, 80, 120, 130));

    db.execute("INSERT INTO agg_having_extrema VALUES (6, 'a', 100)")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    db.execute("DELETE FROM agg_having_extrema WHERE id=6")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let extrema: (i32, i32) =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'a'")
            .fetch_one(&db.pool)
            .await
            .expect("read active group a extrema after a maximum delete");
    assert_eq!(extrema, (55, 80));
    db.execute("UPDATE agg_having_extrema SET val=70 WHERE id=1")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let extrema: (i32, i32) =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'a'")
            .fetch_one(&db.pool)
            .await
            .expect("read active group a extrema after a minimum update");
    assert_eq!(extrema, (70, 80));
    db.execute("UPDATE agg_having_extrema SET val=20 WHERE id=2")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let group_a: Option<(i32, i32)> =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'a'")
            .fetch_optional(&db.pool)
            .await
            .expect("check group a after it falls below HAVING");
    assert_eq!(group_a, None, "a group below HAVING must leave the result");
    db.execute("UPDATE agg_having_extrema SET val=30 WHERE id=2")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let extrema: (i32, i32) =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'a'")
            .fetch_one(&db.pool)
            .await
            .expect("read group a extrema after it becomes visible again");
    assert_eq!(extrema, (30, 70));
    db.execute("DELETE FROM agg_having_extrema WHERE id=1")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let group_a: Option<(i32, i32)> =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'a'")
            .fetch_optional(&db.pool)
            .await
            .expect("check group a after deleting its minimum");
    assert_eq!(
        group_a, None,
        "deleting an extremum can hide the group again"
    );

    // The independent hidden group must use its own affected-group rescan;
    // later extremum changes cannot alter the still-visible group b.
    db.execute("INSERT INTO agg_having_extrema VALUES (6, 'c', 75)")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    db.execute("UPDATE agg_having_extrema SET val=80 WHERE id=6")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let extrema: (i32, i32) =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'c'")
            .fetch_one(&db.pool)
            .await
            .expect("read independent group c extrema after a minimum update");
    assert_eq!(extrema, (25, 80));
    db.execute("DELETE FROM agg_having_extrema WHERE id=6")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
    let group_c: Option<(i32, i32)> =
        sqlx::query_as("SELECT lo, hi FROM agg_having_extrema_st WHERE grp = 'c'")
            .fetch_optional(&db.pool)
            .await
            .expect("check independent group c after it falls below HAVING");
    assert_eq!(group_c, None, "the independent group must leave HAVING");
    db.execute("DELETE FROM agg_having_extrema WHERE id=5")
        .await;
    refresh_differential(&db, "agg_having_extrema_st").await;
    db.assert_st_matches_query("agg_having_extrema_st", query)
        .await;
}

// ── #1456: bounded, hashable rescans with nullable composite group keys ──

#[tokio::test]
async fn test_agg_mass_extreme_deletes_rescan_nullable_composite_groups() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE agg_mass_extreme_source (id int PRIMARY KEY, region text, bucket int, value int NOT NULL)",
    )
    .await;
    // 1,500 group IDs (with some coalescing on NULL keys), including
    // partially and fully NULL composite keys, to exercise the source semi-join and the rescan-to-delta join.
    db.execute(
        r#"INSERT INTO agg_mass_extreme_source
           SELECT g * 10 + i,
                  CASE WHEN g % 13 = 0 THEN NULL ELSE 'grp-' || g END,
                  CASE WHEN g % 17 = 0 THEN NULL ELSE g % 4 END,
                  i
           FROM generate_series(1, 1500) AS g,
                generate_series(1, 5) AS i"#,
    )
    .await;
    db.execute("ANALYZE agg_mass_extreme_source").await;
    let query = "SELECT region, bucket, COUNT(*) AS n, SUM(value) AS total, \
                 MIN(value) AS low, MAX(value) AS high \
                 FROM agg_mass_extreme_source GROUP BY region, bucket";
    db.create_st("agg_mass_extreme_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("agg_mass_extreme_st", query)
        .await;

    // Hashes only select candidates; the exact comparison preserves NULL keys.
    let equal_null_keys: bool = db
        .query_scalar("SELECT ROW(NULL::text, 1::int) IS NOT DISTINCT FROM ROW(NULL::text, 1::int)")
        .await;
    let different_null_keys: bool = db
        .query_scalar("SELECT ROW(NULL::text, 1::int) IS NOT DISTINCT FROM ROW('x'::text, 1::int)")
        .await;
    assert!(
        equal_null_keys,
        "two NULL group-key fields must compare equal"
    );
    assert!(
        !different_null_keys,
        "NULL and non-NULL keys must not match"
    );

    // The generated production SQL must use the same condition in BOTH
    // the source rescan restriction and the rescan-to-delta merge.
    let delta_sql: String = db
        .query_scalar("SELECT pgtrickle.explain_diff_sql('agg_mass_extreme_st')")
        .await;
    assert!(
        delta_sql.contains(
            "pg_catalog.hash_record_extended(ROW(region, bucket), 0::bigint) = pg_catalog.hash_record_extended(ROW(__pgt_d2.\"__pgt_group_0\", __pgt_d2.\"__pgt_group_1\"), 0::bigint)"
        ),
        "{delta_sql}"
    );
    assert!(
        delta_sql.contains(
            "ROW(region, bucket) IS NOT DISTINCT FROM ROW(__pgt_d2.\"__pgt_group_0\", __pgt_d2.\"__pgt_group_1\")"
        ),
        "{delta_sql}"
    );
    assert!(
        delta_sql.contains(
            "pg_catalog.hash_record_extended(ROW(r.\"region\", r.\"bucket\"), 0::bigint) = pg_catalog.hash_record_extended(ROW(d.\"region\", d.\"bucket\"), 0::bigint)"
        ),
        "{delta_sql}"
    );
    assert!(
        delta_sql.contains(
            "ROW(r.\"region\", r.\"bucket\") IS NOT DISTINCT FROM ROW(d.\"region\", d.\"bucket\")"
        ),
        "{delta_sql}"
    );

    // A plan-shape check, not a wall-clock threshold: force PostgreSQL to
    // choose between a hash join and the old quadratic nested-loop behavior.
    let mut conn = db.pool.acquire().await.unwrap();
    sqlx::query("SET enable_nestloop = off")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SET enable_mergejoin = off")
        .execute(&mut *conn)
        .await
        .unwrap();
    let plan: serde_json::Value = sqlx::query_scalar(
        r#"EXPLAIN (FORMAT JSON, COSTS OFF)
           WITH affected AS MATERIALIZED (
               SELECT region, bucket FROM agg_mass_extreme_source
               WHERE value = 5 GROUP BY region, bucket
           ), rescan AS MATERIALIZED (
               SELECT s.region, s.bucket, MAX(s.value) AS high
               FROM agg_mass_extreme_source s
               WHERE EXISTS (
                   SELECT 1 FROM affected d
                   WHERE pg_catalog.hash_record_extended(ROW(s.region, s.bucket), 0::bigint) = pg_catalog.hash_record_extended(ROW(d.region, d.bucket), 0::bigint)
                     AND ROW(s.region, s.bucket) IS NOT DISTINCT FROM ROW(d.region, d.bucket)
               )
               GROUP BY s.region, s.bucket
           )
           SELECT SUM(COALESCE(r.high, 0)) FROM affected d
           LEFT JOIN rescan r
             ON pg_catalog.hash_record_extended(ROW(r.region, r.bucket), 0::bigint) = pg_catalog.hash_record_extended(ROW(d.region, d.bucket), 0::bigint)
            AND ROW(r.region, r.bucket) IS NOT DISTINCT FROM ROW(d.region, d.bucket)"#,
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert!(
        plan.to_string().matches("\"Hash Cond\"").count() >= 2,
        "both joins should have a hash condition: {plan}"
    );
    drop(conn);

    // Delete all maxima in one delta, then all minima in the next.
    // Every surviving group's extreme must come from its remaining rows.
    db.execute("DELETE FROM agg_mass_extreme_source WHERE value = 5")
        .await;
    refresh_differential(&db, "agg_mass_extreme_st").await;
    db.assert_st_matches_query("agg_mass_extreme_st", query)
        .await;
    db.execute("DELETE FROM agg_mass_extreme_source WHERE value = 1")
        .await;
    refresh_differential(&db, "agg_mass_extreme_st").await;
    db.assert_st_matches_query("agg_mass_extreme_st", query)
        .await;

    // Change a group key (including a NULL transition) and rescan again.
    db.execute("UPDATE agg_mass_extreme_source SET region = NULL, value = 8 WHERE id % 100 = 22")
        .await;
    refresh_differential(&db, "agg_mass_extreme_st").await;
    db.assert_st_matches_query("agg_mass_extreme_st", query)
        .await;
}

// ═══════════════════════════════════════════════════════════════════════
// DISTINCT aggregates
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_expression_group_by_without_distinct_stays_differential() {
    for filtered in [false, true] {
        let db = E2eDb::new().await.with_extension().await;
        db.execute(
            "CREATE TABLE agg_events (id INT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL, props JSONB NOT NULL)",
        )
        .await;
        db.execute(
            r#"INSERT INTO agg_events VALUES
               (1, '2026-01-01 23:30:00+00', '{"path":"/a"}'),
               (2, '2026-01-02 01:00:00+00', '{"path":"/a"}'),
               (3, '2026-01-02 02:00:00+00', '{}')"#,
        )
        .await;

        let predicate = if filtered { "WHERE id > 1" } else { "" };
        let mut queries: Vec<_> = [
            ("agg_daily", "(ts AT TIME ZONE 'UTC')::date"),
            ("agg_paths", "coalesce(props ->> 'path', '')"),
        ]
        .into_iter()
        .map(|(name, key)| {
            (
                name,
                format!(
                    "SELECT {key} AS key, COUNT(*) AS n FROM agg_events {predicate} GROUP BY {key}"
                ),
            )
        })
        .collect();
        queries.push(("agg_alias", format!(
            "SELECT date_trunc('hour', ts AT TIME ZONE 'UTC') AS bucket, count(*) AS n FROM agg_events {predicate} GROUP BY bucket HAVING date_trunc('hour', ts AT TIME ZONE 'UTC') >= timestamp '2026-01-01 00:00'"
        )));
        queries.push(("agg_threshold", format!(
            "SELECT date_trunc('day', ts AT TIME ZONE 'UTC') AS bucket, count(*) AS n FROM agg_events {predicate} GROUP BY bucket HAVING count(*) > 1"
        )));
        for (name, query) in &queries {
            db.create_st(name, query, "1m", "DIFFERENTIAL").await;
            db.assert_st_matches_query(name, query).await;
        }

        for mutation in [
            r#"INSERT INTO agg_events VALUES
               (4, '2026-01-02 03:00:00+00', '{"path":"/b"}'),
               (5, '2026-01-03 00:00:00+00', '{"path":null}')"#,
            r#"UPDATE agg_events SET ts = '2026-01-03 01:00:00+00', props = '{"path":"/b"}'
               WHERE id IN (2, 3)"#,
            "DELETE FROM agg_events WHERE id IN (2, 3, 4, 5)",
        ] {
            db.execute(mutation).await;
            for (name, query) in &queries {
                refresh_differential(&db, name).await;
                db.assert_st_matches_query(name, query).await;
            }
        }
    }
}

#[tokio::test]
async fn test_agg_resolved_overloads_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE observations(id int PRIMARY KEY, v int)",
        "INSERT INTO observations VALUES (1,3),(2,NULL),(3,5)",
        "CREATE AGGREGATE histogram(int) (sfunc=int4larger, stype=int)",
        "CREATE AGGREGATE concat_labels(text) (sfunc=textcat, stype=text, initcond='')",
        "CREATE FUNCTION histogram(text) RETURNS text IMMUTABLE LANGUAGE SQL AS 'SELECT upper($1)'",
    ])
    .await;
    let queries = [
        (
            "custom_max",
            "SELECT histogram(v) AS peak, array_agg(v ORDER BY id) AS vals FROM observations",
        ),
        (
            "custom_order",
            "SELECT concat_labels(id::text ORDER BY v NULLS FIRST,id) AS labels FROM observations",
        ),
        (
            "scalar_text",
            "SELECT id, histogram(v::text) AS label FROM observations",
        ),
    ];
    for (name, query) in queries {
        db.create_st(name, query, "1h", "DIFFERENTIAL").await;
    }
    for sql in [
        "UPDATE observations SET id=4 WHERE id=2",
        "DELETE FROM observations WHERE id=3",
        "UPDATE observations SET v=8 WHERE id=4",
        "DELETE FROM observations",
    ] {
        db.execute(sql).await;
        for (name, query) in queries {
            refresh_differential(&db, name).await;
            db.assert_st_matches_query(name, query).await;
        }
    }
}

#[tokio::test]
async fn test_agg_count_distinct_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_cdist (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute(
        "INSERT INTO agg_cdist (grp, val) VALUES \
             ('a', 1), ('a', 1), ('a', 2), ('a', NULL), ('b', 3)",
    )
    .await;

    let q = "SELECT grp, COUNT(DISTINCT val) AS uniq FROM agg_cdist GROUP BY grp";
    db.create_st("agg_cdist_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_cdist_st", q).await;

    // Duplicate → distinct count unchanged
    db.execute("INSERT INTO agg_cdist (grp, val) VALUES ('a', 1)")
        .await;
    db.refresh_st("agg_cdist_st").await;
    db.assert_st_matches_query("agg_cdist_st", q).await;

    // New unique
    db.execute("INSERT INTO agg_cdist (grp, val) VALUES ('a', 99)")
        .await;
    db.refresh_st("agg_cdist_st").await;
    db.assert_st_matches_query("agg_cdist_st", q).await;

    // Retract duplicates, then the last occurrence.
    db.execute("DELETE FROM agg_cdist WHERE id IN (SELECT id FROM agg_cdist WHERE grp = 'a' AND val = 1 LIMIT 2)")
            .await;
    db.refresh_st("agg_cdist_st").await;
    db.assert_st_matches_query("agg_cdist_st", q).await;

    db.execute("DELETE FROM agg_cdist WHERE grp = 'a' AND val = 99")
        .await;
    db.refresh_st("agg_cdist_st").await;
    db.assert_st_matches_query("agg_cdist_st", q).await;

    // Empty group transition.
    db.execute("DELETE FROM agg_cdist WHERE grp = 'b'").await;
    db.refresh_st("agg_cdist_st").await;
    db.assert_st_matches_query("agg_cdist_st", q).await;
}

#[tokio::test]
async fn test_agg_sum_distinct_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_sdist (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute(
        "INSERT INTO agg_sdist (grp, val) VALUES \
             ('a', 10), ('a', 10), ('a', 20), ('a', NULL), ('b', 5)",
    )
    .await;

    let q = "SELECT grp, SUM(DISTINCT val) AS total FROM agg_sdist GROUP BY grp";
    db.create_st("agg_sdist_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_sdist_st", q).await;

    db.execute("INSERT INTO agg_sdist (grp, val) VALUES ('a', 30)")
        .await;
    db.refresh_st("agg_sdist_st").await;
    db.assert_st_matches_query("agg_sdist_st", q).await;

    db.execute("DELETE FROM agg_sdist WHERE id IN (SELECT id FROM agg_sdist WHERE grp = 'a' AND val = 10 LIMIT 1)")
            .await;
    db.refresh_st("agg_sdist_st").await;
    db.assert_st_matches_query("agg_sdist_st", q).await;

    db.execute("DELETE FROM agg_sdist WHERE grp = 'a' AND val IN (10, 20, 30)")
        .await;
    db.refresh_st("agg_sdist_st").await;
    db.assert_st_matches_query("agg_sdist_st", q).await;
}

#[tokio::test]
async fn test_agg_avg_distinct_numeric_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_adist (id SERIAL PRIMARY KEY, grp INT, val NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO agg_adist (grp, val) VALUES \
             (1, 1000000000000.01), (1, 1000000000000.01), \
             (1, 1000000000000.02), (1, NULL), (2, 5)",
    )
    .await;

    let q = "SELECT grp, AVG(DISTINCT val) AS avg_val FROM agg_adist GROUP BY grp";
    db.create_st("agg_adist_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_adist_st", q).await;

    db.execute("INSERT INTO agg_adist (grp, val) VALUES (1, 1000000000000.03)")
        .await;
    db.refresh_st("agg_adist_st").await;
    db.assert_st_matches_query("agg_adist_st", q).await;

    db.execute("DELETE FROM agg_adist WHERE id IN (SELECT id FROM agg_adist WHERE grp = 1 AND val = 1000000000000.01 LIMIT 2)")
            .await;
    db.refresh_st("agg_adist_st").await;
    db.assert_st_matches_query("agg_adist_st", q).await;
}

#[tokio::test]
async fn test_agg_distinct_bound_exceeded_falls_back_to_full() {
    for in_cte in [false, true] {
        let db = E2eDb::new().await.with_extension().await;
        db.execute("CREATE TABLE agg_dbound (id INT PRIMARY KEY, grp INT, val INT)")
            .await;
        db.execute("INSERT INTO agg_dbound VALUES (1, 1, 1), (2, 1, 2)")
            .await;

        let q = if in_cte {
            "WITH counts AS (SELECT grp, COUNT(DISTINCT val) AS uniq FROM agg_dbound GROUP BY grp) SELECT * FROM counts"
        } else {
            "SELECT grp, COUNT(DISTINCT val) AS uniq FROM agg_dbound GROUP BY grp"
        };
        db.create_st("agg_dbound_st", q, "1m", "DIFFERENTIAL").await;
        db.assert_st_matches_query("agg_dbound_st", q).await;

        db.execute("INSERT INTO agg_dbound VALUES (3, 1, 3)").await;
        db.try_execute_with_config(
            &["SET pg_trickle.distinct_agg_max_values_per_group = 2"],
            "SELECT pgtrickle.refresh_stream_table('agg_dbound_st')",
        )
        .await
        .expect("DISTINCT bound overflow should fall back to FULL");
        db.assert_st_matches_query("agg_dbound_st", q).await;

        let (action, full_fallback): (String, bool) = sqlx::query_as(
            "SELECT action, was_full_fallback FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = 'agg_dbound_st' \
         ORDER BY refresh_id DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await
        .expect("refresh history");
        assert_eq!(action, "FULL");
        assert!(full_fallback);
    }
}

#[tokio::test]
async fn test_agg_distinct_unsupported_forms_use_full_or_reject_diff() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_dunsupported (id INT PRIMARY KEY, grp INT, txt TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_dunsupported VALUES (1, 1, 'a', 10), (2, 1, 'A', 20)")
        .await;

    let explicit = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table(
                    'agg_dunsupported_diff_st',
                    $$SELECT grp, COUNT(DISTINCT txt) AS uniq FROM agg_dunsupported GROUP BY grp$$,
                    '1m',
                    refresh_mode => 'DIFFERENTIAL'
                )",
        )
        .await;
    assert!(
        explicit.is_err(),
        "collation-sensitive DISTINCT must reject explicit DIFF"
    );

    db.execute(
        "SELECT pgtrickle.create_stream_table(
                'agg_dunsupported_auto_st',
                $$SELECT grp, COUNT(DISTINCT txt) AS uniq FROM agg_dunsupported GROUP BY grp$$,
                '1m',
                refresh_mode => 'AUTO'
            )",
    )
    .await;
    let stored_mode: String = db
        .query_scalar(
            "SELECT refresh_mode FROM pgtrickle.pgt_stream_tables \
                 WHERE pgt_name = 'agg_dunsupported_auto_st'",
        )
        .await;
    assert_eq!(stored_mode, "FULL");
}

// ═══════════════════════════════════════════════════════════════════════
// String/Array aggregates
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_array_agg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_arr (id SERIAL PRIMARY KEY, grp TEXT, val TEXT)")
        .await;
    db.execute("INSERT INTO agg_arr (grp, val) VALUES ('a', 'x'), ('a', 'y'), ('b', 'z')")
        .await;

    let q = "SELECT grp, ARRAY_AGG(val ORDER BY val) AS vals FROM agg_arr GROUP BY grp";
    db.create_st("agg_arr_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_arr_st", q).await;

    db.execute("INSERT INTO agg_arr (grp, val) VALUES ('a', 'w')")
        .await;
    refresh_differential(&db, "agg_arr_st").await;
    db.assert_st_matches_query("agg_arr_st", q).await;

    db.execute("DELETE FROM agg_arr WHERE val = 'x'").await;
    refresh_differential(&db, "agg_arr_st").await;
    db.assert_st_matches_query("agg_arr_st", q).await;
}

#[tokio::test]
async fn test_agg_string_agg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_str (id SERIAL PRIMARY KEY, grp TEXT, val TEXT)")
        .await;
    db.execute("INSERT INTO agg_str (grp, val) VALUES ('a', 'x'), ('a', 'y'), ('b', 'z')")
        .await;

    let q = "SELECT grp, STRING_AGG(val, ',' ORDER BY val) AS csv FROM agg_str GROUP BY grp";
    db.create_st("agg_str_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_str_st", q).await;

    db.execute("INSERT INTO agg_str (grp, val) VALUES ('a', 'w')")
        .await;
    refresh_differential(&db, "agg_str_st").await;
    db.assert_st_matches_query("agg_str_st", q).await;

    db.execute("DELETE FROM agg_str WHERE val = 'y'").await;
    refresh_differential(&db, "agg_str_st").await;
    db.assert_st_matches_query("agg_str_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// Boolean aggregates
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_bool_and_or_every_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_bool (id SERIAL PRIMARY KEY, grp TEXT, flag BOOLEAN)")
        .await;
    db.execute("INSERT INTO agg_bool (grp, flag) VALUES ('a', true), ('a', true), ('b', false)")
        .await;

    let q = "SELECT grp, BOOL_AND(flag) AS all_true, BOOL_OR(flag) AS any_true, \
             EVERY(flag) AS every_true FROM agg_bool GROUP BY grp";
    db.create_st("agg_bool_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_bool_st", q).await;

    db.execute("INSERT INTO agg_bool (grp, flag) VALUES ('a', false)")
        .await;
    db.refresh_st("agg_bool_st").await;
    db.assert_st_matches_query("agg_bool_st", q).await;

    db.execute("DELETE FROM agg_bool WHERE grp = 'a' AND flag = false")
        .await;
    db.refresh_st("agg_bool_st").await;
    db.assert_st_matches_query("agg_bool_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// Bit aggregates
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_bit_and_or_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_bit (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_bit (grp, val) VALUES ('a', 7), ('a', 5), ('b', 3)")
        .await;

    let q = "SELECT grp, BIT_AND(val) AS band, BIT_OR(val) AS bor \
             FROM agg_bit GROUP BY grp";
    db.create_st("agg_bit_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_bit_st", q).await;

    db.execute("INSERT INTO agg_bit (grp, val) VALUES ('a', 4)")
        .await;
    db.refresh_st("agg_bit_st").await;
    db.assert_st_matches_query("agg_bit_st", q).await;

    db.execute("DELETE FROM agg_bit WHERE grp = 'a' AND val = 7")
        .await;
    db.refresh_st("agg_bit_st").await;
    db.assert_st_matches_query("agg_bit_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// JSON aggregates
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_json_agg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_json (id SERIAL PRIMARY KEY, grp TEXT, val TEXT)")
        .await;
    db.execute("INSERT INTO agg_json (grp, val) VALUES ('a', 'x'), ('a', 'y'), ('b', 'z')")
        .await;

    let q = "SELECT grp, JSON_AGG(val ORDER BY val) AS arr FROM agg_json GROUP BY grp";
    db.create_st("agg_json_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_json_st", q).await;

    db.execute("INSERT INTO agg_json (grp, val) VALUES ('a', 'w')")
        .await;
    db.refresh_st_with_retry("agg_json_st").await;
    db.assert_st_matches_query("agg_json_st", q).await;
}

#[tokio::test]
async fn test_agg_jsonb_agg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_jsonb (id SERIAL PRIMARY KEY, grp TEXT, val TEXT)")
        .await;
    db.execute("INSERT INTO agg_jsonb (grp, val) VALUES ('a', 'x'), ('b', 'y')")
        .await;

    let q = "SELECT grp, JSONB_AGG(val ORDER BY val) AS arr FROM agg_jsonb GROUP BY grp";
    db.create_st("agg_jsonb_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_jsonb_st", q).await;

    db.execute("INSERT INTO agg_jsonb (grp, val) VALUES ('a', 'z')")
        .await;
    db.refresh_st("agg_jsonb_st").await;
    db.assert_st_matches_query("agg_jsonb_st", q).await;
}

#[tokio::test]
async fn test_agg_json_object_agg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_jobj (id SERIAL PRIMARY KEY, grp TEXT, k TEXT, v TEXT)")
        .await;
    db.execute(
        "INSERT INTO agg_jobj (grp, k, v) VALUES \
         ('a', 'k1', 'v1'), ('a', 'k2', 'v2'), ('b', 'k3', 'v3')",
    )
    .await;

    let q = "SELECT grp, JSON_OBJECT_AGG(k, v) AS obj FROM agg_jobj GROUP BY grp";
    db.create_st("agg_jobj_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_jobj_st", q).await;

    db.execute("INSERT INTO agg_jobj (grp, k, v) VALUES ('a', 'k4', 'v4')")
        .await;
    db.refresh_st("agg_jobj_st").await;
    db.assert_st_matches_query("agg_jobj_st", q).await;
}

#[tokio::test]
async fn test_agg_jsonb_object_agg_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_jbobj (id SERIAL PRIMARY KEY, grp TEXT, k TEXT, v TEXT)")
        .await;
    db.execute("INSERT INTO agg_jbobj (grp, k, v) VALUES ('a', 'k1', 'v1'), ('b', 'k2', 'v2')")
        .await;

    let q = "SELECT grp, JSONB_OBJECT_AGG(k, v) AS obj FROM agg_jbobj GROUP BY grp";
    db.create_st("agg_jbobj_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_jbobj_st", q).await;

    db.execute("INSERT INTO agg_jbobj (grp, k, v) VALUES ('a', 'k3', 'v3')")
        .await;
    db.refresh_st("agg_jbobj_st").await;
    db.assert_st_matches_query("agg_jbobj_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// Ordered-set aggregates: PERCENTILE_CONT, PERCENTILE_DISC, MODE
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_percentile_cont_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_pct (id SERIAL PRIMARY KEY, grp TEXT, val NUMERIC)")
        .await;
    db.execute("INSERT INTO agg_pct (grp, val) VALUES ('a', 10), ('a', 20), ('a', 30), ('b', 50)")
        .await;

    let q = "SELECT grp, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY val) AS median \
             FROM agg_pct GROUP BY grp";
    db.create_st("agg_pct_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_pct_st", q).await;

    db.execute("INSERT INTO agg_pct (grp, val) VALUES ('a', 40)")
        .await;
    db.refresh_st("agg_pct_st").await;
    db.assert_st_matches_query("agg_pct_st", q).await;

    db.execute("DELETE FROM agg_pct WHERE val = 10").await;
    db.refresh_st("agg_pct_st").await;
    db.assert_st_matches_query("agg_pct_st", q).await;
}

#[tokio::test]
async fn test_agg_percentile_disc_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_pcd (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_pcd (grp, val) VALUES ('a', 10), ('a', 20), ('a', 30)")
        .await;

    let q = "SELECT grp, PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY val) AS med \
             FROM agg_pcd GROUP BY grp";
    db.create_st("agg_pcd_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_pcd_st", q).await;

    db.execute("INSERT INTO agg_pcd (grp, val) VALUES ('a', 15)")
        .await;
    db.refresh_st("agg_pcd_st").await;
    db.assert_st_matches_query("agg_pcd_st", q).await;
}

#[tokio::test]
async fn test_agg_mode_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_mode (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO agg_mode (grp, val) VALUES ('a', 1), ('a', 1), ('a', 2), ('b', 3)")
        .await;

    let q = "SELECT grp, MODE() WITHIN GROUP (ORDER BY val) AS mode_val \
             FROM agg_mode GROUP BY grp";
    db.create_st("agg_mode_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_mode_st", q).await;

    // Change mode by adding more val=2 rows
    db.execute("INSERT INTO agg_mode (grp, val) VALUES ('a', 2), ('a', 2)")
        .await;
    db.refresh_st("agg_mode_st").await;
    db.assert_st_matches_query("agg_mode_st", q).await;
}

// ═══════════════════════════════════════════════════════════════════════
// Mixed DML aggregate stress test
// ═══════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_agg_mixed_dml_stress() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE agg_stress (id SERIAL PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute(
        "INSERT INTO agg_stress (grp, val) VALUES \
         ('a', 10), ('a', 20), ('a', 30), ('b', 40), ('b', 50)",
    )
    .await;

    let q = "SELECT grp, SUM(val) AS total, COUNT(*) AS cnt, AVG(val) AS avg_val \
             FROM agg_stress GROUP BY grp";
    db.create_st("agg_stress_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("agg_stress_st", q).await;

    // Mixed: insert, update, delete
    db.execute("INSERT INTO agg_stress (grp, val) VALUES ('a', 5), ('c', 100)")
        .await;
    db.execute("UPDATE agg_stress SET val = 99 WHERE grp = 'b' AND val = 40")
        .await;
    db.execute("DELETE FROM agg_stress WHERE grp = 'a' AND val = 10")
        .await;
    db.refresh_st("agg_stress_st").await;
    db.assert_st_matches_query("agg_stress_st", q).await;

    // Another round
    db.execute("DELETE FROM agg_stress WHERE grp = 'c'").await;
    db.execute("INSERT INTO agg_stress (grp, val) VALUES ('b', 1)")
        .await;
    db.refresh_st("agg_stress_st").await;
    db.assert_st_matches_query("agg_stress_st", q).await;
}

// ── Regression: quoted aggregate column resolution (#1428) ─────────────

async fn assert_quoted_aggregate_row(db: &E2eDb, stream_table: &str, predicate: &str) {
    let matches: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {stream_table} WHERE {predicate})"
        ))
        .await;
    assert!(
        matches,
        "{stream_table}: expected row satisfying {predicate}"
    );
}

#[tokio::test]
async fn test_agg_quoted_columns_avg_and_filter_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        r#"CREATE TABLE qa_ident_source (
             id INT PRIMARY KEY, grp TEXT NOT NULL, "Amount" NUMERIC,
             "select" NUMERIC, "line item" NUMERIC, "quote""val" NUMERIC,
             "metric(x)" NUMERIC)"#,
    )
    .await;
    db.execute(
        "INSERT INTO qa_ident_source VALUES
         (1, 'g', 10, 4, 1, 100, 1), (2, 'g', 30, 6, 1, NULL, 2),
         (3, 'h', 20, 8, -1, 9, 0)",
    )
    .await;
    let query = r#"SELECT q.grp, AVG(q."Amount") AS mean,
                       SUM(q."select") FILTER (WHERE q."line item" > 0) AS filtered_sum,
                       COUNT(q."quote""val") FILTER (WHERE q."metric(x)" >= 0) AS filtered_count
                    FROM qa_ident_source q GROUP BY q.grp"#;
    db.create_st("qa_ident_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("qa_ident_st", query).await;

    for (mutation, expected) in [
        (
            "INSERT INTO qa_ident_source VALUES (4, 'g', 50, 10, 1, 1, 4)",
            "grp = 'g' AND mean = 30 AND filtered_sum = 20 AND filtered_count = 2",
        ),
        (
            r#"UPDATE qa_ident_source SET "Amount" = 60, "select" = 12,
               "line item" = -1, "quote""val" = 2, "metric(x)" = -1 WHERE id = 2"#,
            "grp = 'g' AND mean = 40 AND filtered_sum = 14 AND filtered_count = 2",
        ),
        (
            "DELETE FROM qa_ident_source WHERE id = 1",
            "grp = 'g' AND mean = 55 AND filtered_sum = 10 AND filtered_count = 1",
        ),
    ] {
        db.execute(mutation).await;
        refresh_differential(&db, "qa_ident_st").await;
        db.assert_st_matches_query("qa_ident_st", query).await;
        assert_quoted_aggregate_row(&db, "qa_ident_st", expected).await;
    }
}

#[tokio::test]
async fn test_agg_quoted_joined_aliases_and_compound_group_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        r#"CREATE TABLE qa_join_left (
             id INT PRIMARY KEY, "Group(key)" TEXT, "Amount" NUMERIC)"#,
    )
    .await;
    db.execute(
        r#"CREATE TABLE qa_join_right (
             id INT PRIMARY KEY, "Group(key)" TEXT, "select" NUMERIC,
             "line item" NUMERIC, "quote""val" TEXT)"#,
    )
    .await;
    db.execute("INSERT INTO qa_join_left VALUES (1, 'A', 10), (2, NULL, 30), (3, 'B', 20)")
        .await;
    db.execute(
        "INSERT INTO qa_join_right VALUES
         (1, 'A', 2, 1, 'x'), (2, 'A', 4, 2, 'y'), (3, 'B', 8, 0, NULL)",
    )
    .await;
    let query = r#"SELECT COALESCE(l."Group(key)", r."Group(key)") AS bucket,
                       AVG(l."Amount") AS mean,
                       SUM(r."select") FILTER (WHERE r."line item" > 0) AS positive,
                       COUNT(r."quote""val") FILTER (WHERE r."select" >= 0) AS present
                    FROM qa_join_left l JOIN qa_join_right r ON l.id = r.id
                    GROUP BY COALESCE(l."Group(key)", r."Group(key)")"#;
    db.create_st("qa_join_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("qa_join_st", query).await;

    for (mutations, expected) in [
        (
            &[
                "INSERT INTO qa_join_left VALUES (4, 'A', 50)",
                "INSERT INTO qa_join_right VALUES (4, 'A', 10, 1, 'z')",
            ][..],
            "bucket = 'A' AND mean = 30 AND positive = 16 AND present = 3",
        ),
        (
            &[
                r#"UPDATE qa_join_left SET "Group(key)" = 'B', "Amount" = 60 WHERE id = 2"#,
                r#"UPDATE qa_join_right SET "Group(key)" = 'B' WHERE id = 2"#,
            ][..],
            "bucket = 'B' AND mean = 40 AND positive = 4 AND present = 1",
        ),
        (
            &["DELETE FROM qa_join_right WHERE id = 1"][..],
            "bucket = 'A' AND mean = 50 AND positive = 10 AND present = 1",
        ),
    ] {
        for mutation in mutations {
            db.execute(mutation).await;
        }
        refresh_differential(&db, "qa_join_st").await;
        db.assert_st_matches_query("qa_join_st", query).await;
        assert_quoted_aggregate_row(&db, "qa_join_st", expected).await;
    }
}

#[tokio::test]
async fn test_agg_quoted_columns_immediate_insert_update_delete() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        r#"CREATE TABLE qa_immediate_source (
             id INT PRIMARY KEY, grp TEXT, "Amount" NUMERIC, "keep me" BOOLEAN)"#,
    )
    .await;
    db.execute("INSERT INTO qa_immediate_source VALUES (1, 'g', 10, true), (2, 'g', 20, false)")
        .await;
    let query = r#"SELECT q.grp, AVG(q."Amount") AS mean,
                       COUNT(*) FILTER (WHERE q."keep me") AS kept
                    FROM qa_immediate_source q GROUP BY q.grp"#;
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('public.qa_immediate_st', $q$ {query} $q$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.assert_st_matches_query("qa_immediate_st", query).await;

    for (mutation, expected) in [
        (
            "INSERT INTO qa_immediate_source VALUES (3, 'g', 30, true)",
            "grp = 'g' AND mean = 20 AND kept = 2",
        ),
        (
            r#"UPDATE qa_immediate_source SET "Amount" = 40, "keep me" = true WHERE id = 2"#,
            "grp = 'g' AND mean = (80::numeric / 3) AND kept = 3",
        ),
        (
            "DELETE FROM qa_immediate_source WHERE id = 1",
            "grp = 'g' AND mean = 35 AND kept = 2",
        ),
    ] {
        db.execute(mutation).await;
        // IMMEDIATE changes are visible without refresh_stream_table().
        db.assert_st_matches_query("qa_immediate_st", query).await;
        assert_quoted_aggregate_row(&db, "qa_immediate_st", expected).await;
    }
}

#[tokio::test]
async fn test_agg_quoted_identifiers_direct_sum_count_path_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        r#"CREATE TABLE qa_direct_source (
             id INT PRIMARY KEY, "Group(key)" TEXT,
             "Amount" NUMERIC, "select" NUMERIC)"#,
    )
    .await;
    db.execute(
        "INSERT INTO qa_direct_source VALUES
         (1, 'A', 10, 2), (2, 'A', 20, NULL), (3, 'B', 5, 1)",
    )
    .await;
    // Simple SUM/COUNT without FILTER remains P5-eligible.
    let query = r#"SELECT s."Group(key)" AS grp, SUM(s."Amount") AS total,
                       COUNT(s."select") AS counted
                    FROM qa_direct_source s GROUP BY s."Group(key)""#;
    db.create_st("qa_direct_st", query, "1m", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("qa_direct_st", query).await;

    for (mutation, expected) in [
        (
            "INSERT INTO qa_direct_source VALUES (4, 'A', 30, 3)",
            "grp = 'A' AND total = 60 AND counted = 2",
        ),
        (
            r#"UPDATE qa_direct_source SET "Group(key)" = 'B', "Amount" = 12 WHERE id = 2"#,
            "grp = 'A' AND total = 40 AND counted = 2",
        ),
        (
            "DELETE FROM qa_direct_source WHERE id = 4",
            "grp = 'A' AND total = 10 AND counted = 1",
        ),
    ] {
        db.execute(mutation).await;
        refresh_differential(&db, "qa_direct_st").await;
        db.assert_st_matches_query("qa_direct_st", query).await;
        assert_quoted_aggregate_row(&db, "qa_direct_st", expected).await;
    }
}
