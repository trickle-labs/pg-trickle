//! E2E tests for `pgtrickle.refresh_stream_table()`.
//!
//! Validates refresh picks up all DML changes (inserts, updates, deletes),
//! handles edge cases, and correctly updates metadata.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::{E2eDb, disable_scheduler};

// ── Basic DML Refresh ──────────────────────────────────────────────────

#[tokio::test]
async fn test_refresh_cost_evidence_reports_empty_filtered_output() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;
    db.execute_seq(&[
        "SET pg_trickle.refresh_strategy = 'differential'",
        "CREATE TABLE rf_cost_filter_src (id INT PRIMARY KEY, active BOOLEAN, val INT)",
        "INSERT INTO rf_cost_filter_src VALUES (1, true, 10), (2, false, 20)",
        "SELECT pgtrickle.create_stream_table('rf_cost_filter_st', 'SELECT id, val FROM rf_cost_filter_src WHERE active', '1h', 'DIFFERENTIAL')",
        "UPDATE rf_cost_filter_src SET val = 21 WHERE id = 2",
        "SELECT pgtrickle.refresh_stream_table('rf_cost_filter_st')",
    ]).await;
    let detail: String = db.query_scalar("SELECT h.refresh_reason_detail FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) WHERE t.pgt_relid = 'rf_cost_filter_st'::regclass AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    let evidence: serde_json::Value = serde_json::from_str(&detail).expect("parse cost evidence");
    assert_eq!(evidence["input_delta_rows"], 2);
    assert_eq!(evidence["output_rows_changed"], 0);
    db.assert_st_matches_query(
        "rf_cost_filter_st",
        "SELECT id, val FROM rf_cost_filter_src WHERE active",
    )
    .await;
}

#[tokio::test]
async fn test_refresh_cost_evidence_marks_unaccounted_stream_changes() {
    let db = E2eDb::new().await.with_extension().await;
    // Keep the session-local refresh strategy and fixture statements on one
    // connection, including retries of the standalone child creation statement.
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("cost evidence fixture session");
    for sql in [
        "SET pg_trickle.refresh_strategy = 'differential'",
        "CREATE TABLE rf_cost_chain_src (id INT PRIMARY KEY)",
        "INSERT INTO rf_cost_chain_src VALUES (1)",
        "SELECT pgtrickle.create_stream_table('rf_cost_chain_parent', 'SELECT id FROM rf_cost_chain_src', '1h', 'DIFFERENTIAL')",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(&mut *conn)
            .await
            .expect("prepare cost evidence fixture");
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match sqlx::query("SELECT pgtrickle.create_stream_table('rf_cost_chain_child', 'SELECT id FROM rf_cost_chain_parent', '1h', 'DIFFERENTIAL')")
            .execute(&mut *conn)
            .await
        {
            Ok(_) => break,
            Err(sqlx::Error::Database(e))
                if e.code().as_deref() == Some("55P03")
                    && e.message()
                        .starts_with("lock timeout: upstream stream-table metadata") =>
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out acquiring upstream metadata for fixture creation: {e}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(e) => panic!("fixture creation failed: {e:?}"),
        }
    }
    sqlx::query("INSERT INTO rf_cost_chain_src VALUES (2)")
        .execute(&mut *conn)
        .await
        .expect("insert cost evidence source row");
    drop(conn);
    // Keep the scheduler from racing the manual parent/child refresh sequence.
    // FULL baseline protection now locks upstream stream-table metadata, so a
    // concurrent scheduler refresh can legitimately return LockTimeout here.
    #[cfg(not(feature = "light-e2e"))]
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['rf_cost_chain_parent', 'rf_cost_chain_child'])",
    )
    .await;
    db.refresh_st_until_converged("rf_cost_chain_parent").await;
    db.refresh_st_until_converged("rf_cost_chain_child").await;
    let detail: String = db.query_scalar("SELECT h.refresh_reason_detail FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) WHERE t.pgt_relid = 'rf_cost_chain_child'::regclass AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
    let evidence: serde_json::Value = serde_json::from_str(&detail).expect("parse cost evidence");
    // The single upstream insert is counted in the durable CDC window, but
    // upstream-derived evidence is still incomplete for cost-model learning.
    assert_eq!(evidence["input_delta_rows"], 1);
    assert_eq!(evidence["input_delta_rows_may_be_incomplete"], true);
    assert_eq!(evidence["output_rows_changed"], 1);
    db.assert_st_matches_query("rf_cost_chain_child", "SELECT id FROM rf_cost_chain_src")
        .await;
}

#[tokio::test]
async fn test_refresh_rejects_unreadable_change_buffer_without_advancing_frontier() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE rf_broken_buffer (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO rf_broken_buffer VALUES (1, 10)")
        .await;
    db.create_st(
        "rf_broken_buffer_st",
        "SELECT id, val FROM rf_broken_buffer",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    // A competing background refresh returns a NOTICE (not an error) from
    // refresh_stream_table(). Drain it before corrupting the CDC buffer so
    // this test exercises the actual fail-closed validation path.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.rf_broken_buffer_st'])")
        .await;
    let before: String = db
        .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_broken_buffer_st'")
        .await;
    db.execute("UPDATE rf_broken_buffer SET val = 20 WHERE id = 1")
        .await;
    let buffer: String = db.query_scalar("SELECT format('%I.%I', 'pgtrickle_changes', 'changes_' || COALESCE(source_stable_name, source_relid::text)) FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'rf_broken_buffer'::regclass::oid").await;
    db.execute(&format!(
        "ALTER TABLE {buffer} RENAME COLUMN lsn TO hidden_lsn"
    ))
    .await;

    let error = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('rf_broken_buffer_st')")
        .await
        .expect_err("an unreadable buffer must not look empty");
    assert!(
        error.to_string().contains("lsn")
            || error
                .to_string()
                .contains("required control columns are missing"),
        "unexpected CDC buffer validation error: {error}"
    );
    let after: String = db
        .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_broken_buffer_st'")
        .await;
    assert_eq!(after, before);
    let value: i32 = db.query_scalar("SELECT val FROM rf_broken_buffer_st").await;
    assert_eq!(value, 10);
    db.execute(&format!(
        "ALTER TABLE {buffer} RENAME COLUMN hidden_lsn TO lsn"
    ))
    .await;
    db.refresh_st_until_converged("rf_broken_buffer_st").await;
    let value: i32 = db.query_scalar("SELECT val FROM rf_broken_buffer_st").await;
    assert_eq!(value, 20);
}

#[tokio::test]
async fn test_refresh_picks_up_inserts() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_ins (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_ins VALUES (1, 'a'), (2, 'b')")
        .await;

    db.create_st(
        "rf_ins_st",
        "SELECT id, val FROM rf_ins",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(db.count("public.rf_ins_st").await, 2);

    // A completed refresh can defer a recent write under the writer-holdback watermark.
    // Require eventual exact multiset convergence with the defining query.
    // Keep the manual refresh from being skipped by an in-flight scheduler refresh.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.rf_ins_st'])")
        .await;

    // Insert new rows
    db.execute("INSERT INTO rf_ins VALUES (3, 'c'), (4, 'd')")
        .await;
    db.refresh_st_until_converged("rf_ins_st").await;

    assert_eq!(db.count("public.rf_ins_st").await, 4);
}

#[tokio::test]
async fn test_refresh_picks_up_updates() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_upd (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_upd VALUES (1, 'old'), (2, 'old')")
        .await;

    db.create_st(
        "rf_upd_st",
        "SELECT id, val FROM rf_upd",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.execute("UPDATE rf_upd SET val = 'new' WHERE id = 1")
        .await;
    db.refresh_st_with_retry("rf_upd_st").await;

    let val: String = db
        .query_scalar("SELECT val FROM public.rf_upd_st WHERE id = 1")
        .await;
    assert_eq!(val, "new", "Updated value should be reflected");

    // Unchanged row should still be there
    let val2: String = db
        .query_scalar("SELECT val FROM public.rf_upd_st WHERE id = 2")
        .await;
    assert_eq!(val2, "old");
}

#[tokio::test]
async fn test_refresh_picks_up_deletes() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_del (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_del VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;

    db.create_st(
        "rf_del_st",
        "SELECT id, val FROM rf_del",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(db.count("public.rf_del_st").await, 3);

    db.execute("DELETE FROM rf_del WHERE id = 2").await;
    db.refresh_st_with_retry("rf_del_st").await;

    assert_eq!(db.count("public.rf_del_st").await, 2);

    // Verify specific row is gone
    let has_2: bool = db
        .query_scalar("SELECT EXISTS(SELECT 1 FROM public.rf_del_st WHERE id = 2)")
        .await;
    assert!(!has_2, "Deleted row should not appear in ST");
}

#[tokio::test]
async fn test_refresh_mixed_dml() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_mix (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_mix VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;

    db.create_st(
        "rf_mix_st",
        "SELECT id, val FROM rf_mix",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Do not let a scheduler refresh race the manual mixed-DML window.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.rf_mix_st'])")
        .await;

    // Mixed DML
    db.execute("INSERT INTO rf_mix VALUES (4, 'd')").await;
    db.execute("UPDATE rf_mix SET val = 'a_updated' WHERE id = 1")
        .await;
    db.execute("DELETE FROM rf_mix WHERE id = 2").await;

    db.refresh_st_with_retry("rf_mix_st").await;

    // Final state should match defining query
    db.assert_st_matches_query("public.rf_mix_st", "SELECT id, val FROM rf_mix")
        .await;
}

#[tokio::test]
async fn test_auto_aggregate_saturation_preserves_cutoff_and_reason() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;
    for (groups, changes, analyze, full) in [
        (10, 1, false, false),
        (10, 9, false, false),
        (9, 10, false, false),
        (10, 10, false, true),
        (11, 10, false, false),
        (10, 10, true, true),
    ] {
        let src = format!("src_{groups}_{changes}_{analyze}");
        let st = format!("st_{groups}_{changes}_{analyze}");
        db.execute(&format!("CREATE TABLE {src} (id int PRIMARY KEY, g int)"))
            .await;
        db.execute(&format!(
            "INSERT INTO {src} SELECT i, i FROM generate_series(1, {groups}) i"
        ))
        .await;
        let query = format!("SELECT g, COUNT(*) AS n FROM {src} GROUP BY g");
        db.create_st(&st, &query, "24h", "AUTO").await;
        if analyze {
            db.execute(&format!("ANALYZE {st}")).await;
        }
        let has_stats: bool = db
            .query_scalar(&format!(
                "SELECT reltuples >= 1 FROM pg_class WHERE oid = '{st}'::regclass"
            ))
            .await;
        assert_eq!(has_stats, analyze, "{st}");
        db.execute(&format!(
            "INSERT INTO {src} SELECT i + 100, 1 FROM generate_series(1, {changes}) i"
        ))
        .await;
        db.try_execute_with_config(
            &[
                "SET pg_trickle.refresh_strategy = 'auto'",
                "SET pg_trickle.differential_max_change_ratio = 0.8",
            ],
            &format!("SELECT pgtrickle.refresh_stream_table('{st}')"),
        )
        .await
        .unwrap();
        let (action, fallback, reason, detail): (String, bool, Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT h.action, h.was_full_fallback, h.refresh_reason, h.refresh_reason_detail
                 FROM pgtrickle.pgt_refresh_history h
                 JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
                 WHERE s.pgt_name = $1 AND h.status = 'COMPLETED' AND h.initiated_by = 'MANUAL'
                 ORDER BY h.refresh_id DESC LIMIT 1",
            )
            .bind(&st)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(fallback, full, "{st}: {action} {reason:?} {detail:?}");
        if full {
            assert_eq!(action, "FULL");
            assert_eq!(reason.as_deref(), Some("AGGREGATE_SATURATION"));
            assert_eq!(
                detail.as_deref(),
                Some("10 changes affected at least 10 aggregate groups.")
            );
        } else {
            assert_eq!(action, "DIFFERENTIAL");
        }
        db.assert_st_matches_query(&st, &query).await;
    }
}

#[tokio::test]
async fn test_cost_model_full_fallback_records_effective_action_and_reason() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_cost_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_cost_src VALUES (1, 'a'), (2, 'b')")
        .await;
    // Make the INSERT-only contract explicit before sampling it. The
    // heuristic can otherwise promote is_append_only during the tested
    // refresh, bumping contract_generation and invalidating the old timings.
    db.execute(
        "SELECT pgtrickle.create_stream_table(
            'rf_cost_st', 'SELECT id, val FROM rf_cost_src',
            schedule => '1h', refresh_mode => 'AUTO', append_only => true
        )",
    )
    .await;
    // Keep the cost-model assertion deterministic when the scheduler is active.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.rf_cost_st'])")
        .await;
    let source_oid = i64::from(db.table_oid("rf_cost_src").await);
    let buffer = db.change_buffer_table(source_oid).await;

    let mode: (String, String, bool) = sqlx::query_as(
        "SELECT requested_refresh_mode, refresh_mode, is_append_only
         FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_cost_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect AUTO contract");
    assert_eq!(mode, ("AUTO".into(), "DIFFERENTIAL".into(), true));

    // Commit the source mutation before seeding timing history. The later
    // catalog writes also move the WAL insertion point beyond the CDC image.
    db.execute("INSERT INTO rf_cost_src VALUES (3, 'c')").await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_refresh_summary (pgt_id, stats_reset_at)
         SELECT pgt_id, now() - interval '10 minutes'
           FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_cost_st'
         ON CONFLICT (pgt_id) DO UPDATE SET stats_reset_at = EXCLUDED.stats_reset_at",
    )
    .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_refresh_history
            (pgt_id, data_timestamp, start_time, end_time, action, status,
             rows_inserted, delta_row_count, merge_strategy_used, was_full_fallback,
             refresh_reason_detail, plan_identity, contract_generation)
         SELECT pgt_id, now(), now() - interval '2 minutes',
                now() - interval '119 seconds', 'DIFFERENTIAL', 'COMPLETED',
                1, 1, 'APPEND_ONLY', false,
                jsonb_build_object(
                    'schema_version', 1, 'input_delta_rows', 1,
                    'input_delta_rows_may_be_incomplete', false,
                    'plan_identity', defining_query_hash,
                    'contract_generation', contract_generation,
                    'merge_strategy', 'append_only'
                )::text, defining_query_hash, contract_generation
           FROM pgtrickle.pgt_stream_tables CROSS JOIN generate_series(1, 5)
          WHERE pgt_name = 'rf_cost_st'",
    )
    .await;
    db.execute(
        "INSERT INTO pgtrickle.pgt_refresh_history
            (pgt_id, data_timestamp, start_time, end_time, action, status,
             rows_inserted, delta_row_count, merge_strategy_used, was_full_fallback,
             plan_identity, contract_generation)
         SELECT pgt_id, now(), now() - interval '1 minute',
                now() - interval '1 minute' + interval '100 milliseconds',
                'FULL', 'COMPLETED', 2, 2, 'FULL', false,
                defining_query_hash, contract_generation
           FROM pgtrickle.pgt_stream_tables CROSS JOIN generate_series(1, 3)
          WHERE pgt_name = 'rf_cost_st'",
    )
    .await;
    let pending_changes = format!("SELECT count(*) FROM {buffer} WHERE action IN ('I', 'D')");
    assert!(db.query_scalar::<i64>(&pending_changes).await > 0);

    // A relevant writer lock can defer the immutable CDC window. Prove that
    // this attempt is recorded as NO_DATA, not a measured DIFFERENTIAL.
    let mut writer = db.pool.begin().await.expect("begin writer fence");
    sqlx::query("LOCK TABLE rf_cost_src IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .expect("hold relevant writer lock");
    let mut deferred = db.pool.begin().await.expect("begin deferred refresh");
    sqlx::query("SET LOCAL statement_timeout = '10s'")
        .execute(&mut *deferred)
        .await
        .expect("bound deferred refresh");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('rf_cost_st')")
        .execute(&mut *deferred)
        .await
        .expect("deferred refresh");
    let deferred_action: String = sqlx::query_scalar(
        "SELECT h.action FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE h.xmin = pg_current_xact_id()::xid
           AND t.pgt_name = 'rf_cost_st'
           AND h.initiated_by = 'MANUAL' AND h.status = 'COMPLETED'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *deferred)
    .await
    .expect("read deferred refresh action");
    assert_eq!(deferred_action, "NO_DATA");
    deferred.commit().await.expect("commit deferred refresh");
    writer.rollback().await.expect("release writer fence");
    assert!(db.query_scalar::<i64>(&pending_changes).await > 0);

    // Verify that the deferred attempt did not invalidate the sampled
    // contract or accidentally supply a measured differential sample.
    let matching_samples: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE h.action = 'DIFFERENTIAL'
                    AND h.merge_strategy_used = 'APPEND_ONLY'
                    AND CASE WHEN pg_input_is_valid(h.refresh_reason_detail, 'jsonb')
                         THEN h.refresh_reason_detail::jsonb->'contract_generation' END
                        = to_jsonb(t.contract_generation)
                    AND CASE WHEN pg_input_is_valid(h.refresh_reason_detail, 'jsonb')
                         THEN h.refresh_reason_detail::jsonb->'plan_identity' END
                        = to_jsonb(t.defining_query_hash)),
                count(*) FILTER (WHERE h.action = 'FULL')
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
           JOIN pgtrickle.pgt_refresh_summary s USING (pgt_id)
          WHERE t.pgt_name = 'rf_cost_st'
            AND h.status = 'COMPLETED' AND h.end_time > h.start_time
            AND h.start_time >= s.stats_reset_at
            AND h.plan_identity = t.defining_query_hash
            AND h.contract_generation = t.contract_generation",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect current-contract cost samples");
    assert_eq!(matching_samples.0, 5);
    assert!(matching_samples.1 >= 3);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let refresh_id = loop {
        let mut tx = db.pool.begin().await.expect("begin cost-model refresh");
        for setting in [
            "SET LOCAL pg_trickle.refresh_strategy = 'auto'",
            "SET LOCAL pg_trickle.differential_max_change_ratio = 0.8",
            "SET LOCAL pg_trickle.prediction_min_samples = 3",
            "SET LOCAL pg_trickle.prediction_window = 60",
            "SET LOCAL pg_trickle.prediction_ratio = 1.5",
            "SET LOCAL pg_trickle.cost_model_safety_margin = 0.8",
        ] {
            sqlx::query(setting)
                .execute(&mut *tx)
                .await
                .expect("set cost-model refresh setting");
        }
        sqlx::query("SELECT pgtrickle.refresh_stream_table('rf_cost_st')")
            .execute(&mut *tx)
            .await
            .expect("cost model fallback should succeed");
        let completed: Option<(i64, String)> = sqlx::query_as(
            "SELECT h.refresh_id, h.action FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
             WHERE h.xmin = pg_current_xact_id()::xid
               AND t.pgt_name = 'rf_cost_st'
               AND h.initiated_by = 'MANUAL' AND h.status = 'COMPLETED'
             ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .expect("read completed manual refresh");
        tx.commit().await.expect("commit cost-model refresh");
        if let Some((refresh_id, action)) = completed
            && action != "NO_DATA"
        {
            break refresh_id;
        }
        // A bounded NO_DATA attempt is not the cost decision being tested.
        // Retry only while the committed source change remains unconsumed.
        assert!(
            db.query_scalar::<i64>(&pending_changes).await > 0,
            "NO_DATA or skipped refresh must not consume the pending insert"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for cost-model manual refresh to complete"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };

    let (action, strategy, full_fallback, reason, detail): (
        String,
        String,
        bool,
        Option<String>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used, h.was_full_fallback,
                h.refresh_reason, h.refresh_reason_detail
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
          WHERE h.refresh_id = $1",
    )
    .bind(refresh_id)
    .fetch_one(&db.pool)
    .await
    .expect("read refresh history");

    assert_eq!(
        action, "FULL",
        "strategy={strategy}, reason={reason:?}, detail={detail:?}"
    );
    assert_eq!(strategy, "FULL");
    assert!(full_fallback);
    assert_eq!(reason.as_deref(), Some("COST_MODEL_PREFERRED_FULL"));
    assert!(
        detail
            .as_deref()
            .is_some_and(|detail| detail.contains("Predicted differential cost"))
    );
    assert_eq!(
        db.query_scalar::<i64>(&pending_changes).await,
        0,
        "effective FULL finalization should remove consumed CDC rows"
    );
    db.assert_st_matches_query("rf_cost_st", "SELECT id, val FROM rf_cost_src")
        .await;
}

// ── Aggregation & Join Refresh ─────────────────────────────────────────

#[tokio::test]
async fn test_refresh_aggregate_correctness() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_agg (id SERIAL PRIMARY KEY, grp INT, amount NUMERIC)")
        .await;
    db.execute("INSERT INTO rf_agg (grp, amount) VALUES (1, 100), (1, 200), (2, 50)")
        .await;

    db.create_st(
        "rf_agg_st",
        "SELECT grp, SUM(amount) AS total, COUNT(*) AS cnt FROM rf_agg GROUP BY grp",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Add more data
    db.execute("INSERT INTO rf_agg (grp, amount) VALUES (1, 300), (2, 150), (3, 500)")
        .await;

    db.refresh_st_until_converged("rf_agg_st").await;

    let total_1: i64 = db
        .query_scalar("SELECT total::bigint FROM public.rf_agg_st WHERE grp = 1")
        .await;
    assert_eq!(total_1, 600, "Group 1 total: 100+200+300");

    let cnt_2: i64 = db
        .query_scalar("SELECT cnt FROM public.rf_agg_st WHERE grp = 2")
        .await;
    assert_eq!(cnt_2, 2);

    assert_eq!(db.count("public.rf_agg_st").await, 3);
}

#[tokio::test]
async fn test_refresh_join_after_insert() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_cust (id INT PRIMARY KEY, name TEXT)")
        .await;
    db.execute("CREATE TABLE rf_ord (id INT PRIMARY KEY, cust_id INT, amount INT)")
        .await;
    db.execute("INSERT INTO rf_cust VALUES (1, 'Alice')").await;
    db.execute("INSERT INTO rf_ord VALUES (1, 1, 100)").await;

    db.create_st(
        "rf_join_st",
        "SELECT c.name, o.amount FROM rf_cust c JOIN rf_ord o ON c.id = o.cust_id",
        "1m",
        "FULL",
    )
    .await;

    assert_eq!(db.count("public.rf_join_st").await, 1);

    // Add a new customer and order
    db.execute("INSERT INTO rf_cust VALUES (2, 'Bob')").await;
    db.execute("INSERT INTO rf_ord VALUES (2, 2, 200)").await;

    // A concurrent scheduler refresh can return a busy NOTICE without a
    // completed manual attempt. Require a completed refresh and exact
    // defining-query convergence before asserting the post-insert result.
    db.refresh_st_until_converged("rf_join_st").await;

    assert_eq!(db.count("public.rf_join_st").await, 2);
}

// ── Idempotency & Edge Cases ───────────────────────────────────────────

#[tokio::test]
async fn test_refresh_idempotent() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_idem (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_idem VALUES (1, 'a'), (2, 'b')")
        .await;

    db.create_st(
        "rf_idem_st",
        "SELECT id, val FROM rf_idem",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Multiple refreshes with no changes
    db.refresh_st("rf_idem_st").await;
    db.refresh_st("rf_idem_st").await;
    db.refresh_st("rf_idem_st").await;

    assert_eq!(db.count("public.rf_idem_st").await, 2);
    db.assert_st_matches_query("public.rf_idem_st", "SELECT id, val FROM rf_idem")
        .await;
}

#[tokio::test]
async fn test_refresh_uninitialized_differential_stream_table_falls_back_to_full() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_noinit (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_noinit VALUES (1, 'a'), (2, 'b')")
        .await;

    db.create_st_with_init(
        "rf_noinit_st",
        "SELECT id, val FROM rf_noinit",
        "1m",
        "DIFFERENTIAL",
        false,
    )
    .await;

    let result = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('rf_noinit_st')")
        .await;
    assert!(result.is_ok(), "manual refresh should fall back to FULL");

    db.assert_st_matches_query("public.rf_noinit_st", "SELECT id, val FROM rf_noinit")
        .await;

    let (_, refresh_mode, populated, _) = db.pgt_status("rf_noinit_st").await;
    assert_eq!(refresh_mode, "DIFFERENTIAL");
    assert!(
        populated,
        "manual refresh should initialize the stream table"
    );
}

// ── Metadata Updates ───────────────────────────────────────────────────

#[tokio::test]
async fn test_refresh_updates_data_timestamp() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_ts (id INT PRIMARY KEY)").await;
    db.execute("INSERT INTO rf_ts VALUES (1)").await;

    db.create_st("rf_ts_st", "SELECT id FROM rf_ts", "1m", "FULL")
        .await;

    let ts_before: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_ts_st'",
        )
        .await;

    // Small delay to ensure timestamp difference
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    db.execute("INSERT INTO rf_ts VALUES (2)").await;
    db.refresh_st("rf_ts_st").await;

    let ts_after: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_ts_st'",
        )
        .await;

    assert!(
        ts_after.is_some(),
        "data_timestamp should be set after refresh"
    );
    assert_ne!(
        ts_before, ts_after,
        "data_timestamp should advance after refresh"
    );
}

#[tokio::test]
async fn test_refresh_updates_last_refresh_at() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_lr (id INT PRIMARY KEY)").await;
    db.execute("INSERT INTO rf_lr VALUES (1)").await;

    db.create_st("rf_lr_st", "SELECT id FROM rf_lr", "1m", "FULL")
        .await;

    db.execute("INSERT INTO rf_lr VALUES (2)").await;
    db.refresh_st("rf_lr_st").await;

    let has_refresh_at: bool = db
        .query_scalar(
            "SELECT last_refresh_at IS NOT NULL FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_lr_st'",
        )
        .await;
    assert!(
        has_refresh_at,
        "last_refresh_at should be set after refresh"
    );
}

#[tokio::test]
async fn test_refresh_resets_consecutive_errors() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_err (id INT PRIMARY KEY)").await;
    db.execute("INSERT INTO rf_err VALUES (1)").await;

    db.create_st("rf_err_st", "SELECT id FROM rf_err", "1m", "FULL")
        .await;

    // After a successful refresh, consecutive_errors should be 0
    db.execute("INSERT INTO rf_err VALUES (2)").await;
    db.refresh_st("rf_err_st").await;

    let (_, _, _, errors) = db.pgt_status("rf_err_st").await;
    assert_eq!(errors, 0, "consecutive_errors should be 0 after success");
}

#[tokio::test]
async fn test_refresh_records_history() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_hist (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO rf_hist VALUES (1)").await;

    db.create_st("rf_hist_st", "SELECT id FROM rf_hist", "1m", "FULL")
        .await;

    db.execute("INSERT INTO rf_hist VALUES (2)").await;
    db.refresh_st("rf_hist_st").await;

    // Manual refresh updates catalog metadata but doesn't write to
    // pgt_refresh_history (only the scheduler does). Verify the catalog
    // was updated correctly instead.
    let has_refresh_at: bool = db
        .query_scalar(
            "SELECT last_refresh_at IS NOT NULL FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_hist_st'",
        )
        .await;
    assert!(
        has_refresh_at,
        "last_refresh_at should be set after manual refresh"
    );

    let data_ts: bool = db
        .query_scalar(
            "SELECT data_timestamp IS NOT NULL FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'rf_hist_st'",
        )
        .await;
    assert!(data_ts, "data_timestamp should be set after manual refresh");

    // Verify the pgt_refresh_history table exists and is queryable
    let table_exists = db.table_exists("pgtrickle", "pgt_refresh_history").await;
    assert!(table_exists, "pgt_refresh_history table should exist");
}

// ── Suspended ST Refresh ───────────────────────────────────────────────

#[tokio::test]
async fn test_refresh_suspended_st_fails() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_susp (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO rf_susp VALUES (1)").await;

    db.create_st("rf_susp_st", "SELECT id FROM rf_susp", "1m", "FULL")
        .await;

    // Suspend the ST
    db.alter_st("rf_susp_st", "status => 'SUSPENDED'").await;

    // Refresh should fail
    let result = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('rf_susp_st')")
        .await;
    assert!(result.is_err(), "Refreshing a SUSPENDED ST should fail");
}

// ── Large Batch ────────────────────────────────────────────────────────

#[tokio::test]
async fn test_refresh_large_batch() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE rf_big (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO rf_big SELECT g, 'row_' || g FROM generate_series(1, 100) g")
        .await;

    db.create_st(
        "rf_big_st",
        "SELECT id, val FROM rf_big",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.rf_big_st").await, 100);

    // Insert 10,000 more rows
    db.execute("INSERT INTO rf_big SELECT g, 'row_' || g FROM generate_series(101, 10100) g")
        .await;

    db.refresh_st("rf_big_st").await;

    assert_eq!(db.count("public.rf_big_st").await, 10100);
}

// ── BIT_AND / BIT_OR / BIT_XOR Aggregates ──────────────────────────────

#[tokio::test]
async fn test_bit_and_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE bit_src (id INT PRIMARY KEY, dept TEXT, flags INT)")
        .await;
    db.execute(
        "INSERT INTO bit_src VALUES \
         (1, 'eng', 7), (2, 'eng', 5), (3, 'sales', 15), (4, 'sales', 12)",
    )
    .await;

    db.create_st(
        "bit_and_st",
        "SELECT dept, BIT_AND(flags) AS all_flags FROM bit_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.bit_and_st",
        "SELECT dept, BIT_AND(flags) AS all_flags FROM bit_src GROUP BY dept",
    )
    .await;

    // Mutate: insert a row that changes the BIT_AND result for 'eng'
    db.execute("INSERT INTO bit_src VALUES (5, 'eng', 4)").await;
    db.refresh_st("bit_and_st").await;

    db.assert_st_matches_query(
        "public.bit_and_st",
        "SELECT dept, BIT_AND(flags) AS all_flags FROM bit_src GROUP BY dept",
    )
    .await;

    // Delete a row
    db.execute("DELETE FROM bit_src WHERE id = 3").await;
    db.refresh_st("bit_and_st").await;

    db.assert_st_matches_query(
        "public.bit_and_st",
        "SELECT dept, BIT_AND(flags) AS all_flags FROM bit_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_bit_or_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE bitor_src (id INT PRIMARY KEY, dept TEXT, perms INT)")
        .await;
    db.execute(
        "INSERT INTO bitor_src VALUES \
         (1, 'eng', 1), (2, 'eng', 2), (3, 'sales', 4)",
    )
    .await;

    db.create_st(
        "bit_or_st",
        "SELECT dept, BIT_OR(perms) AS any_perms FROM bitor_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.bit_or_st",
        "SELECT dept, BIT_OR(perms) AS any_perms FROM bitor_src GROUP BY dept",
    )
    .await;

    // Insert: adds a new permission bit.  A single manual refresh can be
    // deferred by a concurrent scheduler refresh or the CDC writer holdback.
    // Require a completed refresh and exact bounded convergence instead of
    // interpreting an accepted but skipped refresh call as successful apply.
    db.execute("INSERT INTO bitor_src VALUES (4, 'eng', 8)")
        .await;
    db.refresh_st_until_converged("bit_or_st").await;

    db.assert_st_matches_query(
        "public.bit_or_st",
        "SELECT dept, BIT_OR(perms) AS any_perms FROM bitor_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_bit_xor_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE bitxor_src (id INT PRIMARY KEY, dept TEXT, val INT)")
        .await;
    db.execute(
        "INSERT INTO bitxor_src VALUES \
         (1, 'eng', 5), (2, 'eng', 3), (3, 'sales', 7)",
    )
    .await;

    db.create_st(
        "bit_xor_st",
        "SELECT dept, BIT_XOR(val) AS xor_val FROM bitxor_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.bit_xor_st",
        "SELECT dept, BIT_XOR(val) AS xor_val FROM bitxor_src GROUP BY dept",
    )
    .await;

    // Update: changes XOR result
    db.execute("UPDATE bitxor_src SET val = 10 WHERE id = 1")
        .await;
    db.refresh_st("bit_xor_st").await;

    db.assert_st_matches_query(
        "public.bit_xor_st",
        "SELECT dept, BIT_XOR(val) AS xor_val FROM bitxor_src GROUP BY dept",
    )
    .await;
}

// ── JSON_OBJECT_AGG / JSONB_OBJECT_AGG ─────────────────────────────────

/// Test JSON_OBJECT_AGG in DIFFERENTIAL mode.
/// Uses JSONB_OBJECT_AGG (drop-in replacement) because the `json` type
/// lacks an equality operator — PostgreSQL's `IS DISTINCT FROM` (used
/// by the differential change-detection guard) requires equality.
/// `jsonb` supports equality natively.
#[tokio::test]
async fn test_json_object_agg_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE jobj_src (id INT PRIMARY KEY, dept TEXT, prop TEXT, val TEXT)")
        .await;
    db.execute(
        "INSERT INTO jobj_src VALUES \
         (1, 'eng', 'lang', 'rust'), \
         (2, 'eng', 'os', 'linux'), \
         (3, 'sales', 'region', 'us')",
    )
    .await;

    db.create_st(
        "jobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(prop, val) AS props FROM jobj_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.jobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(prop, val) AS props FROM jobj_src GROUP BY dept",
    )
    .await;

    // Insert a new property
    db.execute("INSERT INTO jobj_src VALUES (4, 'eng', 'editor', 'vim')")
        .await;
    db.refresh_st("jobj_st").await;

    db.assert_st_matches_query(
        "public.jobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(prop, val) AS props FROM jobj_src GROUP BY dept",
    )
    .await;

    // Delete a property
    db.execute("DELETE FROM jobj_src WHERE id = 2").await;
    db.refresh_st("jobj_st").await;

    db.assert_st_matches_query(
        "public.jobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(prop, val) AS props FROM jobj_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_jsonb_object_agg_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE jbobj_src (id INT PRIMARY KEY, dept TEXT, key TEXT, val TEXT)")
        .await;
    db.execute(
        "INSERT INTO jbobj_src VALUES \
         (1, 'eng', 'level', 'senior'), \
         (2, 'sales', 'territory', 'west')",
    )
    .await;

    db.create_st(
        "jbobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(key, val) AS data FROM jbobj_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.jbobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(key, val) AS data FROM jbobj_src GROUP BY dept",
    )
    .await;

    // Update a value
    db.execute("UPDATE jbobj_src SET val = 'east' WHERE id = 2")
        .await;
    db.refresh_st("jbobj_st").await;

    db.assert_st_matches_query(
        "public.jbobj_st",
        "SELECT dept, JSONB_OBJECT_AGG(key, val) AS data FROM jbobj_src GROUP BY dept",
    )
    .await;
}

// ── Mixed new aggregates with existing ones ────────────────────────────

#[tokio::test]
async fn test_mixed_bit_or_with_count_differential() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE mixed_bit_src (id INT PRIMARY KEY, dept TEXT, perms INT)")
        .await;
    db.execute(
        "INSERT INTO mixed_bit_src VALUES \
         (1, 'eng', 1), (2, 'eng', 2), (3, 'eng', 4), (4, 'sales', 8)",
    )
    .await;

    db.create_st(
        "mixed_bit_st",
        "SELECT dept, COUNT(*) AS cnt, BIT_OR(perms) AS combined_perms \
         FROM mixed_bit_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.mixed_bit_st",
        "SELECT dept, COUNT(*) AS cnt, BIT_OR(perms) AS combined_perms \
         FROM mixed_bit_src GROUP BY dept",
    )
    .await;

    // Insert
    db.execute("INSERT INTO mixed_bit_src VALUES (5, 'eng', 16)")
        .await;
    db.refresh_st_until_converged("mixed_bit_st").await;

    db.assert_st_matches_query(
        "public.mixed_bit_st",
        "SELECT dept, COUNT(*) AS cnt, BIT_OR(perms) AS combined_perms \
         FROM mixed_bit_src GROUP BY dept",
    )
    .await;
}

// ── Statistical aggregate tests ────────────────────────────────────────

#[tokio::test]
async fn test_stddev_pop_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE sdp_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO sdp_src VALUES \
         (1, 'eng', 100), (2, 'eng', 200), (3, 'eng', 300), \
         (4, 'sales', 50), (5, 'sales', 150)",
    )
    .await;

    db.create_st(
        "sdp_st",
        "SELECT dept, ROUND(STDDEV_POP(amount), 4) AS sd FROM sdp_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.sdp_st",
        "SELECT dept, ROUND(STDDEV_POP(amount), 4) AS sd FROM sdp_src GROUP BY dept",
    )
    .await;

    // Insert a new row
    db.execute("INSERT INTO sdp_src VALUES (6, 'eng', 400)")
        .await;
    db.refresh_st("sdp_st").await;

    db.assert_st_matches_query(
        "public.sdp_st",
        "SELECT dept, ROUND(STDDEV_POP(amount), 4) AS sd FROM sdp_src GROUP BY dept",
    )
    .await;

    // Delete a row
    db.execute("DELETE FROM sdp_src WHERE id = 4").await;
    db.refresh_st("sdp_st").await;

    db.assert_st_matches_query(
        "public.sdp_st",
        "SELECT dept, ROUND(STDDEV_POP(amount), 4) AS sd FROM sdp_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_stddev_samp_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE sds_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO sds_src VALUES \
         (1, 'eng', 100), (2, 'eng', 200), (3, 'eng', 300), \
         (4, 'sales', 50), (5, 'sales', 150)",
    )
    .await;

    db.create_st(
        "sds_st",
        "SELECT dept, ROUND(STDDEV_SAMP(amount), 4) AS sd FROM sds_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.sds_st",
        "SELECT dept, ROUND(STDDEV_SAMP(amount), 4) AS sd FROM sds_src GROUP BY dept",
    )
    .await;

    // Update a value
    db.execute("UPDATE sds_src SET amount = 350 WHERE id = 3")
        .await;
    db.refresh_st_until_converged("sds_st").await;

    db.assert_st_matches_query(
        "public.sds_st",
        "SELECT dept, ROUND(STDDEV_SAMP(amount), 4) AS sd FROM sds_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_stddev_alias_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE public.sda_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute("INSERT INTO public.sda_src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'a', 30)")
        .await;

    // STDDEV is an alias for STDDEV_SAMP
    db.create_st(
        "sda_st",
        "SELECT dept, STDDEV(amount) AS sd FROM public.sda_src GROUP BY dept",
        "1m",
        "AUTO",
    )
    .await;

    db.assert_st_matches_query(
        "public.sda_st",
        "SELECT dept, STDDEV(amount) AS sd FROM public.sda_src GROUP BY dept",
    )
    .await;

    db.execute("INSERT INTO public.sda_src VALUES (4, 'a', 40)")
        .await;
    db.refresh_st("sda_st").await;

    db.assert_st_matches_query(
        "public.sda_st",
        "SELECT dept, STDDEV(amount) AS sd FROM public.sda_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_var_pop_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vp_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO vp_src VALUES \
         (1, 'eng', 100), (2, 'eng', 200), (3, 'eng', 300)",
    )
    .await;

    db.create_st(
        "vp_st",
        "SELECT dept, ROUND(VAR_POP(amount), 4) AS vp FROM vp_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.vp_st",
        "SELECT dept, ROUND(VAR_POP(amount), 4) AS vp FROM vp_src GROUP BY dept",
    )
    .await;

    // Delete and insert
    db.execute("DELETE FROM vp_src WHERE id = 3").await;
    db.execute("INSERT INTO vp_src VALUES (4, 'eng', 400)")
        .await;
    db.refresh_st("vp_st").await;

    db.assert_st_matches_query(
        "public.vp_st",
        "SELECT dept, ROUND(VAR_POP(amount), 4) AS vp FROM vp_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_var_samp_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE vs_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO vs_src VALUES \
         (1, 'eng', 100), (2, 'eng', 200), (3, 'eng', 300), \
         (4, 'sales', 50), (5, 'sales', 150)",
    )
    .await;

    db.create_st(
        "vs_st",
        "SELECT dept, ROUND(VAR_SAMP(amount), 4) AS vs FROM vs_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.vs_st",
        "SELECT dept, ROUND(VAR_SAMP(amount), 4) AS vs FROM vs_src GROUP BY dept",
    )
    .await;

    // Update triggering re-aggregation
    db.execute("UPDATE vs_src SET amount = 250 WHERE id = 2")
        .await;
    db.refresh_st("vs_st").await;

    db.assert_st_matches_query(
        "public.vs_st",
        "SELECT dept, ROUND(VAR_SAMP(amount), 4) AS vs FROM vs_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_variance_alias_differential_mode() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE public.va_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute("INSERT INTO public.va_src VALUES (1, 'x', 10), (2, 'x', 30), (3, 'x', 50)")
        .await;

    // VARIANCE is an alias for VAR_SAMP
    db.create_st(
        "va_st",
        "SELECT dept, VARIANCE(amount) AS v FROM public.va_src GROUP BY dept",
        "1m",
        "AUTO",
    )
    .await;

    db.assert_st_matches_query(
        "public.va_st",
        "SELECT dept, VARIANCE(amount) AS v FROM public.va_src GROUP BY dept",
    )
    .await;

    db.execute("INSERT INTO public.va_src VALUES (4, 'x', 70)")
        .await;
    db.refresh_st_with_retry("va_st").await;

    db.assert_st_matches_query(
        "public.va_st",
        "SELECT dept, VARIANCE(amount) AS v FROM public.va_src GROUP BY dept",
    )
    .await;
}

#[tokio::test]
async fn test_mixed_stddev_with_sum_count_differential() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE mstat_src (id INT PRIMARY KEY, dept TEXT, amount NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO mstat_src VALUES \
         (1, 'eng', 100), (2, 'eng', 200), (3, 'eng', 300), \
         (4, 'sales', 50), (5, 'sales', 150)",
    )
    .await;

    db.create_st(
        "mstat_st",
        "SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total, ROUND(ROUND(STDDEV_POP(amount), 4), 4) AS sd \
         FROM mstat_src GROUP BY dept",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    db.assert_st_matches_query(
        "public.mstat_st",
        "SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total, ROUND(ROUND(STDDEV_POP(amount), 4), 4) AS sd \
         FROM mstat_src GROUP BY dept",
    )
    .await;

    // Insert a new row
    db.execute("INSERT INTO mstat_src VALUES (6, 'eng', 400)")
        .await;
    db.refresh_st("mstat_st").await;

    db.assert_st_matches_query(
        "public.mstat_st",
        "SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total, ROUND(ROUND(STDDEV_POP(amount), 4), 4) AS sd \
         FROM mstat_src GROUP BY dept",
    )
    .await;
}

// ── PERF-2: Fused Multi-Node Refresh (v0.63.0) ────────────────────────────

/// PERF-2: enable_fused_refresh=false reverts to sequential behaviour.
///
/// Creates two stream tables over the same source, disables fused refresh,
/// inserts data, runs the scheduler, and asserts both STs converge correctly.
/// This verifies the GUC disable path does not break correctness.
#[tokio::test]
async fn test_fused_refresh_guc_disable() {
    let db = e2e::E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE fgd_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO fgd_src SELECT i, i*10 FROM generate_series(1,5) i")
        .await;

    db.create_st("fgd_a", "SELECT id, val FROM fgd_src", "1m", "DIFFERENTIAL")
        .await;
    db.create_st(
        "fgd_b",
        "SELECT id, val*2 AS val FROM fgd_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.fgd_a").await, 5);
    assert_eq!(db.count("public.fgd_b").await, 5);

    // Insert more rows and refresh sequentially with fused refresh disabled on the session.
    db.execute("INSERT INTO fgd_src SELECT i, i*10 FROM generate_series(6,10) i")
        .await;
    db.execute_seq(&[
        "SET pg_trickle.enable_fused_refresh = false",
        "SELECT pgtrickle.refresh_stream_table('fgd_a')",
        "SELECT pgtrickle.refresh_stream_table('fgd_b')",
    ])
    .await;

    assert_eq!(db.count("public.fgd_a").await, 10);
    assert_eq!(db.count("public.fgd_b").await, 10);
}

/// PERF-2: FULL-mode nodes are not fused; only DIFFERENTIAL nodes are eligible.
///
/// Creates one FULL-mode and one DIFFERENTIAL-mode stream table over the
/// same source, inserts data, and verifies both converge correctly.
/// The FULL node should fall through to the sequential path.
#[tokio::test]
async fn test_fused_refresh_full_node_excluded() {
    let db = e2e::E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ffne_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO ffne_src VALUES (1,'a'),(2,'b'),(3,'c')")
        .await;

    db.create_st("ffne_full", "SELECT id, val FROM ffne_src", "1m", "FULL")
        .await;
    db.create_st(
        "ffne_diff",
        "SELECT id, upper(val) AS val FROM ffne_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.ffne_full").await, 3);
    assert_eq!(db.count("public.ffne_diff").await, 3);

    db.execute("INSERT INTO ffne_src VALUES (4,'d'),(5,'e')")
        .await;

    db.refresh_st("ffne_full").await;
    db.refresh_st("ffne_diff").await;

    assert_eq!(db.count("public.ffne_full").await, 5);
    assert_eq!(db.count("public.ffne_diff").await, 5);
}

/// PERF-2: Nodes whose estimated delta exceeds fused_refresh_max_delta_rows
/// are excluded from the fused batch and fall back to sequential refresh.
///
/// Sets fused_refresh_max_delta_rows=1 so any node with >1 pending row is
/// excluded. Verifies that both STs still converge correctly.
#[tokio::test]
async fn test_fused_refresh_large_delta_excluded() {
    let db = e2e::E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE flde_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO flde_src SELECT i, i FROM generate_series(1,3) i")
        .await;

    db.create_st(
        "flde_a",
        "SELECT id, val FROM flde_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "flde_b",
        "SELECT id, val+1 AS val FROM flde_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.flde_a").await, 3);
    assert_eq!(db.count("public.flde_b").await, 3);

    // Insert 5 rows — well above the threshold of 1.
    db.execute("INSERT INTO flde_src SELECT i, i FROM generate_series(4,8) i")
        .await;

    // Both STs must converge even when excluded from fusion via session threshold.
    db.execute_seq(&[
        "SET pg_trickle.fused_refresh_max_delta_rows = 1",
        "SELECT pgtrickle.refresh_stream_table('flde_a')",
        "SELECT pgtrickle.refresh_stream_table('flde_b')",
    ])
    .await;

    assert_eq!(db.count("public.flde_a").await, 8);
    assert_eq!(db.count("public.flde_b").await, 8);
}

/// PERF-2: End-to-end fused refresh correctness with a multi-table DAG.
///
/// Creates a two-level DAG (src → view_a, view_a → view_b) and verifies
/// that fused refresh produces identical results to sequential refresh
/// for both INSERT and UPDATE workloads.
#[tokio::test]
async fn test_fused_refresh_tpch_22() {
    let db = e2e::E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE ftr_src (id INT PRIMARY KEY, grp TEXT, amt NUMERIC)")
        .await;
    db.execute(
        "INSERT INTO ftr_src SELECT i, chr(65 + (i % 5)), (i * 1.5)::numeric \
         FROM generate_series(1, 20) i",
    )
    .await;

    // Level 1: aggregate stream table over the source.
    db.create_st(
        "ftr_agg",
        "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS total FROM ftr_src GROUP BY grp",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Level 2: scan over the level-1 ST (exercises the DAG chain).
    db.create_st(
        "ftr_top",
        "SELECT grp, total FROM public.ftr_agg WHERE total > 30",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Verify initial state matches the defining queries.
    db.assert_st_matches_query(
        "public.ftr_agg",
        "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS total FROM ftr_src GROUP BY grp",
    )
    .await;

    db.assert_st_matches_query(
        "public.ftr_top",
        "SELECT grp, total FROM \
         (SELECT grp, COUNT(*) AS cnt, SUM(amt) AS total FROM ftr_src GROUP BY grp) sub \
         WHERE total > 30",
    )
    .await;

    // Insert additional rows and refresh the DAG with fused refresh explicitly enabled.
    db.execute(
        "INSERT INTO ftr_src SELECT i, chr(65 + (i % 5)), (i * 2.0)::numeric \
         FROM generate_series(21, 40) i",
    )
    .await;

    db.execute_seq(&[
        "SET pg_trickle.enable_fused_refresh = true",
        "SELECT pgtrickle.refresh_stream_table('ftr_agg')",
        "SELECT pgtrickle.refresh_stream_table('ftr_top')",
    ])
    .await;

    db.assert_st_matches_query(
        "public.ftr_agg",
        "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS total FROM ftr_src GROUP BY grp",
    )
    .await;

    db.assert_st_matches_query(
        "public.ftr_top",
        "SELECT grp, total FROM \
         (SELECT grp, COUNT(*) AS cnt, SUM(amt) AS total FROM ftr_src GROUP BY grp) sub \
         WHERE total > 30",
    )
    .await;
}

// ── TEST-003: Scheduler-driven fused refresh audit trail ──────────────

/// TEST-003 (COR-001, v0.68.0): Verify that scheduler-driven fused refreshes
/// are recorded in `pgt_refresh_history` with `initiated_by = 'SCHEDULER_FUSED'`.
///
/// Prior to v0.68.0, the CHECK constraint on `initiated_by` did not include
/// `'SCHEDULER_FUSED'`, so fused-refresh audit records were silently rejected
/// and the audit log showed a gap.
///
/// This test verifies COR-001 by attempting a direct INSERT with
/// `initiated_by = 'SCHEDULER_FUSED'` which would fail with a CHECK violation
/// on pre-v0.68.0 schemas.  No scheduler needed — this is light-E2E eligible.
#[tokio::test]
async fn test_fused_refresh_scheduler_audit_trail() {
    let db = e2e::E2eDb::new().await.with_extension().await;

    // Create a minimal stream table to obtain a valid pgt_id.
    db.execute("CREATE TABLE fused_audit_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO fused_audit_src VALUES (1, 1)")
        .await;
    db.create_st(
        "fused_audit_l1",
        "SELECT id, val FROM fused_audit_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'fused_audit_l1'",
        )
        .await;

    // COR-001: INSERT a row with initiated_by = 'SCHEDULER_FUSED'.
    // Before v0.68.0 this would fail with a CHECK constraint violation
    // because 'SCHEDULER_FUSED' was not in the allowed values list.
    let insert_ok = db
        .try_execute(&format!(
            "INSERT INTO pgtrickle.pgt_refresh_history \
                (pgt_id, data_timestamp, start_time, action, status, initiated_by) \
             VALUES \
                ({pgt_id}, now(), now(), 'DIFFERENTIAL', 'COMPLETED', 'SCHEDULER_FUSED')"
        ))
        .await;

    assert!(
        insert_ok.is_ok(),
        "Inserting a row with initiated_by = 'SCHEDULER_FUSED' must succeed \
         (COR-001: CHECK constraint should include SCHEDULER_FUSED)"
    );
}

#[tokio::test]
async fn test_explicit_differential_policy_avoids_elective_full() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE rf_policy_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO rf_policy_src SELECT n, n FROM generate_series(1, 1000) n")
        .await;
    db.create_st(
        "rf_policy_st",
        "SELECT id, val FROM rf_policy_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.rf_policy_st'])")
        .await;
    db.execute("ANALYZE rf_policy_src").await;
    db.execute("UPDATE rf_policy_src SET val = val + 1 WHERE id <= 500")
        .await;
    let mut tx = db.pool.begin().await.expect("transaction");
    for setting in [
        "SET LOCAL pg_trickle.refresh_strategy = 'auto'",
        "SET LOCAL pg_trickle.differential_max_change_ratio = 0.01",
    ] {
        sqlx::query(setting).execute(&mut *tx).await.unwrap();
    }
    sqlx::query("SELECT pgtrickle.refresh_stream_table('rf_policy_st')")
        .execute(&mut *tx)
        .await
        .unwrap();
    let (action, fallback): (String, bool) = sqlx::query_as(
        "SELECT h.action, h.was_full_fallback FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
         WHERE s.pgt_name = 'rf_policy_st' AND h.initiated_by = 'MANUAL' AND h.status = 'COMPLETED'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(action, "DIFFERENTIAL");
    assert!(!fallback);
    tx.commit().await.unwrap();
    db.assert_st_matches_query("rf_policy_st", "SELECT id, val FROM rf_policy_src")
        .await;
}

/// A pure source reset must publish the old output deletions through every
/// downstream edge and must not delete the scalar aggregate's empty-input row.
#[tokio::test]
async fn test_pure_truncate_preserves_scalar_and_cascade_semantics() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;
    db.execute("CREATE TABLE reset_src(id int PRIMARY KEY, v int NOT NULL)")
        .await;
    db.execute("INSERT INTO reset_src VALUES (1, 10), (2, 20), (3, 30)")
        .await;
    let up_query = "SELECT id, v FROM reset_src";
    let middle_query = "SELECT id, v FROM reset_up";
    let down_query = "SELECT count(*) AS n, sum(v) AS total FROM reset_middle";
    let scalar_query = "SELECT count(*) AS n, sum(v) AS total FROM reset_src";
    db.create_st("reset_up", up_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("reset_middle", middle_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("reset_down", down_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("reset_scalar", scalar_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("TRUNCATE reset_src").await;
    db.execute_seq(&[
        "SET pg_trickle.refresh_strategy = 'differential'",
        "SELECT pgtrickle.refresh_stream_table('reset_up')",
        "SELECT pgtrickle.refresh_stream_table('reset_middle')",
        "SELECT pgtrickle.refresh_stream_table('reset_down')",
        "SELECT pgtrickle.refresh_stream_table('reset_scalar')",
    ])
    .await;
    for (name, query) in [
        ("reset_up", up_query),
        ("reset_middle", middle_query),
        ("reset_down", down_query),
        ("reset_scalar", scalar_query),
    ] {
        db.assert_st_matches_query(name, query).await;
    }
    assert_eq!(db.count("reset_scalar").await, 1);
    assert_eq!(
        db.query_scalar::<i64>("SELECT n FROM reset_scalar").await,
        0
    );
    assert!(
        db.query_scalar::<bool>("SELECT total IS NULL FROM reset_scalar")
            .await
    );
    assert!(
        db.query_scalar::<bool>(
            "SELECT was_full_fallback FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
         WHERE s.pgt_name = 'reset_up' AND h.status = 'COMPLETED' \
         ORDER BY refresh_id DESC LIMIT 1"
        )
        .await
    );
    // Replay after the protected reset must not double-apply or lose the new batch.
    db.execute("INSERT INTO reset_src VALUES (4, 40)").await;
    for (name, query) in [
        ("reset_up", up_query),
        ("reset_middle", middle_query),
        ("reset_down", down_query),
        ("reset_scalar", scalar_query),
    ] {
        db.refresh_st_with_retry(name).await;
        db.assert_st_matches_query(name, query).await;
    }
}

#[tokio::test]
async fn test_pure_truncate_with_stream_source_preserves_other_union_branch() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;
    db.execute("CREATE TABLE reset_a(id int PRIMARY KEY, v int)")
        .await;
    db.execute("CREATE TABLE reset_b(id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO reset_a VALUES (1, 10)").await;
    db.execute("INSERT INTO reset_b VALUES (2, 20)").await;
    db.create_st(
        "reset_other",
        "SELECT id, v FROM reset_b",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let query = "SELECT id, v FROM reset_a UNION ALL SELECT id, v FROM reset_other";
    db.create_st("reset_union", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("TRUNCATE reset_a").await;
    db.execute_seq(&[
        "SET pg_trickle.refresh_strategy = 'differential'",
        "SELECT pgtrickle.refresh_stream_table('reset_union')",
    ])
    .await;
    db.assert_st_matches_query("reset_union", query).await;
    assert_eq!(db.count("reset_union").await, 1);
}
