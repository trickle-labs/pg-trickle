//! v0.104 Graph V1 and Delta V1 public-contract conformance.

mod e2e;
#[allow(dead_code)]
#[path = "conformance/reference_clients.rs"]
mod reference_clients;

use e2e::E2eDb;
use pg_trickle::version::FrontierSourceKey;
use sqlx::Row;

const CREATE_STREAM_ARGS: &str = "text, text, text, text, boolean, text, text, text, boolean, boolean, \
     text, integer, double precision, text, boolean, text, integer, text, text";

async fn disable_scheduler(db: &E2eDb) {
    db.execute(
        "DO $$ BEGIN \
           EXECUTE format('ALTER DATABASE %I SET pg_trickle.enabled = off', current_database()); \
         END $$",
    )
    .await;
    db.execute(
        "SELECT pg_terminate_backend(pid) \
         FROM pg_stat_activity \
         WHERE datname = current_database() \
           AND backend_type = 'pg_trickle scheduler' \
           AND pid <> pg_backend_pid()",
    )
    .await;
}

#[tokio::test]
async fn test_refresh_source_commit_timestamp_tracks_base_and_stream_dependencies() {
    let db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;
    sqlx::raw_sql("CREATE TABLE commit_a(id int PRIMARY KEY);
        CREATE TABLE commit_b(id int PRIMARY KEY);
        SELECT pgtrickle.create_stream_table(name => 'commit_leaf', query => 'SELECT id FROM commit_b', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => true);
        SELECT pgtrickle.create_stream_table(name => 'commit_root', query => 'SELECT id FROM commit_a UNION ALL SELECT id FROM commit_leaf', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => true);
        SELECT pgtrickle.create_stream_table(name => 'commit_slow', query => 'SELECT id FROM commit_leaf', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => true);
        SELECT pgtrickle.create_stream_table(name => 'commit_tail', query => 'SELECT id FROM commit_root', schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => true);
        INSERT INTO commit_a VALUES (1);
        INSERT INTO commit_b VALUES (2)")
        .execute(&db.pool).await.expect("create mixed source dependencies");
    let base_buffer: String = db.query_scalar("SELECT buffer_key::text FROM pgtrickle.pgt_change_buffers WHERE source_kind = 'BASE' AND source_id = 'commit_a'::regclass::oid::bigint").await;
    let upstream_buffer: String = db.query_scalar("SELECT buffer_key::text FROM pgtrickle.pgt_change_buffers WHERE source_kind = 'BASE' AND source_id = 'commit_b'::regclass::oid::bigint").await;
    db.execute(&format!(
        "UPDATE pgtrickle_changes.\"{base_buffer}\" SET source_commit_at = '2020-01-01 00:00:00+00'"
    ))
    .await;
    db.execute(&format!("UPDATE pgtrickle_changes.\"{upstream_buffer}\" SET source_commit_at = '2019-01-01 00:00:00+00'" )).await;
    db.execute("SELECT pgtrickle.refresh_stream_table('commit_leaf')")
        .await;
    for (mutation, oldest) in [
        ("", "2019-01-01 00:00:00+00"),
        ("INSERT INTO commit_a VALUES (3)", "2018-01-01 00:00:00+00"),
    ] {
        if !mutation.is_empty() {
            db.execute(mutation).await;
            db.execute(&format!(
                "UPDATE pgtrickle_changes.\"{base_buffer}\" SET source_commit_at = '{oldest}'"
            ))
            .await;
        }
        db.execute("SELECT pgtrickle.refresh_stream_table('commit_root')")
            .await;
        let actual: Option<String> = sqlx::query_scalar("SELECT source_commit_at::text FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'commit_root' AND h.status = 'COMPLETED' ORDER BY refresh_id DESC LIMIT 1")
            .fetch_one(&db.pool).await.expect("read oldest admitted source commit");
        assert!(
            actual.as_deref() == Some(oldest),
            "oldest source commit must include both dependency kinds; expected {oldest}, got {actual:?}"
        );
        db.assert_st_matches_query(
            "commit_root",
            "SELECT id FROM commit_a UNION ALL SELECT id FROM commit_leaf",
        )
        .await;
    }

    let leaf_buffer: String = db.query_scalar("SELECT buffer_key::text FROM pgtrickle.pgt_change_buffers WHERE source_kind = 'STREAM_TABLE' AND source_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'commit_leaf')").await;
    let root_buffer: String = db.query_scalar("SELECT buffer_key::text FROM pgtrickle.pgt_change_buffers WHERE source_kind = 'STREAM_TABLE' AND source_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'commit_root')").await;
    let leaf_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'commit_leaf'",
        )
        .await;
    let root_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'commit_root'",
        )
        .await;
    let base_oid: i64 = db
        .query_scalar("SELECT 'commit_a'::regclass::oid::bigint")
        .await;
    let slow_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'commit_slow'",
        )
        .await;
    let leaf_frontier_key = FrontierSourceKey::StreamTable(leaf_id);
    let base_frontier_key = FrontierSourceKey::BaseRelation(
        u32::try_from(base_oid).expect("PostgreSQL relation OID fits u32"),
    );
    let (sql_base_lsn, sql_stream_lsn): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT frontier->'sources'->($2::text)->>'lsn', \
                frontier->'sources'->($3::text)->>'lsn' \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(root_id)
    .bind(base_frontier_key.encoded())
    .bind(leaf_frontier_key.encoded())
    .fetch_one(&db.pool)
    .await
    .expect("lookup mixed-source frontier with Rust-encoded keys");
    assert!(
        sql_base_lsn.is_some(),
        "SQL must resolve the decimal base OID key"
    );
    assert!(
        sql_stream_lsn.is_some(),
        "SQL must resolve the pgt_-prefixed stream-table key"
    );
    let mut measured_blocks = Vec::new();
    for (start, end, fresh_id) in [(10, 10009, 10010), (10011, 60010, 60011)] {
        db.execute(&format!(
            "INSERT INTO commit_b SELECT generate_series({start}, {end})"
        ))
        .await;
        db.execute(&format!("UPDATE pgtrickle_changes.\"{upstream_buffer}\" SET source_commit_at = '2021-01-01 00:00:00+00'")).await;
        db.execute("SELECT pgtrickle.refresh_stream_table('commit_leaf')")
            .await;
        db.execute("SELECT pgtrickle.refresh_stream_table('commit_root')")
            .await;
        db.execute(&format!("INSERT INTO commit_b VALUES ({fresh_id})"))
            .await;
        db.execute(&format!("UPDATE pgtrickle_changes.\"{upstream_buffer}\" SET source_commit_at = '2022-01-01 00:00:00+00'")).await;
        db.execute("SELECT pgtrickle.refresh_stream_table('commit_leaf')")
            .await;
        db.execute(&format!("ANALYZE pgtrickle_changes.\"{leaf_buffer}\""))
            .await;
        let upper_lsn: String = db
            .query_scalar("SELECT pg_current_wal_insert_lsn()::text")
            .await;

        let (slow_lsn, root_lsn, retained_for_slow): (String, String, i64) = sqlx::query_as::<
            _,
            (String, String, i64),
        >(sqlx::AssertSqlSafe(format!(
                "SELECT COALESCE(s.frontier->'sources'->($3::text)->>'lsn', '0/0'), \
                        COALESCE(r.frontier->'sources'->($3::text)->>'lsn', '0/0'), \
                        (SELECT count(*)::bigint FROM pgtrickle_changes.\"{leaf_buffer}\" c \
                          WHERE c.lsn > COALESCE(s.frontier->'sources'->($3::text)->>'lsn', '0/0')::pg_lsn \
                            AND c.lsn <= COALESCE(r.frontier->'sources'->($3::text)->>'lsn', '0/0')::pg_lsn) \
                   FROM pgtrickle.pgt_stream_tables s \
                   CROSS JOIN pgtrickle.pgt_stream_tables r \
                  WHERE s.pgt_id = $1 AND r.pgt_id = $2"
            )))
        .bind(slow_id)
        .bind(root_id)
        .bind(leaf_frontier_key.encoded())
        .fetch_one(&db.pool)
        .await
        .expect("read slow and caught-up consumer frontiers");
        let frontier_ordered: bool = sqlx::query_scalar("SELECT $1::pg_lsn < $2::pg_lsn")
            .bind(&slow_lsn)
            .bind(&root_lsn)
            .fetch_one(&db.pool)
            .await
            .expect("compare sibling frontiers");
        assert!(
            frontier_ordered,
            "slow sibling must retain an older frontier"
        );
        assert!(
            retained_for_slow > 0,
            "the CDC prefix consumed by commit_root must still be present for commit_slow"
        );

        // Explain the exact production grouped commit-timestamp SQL builder for commit_root.
        let explain_sql = pg_trickle::build_source_commit_at_sql(
            &[(
                format!("pgtrickle_changes.\"{leaf_buffer}\""),
                leaf_frontier_key,
            )],
            root_id,
            Some(&upper_lsn),
        )
        .expect("build_source_commit_at_sql must return query");
        let explain: serde_json::Value = db
            .query_scalar(&format!(
                "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {explain_sql}"
            ))
            .await;
        let plan = &explain[0]["Plan"];
        let rendered = plan.to_string();
        assert!(
            rendered.contains("Index Cond"),
            "timestamp window must use the LSN index: {rendered}"
        );
        fn scan_node<'a>(
            node: &'a serde_json::Value,
            relation: &str,
        ) -> Option<&'a serde_json::Value> {
            if node["Relation Name"].as_str() == Some(relation) {
                return Some(node);
            }
            node["Plans"]
                .as_array()?
                .iter()
                .find_map(|child| scan_node(child, relation))
        }
        let scan = scan_node(plan, &leaf_buffer).expect("EXPLAIN leaf-buffer scan");
        assert_eq!(
            scan["Actual Rows"].as_f64(),
            Some(1.0),
            "only the new row enters the aggregate: {rendered}"
        );
        let index_cond = scan["Index Cond"].as_str().unwrap_or_default();
        assert!(
            index_cond.contains("lsn >") && index_cond.contains("lsn <="),
            "the leaf-buffer index condition must bound both sides of the refresh window: {rendered}"
        );
        assert!(
            index_cond.contains("InitPlan")
                && rendered.contains(&format!("pgt_id = {root_id}"))
                && index_cond.contains(&upper_lsn),
            "EXPLAIN must resolve this consumer's lower frontier and the tick upper bound: {rendered}"
        );
        let blocks = plan["Shared Hit Blocks"].as_i64().unwrap()
            + plan["Shared Read Blocks"].as_i64().unwrap();
        println!(
            "retained prefix through {end}: {retained_for_slow} CDC rows remain needed by commit_slow; one admitted row, {blocks} shared blocks visited"
        );
        measured_blocks.push(blocks);
        assert!(
            blocks < 64,
            "timestamp scan read {blocks} blocks: {rendered}"
        );

        db.execute("SELECT pgtrickle.refresh_stream_table('commit_root')")
            .await;
        let actual: Option<String> = db.query_scalar("SELECT h.source_commit_at::text FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'commit_root' AND h.status = 'COMPLETED' ORDER BY refresh_id DESC LIMIT 1").await;
        assert_eq!(actual.as_deref(), Some("2022-01-01 00:00:00+00"));
        let propagated: Option<String> = db.query_scalar(&format!("SELECT source_commit_at::text FROM pgtrickle_changes.\"{root_buffer}\" WHERE action = 'I' AND id = {fresh_id} ORDER BY change_id DESC LIMIT 1")).await;
        assert_eq!(propagated, actual);
        let (action, rows_inserted, was_full_fallback): (String, i64, bool) = sqlx::query_as(
            "SELECT h.action::text, h.rows_inserted, h.was_full_fallback \
               FROM pgtrickle.pgt_refresh_history h \
               JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
              WHERE s.pgt_name = 'commit_root' AND h.status = 'COMPLETED' \
              ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await
        .expect("read one-row refresh evidence");
        assert_eq!(action, "DIFFERENTIAL");
        assert_eq!(rows_inserted, 1);
        assert!(
            !was_full_fallback,
            "one-row refresh must not fall back to FULL"
        );
    }
    assert!(
        measured_blocks[1] <= measured_blocks[0] + 16,
        "one-row window grew with retained prefix: {measured_blocks:?}"
    );
    db.execute("SELECT pgtrickle.refresh_stream_table('commit_root')")
        .await;
    let (action, empty_timestamp): (String, Option<String>) = sqlx::query_as("SELECT h.action::text, h.source_commit_at::text FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'commit_root' AND h.status = 'COMPLETED' ORDER BY refresh_id DESC LIMIT 1").fetch_one(&db.pool).await.unwrap();
    assert_eq!(action, "NO_DATA");
    assert_eq!(empty_timestamp, None);

    // Exercise both repeated-XID deduplication (5,000 rows in one transaction) and
    // a high-cardinality distinct-XID window (200 separate transactions) with the
    // production query builder.
    let track_ts: String = db.query_scalar("SHOW track_commit_timestamp").await;
    db.execute("INSERT INTO commit_b SELECT generate_series(70001, 75000)")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('commit_leaf')")
        .await;
    for id in 80001..=80200 {
        db.execute(&format!("INSERT INTO commit_a VALUES ({id})"))
            .await;
    }
    if track_ts != "on" {
        let leaf_timestamp_sql = format!(
            "UPDATE pgtrickle_changes.\"{leaf_buffer}\" SET source_commit_at = $1::timestamptz \
             WHERE source_commit_at IS NULL AND lsn > COALESCE((SELECT \
                 (frontier->'sources'->$2::text->>'lsn')::pg_lsn \
                 FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $3), '0/0'::pg_lsn)"
        );
        sqlx::query(sqlx::AssertSqlSafe(leaf_timestamp_sql))
            .bind("2023-01-01 00:00:00+00")
            .bind(leaf_frontier_key.encoded())
            .bind(root_id)
            .execute(&db.pool)
            .await
            .expect("backfill stream CDC timestamps when commit tracking is off");
        let base_timestamp_sql = format!(
            "UPDATE pgtrickle_changes.\"{base_buffer}\" SET source_commit_at = $1::timestamptz \
             WHERE source_commit_at IS NULL AND lsn > COALESCE((SELECT \
                 (frontier->'sources'->$2::text->>'lsn')::pg_lsn \
                 FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $3), '0/0'::pg_lsn)"
        );
        sqlx::query(sqlx::AssertSqlSafe(base_timestamp_sql))
            .bind("2023-02-01 00:00:00+00")
            .bind(base_frontier_key.encoded())
            .bind(root_id)
            .execute(&db.pool)
            .await
            .expect("backfill base CDC timestamps when commit tracking is off");
    }
    db.execute(&format!("ANALYZE pgtrickle_changes.\"{leaf_buffer}\""))
        .await;
    db.execute(&format!("ANALYZE pgtrickle_changes.\"{base_buffer}\""))
        .await;
    let multi_upper_lsn: String = db
        .query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .await;
    let multi_sql = pg_trickle::build_source_commit_at_sql(
        &[
            (
                format!("pgtrickle_changes.\"{base_buffer}\""),
                base_frontier_key,
            ),
            (
                format!("pgtrickle_changes.\"{leaf_buffer}\""),
                leaf_frontier_key,
            ),
        ],
        root_id,
        Some(&multi_upper_lsn),
    )
    .expect("build_source_commit_at_sql multi-source query");
    let multi_explain: serde_json::Value = db
        .query_scalar(&format!(
            "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {multi_sql}"
        ))
        .await;
    let multi_plan = &multi_explain[0]["Plan"];
    let multi_rendered = multi_plan.to_string();
    assert!(
        multi_rendered.contains("Index Cond"),
        "repeated/high-cardinality window must still use LSN index: {multi_rendered}"
    );
    fn scan_rows_rel(node: &serde_json::Value, relation: &str) -> Option<f64> {
        if node["Relation Name"].as_str() == Some(relation) {
            return node["Actual Rows"].as_f64();
        }
        node["Plans"]
            .as_array()?
            .iter()
            .find_map(|child| scan_rows_rel(child, relation))
    }
    assert_eq!(
        scan_rows_rel(multi_plan, &leaf_buffer),
        Some(5000.0),
        "repeated-XID window should scan only the 5,000 pending stream rows: {multi_rendered}"
    );
    assert_eq!(
        scan_rows_rel(multi_plan, &base_buffer),
        Some(200.0),
        "high-cardinality XID window should scan only the 200 distinct-XID base rows: {multi_rendered}"
    );
    let expected_multi_ts: Option<String> = db
        .query_scalar(&format!("SELECT ({multi_sql})::text"))
        .await;
    assert!(
        expected_multi_ts.is_some(),
        "grouped commit-timestamp SQL must resolve non-null timestamp"
    );
    db.execute("SELECT pgtrickle.refresh_stream_table('commit_root')")
        .await;
    let actual_multi_ts: Option<String> = db.query_scalar("SELECT h.source_commit_at::text FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'commit_root' AND h.status = 'COMPLETED' ORDER BY refresh_id DESC LIMIT 1").await;
    assert_eq!(actual_multi_ts, expected_multi_ts);
    db.execute("SELECT pgtrickle.refresh_stream_table('commit_slow')")
        .await;
    let (slow_action, slow_fallback): (String, bool) = sqlx::query_as(
        "SELECT h.action::text, h.was_full_fallback \
           FROM pgtrickle.pgt_refresh_history h \
           JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
          WHERE s.pgt_name = 'commit_slow' AND h.status = 'COMPLETED' \
          ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read slow-sibling refresh evidence");
    assert_eq!(slow_action, "DIFFERENTIAL");
    assert!(!slow_fallback, "slow sibling must not fall back to FULL");
    db.assert_st_matches_query(
        "commit_root",
        "SELECT id FROM commit_a UNION ALL SELECT id FROM commit_leaf",
    )
    .await;
    db.assert_st_matches_query("commit_slow", "SELECT id FROM commit_b")
        .await;
}

#[tokio::test]
async fn test_graph_endpoint_locks_registered_buffers_partitions_and_upstream_storage() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql("CREATE TABLE graph_events(id int PRIMARY KEY) PARTITION BY RANGE (id);
        CREATE TABLE graph_events_leaf PARTITION OF graph_events DEFAULT;
        INSERT INTO graph_events VALUES (1);
        SELECT pgtrickle.create_stream_table(name => 'graph_events_up',
            query => 'SELECT id FROM graph_events', schedule => '1h', refresh_mode => 'DIFFERENTIAL',
            initialize => false, orchestration_mode => 'EXTERNAL');
        SELECT pgtrickle.create_stream_table(name => 'graph_events_down',
            query => 'SELECT id FROM graph_events_up', schedule => '1h', refresh_mode => 'DIFFERENTIAL',
            initialize => false, orchestration_mode => 'EXTERNAL')")
        .execute(&db.pool).await.expect("create external graph");
    let root = "public.graph_events_down";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    db.execute("INSERT INTO graph_events VALUES (2)").await;
    let mut tx = db.pool.begin().await.unwrap();
    reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
    let (expected, protected): (i64, i64) = sqlx::query_as(
        "WITH expected(oid) AS (
            VALUES ('graph_events'::regclass), ('graph_events_leaf'::regclass), ('graph_events_up'::regclass)
            UNION ALL SELECT to_regclass(format('pgtrickle_changes.%I', buffer_key))
            FROM pgtrickle.pgt_change_buffers
            WHERE (source_kind = 'BASE' AND source_id = 'graph_events'::regclass::oid::bigint)
               OR (source_kind = 'STREAM_TABLE' AND source_id = (
                   SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'graph_events_up')))
         SELECT count(*), count(*) FILTER (WHERE EXISTS (
             SELECT FROM pg_locks WHERE relation = expected.oid AND granted
             AND pid = pg_backend_pid() AND mode = 'ShareLock')) FROM expected")
        .fetch_one(&mut *tx).await.unwrap();
    assert_eq!((expected, protected), (5, 5));
    tx.commit().await.unwrap();
    db.assert_st_matches_query(root, "SELECT id FROM graph_events")
        .await;
}

#[tokio::test]
async fn test_graph_refresh_rechecks_volatility_without_output_schema_ddl() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql("CREATE TABLE admission_source(id int PRIMARY KEY, label varchar(12), amount numeric(9,2));
        INSERT INTO admission_source VALUES (1, 'Before', 12.34);
        CREATE FUNCTION admission_label(varchar) RETURNS text LANGUAGE SQL IMMUTABLE AS 'SELECT lower($1)';
        SELECT pgtrickle.create_stream_table(name => 'admission_st',
            query => 'SELECT id, label, amount, admission_label(label) AS normalized FROM admission_source',
            schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')")
        .execute(&db.pool).await.expect("create typed admission graph");
    let root = "public.admission_st";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    sqlx::raw_sql("CREATE TABLE admission_schema_probes(object_identity text);
        CREATE FUNCTION audit_admission_schema() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO public.admission_schema_probes SELECT object_identity
            FROM pg_event_trigger_ddl_commands()
            WHERE command_tag = 'CREATE VIEW' AND position('__pgt_validate_output_' in object_identity) > 0;
        END $$;
        CREATE EVENT TRIGGER audit_admission_schema ON ddl_command_end EXECUTE FUNCTION audit_admission_schema();
        UPDATE admission_source SET label = 'After'")
        .execute(&db.pool).await.expect("audit refresh-only schema inspection");
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let probes: i64 = db
        .query_scalar("SELECT count(*) FROM admission_schema_probes")
        .await;
    assert_eq!(
        probes, 0,
        "refresh admission does not consume output typmods"
    );
    let types: Vec<String> = sqlx::query_scalar("SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'admission_st'::regclass AND attname IN ('label', 'amount') ORDER BY attname")
        .fetch_all(&db.pool).await.expect("read retained output typmods");
    assert_eq!(types, vec!["numeric(9,2)", "character varying(12)"]);
    let normalized: String = db.query_scalar("SELECT normalized FROM admission_st").await;
    assert_eq!(normalized, "after");
    let frontier: String = db.query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'admission_st'").await;
    // Isolate admission from the separate DDL-triggered reinitialization barrier.
    sqlx::raw_sql(
        "ALTER FUNCTION admission_label(varchar) VOLATILE;
        UPDATE pgtrickle.pgt_stream_tables SET needs_reinit = false WHERE pgt_name = 'admission_st';
        UPDATE admission_source SET label = 'Rejected'",
    )
    .execute(&db.pool)
    .await
    .expect("change resolved function volatility");
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    let error = sqlx::query("SELECT graph_refresh_id FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2::bytea, 'ERROR')")
        .bind(root).bind(&digest).execute(&db.pool).await.expect_err("fresh volatility must still reject refresh");
    assert!(
        error.to_string().to_lowercase().contains("volatile"),
        "{error}"
    );
    let after: String = db.query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'admission_st'").await;
    assert_eq!(after, frontier);
    let normalized: String = db.query_scalar("SELECT normalized FROM admission_st").await;
    assert_eq!(normalized, "after");
}

#[tokio::test]
async fn test_graph_buffer_schema_checks_reject_wrong_type_and_nullable_identity() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE buffer_schema_source (id int PRIMARY KEY);
         INSERT INTO buffer_schema_source VALUES (1);
         SELECT pgtrickle.create_stream_table(
             name => 'buffer_schema_st', query => 'SELECT id FROM buffer_schema_source',
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,
             orchestration_mode => 'EXTERNAL')",
    )
    .execute(&db.pool)
    .await
    .expect("install malformed-buffer regression fixture");
    let root = "public.buffer_schema_st";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    let oid: i64 = db
        .query_scalar("SELECT 'buffer_schema_source'::regclass::oid::bigint")
        .await;
    let buffer = db.change_buffer_table(oid).await;
    for (id, damage, repair) in [
        (
            2,
            "ALTER COLUMN action TYPE text",
            "ALTER COLUMN action TYPE character(1)",
        ),
        (
            3,
            "ALTER COLUMN __pgt_row_id DROP NOT NULL",
            "ALTER COLUMN __pgt_row_id SET NOT NULL",
        ),
    ] {
        db.execute(&format!("INSERT INTO buffer_schema_source VALUES ({id})"))
            .await;
        let frontier: String = db
            .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='buffer_schema_st'")
            .await;
        db.execute(&format!("ALTER TABLE {buffer} {damage}")).await;
        let digest = reference_clients::graph_digest(&db.pool, root).await;
        let error = sqlx::query(
            "SELECT * FROM pgtrickle.refresh_graph_strict(ARRAY[$1::regclass], $2, 'ERROR')",
        )
        .bind(root)
        .bind(&digest)
        .execute(&db.pool)
        .await
        .expect_err("malformed buffer must fail before differential apply");
        assert!(
            error
                .to_string()
                .contains("required control columns are missing"),
            "{error}"
        );
        let after: String = db
            .query_scalar("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='buffer_schema_st'")
            .await;
        assert_eq!(
            after, frontier,
            "invalid buffer must not advance the frontier"
        );
        assert_eq!(db.count("buffer_schema_st").await, id - 1);
        db.execute(&format!("ALTER TABLE {buffer} {repair}")).await;
        let digest = reference_clients::graph_digest(&db.pool, root).await;
        reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
        db.assert_st_matches_query("buffer_schema_st", "SELECT id FROM buffer_schema_source")
            .await;
    }
}

/// A graph pass must preserve the no-drift fast path AND still repair past
/// phantom residue when there are no new source-table CDC records.
#[tokio::test]
async fn test_graph_no_data_reconciliation_repairs_stale_missing_and_surplus_rows() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE recon_source (id int PRIMARY KEY, value text NOT NULL);
         CREATE TABLE recon_partner (id int PRIMARY KEY);
         INSERT INTO recon_source VALUES (1, 'expected'), (2, 'second');
         INSERT INTO recon_partner VALUES (1), (2);
         SELECT pgtrickle.create_stream_table(
             name => 'recon_graph_st',
             query => 'SELECT s.id, s.value FROM recon_source s
                       JOIN recon_partner p ON s.id = p.id',
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,
             orchestration_mode => 'EXTERNAL')",
    )
    .execute(&db.pool)
    .await
    .expect("install reconciliation fixture");

    let root = "public.recon_graph_st";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    sqlx::raw_sql(
        "CREATE TABLE recon_scratch_creations (object_identity text);
         CREATE FUNCTION audit_recon_scratch() RETURNS event_trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO public.recon_scratch_creations
             SELECT object_identity FROM pg_event_trigger_ddl_commands()
             WHERE command_tag = 'CREATE TABLE AS'
               AND position('__pgt_recon_' in object_identity) > 0;
         END $$;
         CREATE EVENT TRIGGER audit_recon_scratch ON ddl_command_end
             EXECUTE FUNCTION audit_recon_scratch()",
    )
    .execute(&db.pool)
    .await
    .expect("audit reconciliation scratch tables");
    // No change must exercise the signed-multiset fast path without touching
    // the result rows, and must not trigger a forbidden FULL refresh.
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let scratch_creations: i64 = db
        .query_scalar("SELECT count(*) FROM recon_scratch_creations")
        .await;
    assert_eq!(
        scratch_creations, 0,
        "matching results need no scratch table"
    );
    let initial: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, value FROM recon_graph_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .expect("read initial graph rows");
    assert_eq!(initial, vec![(1, "expected".into()), (2, "second".into())]);
    let churn_before: (i64, i64) = sqlx::query_as("SELECT ann_churn_generation, ann_churn_operations FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_graph_st'")
        .fetch_one(&db.pool).await.expect("read churn before reconciliation");

    // Simulate stale content, a missing row, and a surplus row left by an
    // earlier broken delta. Mutations to storage are test-only and isolated
    // to this fixture; source tables are deliberately unchanged.
    let mut tx = db.pool.begin().await.expect("begin residue injection");
    sqlx::raw_sql(
        "SET LOCAL pg_trickle.internal_refresh = 'true';
         UPDATE recon_graph_st SET value = 'stale' WHERE id = 1",
    )
    .execute(&mut *tx)
    .await
    .expect("inject stale stream-table content");
    let missing_identity: Vec<u8> =
        sqlx::query_scalar("DELETE FROM recon_graph_st WHERE id = 2 RETURNING __pgt_row_id")
            .fetch_one(&mut *tx)
            .await
            .expect("retain deleted identity for surplus-row fixture");
    sqlx::query("INSERT INTO recon_graph_st (__pgt_row_id, id, value) VALUES ($1, 999, 'orphan')")
        .bind(missing_identity)
        .execute(&mut *tx)
        .await
        .expect("inject orphan using a now-vacant complete identity");
    tx.commit().await.expect("commit test-only residue");

    let corrupted: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, value FROM recon_graph_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .expect("read injected residue");
    assert_eq!(corrupted, vec![(1, "stale".into()), (999, "orphan".into())]);

    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let repaired: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, value FROM recon_graph_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .expect("read repaired graph rows");
    let churn_after: (i64, i64) = sqlx::query_as("SELECT ann_churn_generation, ann_churn_operations FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'recon_graph_st'")
        .fetch_one(&db.pool).await.expect("read churn after reconciliation");
    assert_eq!(churn_after.0, churn_before.0);
    assert!(churn_after.1 > churn_before.1);
    assert_eq!(
        repaired, initial,
        "reconciliation must correct every kind of residue"
    );
    let scratch_creations: i64 = db
        .query_scalar("SELECT count(*) FROM recon_scratch_creations")
        .await;
    assert_eq!(
        scratch_creations, 1,
        "drift must materialize the repair input"
    );

    // Follow-up no-data passes must remain idempotent.
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let stable: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, value FROM recon_graph_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .expect("read stable graph rows");
    assert_eq!(stable, initial);
    let scratch_creations: i64 = db
        .query_scalar("SELECT count(*) FROM recon_scratch_creations")
        .await;
    assert_eq!(
        scratch_creations, 1,
        "a repaired result needs no new scratch table"
    );
}

#[tokio::test]
async fn test_graph_reconciliation_preserves_duplicate_null_rows() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE recon_duplicates (id int, value text);
         CREATE TABLE recon_duplicate_partner (id int PRIMARY KEY);
         INSERT INTO recon_duplicates VALUES (1, NULL), (1, NULL), (1, 'visible');
         INSERT INTO recon_duplicate_partner VALUES (1);
         SELECT pgtrickle.create_stream_table(
             name => 'recon_duplicates_st',
             query => 'SELECT s.id, s.value FROM recon_duplicates s
                       JOIN recon_duplicate_partner p ON s.id = p.id',
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,
             orchestration_mode => 'EXTERNAL')",
    )
    .execute(&db.pool)
    .await
    .expect("install duplicate reconciliation fixture");
    let root = "public.recon_duplicates_st";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let expected: Vec<(i32, Option<String>)> =
        sqlx::query_as("SELECT id, value FROM recon_duplicates ORDER BY id, value NULLS FIRST")
            .fetch_all(&db.pool)
            .await
            .expect("read duplicate source rows");
    let initial: Vec<(i32, Option<String>)> =
        sqlx::query_as("SELECT id, value FROM recon_duplicates_st ORDER BY id, value NULLS FIRST")
            .fetch_all(&db.pool)
            .await
            .expect("read duplicate result rows");
    assert_eq!(initial, expected);

    let mut tx = db
        .pool
        .begin()
        .await
        .expect("begin missing duplicate injection");
    sqlx::raw_sql(
        "SET LOCAL pg_trickle.internal_refresh = 'true';
         DELETE FROM recon_duplicates_st WHERE ctid = (
             SELECT ctid FROM recon_duplicates_st WHERE value IS NULL LIMIT 1)",
    )
    .execute(&mut *tx)
    .await
    .expect("remove one duplicate NULL row");
    tx.commit().await.expect("commit missing duplicate");
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    let repaired: Vec<(i32, Option<String>)> =
        sqlx::query_as("SELECT id, value FROM recon_duplicates_st ORDER BY id, value NULLS FIRST")
            .fetch_all(&db.pool)
            .await
            .expect("read repaired duplicate rows");
    assert_eq!(repaired, expected, "the probe must compare multiplicities");
}

#[tokio::test]
async fn test_manual_refresh_nested_key_filter_prunes_unused_identity() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE metadata (id int PRIMARY KEY, owner name NOT NULL);
         CREATE TABLE metadata_state (id int PRIMARY KEY);
         CREATE TABLE changed_rows (id int PRIMARY KEY, owner name NOT NULL, value int NOT NULL);
         INSERT INTO metadata VALUES (1, 'postgres');
         INSERT INTO metadata_state VALUES (1);
         INSERT INTO changed_rows VALUES (1, 'postgres', 1);
         SELECT pgtrickle.create_stream_table(
             name => 'metadata_join',
             query => 'SELECT c.id, c.value FROM changed_rows c
                       JOIN metadata m ON c.id = m.id AND c.owner = m.owner
                       JOIN metadata_state s ON m.id = s.id',
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,
             orchestration_mode => 'MANAGED')",
    )
    .execute(&db.pool)
    .await
    .expect("install metadata join fixture");
    db.execute("SELECT pgtrickle.refresh_stream_table('metadata_join')")
        .await;
    db.execute("UPDATE changed_rows SET value = 2 WHERE id = 1")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('metadata_join')")
        .await;
    let value: i32 = db.query_scalar("SELECT value FROM metadata_join").await;
    assert_eq!(value, 2);
}

#[tokio::test]
async fn test_graph_refresh_scopes_nested_join_snapshots_and_empty_stages() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE stage_left (id int NOT NULL, value int NOT NULL);
         CREATE TABLE stage_right (id int PRIMARY KEY, value int NOT NULL);
         CREATE TABLE stage_meta (id int PRIMARY KEY);
         INSERT INTO stage_left SELECT i, i FROM generate_series(1, 4000) i;
         INSERT INTO stage_right SELECT i, 0 FROM generate_series(1, 4000) i;
         INSERT INTO stage_meta VALUES (1);
         CREATE FUNCTION stage_value(value int) RETURNS TABLE (normalized int)
         LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
         BEGIN RETURN QUERY SELECT value; END $$",
    )
    .execute(&db.pool)
    .await
    .expect("install staged-join fixture");
    db.execute(
        "SELECT pgtrickle.create_stream_table(
             name => 'stage_join',
             query => 'SELECT l.id AS left_id, r.id AS right_id, l.value, r.value AS right_value
                       FROM (SELECT s.id, n.normalized AS value FROM stage_left s
                             CROSS JOIN LATERAL public.stage_value(s.value) AS n(normalized)) l
                       JOIN stage_right r ON l.id = r.id
                       JOIN stage_meta m ON m.id = 1',
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,
             orchestration_mode => 'EXTERNAL')",
    )
    .await;
    let root = "public.stage_join";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;

    let mut tx = db.pool.begin().await.expect("begin staged refresh");
    sqlx::raw_sql(
        "SET LOCAL track_functions = 'all';
         UPDATE stage_left SET value = 200 WHERE id = 1;
         UPDATE stage_right SET value = 201 WHERE id = 1",
    )
    .execute(&mut *tx)
    .await
    .expect("change both inputs while leaving metadata unchanged");
    reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
    let calls: i64 = sqlx::query_scalar(
        "SELECT calls FROM pg_stat_xact_user_functions WHERE funcid = 'stage_value(int)'::regprocedure",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read function execution count");
    eprintln!("normalization calls: {calls}");
    // Reconciliation still evaluates 4000 rows; delta joins must expand
    // only affected keys, even with an empty metadata delta.
    assert!((4000..4500).contains(&calls), "unexpected calls: {calls}");
    let values: (i32, i32) =
        sqlx::query_as("SELECT value, right_value FROM stage_join WHERE left_id = 1")
            .fetch_one(&mut *tx)
            .await
            .expect("read refreshed value");
    assert_eq!(values, (200, 201));
    tx.rollback().await.expect("rollback staged refresh");
    let value: i32 = db
        .query_scalar("SELECT value FROM stage_join WHERE left_id = 1")
        .await;
    assert_eq!(value, 1, "rollback must restore the graph output");

    db.execute("UPDATE stage_right SET id = 4001 WHERE id = 1")
        .await;
    reference_clients::refresh_graph_without_full(&db.pool, root, &digest).await;
    assert_eq!(
        db.count(root).await,
        3999,
        "right-only changes must survive"
    );
}

#[tokio::test]
async fn test_graph_small_delta_jit_scope_preserves_caller_setting_and_hint_opt_out() {
    let db = E2eDb::new().await.with_extension().await;
    sqlx::raw_sql(
        "CREATE TABLE graph_jit_source (id int PRIMARY KEY, value int NOT NULL);
         INSERT INTO graph_jit_source VALUES (1, 1);
         SELECT pgtrickle.create_stream_table(
             name => 'graph_jit_st', query => 'SELECT id, value FROM graph_jit_source',
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,
             orchestration_mode => 'EXTERNAL')",
    )
    .execute(&db.pool)
    .await
    .expect("install JIT graph fixture");
    let root = "public.graph_jit_st";
    sqlx::raw_sql(
        "CREATE TABLE graph_jit_seen (enabled boolean NOT NULL);
         CREATE FUNCTION graph_jit_audit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO public.graph_jit_seen VALUES (current_setting('jit')::boolean);
               RETURN NULL; END $$;
         CREATE TRIGGER graph_jit_audit AFTER INSERT OR UPDATE OR DELETE ON graph_jit_st
             FOR EACH ROW EXECUTE FUNCTION graph_jit_audit()",
    )
    .execute(&db.pool)
    .await
    .expect("observe actual apply JIT setting");
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;

    for (index, (aggressive, caller_jit, expected_jit)) in [
        (true, true, false),
        (false, true, true),
        (true, false, false),
        (true, true, true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut tx = db.pool.begin().await.expect("begin JIT scope check");
        sqlx::query("SELECT set_config('pg_trickle.planner_aggressive', $1, true), set_config('jit', $2, true)")
            .bind(if aggressive { "on" } else { "off" })
            .bind(if caller_jit { "on" } else { "off" })
            .execute(&mut *tx)
            .await
            .expect("set caller planner settings");
        sqlx::query("TRUNCATE graph_jit_seen")
            .execute(&mut *tx)
            .await
            .expect("clear apply observations");
        let mutation = if index == 3 {
            "INSERT INTO graph_jit_source SELECT i, i FROM generate_series(2, 101) i"
        } else {
            "UPDATE graph_jit_source SET value = value + 1 WHERE id = 1"
        };
        sqlx::query(sqlx::AssertSqlSafe(mutation))
            .execute(&mut *tx)
            .await
            .expect("change graph source");
        reference_clients::refresh_graph_without_full(&mut *tx, root, &digest).await;
        let seen: Vec<bool> =
            sqlx::query_scalar("SELECT DISTINCT enabled FROM graph_jit_seen ORDER BY enabled")
                .fetch_all(&mut *tx)
                .await
                .expect("read actual apply settings");
        assert_eq!(seen, vec![expected_jit], "JIT scope case {index}");
        let after: bool = sqlx::query_scalar("SELECT current_setting('jit')::boolean")
            .fetch_one(&mut *tx)
            .await
            .expect("read caller JIT setting after refresh");
        assert_eq!(
            after, caller_jit,
            "JIT must restore within the same transaction"
        );
        let rows: Vec<(i32, i32)> =
            sqlx::query_as("SELECT id, value FROM graph_jit_st ORDER BY id")
                .fetch_all(&mut *tx)
                .await
                .expect("read complete JIT graph output");
        let expected = if index == 3 {
            std::iter::once((1, 4))
                .chain((2..=101).map(|id| (id, id)))
                .collect()
        } else {
            vec![(1, index as i32 + 2)]
        };
        assert_eq!(rows, expected);
        tx.commit().await.expect("commit JIT scope case");
    }
}

#[tokio::test]
async fn test_v104_capabilities_are_stable_by_default() {
    let db = E2eDb::new().await.with_extension().await;

    let rows = sqlx::query(
        "SELECT capability, enabled, details->>'status' AS status, details->>'phase' AS phase \
         FROM pgtrickle.integration_capabilities() \
         WHERE capability IN ('external_graph_refresh', 'output_delta_consumer') \
         ORDER BY capability",
    )
    .fetch_all(&db.pool)
    .await
    .expect("capability discovery should be public and queryable");

    assert_eq!(rows.len(), 2);
    for row in rows {
        let capability: String = row.try_get("capability").expect("capability name");
        let enabled: bool = row.try_get("enabled").expect("enabled flag");
        let status: String = row.try_get("status").expect("capability status");
        let phase: String = row.try_get("phase").expect("release phase");
        assert!(enabled, "{capability} must be enabled in v0.104");
        assert_eq!(status, "stable", "{capability} must be stable");
        assert_eq!(phase, "v0.104_conformance");
    }
}

#[tokio::test]
async fn test_v104_graph_reference_coordinator_commits_publication() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v104_graph_source (id INT PRIMARY KEY, value TEXT)")
        .await;
    db.execute("INSERT INTO v104_graph_source VALUES (1, 'before')")
        .await;
    db.execute("CREATE TABLE v104_graph_publication (graph_refresh_id BIGINT NOT NULL)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'v104_graph_st',\
             query => 'SELECT id, value FROM v104_graph_source',\
             schedule => '1h',\n             refresh_mode => 'DIFFERENTIAL',\
             initialize => false,\
             orchestration_mode => 'EXTERNAL'\
         )",
    )
    .await;

    let root = "public.v104_graph_st";
    let digest = reference_clients::graph_digest(&db.pool, root).await;

    let mut tx = db.pool.begin().await.expect("begin rollback transaction");
    let refresh_id = reference_clients::refresh_graph(&mut *tx, root, &digest).await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.v104_graph_st")
        .fetch_one(&mut *tx)
        .await
        .expect("stream table should be readable in the coordinator transaction");
    assert_eq!(count, 1);
    sqlx::query("INSERT INTO v104_graph_publication VALUES ($1)")
        .bind(refresh_id)
        .execute(&mut *tx)
        .await
        .expect("publication should share the coordinator transaction");
    tx.rollback().await.expect("rollback should succeed");

    let stream_rows: i64 = db.count("public.v104_graph_st").await;
    let publications: i64 = db.count("public.v104_graph_publication").await;
    assert_eq!(stream_rows, 0, "rollback must hide the graph publication");
    assert_eq!(publications, 0, "rollback must hide the publication row");

    let mut tx = db.pool.begin().await.expect("begin commit transaction");
    let refresh_id = reference_clients::refresh_graph(&mut *tx, root, &digest).await;
    sqlx::query("INSERT INTO v104_graph_publication VALUES ($1)")
        .bind(refresh_id)
        .execute(&mut *tx)
        .await
        .expect("publication should commit with the graph refresh");
    tx.commit().await.expect("commit should succeed");

    assert_eq!(db.count("public.v104_graph_st").await, 1);
    assert_eq!(db.count("public.v104_graph_publication").await, 1);
}

#[tokio::test]
async fn test_v104_graph_source_owner_can_delegate_coordinator() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "DO $$ BEGIN CREATE ROLE v104_graph_coordinator LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("GRANT USAGE ON SCHEMA public, pgtrickle TO v104_graph_coordinator")
        .await;
    db.execute("GRANT CREATE ON SCHEMA public TO v104_graph_coordinator")
        .await;
    for function in [
        format!("create_stream_table({CREATE_STREAM_ARGS})"),
        "graph_contract(regclass[])".to_string(),
        "refresh_graph_strict(regclass[], bytea, text)".to_string(),
    ] {
        db.execute(&format!(
            "GRANT EXECUTE ON FUNCTION pgtrickle.{function} TO v104_graph_coordinator"
        ))
        .await;
    }
    db.execute("CREATE TABLE v104_delegated_source (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO v104_delegated_source VALUES (1)")
        .await;
    db.execute("GRANT SELECT ON v104_delegated_source TO v104_graph_coordinator")
        .await;

    db.try_execute_with_role(
        "SET ROLE v104_graph_coordinator",
        "SELECT pgtrickle.create_stream_table(\
             name => 'v104_delegated_st',\
             query => 'SELECT id FROM v104_delegated_source',\
             schedule => '1h',\
             refresh_mode => 'DIFFERENTIAL',\
             initialize => false,\
             orchestration_mode => 'EXTERNAL'\
         )",
        "RESET ROLE",
    )
    .await
    .expect("the coordinator should create its graph member");

    let contract_sql = "SELECT graph_digest FROM pgtrickle.graph_contract(\
        ARRAY['public.v104_delegated_st'::regclass])";
    let denied = db
        .try_execute_with_role(
            "SET ROLE v104_graph_coordinator",
            contract_sql,
            "RESET ROLE",
        )
        .await
        .expect_err("SELECT alone must not delegate source coordination");
    assert!(
        denied.to_string().contains("SELECT and MAINTAIN"),
        "delegation error should name the required grants: {denied}"
    );

    db.execute("GRANT MAINTAIN ON v104_delegated_source TO v104_graph_coordinator")
        .await;
    db.try_execute_with_role(
        "SET ROLE v104_graph_coordinator",
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.v104_delegated_st'::regclass],\
             (SELECT graph_digest FROM pgtrickle.graph_contract(\
                 ARRAY['public.v104_delegated_st'::regclass]))\
         )",
        "RESET ROLE",
    )
    .await
    .expect("the delegated coordinator should refresh its graph");
    assert_eq!(db.count("public.v104_delegated_st").await, 1);

    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'v104_delegated_upstream',\
             query => 'SELECT id FROM v104_delegated_source',\
             schedule => '1h', refresh_mode => 'DIFFERENTIAL',\
             orchestration_mode => 'EXTERNAL')",
    )
    .await;
    db.execute("GRANT SELECT ON v104_delegated_upstream TO v104_graph_coordinator")
        .await;
    db.try_execute_with_role(
        "SET ROLE v104_graph_coordinator",
        "SELECT pgtrickle.create_stream_table(\
             name => 'v104_delegated_root',\
             query => 'SELECT id FROM v104_delegated_upstream',\
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,\
             orchestration_mode => 'EXTERNAL')",
        "RESET ROLE",
    )
    .await
    .expect("create delegated root with a separately owned upstream member");
    for granted in [false, true, false] {
        db.execute(if granted {
            "GRANT MAINTAIN ON v104_delegated_upstream TO v104_graph_coordinator"
        } else {
            "REVOKE MAINTAIN ON v104_delegated_upstream FROM v104_graph_coordinator"
        })
        .await;
        let digest: String = db
            .query_scalar(
                "SELECT encode(graph_digest, 'hex') FROM pgtrickle.graph_contract(\
                     ARRAY['public.v104_delegated_root'::regclass])",
            )
            .await;
        let refreshed = db
            .try_execute_with_role(
                "SET ROLE v104_graph_coordinator",
                &format!(
                    "SELECT * FROM pgtrickle.refresh_graph_strict(\
                         ARRAY['public.v104_delegated_root'::regclass], decode('{digest}', 'hex'))"
                ),
                "RESET ROLE",
            )
            .await;
        if granted {
            refreshed.expect("MAINTAIN delegates the upstream member in the graph closure");
            assert_eq!(db.count("public.v104_delegated_root").await, 1);
        } else {
            let error = refreshed.expect_err("every snapshot must authorize the upstream member");
            assert!(error.to_string().contains("MAINTAIN"), "{error}");
        }
    }
    let digest_before =
        reference_clients::graph_digest(&db.pool, "public.v104_delegated_root").await;
    db.execute("ALTER TABLE v104_delegated_upstream ENABLE ROW LEVEL SECURITY")
        .await;
    let digest_after =
        reference_clients::graph_digest(&db.pool, "public.v104_delegated_root").await;
    assert_ne!(
        digest_before, digest_after,
        "a new contract snapshot must reload upstream relation attributes"
    );
    db.execute("ALTER TABLE v104_delegated_upstream DISABLE ROW LEVEL SECURITY")
        .await;

    db.execute("REVOKE MAINTAIN ON v104_delegated_source FROM v104_graph_coordinator")
        .await;
    assert!(
        db.try_execute_with_role(
            "SET ROLE v104_graph_coordinator",
            contract_sql,
            "RESET ROLE",
        )
        .await
        .is_err(),
        "revoking MAINTAIN must revoke source coordination"
    );
}

#[tokio::test]
async fn test_v104_delta_reference_consumer_reads_and_acknowledges() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE v104_delta_source (id INT PRIMARY KEY, value TEXT)")
        .await;
    db.execute("INSERT INTO v104_delta_source VALUES (1, 'before')")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'v104_delta_st',\
             query => 'SELECT a.id, a.value FROM v104_delta_source a \
                       JOIN v104_delta_source b ON a.id = b.id \
                       JOIN v104_delta_source c ON a.id = c.id \
                       JOIN v104_delta_source d ON a.id = d.id \
                       JOIN v104_delta_source e ON a.id = e.id',\
             schedule => '1h',\n             refresh_mode => 'DIFFERENTIAL',\
             initialize => false,\
             orchestration_mode => 'EXTERNAL'\
         )",
    )
    .await;

    let root = "public.v104_delta_st";
    let contract_digest = reference_clients::stream_contract_digest(&db.pool, root).await;
    let registration =
        reference_clients::register(&db.pool, root, "v104_reference_consumer", &contract_digest)
            .await;
    assert_eq!(registration.state, "RESNAPSHOT_REQUIRED");

    let graph_digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &graph_digest).await;

    let mut tx = db.pool.begin().await.expect("begin baseline transaction");
    let (resnapshot_token, log_head) =
        reference_clients::begin_resnapshot(&mut *tx, &registration.consumer_id).await;
    assert!(
        log_head > 0,
        "baseline must capture the initial output batch"
    );
    let state =
        reference_clients::ack_resnapshot(&mut *tx, &registration.consumer_id, &resnapshot_token)
            .await;
    assert_eq!(state, "ACTIVE");
    tx.commit().await.expect("baseline should commit");

    db.execute("INSERT INTO v104_delta_source VALUES (2, 'after')")
        .await;
    let graph_digest = reference_clients::graph_digest(&db.pool, root).await;
    let mut tx = db.pool.begin().await.expect("begin delta transaction");
    sqlx::raw_sql(
        "SET LOCAL pg_trickle.refresh_strategy = 'differential';
         SET LOCAL pg_trickle.delta_work_mem_cap_mb = 256;
         SET LOCAL temp_file_limit = '64MB'",
    )
    .execute(&mut *tx)
    .await
    .expect("configure capped deep-join delta");
    let refresh_id = reference_clients::refresh_graph(&mut *tx, root, &graph_digest).await;
    let batch = reference_clients::pending_batch(&mut *tx, &registration.consumer_id).await;
    assert_eq!(batch.mode, "EXACT");
    assert_eq!(batch.graph_refresh_id, Some(refresh_id));
    assert_eq!(batch.row_count, 1);
    let payload: Vec<(String, i32, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT action, id, value FROM {} WHERE batch_token = $1 ORDER BY ordinal",
        registration.delta_relation
    )))
    .bind(batch.batch_token)
    .fetch_all(&mut *tx)
    .await
    .expect("read complete typed delta payload");
    assert_eq!(payload, vec![("INSERT".into(), 2, "after".into())]);
    let rows: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, value FROM v104_delta_st ORDER BY id")
            .fetch_all(&mut *tx)
            .await
            .expect("read complete deep-join result");
    assert_eq!(rows, vec![(1, "before".into()), (2, "after".into())]);
    let action: String = sqlx::query_scalar(
        "SELECT h.action FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = 'v104_delta_st' ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read effective deep-join action");
    assert_eq!(action, "DIFFERENTIAL");
    assert_eq!(
        reference_clients::ack(&mut *tx, &registration.consumer_id, batch.batch_token).await,
        "APPLIED"
    );
    tx.commit()
        .await
        .expect("delta acknowledgement should commit");

    assert_eq!(
        reference_clients::batch_lag(&db.pool, &registration.consumer_id).await,
        0
    );
}

#[tokio::test]
async fn test_v106_graph_refresh_propagates_same_pass_with_active_consumer() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE v106_graph_source (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO v106_graph_source VALUES (1, 0, 10), (2, 0, 20), (3, 1, 30)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'v106_graph_middle',\
             query => 'SELECT grp, SUM(val)::bigint AS total, COUNT(*)::bigint AS n \
                       FROM v106_graph_source GROUP BY grp',\
             schedule => '1h',\
             refresh_mode => 'DIFFERENTIAL',\
             initialize => false,\
             orchestration_mode => 'EXTERNAL'\
         )",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'v106_graph_leaf',\
             query => 'SELECT grp, total, n FROM v106_graph_middle',\
             schedule => '1h',\
             refresh_mode => 'DIFFERENTIAL',\
             initialize => false,\
             orchestration_mode => 'EXTERNAL'\
         )",
    )
    .await;

    let root = "public.v106_graph_leaf";
    let contract_digest = reference_clients::stream_contract_digest(&db.pool, root).await;
    let consumer =
        reference_clients::register(&db.pool, root, "v106_graph_consumer", &contract_digest).await;
    let graph_digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &graph_digest).await;

    let mut tx = db.pool.begin().await.expect("begin graph resnapshot");
    let (token, _) = reference_clients::begin_resnapshot(&mut *tx, &consumer.consumer_id).await;
    assert_eq!(
        reference_clients::ack_resnapshot(&mut *tx, &consumer.consumer_id, &token).await,
        "ACTIVE"
    );
    tx.commit().await.expect("commit graph resnapshot");

    db.execute("UPDATE v106_graph_source SET val = val + 5 WHERE id = 1")
        .await;
    db.execute("INSERT INTO v106_graph_source VALUES (4, 1, 7)")
        .await;
    let mut tx = db.pool.begin().await.expect("begin graph update");
    let refresh_id = reference_clients::refresh_graph(&mut *tx, root, &graph_digest).await;
    let batch = reference_clients::pending_batch(&mut *tx, &consumer.consumer_id).await;
    assert_eq!(batch.graph_refresh_id, Some(refresh_id));
    assert_eq!(batch.mode, "EXACT");
    assert_eq!(
        reference_clients::ack(&mut *tx, &consumer.consumer_id, batch.batch_token).await,
        "APPLIED"
    );
    tx.commit().await.expect("commit graph refresh and ack");

    db.assert_st_matches_query(
        "public.v106_graph_middle",
        "SELECT grp, SUM(val)::bigint AS total, COUNT(*)::bigint AS n \
         FROM v106_graph_source GROUP BY grp",
    )
    .await;
    db.assert_st_matches_query(root, "SELECT grp, total, n FROM public.v106_graph_middle")
        .await;
}

#[tokio::test]
async fn test_graph_refresh_propagates_same_pass_through_distinct_self_join() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE graph_pair_source (\
             source_record_id INT NOT NULL, field_name TEXT NOT NULL, state TEXT NOT NULL, \
             canonical_value TEXT NOT NULL, source_sort_key INT NOT NULL, \
             PRIMARY KEY (source_record_id, field_name))",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'graph_pair_blocks',\
             query => 'SELECT ''email''::text AS channel_id, canonical_value AS block_key, \
                              source_record_id, source_sort_key, field_name \
                       FROM graph_pair_source \
                       WHERE field_name = ''email'' AND state = ''value''',\
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,\
             orchestration_mode => 'EXTERNAL')",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'graph_pair_stats',\
             query => 'SELECT channel_id, block_key, COUNT(*)::bigint AS block_records \
                       FROM graph_pair_blocks GROUP BY channel_id, block_key',\
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,\
             orchestration_mode => 'EXTERNAL')",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'graph_pairs',\
             query => 'SELECT DISTINCT \
                           l.source_record_id AS left_source_record_id, \
                           r.source_record_id AS right_source_record_id \
                       FROM graph_pair_blocks l \
                       JOIN graph_pair_stats s \
                         ON s.channel_id = l.channel_id AND s.block_key = l.block_key \
                       JOIN graph_pair_blocks r \
                         ON r.channel_id = l.channel_id AND r.block_key = l.block_key \
                        AND l.source_sort_key < r.source_sort_key \
                       WHERE s.block_records <= 100',\
             schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false,\
             orchestration_mode => 'EXTERNAL')",
    )
    .await;

    let root = "public.graph_pairs";
    let digest = reference_clients::graph_digest(&db.pool, root).await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;

    db.execute(
        "INSERT INTO graph_pair_source VALUES \
             (1, 'email', 'value', 'same@example.test', 1), \
             (2, 'email', 'value', 'same@example.test', 2)",
    )
    .await;
    reference_clients::refresh_graph(&db.pool, root, &digest).await;

    db.assert_st_matches_query(
        root,
        "SELECT 1 AS left_source_record_id, 2 AS right_source_record_id",
    )
    .await;
    for name in ["graph_pair_blocks", "graph_pair_stats", "graph_pairs"] {
        let mode: String = db
            .query_scalar(&format!(
                "SELECT effective_refresh_mode FROM pgtrickle.pgt_stream_tables \
                 WHERE pgt_name = '{name}'"
            ))
            .await;
        assert_eq!(mode, "DIFFERENTIAL", "{name} silently fell back to {mode}");
    }
}
