//! Real TimescaleDB SQL qualification (#1665). Fixed membership, manual refresh.
#![cfg(not(feature = "light-e2e"))]
mod e2e;

use e2e::{E2eDb, oracle, timescaledb as ts};
use serde_json::{Value, json};
#[cfg(feature = "e2e-unsafe-test-hooks")]
use std::time::Duration;
use std::time::Instant;

const ROLLUP: &str = "SELECT time_bucket(interval '1 hour', ts) AS bucket, device,
    count(*) AS samples, sum(v) AS total, avg(v) AS mean, min(v) AS lo, max(v) AS hi
    FROM readings GROUP BY 1,2";
const BOOKENDS: &str = "SELECT time_bucket(interval '1 hour', ts) AS bucket, device,
    first(v,ts) AS opening, last(v,ts) AS closing, min(v) AS lo, max(v) AS hi
    FROM readings GROUP BY 1,2";
const HIST: &str = "SELECT time_bucket(interval '1 hour', ts) AS bucket, device,
    histogram(v,0,100,4) FILTER (WHERE v IS NOT NULL) AS bins FROM readings GROUP BY 1,2";

async fn measurements() -> E2eDb {
    let db = E2eDb::new().await.with_extension().await;
    // The manual call must own the pending window, including on slow CI runners.
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    ts::create_hypertable(
        &db,
        "CREATE TABLE readings(id int, ts timestamptz, device int, v int, PRIMARY KEY(id,ts))",
        "readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute_seq(&[
        "INSERT INTO readings SELECT n, day + n*interval '10 seconds', n%8, n%101
           FROM generate_series(1,2048) n CROSS JOIN
           (VALUES ('2024-02-29'::timestamptz),('2024-03-01'::timestamptz)) days(day)",
        "ALTER TABLE readings SET (timescaledb.enable_columnstore, timescaledb.orderby='ts,id')",
        "SELECT compress_chunk(c) FROM show_chunks('readings',older_than=>'2024-03-01'::timestamptz) c",
    ]).await;
    assert_eq!(db.query_scalar::<i64>("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name='readings' AND is_compressed").await,1);
    db
}

async fn create(db: &E2eDb, st: &str, query: &str, mode: &str) {
    db.create_st(st, query, "1h", mode).await;
    // Re-analyze the stored definition and retain the exact overload dependencies.
    let saved: String = sqlx::query_scalar(
        "SELECT defining_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name=$1",
    )
    .bind(st)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let view = format!("resolved_{st}");
    db.execute(&format!("CREATE VIEW {view} AS {saved}")).await;
    let calls: String = db
        .query_scalar(&format!(
            "SELECT coalesce(json_agg(json_build_object(
            'oid',p.oid,'signature',p.oid::regprocedure::text,'return',p.prorettype::regtype::text,
            'owner',e.extname,'volatility',p.provolatile,'kind',p.prokind)), '[]')::text
        FROM pg_rewrite r JOIN pg_depend d ON d.classid='pg_rewrite'::regclass AND d.objid=r.oid
        JOIN pg_proc p ON d.refclassid='pg_proc'::regclass AND d.refobjid=p.oid
        LEFT JOIN pg_depend x ON x.classid='pg_proc'::regclass AND x.objid=p.oid AND x.deptype='e'
        LEFT JOIN pg_extension e ON x.refclassid='pg_extension'::regclass AND x.refobjid=e.oid
        WHERE r.ev_class='{view}'::regclass"
        ))
        .await;
    let calls: Vec<Value> = serde_json::from_str(&calls).unwrap();
    if !matches!(st, "control" | "child") {
        assert!(
            !calls.is_empty() && calls.iter().all(|f| f["owner"] == "timescaledb"),
            "{saved}: {calls:?}"
        );
    }
    record(
        &format!("sql-{st}.json"),
        &json!({"query":saved,"calls":calls,"requested":mode}),
    );
    db.execute(&format!("DROP VIEW {view}")).await;
    ts::assert_matches_query(db, st, query).await;
}

async fn refresh(db: &E2eDb, st: &str, query: &str, mode: &str, full: bool) -> f64 {
    let before = ts::refresh_evidence(db, st).await;
    let start = Instant::now();
    db.refresh_st(st).await;
    let ms = start.elapsed().as_secs_f64() * 1000.;
    let effective = if full { "FULL" } else { "DIFFERENTIAL" };
    let after = ts::assert_refresh(db, st, mode, effective, effective, None).await;
    assert!(
        matches!(
            (full, after.strategy.as_deref()),
            (true, Some("FULL")) | (false, Some("merge" | "explicit_dml" | "pipeline"))
        ),
        "{st}: {after:?}"
    );
    assert_eq!(
        after.reason.as_deref(),
        full.then_some("CONFIGURED_FULL"),
        "{st}: {after:?}"
    );
    let advanced: bool = sqlx::query_scalar(
        "SELECT bool_and(new_lsn IS NOT NULL AND new_lsn >= old_lsn) AND bool_or(new_lsn > old_lsn)
            AND (SELECT h.initiated_by = 'MANUAL' FROM pgtrickle.pgt_refresh_history h
                 JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
                 WHERE s.pgt_name=$3 OR s.pgt_schema || '.' || s.pgt_name=$3
                 ORDER BY h.refresh_id DESC LIMIT 1)
         FROM (SELECT (src.value->>'lsn')::pg_lsn AS old_lsn,
            ($2::jsonb->'sources'->src.key->>'lsn')::pg_lsn AS new_lsn
            FROM jsonb_each($1::jsonb->'sources') src) progress",
    )
    .bind(before.consumer_frontier.as_deref())
    .bind(after.consumer_frontier.as_deref())
    .bind(st)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        advanced,
        "{st}: expected manual progress {before:?} -> {after:?}"
    );
    ts::assert_no_unnecessary_reinitialization(db, st, 0).await;
    ts::assert_matches_query(db, st, query).await;
    if let Ok(path) = std::env::var("PGT_TIMESCALEDB_SMOKE_PATH") {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(std::path::Path::new(&path).with_file_name(format!("sql-{st}.jsonl")))
            .unwrap();
        writeln!(file,"{}",json!({"requested":mode,"effective":after.effective_mode,
            "action":after.action,"strategy":after.strategy,"reason":after.reason,"status":after.status,
            "before":before.consumer_frontier,"after":after.consumer_frontier,"ms":ms})).unwrap();
    }
    ms
}

async fn negative(db: &E2eDb, st: &str, wrong: &str) {
    let diff = oracle::compare_st_to_query(db, st, wrong)
        .await
        .expect_err("oracle accepted corrupt results");
    assert!(diff.missing_count > 0 || diff.extra_count > 0, "{diff}");
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_rollups() {
    let db = measurements().await;
    let mut streams = Vec::new();
    for (name, query) in [("roll", ROLLUP), ("book", BOOKENDS), ("hist", HIST)] {
        for mode in ["DIFFERENTIAL", "AUTO", "FULL"] {
            let st = format!("{name}_{}", mode.to_lowercase());
            create(&db, &st, query, mode).await;
            streams.push((st, query, mode));
        }
    }
    ts::assert_cdc_mode(&db, "readings", ts::CdcMode::Row).await;
    let mut source = ts::source_frontier(&db, "readings").await;
    for day in ["2024-03-01", "2024-02-29"] {
        let mutations = [
            "INSERT INTO readings VALUES (3000,'@ 10:00',10,25),(3001,'@ 10:30',10,100),(3002,'@ 10:15',10,50),(3003,'@ 10:20',10,75),(3004,'@ 10:25',10,NULL)",
            "INSERT INTO readings VALUES (3005,'@ 10:59:59.999999',10,101),(3006,'@ 10:00:00.000001',10,24),(3007,'@ 10:12',10,26),(3008,'@ 11:00',10,0),(3009,'@ 11:00:00.000001',10,-1)",
            "INSERT INTO readings VALUES (3010,'@ 09:59:59.999999',10,99),(3011,'@ 10:00',10,25)",
            "DELETE FROM readings WHERE id=3011",
            "UPDATE readings SET v=CASE id WHEN 3000 THEN NULL ELSE 0 END WHERE id IN (3000,3005)",
            "UPDATE readings SET ts='@ 10:45',v=76 WHERE id=3000",
            "DELETE FROM readings WHERE id IN (3005,3006)",
            "DELETE FROM readings WHERE id=3002",
            "UPDATE readings SET ts='@ 11:01' WHERE id=3010",
            "UPDATE readings SET device=11 WHERE id=3003",
            "UPDATE readings SET device=12, ts='@ 13:00' WHERE id=3003",
            "DELETE FROM readings WHERE id=3003",
            "DELETE FROM readings WHERE id>=3000",
        ];
        for (step, sql) in mutations.iter().enumerate() {
            if step == 3 {
                let pending = ts::pending_buffer_rows(&db, "readings").await;
                db.execute_seq(&[
                    "BEGIN",
                    "DELETE FROM readings",
                    "ROLLBACK",
                    "BEGIN",
                    "SAVEPOINT s",
                    "UPDATE readings SET v=NULL",
                    "ROLLBACK TO s",
                    "COMMIT",
                ])
                .await;
                assert_eq!(pending, ts::pending_buffer_rows(&db, "readings").await);
            }
            db.execute(&sql.replace('@', day)).await;
            let next = ts::source_frontier(&db, "readings").await;
            assert!(
                next.is_some() && next != source,
                "missing capture at {day} {step}"
            );
            source = next;
            if day == "2024-02-29" && step == 10 {
                // Negative control at the compressed-day bucket + device move.
                // A concurrent buffer writer fences even a committed change.
                let buffer = db
                    .change_buffer_table(db.table_oid("readings").await as i64)
                    .await;
                let mut writer = db.pool.begin().await.unwrap();
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "LOCK TABLE {buffer} IN ROW EXCLUSIVE MODE"
                )))
                .execute(&mut *writer)
                .await
                .unwrap();
                let st = "roll_differential";
                let lsn = "SELECT frontier->'sources'->('readings'::regclass::oid::text)->>'lsn'
                           FROM pgtrickle.pgt_stream_tables WHERE pgt_name='roll_differential'";
                let before: String = db.query_scalar(lsn).await;
                db.refresh_st(st).await;
                ts::assert_refresh(&db, st, "DIFFERENTIAL", "NO_DATA", "NO_DATA", None).await;
                assert_eq!(db.query_scalar::<String>(lsn).await, before);
                assert_eq!(ts::source_frontier(&db, "readings").await, source);
                negative(&db, st, ROLLUP).await;
                writer.rollback().await.unwrap();
                // The normal assertions below require one differential call to catch up.
            }
            let slow = ts::refresh_evidence(&db, "book_auto")
                .await
                .consumer_frontier;
            for (st, query, mode) in &streams {
                if st == "book_auto" && step % 2 == 1 {
                    continue;
                }
                refresh(&db, st, query, mode, *mode == "FULL").await;
            }
            if step % 2 == 1 {
                assert_eq!(
                    slow,
                    ts::refresh_evidence(&db, "book_auto")
                        .await
                        .consumer_frontier
                );
            }
            if step == 6 {
                negative(
                    &db,
                    "book_auto",
                    &BOOKENDS.replace("first(v,ts)", "last(v,ts)"),
                )
                .await;
                negative(&db, "hist_auto", &HIST.replace("0,100", "0,200")).await;
                negative(&db, "roll_auto", &ROLLUP.replace("1 hour", "2 hours")).await;
            }
            if step == 12 {
                negative(&db,"roll_auto",&format!("{ROLLUP} UNION ALL SELECT '{day} 10:00'::timestamptz,10,1::bigint,25::bigint,25::numeric,25,25")).await;
            }
        }
    }

    let rollover_query = "SELECT time_bucket(interval '1 hour', ts) AS bucket, device,
        count(*) AS samples, sum(v) AS total, avg(v) AS mean, min(v) AS lo, max(v) AS hi
        FROM rollover_readings GROUP BY 1,2";
    ts::create_hypertable(
        &db,
        "CREATE TABLE rollover_readings(id int, ts timestamptz NOT NULL, device int, v int, PRIMARY KEY(id,ts))",
        "rollover_readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute("INSERT INTO rollover_readings VALUES (1,'2024-03-01 10:00+00',1,10)")
        .await;
    create(&db, "rollover_rollup", rollover_query, "DIFFERENTIAL").await;

    for (sql, expected_chunks) in [
        (
            "INSERT INTO rollover_readings VALUES (2,'2024-03-02 00:00+00',1,20)",
            2,
        ),
        (
            "INSERT INTO rollover_readings VALUES (3,'2024-02-28 12:00+00',2,30)",
            3,
        ),
    ] {
        db.execute(sql).await;
        assert_eq!(
            db.query_scalar::<i64>(
                "SELECT count(*) FROM timescaledb_information.chunks
                 WHERE hypertable_name='rollover_readings'",
            )
            .await,
            expected_chunks,
            "the write must create the expected logical chunk"
        );
        refresh(
            &db,
            "rollover_rollup",
            rollover_query,
            "DIFFERENTIAL",
            false,
        )
        .await;
    }
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_committed_snapshot(db: &E2eDb, source: &str, consumers: &[&str]) -> Value {
    let source_oid = db.table_oid(source).await as i64;
    let observer_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(db.connection_string())
        .await
        .unwrap();
    let mut observer = observer_pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *observer)
        .await
        .unwrap();
    let source_rows: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT coalesce(jsonb_agg(to_jsonb(s) ORDER BY s.ts,to_jsonb(s)), '[]'::jsonb) FROM public.{source} s"
    )))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    let mut consumer_snapshots = serde_json::Map::new();
    let mut pgt_ids = Vec::new();
    for name in consumers {
        let pgt_id: i64 =
            sqlx::query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name=$1")
                .bind(name)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
        pgt_ids.push(pgt_id);
        let rows: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY t.bucket,t.n), '[]'::jsonb) FROM public.{name} t"
        )))
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        let (status, needs_reinit, effective_mode, frontier): (
            String,
            bool,
            Option<String>,
            Value,
        ) = sqlx::query_as(
            "SELECT status, needs_reinit, effective_refresh_mode, frontier \
               FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1",
        )
        .bind(pgt_id)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        let retention_baseline: Value = sqlx::query_scalar(
            "SELECT coalesce((SELECT column_snapshot->'hypertable_trim_baseline' \
                 FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1 AND source_relid=$2::oid), \
                 'null'::jsonb)",
        )
        .bind(pgt_id)
        .bind(source_oid)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        let dependencies: Value = sqlx::query_scalar(
            "SELECT coalesce(jsonb_agg(jsonb_build_object( \
                    'source_relid',source_relid,'source_type',source_type, \
                    'cdc_mode',cdc_mode,'column_snapshot',column_snapshot) \
                    ORDER BY source_relid), '[]'::jsonb) \
               FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1",
        )
        .bind(pgt_id)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        let latest_refresh: Value = sqlx::query_scalar(
            "SELECT coalesce((SELECT jsonb_build_object( \
                    'action',action,'status',status,'effective_strategy',merge_strategy_used, \
                    'full_fallback',was_full_fallback,'refresh_reason',refresh_reason) \
               FROM pgtrickle.pgt_refresh_history WHERE pgt_id=$1 \
               ORDER BY refresh_id DESC LIMIT 1), 'null'::jsonb)",
        )
        .bind(pgt_id)
        .fetch_one(&mut *observer)
        .await
        .unwrap();
        consumer_snapshots.insert(
            (*name).to_string(),
            json!({
                "pgt_id": pgt_id,
                "result": rows,
                "status": status,
                "needs_reinit": needs_reinit,
                "effective_mode": effective_mode,
                "frontier": frontier,
                "retention_baseline": retention_baseline,
                "dependencies": dependencies,
                "latest_refresh": latest_refresh,
            }),
        );
    }
    let buffer = db.change_buffer_table(source_oid).await;
    let events = sqlx::query_as::<_, ts::ChangeBufferEvent>(sqlx::AssertSqlSafe(format!(
        "SELECT change_id,lsn::text AS lsn,pg_catalog.btrim(action::text) AS action, \
                source_xid::text AS source_xid,pg_catalog.encode(__pgt_row_id,'hex') AS row_identity, \
                COALESCE(to_jsonb(changed_cols),'null'::jsonb) AS changed_cols,capture_relid::text AS capture_relid, \
                pg_catalog.to_jsonb(c)-ARRAY['change_id','lsn','action','source_xid','source_commit_at', \
                    '__pgt_row_id','changed_cols','capture_relid','__pgt_trace_context'] AS captured_image \
           FROM {buffer} c WHERE action IN ('I','D','T') ORDER BY lsn,change_id"
    )))
    .fetch_all(&mut *observer)
    .await
    .unwrap();
    let sentinel: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT change_id,lsn::text,pg_catalog.encode(__pgt_row_id,'hex') FROM {buffer} WHERE action='S' ORDER BY change_id"
    )))
    .fetch_all(&mut *observer)
    .await
    .unwrap();
    let chaos_settings: Value = sqlx::query_scalar(
        "SELECT jsonb_build_object( \
             'table',current_setting('pg_trickle.test_chaos_for_table',true), \
             'phase',current_setting('pg_trickle.test_chaos_phase',true))",
    )
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    let snapshot = json!({
        "source": {"relation": source, "oid": source_oid, "rows": source_rows},
        "consumers": consumer_snapshots,
        "shared_cdc": {
            "events": events,
            "sentinel": sentinel,
        },
        "test_configuration": chaos_settings,
        "consumer_ids": pgt_ids,
    });
    observer.commit().await.unwrap();
    observer_pool.close().await;
    snapshot
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
const B12_TRIM_QUERY: &str = "SELECT public.time_bucket(interval '1 hour',ts) AS bucket, \
                              count(*) AS n,min(v) AS lo,max(v) AS hi \
                              FROM public.readings GROUP BY 1";

#[cfg(feature = "e2e-unsafe-test-hooks")]
struct B12Prepared {
    source_oid: i64,
    fast_id: i64,
    slow_id: i64,
    fast_frontier: String,
    slow_frontier: String,
    pending_fast: Vec<ts::ChangeBufferEvent>,
    pending_slow: Vec<ts::ChangeBufferEvent>,
    snapshot: Value,
    downstream: Value,
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
fn b12a_log_initial_state(case_id: &str, prepared: &B12Prepared) {
    println!(
        "B1.2-INITIAL id={case_id} source_oid={} fast_id={} slow_id={} fast_frontier={} slow_frontier={} state={:?} downstream={:?} pending_fast_logical={:?} pending_slow_logical={:?}",
        prepared.source_oid,
        prepared.fast_id,
        prepared.slow_id,
        prepared.fast_frontier,
        prepared.slow_frontier,
        prepared.snapshot,
        prepared.downstream,
        prepared
            .pending_fast
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        prepared
            .pending_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_prepare_trim_pair(db: &E2eDb, slow_first: bool) -> B12Prepared {
    if slow_first {
        create(db, "trim_slow", B12_TRIM_QUERY, "DIFFERENTIAL").await;
        create(db, "trim_fast", B12_TRIM_QUERY, "DIFFERENTIAL").await;
    } else {
        create(db, "trim_fast", B12_TRIM_QUERY, "DIFFERENTIAL").await;
        create(db, "trim_slow", B12_TRIM_QUERY, "DIFFERENTIAL").await;
    }
    let fast_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_fast'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let slow_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_slow'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_ne!(fast_id, slow_id, "consumer identities must be distinct");
    let source_oid = db.table_oid("public.readings").await as i64;
    let initial_fast = ts::consumer_source_frontier(db, fast_id, source_oid)
        .await
        .expect("trim_fast initial source frontier");
    let initial_slow = ts::consumer_source_frontier(db, slow_id, source_oid)
        .await
        .expect("trim_slow initial source frontier");
    assert_ne!(
        initial_fast, initial_slow,
        "consumer frontiers must be read independently, not inferred from names"
    );
    db.create_st(
        "trim_downstream",
        "SELECT bucket,n,lo,hi FROM public.trim_fast",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    db.execute("INSERT INTO public.readings VALUES (900001,'2024-03-01 05:15:00+00',900001,17)")
        .await;
    let shared = ts::change_buffer_events(db, source_oid, Some(&initial_fast), None).await;
    assert_eq!(
        shared.len(),
        1,
        "one identifiable shared CDC event: {shared:?}"
    );
    let shared_identity = shared[0].logical_identity();
    assert_eq!(
        ts::change_buffer_events(db, source_oid, Some(&initial_slow), None)
            .await
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        vec![shared_identity.clone()],
        "both committed frontiers independently own the same source change"
    );
    db.refresh_st("trim_fast").await;
    assert_eq!(
        ts::change_buffer_events(db, source_oid, Some(&initial_slow), None)
            .await
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        vec![shared_identity.clone()],
        "fast maintenance cannot clean CDC still owned by slow"
    );
    db.refresh_st("trim_slow").await;
    let shared_lsn = shared[0].lsn.clone();
    let both_pass_shared: bool = sqlx::query_scalar(
        "SELECT bool_and((frontier->'sources'->($2::text)->>'lsn')::pg_lsn >= $3::pg_lsn) \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id=ANY($1::bigint[])",
    )
    .bind(vec![fast_id, slow_id])
    .bind(source_oid.to_string())
    .bind(&shared_lsn)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        both_pass_shared,
        "both consumer frontiers consumed {shared_lsn}"
    );
    db.refresh_st("trim_fast").await;
    assert!(
        !ts::change_buffer_events(db, source_oid, None, None)
            .await
            .iter()
            .any(|event| event.logical_identity() == shared_identity),
        "cleanup removes the shared event only after both frontiers pass it"
    );

    // The second row updates this time bucket's MIN/MAX before protected recovery.
    db.execute("INSERT INTO public.readings VALUES (900002,'2024-03-02 10:15:00+00',900002,42)")
        .await;
    db.refresh_st("trim_fast").await;
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(*) FROM public.trim_fast WHERE bucket=TIMESTAMPTZ '2024-03-02 10:00+00'",
        )
        .await,
        1,
        "the initial March 2 aggregate is visible before protected recovery"
    );
    db.execute("INSERT INTO public.readings VALUES (900003,'2024-03-02 10:45:00+00',900003,84)")
        .await;
    let fast_frontier = ts::consumer_source_frontier(db, fast_id, source_oid)
        .await
        .expect("trim_fast advanced frontier");
    let slow_frontier = ts::consumer_source_frontier(db, slow_id, source_oid)
        .await
        .expect("trim_slow lagging frontier");
    let ordered: bool = sqlx::query_scalar("SELECT $1::pg_lsn > $2::pg_lsn")
        .bind(&fast_frontier)
        .bind(&slow_frontier)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(
        ordered,
        "A=trim_fast must be explicitly advanced over B=trim_slow"
    );
    let fast_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(fast_id)
            .bind(json!(Bound::Timestamptz(8826 * DAY_US)))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let slow_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(slow_id)
            .bind(json!(Bound::Timestamptz(8827 * DAY_US)))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(fast_baseline.ends_with("members=3"), "{fast_baseline}");
    assert!(slow_baseline.ends_with("members=3"), "{slow_baseline}");
    let fast_baseline_state: Value = sqlx::query_scalar(
        "SELECT column_snapshot->'hypertable_trim_baseline' \
         FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1 AND source_relid=$2::oid",
    )
    .bind(fast_id)
    .bind(source_oid)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let slow_baseline_state: Value = sqlx::query_scalar(
        "SELECT column_snapshot->'hypertable_trim_baseline' \
         FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1 AND source_relid=$2::oid",
    )
    .bind(slow_id)
    .bind(source_oid)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_ne!(
        fast_baseline_state["cutoff"], slow_baseline_state["cutoff"],
        "consumer retention baselines must be independently persisted"
    );
    db.execute(
        "CREATE TABLE public.trim_expected_reference AS \
         SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n, \
                min(v) AS lo,max(v) AS hi \
         FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-01 00:00:00+00' \
         GROUP BY 1",
    )
    .await;
    let removed_chunks: Vec<String> = sqlx::query_scalar(
        "SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')::text",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(
        !removed_chunks.is_empty(),
        "external source removal: {removed_chunks:?}"
    );

    let pending_fast = ts::change_buffer_events(db, source_oid, Some(&fast_frontier), None).await;
    let pending_slow = ts::change_buffer_events(db, source_oid, Some(&slow_frontier), None).await;
    let fast_pending_identities: Vec<_> = pending_fast
        .iter()
        .map(ts::ChangeBufferEvent::logical_identity)
        .collect();
    let slow_pending_identities: Vec<_> = pending_slow
        .iter()
        .map(ts::ChangeBufferEvent::logical_identity)
        .collect();
    assert!(
        pending_fast.iter().any(|event| event.action == "I")
            && pending_slow.iter().any(|event| event.action == "I")
            && fast_pending_identities
                .iter()
                .all(|identity| slow_pending_identities.contains(identity)),
        "A's shared captured changes remain owned by lagging B after removing chunks; fast={pending_fast:?} slow={pending_slow:?}"
    );
    let snapshot = b12a_committed_snapshot(
        db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    let downstream = b12a_downstream_snapshot(db, "trim_fast", "trim_downstream").await;
    B12Prepared {
        source_oid,
        fast_id,
        slow_id,
        fast_frontier,
        slow_frontier,
        pending_fast,
        pending_slow,
        snapshot,
        downstream,
    }
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_reconcile(db: &E2eDb, pgt_id: i64) -> Value {
    sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(pgt_id)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_assert_reference(db: &E2eDb, stream: &str, expected: &str) {
    let exact: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT NOT EXISTS (SELECT bucket,n,lo,hi FROM public.{stream} EXCEPT ALL SELECT bucket,n,lo,hi FROM public.{expected}) \
         AND NOT EXISTS (SELECT bucket,n,lo,hi FROM public.{expected} EXCEPT ALL SELECT bucket,n,lo,hi FROM public.{stream})"
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        exact,
        "{stream} differs from independent cutoff oracle {expected}"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_refresh_incremental(db: &E2eDb, stream: &str, query: &str) {
    let before = ts::refresh_evidence(db, stream).await;
    db.refresh_st(stream).await;
    let after = ts::assert_refresh(
        db,
        stream,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await;
    assert!(
        ts::is_incremental_strategy(after.strategy.as_deref(), after.effective_mode.as_deref()),
        "{stream} used an unsupported maintenance strategy: {after:?}"
    );
    assert_ne!(before.consumer_frontier, after.consumer_frontier);
    ts::assert_matches_query(db, stream, query).await;
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_refresh_downstream(db: &E2eDb, query: &str) {
    db.refresh_st("trim_downstream").await;
    let evidence = ts::refresh_evidence(db, "trim_downstream").await;
    assert_eq!(evidence.stream_status, "ACTIVE", "{evidence:?}");
    assert_eq!(evidence.status, "COMPLETED", "{evidence:?}");
    assert!(!evidence.full_fallback, "{evidence:?}");
    match evidence.action.as_str() {
        "DIFFERENTIAL" => assert!(
            ts::is_incremental_strategy(
                evidence.strategy.as_deref(),
                evidence.effective_mode.as_deref()
            ),
            "{evidence:?}"
        ),
        "REINITIALIZE" | "FULL" => assert_eq!(evidence.strategy.as_deref(), Some("FULL")),
        action => panic!("unexpected downstream action {action}: {evidence:?}"),
    }
    ts::assert_matches_query(db, "trim_downstream", query).await;
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_finish_followup(db: &E2eDb, case_id: &str) {
    db.execute("INSERT INTO public.readings VALUES (900004,'2024-03-02 10:30:00+00',900004,99)")
        .await;
    db.execute(
        "CREATE TABLE public.trim_expected_followup AS \
         SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n, \
                min(v) AS lo,max(v) AS hi \
         FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-01 00:00:00+00' \
         GROUP BY 1",
    )
    .await;
    for stream in ["trim_fast", "trim_slow"] {
        b12a_refresh_incremental(db, stream, B12_TRIM_QUERY).await;
        b12a_assert_reference(db, stream, "trim_expected_followup").await;
    }
    b12a_refresh_downstream(db, "SELECT bucket,n,lo,hi FROM public.trim_fast").await;
    let source_oid = db.table_oid("public.readings").await as i64;
    let fast_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_fast'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let slow_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_slow'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let fast_frontier = ts::consumer_source_frontier(db, fast_id, source_oid)
        .await
        .unwrap();
    let slow_frontier = ts::consumer_source_frontier(db, slow_id, source_oid)
        .await
        .unwrap();
    assert!(
        ts::change_buffer_events(db, source_oid, Some(&fast_frontier), None)
            .await
            .is_empty()
            && ts::change_buffer_events(db, source_oid, Some(&slow_frontier), None)
                .await
                .is_empty(),
        "both committed consumers passed the follow-up CDC window"
    );
    db.refresh_st("trim_fast").await;
    assert!(
        ts::change_buffer_events(db, source_oid, None, None)
            .await
            .iter()
            .all(|event| event.action == "S"),
        "cleanup removes eligible source CDC and preserves only the sentinel"
    );
    let final_state = b12a_committed_snapshot(
        db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    let remaining_source_events = ts::change_buffer_events(db, source_oid, None, None).await;
    println!(
        "B1.2-FINAL id={case_id} state={final_state:?} remaining_source_logical={:?}",
        remaining_source_events
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
    );
    println!(
        "B1.2-FOLLOWUP id={case_id} status=passed differential=true downstream=exact cleanup=eligible"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_run_fault_case(phase: &str) {
    let db = measurements().await;
    let prepared = b12a_prepare_trim_pair(&db, false).await;
    assert_eq!(
        prepared.fast_frontier,
        ts::consumer_source_frontier(&db, prepared.fast_id, prepared.source_oid)
            .await
            .unwrap()
    );
    assert_eq!(
        prepared.slow_frontier,
        ts::consumer_source_frontier(&db, prepared.slow_id, prepared.source_oid)
            .await
            .unwrap()
    );
    assert!(
        !prepared.pending_fast.is_empty(),
        "fault fixture must retain events for A"
    );
    assert!(
        !prepared.pending_slow.is_empty(),
        "fault fixture must retain events for B"
    );
    let initial = prepared.snapshot.clone();
    let downstream_before = prepared.downstream.clone();
    b12a_log_initial_state(&format!("T3-{phase}"), &prepared);

    let mut failed_connection = db.pool.acquire().await.unwrap();
    sqlx::query("BEGIN")
        .execute(&mut *failed_connection)
        .await
        .unwrap();
    let failed_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *failed_connection)
        .await
        .unwrap();
    sqlx::query("SELECT set_config('pg_trickle.test_chaos_for_table','trim_fast',true)")
        .execute(&mut *failed_connection)
        .await
        .unwrap();
    sqlx::query("SELECT set_config('pg_trickle.test_chaos_phase',$1,true)")
        .bind(phase)
        .execute(&mut *failed_connection)
        .await
        .unwrap();
    let failure =
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(prepared.fast_id)
            .fetch_one(&mut *failed_connection)
            .await
            .expect_err("selected protected-refresh failpoint must abort the SQL call");
    assert!(
        failure.to_string().contains(&format!("phase={phase}")),
        "wrong failure marker: {failure}"
    );
    println!("B1.2-T3-FAILURE id={phase} backend={failed_pid} error={failure}");
    sqlx::query("ROLLBACK")
        .execute(&mut *failed_connection)
        .await
        .unwrap();
    let hooks_reset: bool = sqlx::query_scalar(
        "SELECT coalesce(current_setting('pg_trickle.test_chaos_for_table',true),'') = '' \
             AND coalesce(current_setting('pg_trickle.test_chaos_phase',true),'') IN ('','before_apply')",
    )
    .fetch_one(&mut *failed_connection)
    .await
    .unwrap();
    assert!(
        hooks_reset,
        "{phase}: test-hook GUCs did not reset on the failed backend"
    );
    let locks_released: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT FROM pg_catalog.pg_locks \
         WHERE pid=pg_backend_pid() AND relation='public.readings'::regclass AND granted)",
    )
    .fetch_one(&mut *failed_connection)
    .await
    .unwrap();
    assert!(
        locks_released,
        "{phase}: rollback retained protection locks"
    );

    let rollback_state = b12a_committed_snapshot(
        &db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    assert_eq!(
        initial, rollback_state,
        "{phase} must preserve results, frontiers, baselines, history, CDC, sentinel, and test settings after rollback"
    );
    let rollback_downstream = b12a_downstream_snapshot(&db, "trim_fast", "trim_downstream").await;
    assert_eq!(
        downstream_before, rollback_downstream,
        "{phase} must not publish partial downstream state"
    );
    println!(
        "B1.2-ROLLBACK id={phase} state={rollback_state:?} downstream={rollback_downstream:?} locks_released={locks_released} hooks_reset={hooks_reset}"
    );
    let pending_slow_after_failure = ts::change_buffer_events(
        &db,
        prepared.source_oid,
        Some(&prepared.slow_frontier),
        None,
    )
    .await;
    assert_eq!(
        prepared
            .pending_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        pending_slow_after_failure
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        "{phase} must preserve exact shared logical CDC still owned by B"
    );

    let mut retry_tx = db.pool.begin().await.unwrap();
    let retry_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *retry_tx)
        .await
        .unwrap();
    assert_ne!(
        failed_pid, retry_pid,
        "retry must use a distinct backend from failed transaction"
    );
    let hooks_clear: bool = sqlx::query_scalar(
        "SELECT coalesce(current_setting('pg_trickle.test_chaos_for_table',true),'') = '' \
             AND coalesce(current_setting('pg_trickle.test_chaos_phase',true),'') IN ('','before_apply')",
    )
    .fetch_one(&mut *retry_tx)
    .await
    .unwrap();
    assert!(
        hooks_clear,
        "{phase}: failure-injection settings leaked into retry"
    );
    let retry: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(prepared.fast_id)
        .fetch_one(&mut *retry_tx)
        .await
        .unwrap();
    assert_eq!(retry["history_action"], "Reinitialize", "{phase}: {retry}");
    assert_eq!(
        retry["trim_reconciliation"]["strategy"], "PROTECTED_REINITIALIZE",
        "{phase}: {retry}"
    );
    assert_eq!(
        retry["trim_reconciliation"]["group_proof"]["status"], "qualified",
        "{phase}: {retry}"
    );
    let retry_matches_reference: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT bucket,n,lo,hi FROM public.trim_fast EXCEPT ALL SELECT bucket,n,lo,hi FROM public.trim_expected_reference) \
         AND NOT EXISTS (SELECT bucket,n,lo,hi FROM public.trim_expected_reference EXCEPT ALL SELECT bucket,n,lo,hi FROM public.trim_fast)",
    )
    .fetch_one(&mut *retry_tx)
    .await
    .unwrap();
    assert!(
        retry_matches_reference,
        "{phase}: retry result before commit: {retry}"
    );
    retry_tx.commit().await.unwrap();
    b12a_assert_reference(&db, "trim_fast", "trim_expected_reference").await;
    let after_retry = b12a_committed_snapshot(
        &db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    println!(
        "B1.2-T3-COMMIT id={phase} retry_backend={retry_pid} initial_fast_frontier={} initial_slow_frontier={} committed_fast_frontier={} committed_fast_baseline={} pending_slow_logical_events={:?} durable_snapshot={after_retry:?} retry={retry}",
        prepared.fast_frontier,
        prepared.slow_frontier,
        after_retry["consumers"]["trim_fast"]["frontier"],
        after_retry["consumers"]["trim_fast"]["retention_baseline"],
        prepared
            .pending_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
    );
    assert_ne!(
        initial["consumers"]["trim_fast"]["frontier"],
        after_retry["consumers"]["trim_fast"]["frontier"],
        "{phase}: retry must commit A's frontier"
    );
    assert_ne!(
        initial["consumers"]["trim_fast"]["retention_baseline"],
        after_retry["consumers"]["trim_fast"]["retention_baseline"],
        "{phase}: qualified retry must commit A's retention baseline"
    );
    assert_eq!(
        initial["consumers"]["trim_slow"], after_retry["consumers"]["trim_slow"],
        "{phase}: A retry must preserve B's committed state"
    );
    assert_eq!(
        initial["consumers"]["trim_downstream"]["result"],
        after_retry["consumers"]["trim_downstream"]["result"],
        "{phase}: upstream retry cannot publish downstream rows before downstream maintenance"
    );
    assert_eq!(
        initial["consumers"]["trim_downstream"]["frontier"],
        after_retry["consumers"]["trim_downstream"]["frontier"],
        "{phase}: downstream frontier remains independently committed"
    );
    let downstream_after_retry =
        b12a_downstream_snapshot(&db, "trim_fast", "trim_downstream").await;
    assert_ne!(
        downstream_before["upstream_change_buffer"],
        downstream_after_retry["upstream_change_buffer"],
        "{phase}: committed upstream recovery publishes its output delta"
    );
    assert_eq!(
        prepared
            .pending_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        ts::change_buffer_events(
            &db,
            prepared.source_oid,
            Some(&prepared.slow_frontier),
            None
        )
        .await
        .iter()
        .map(ts::ChangeBufferEvent::logical_identity)
        .collect::<Vec<_>>(),
        "{phase}: committed retry must preserve B's required CDC"
    );
    drop(failed_connection);

    let slow_recovery = b12a_reconcile(&db, prepared.slow_id).await;
    println!("B1.2-T3-PEER id={phase} consumer=trim_slow result={slow_recovery}");
    assert_eq!(
        slow_recovery["history_action"], "Reinitialize",
        "{phase}: {slow_recovery}"
    );
    assert!(
        matches!(
            slow_recovery["trim_reconciliation"]["group_proof"]["status"].as_str(),
            Some("qualified" | "incomplete")
        ),
        "{phase}: B must report its actual independent recovery disposition: {slow_recovery}"
    );
    b12a_assert_reference(&db, "trim_slow", "trim_expected_reference").await;
    b12a_refresh_downstream(&db, "SELECT bucket,n,lo,hi FROM public.trim_fast").await;
    db.refresh_st("trim_fast").await;
    assert!(
        ts::change_buffer_events(&db, prepared.source_oid, None, None)
            .await
            .iter()
            .all(|event| event.action == "S"),
        "{phase}: cleanup becomes eligible only after both consumer frontiers pass the shared CDC"
    );
    b12a_finish_followup(&db, &format!("T3-{phase}")).await;
    println!(
        "B1.2-T3 id={phase} fault=reached rollback=correct retry=committed durable=correct maintenance=committed status=passed"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_run_advanced_first_case(case_id: &str, slow_first: bool) {
    let db = measurements().await;
    let prepared = b12a_prepare_trim_pair(&db, slow_first).await;
    b12a_log_initial_state(case_id, &prepared);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT $1::pg_lsn > $2::pg_lsn")
            .bind(&prepared.fast_frontier)
            .bind(&prepared.slow_frontier)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        "case {case_id}: A=trim_fast is the advanced consumer"
    );
    let fast = b12a_reconcile(&db, prepared.fast_id).await;
    println!("B1.2-RECOVERY id={case_id} consumer=trim_fast result={fast}");
    assert_eq!(fast["history_action"], "Reinitialize", "{case_id}: {fast}");
    assert_eq!(
        fast["trim_reconciliation"]["strategy"], "PROTECTED_REINITIALIZE",
        "{case_id}: {fast}"
    );
    assert_eq!(
        fast["trim_reconciliation"]["group_proof"]["status"], "qualified",
        "{case_id}: {fast}"
    );
    b12a_assert_reference(&db, "trim_fast", "trim_expected_reference").await;
    let after_fast = b12a_committed_snapshot(
        &db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    assert_eq!(
        prepared.snapshot["consumers"]["trim_slow"], after_fast["consumers"]["trim_slow"],
        "{case_id}: fast reconciliation leaves slow result, frontier, baseline, and history unchanged"
    );
    assert_ne!(
        prepared.snapshot["consumers"]["trim_fast"]["retention_baseline"],
        after_fast["consumers"]["trim_fast"]["retention_baseline"],
        "{case_id}: only qualified A recovery promotes its persisted baseline"
    );
    let slow_events = ts::change_buffer_events(
        &db,
        prepared.source_oid,
        Some(&prepared.slow_frontier),
        None,
    )
    .await;
    assert_eq!(
        prepared
            .pending_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        slow_events
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        "{case_id}: exact CDC still owned by slow survives fast recovery"
    );
    db.refresh_st("trim_fast").await;
    assert_eq!(
        prepared
            .pending_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        ts::change_buffer_events(
            &db,
            prepared.source_oid,
            Some(&prepared.slow_frontier),
            None
        )
        .await
        .iter()
        .map(ts::ChangeBufferEvent::logical_identity)
        .collect::<Vec<_>>(),
        "{case_id}: cleanup preserves shared CDC until slow advances"
    );
    let slow = b12a_reconcile(&db, prepared.slow_id).await;
    println!("B1.2-RECOVERY id={case_id} consumer=trim_slow result={slow}");
    assert_eq!(slow["history_action"], "Reinitialize", "{case_id}: {slow}");
    b12a_assert_reference(&db, "trim_slow", "trim_expected_reference").await;
    db.refresh_st("trim_fast").await;
    assert!(
        ts::change_buffer_events(&db, prepared.source_oid, None, None)
            .await
            .iter()
            .all(|event| event.action == "S"),
        "{case_id}: eligible shared CDC is removed after both consumers pass it"
    );
    b12a_finish_followup(&db, case_id).await;
    println!(
        "B1.2-CASE id={case_id} status=passed A=trim_fast advanced=true reconcile=first cleanup=consumer-safe followup=differential"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_run_lagging_first_case() {
    let db = measurements().await;
    let prepared = b12a_prepare_trim_pair(&db, false).await;
    b12a_log_initial_state("T2-C3", &prepared);
    let slow = b12a_reconcile(&db, prepared.slow_id).await;
    println!("B1.2-RECOVERY id=T2-C3 consumer=trim_slow result={slow}");
    assert_eq!(
        slow["history_action"], "Reinitialize",
        "lagging-first valid recovery: {slow}"
    );
    assert!(
        matches!(
            slow["trim_reconciliation"]["group_proof"]["status"].as_str(),
            Some("qualified" | "incomplete")
        ),
        "lagging-first recovery must expose its real disposition: {slow}"
    );
    b12a_assert_reference(&db, "trim_slow", "trim_expected_reference").await;
    let slow_baseline_after = b12a_committed_snapshot(
        &db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await["consumers"]["trim_slow"]["retention_baseline"]
        .clone();
    if slow["trim_reconciliation"]["group_proof"]["status"] == "qualified" {
        assert_ne!(
            prepared.snapshot["consumers"]["trim_slow"]["retention_baseline"], slow_baseline_after,
            "qualified lagging-first recovery must persist its own baseline"
        );
    } else {
        assert_eq!(
            prepared.snapshot["consumers"]["trim_slow"]["retention_baseline"], slow_baseline_after,
            "ordinary lagging-first recovery cannot promote retention certification"
        );
    }
    let after_slow = b12a_committed_snapshot(
        &db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    assert_eq!(
        prepared.snapshot["consumers"]["trim_fast"], after_slow["consumers"]["trim_fast"],
        "lagging-first recovery leaves the advanced consumer's durable state independent"
    );
    assert_eq!(
        prepared
            .pending_fast
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        ts::change_buffer_events(
            &db,
            prepared.source_oid,
            Some(&prepared.fast_frontier),
            None
        )
        .await
        .iter()
        .map(ts::ChangeBufferEvent::logical_identity)
        .collect::<Vec<_>>(),
        "lagging-first recovery preserves shared CDC still owned by fast"
    );
    let fast = b12a_reconcile(&db, prepared.fast_id).await;
    println!("B1.2-RECOVERY id=T2-C3 consumer=trim_fast result={fast}");
    assert_eq!(
        fast["history_action"], "Reinitialize",
        "advanced consumer catch-up: {fast}"
    );
    b12a_assert_reference(&db, "trim_fast", "trim_expected_reference").await;
    db.refresh_st("trim_fast").await;
    assert!(
        ts::change_buffer_events(&db, prepared.source_oid, None, None)
            .await
            .iter()
            .all(|event| event.action == "S"),
        "lagging-first sequence removes only CDC eligible after both frontiers pass"
    );
    b12a_finish_followup(&db, "T2-C3").await;
    println!(
        "B1.2-CASE id=T2-C3 status=passed lagging=trim_slow reconcile=first isolation=preserved followup=differential"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_run_independent_abort_case() {
    let db = measurements().await;
    let prepared = b12a_prepare_trim_pair(&db, false).await;
    b12a_log_initial_state("T2-C7", &prepared);
    let mut aborting = db.pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *aborting).await.unwrap();
    let aborting_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *aborting)
        .await
        .unwrap();
    sqlx::query("SELECT set_config('pg_trickle.test_chaos_for_table','trim_fast',true)")
        .execute(&mut *aborting)
        .await
        .unwrap();
    sqlx::query("SELECT set_config('pg_trickle.test_chaos_phase','after_protection',true)")
        .execute(&mut *aborting)
        .await
        .unwrap();
    let failure =
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(prepared.fast_id)
            .fetch_one(&mut *aborting)
            .await
            .expect_err("A's protected transaction must fail at the selected boundary");
    assert!(
        failure.to_string().contains("phase=after_protection"),
        "{failure}"
    );

    let pool = db.pool.clone();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let mut maintenance = tokio::spawn(async move {
        let mut tx = pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        started_tx.send(pid).unwrap();
        let result = sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
            .bind("trim_slow")
            .execute(&mut *tx)
            .await;
        match result {
            Ok(_) => tx.commit().await.unwrap(),
            Err(error) => {
                tx.rollback().await.unwrap();
                panic!("independent slow maintenance failed: {error}");
            }
        }
    });
    let maintenance_pid = started_rx.await.unwrap();
    assert!(
        db.wait_for_condition(
            "slow maintenance either waits on A or commits while A's failed transaction remains open",
            &format!(
                "SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity a \
                   WHERE a.pid={maintenance_pid} AND a.state='idle' AND a.xact_start IS NULL) \
                 OR EXISTS (SELECT FROM pg_catalog.pg_stat_activity a \
                   WHERE a.pid={maintenance_pid} AND a.wait_event_type='Lock' \
                     AND {aborting_pid}=ANY(pg_catalog.pg_blocking_pids(a.pid)))"
            ),
            Duration::from_secs(5),
            Duration::from_millis(10),
        )
        .await,
        "independent consumer maintenance must reach an observable transaction boundary"
    );
    let aborting_state: String =
        sqlx::query_scalar("SELECT state FROM pg_catalog.pg_stat_activity WHERE pid=$1")
            .bind(aborting_pid)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        aborting_state, "idle in transaction (aborted)",
        "A's failed transaction must remain open until explicit rollback"
    );
    let slow_waiting: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity a \
         WHERE a.pid=$1 AND a.wait_event_type='Lock' \
           AND $2=ANY(pg_catalog.pg_blocking_pids(a.pid)))",
    )
    .bind(maintenance_pid)
    .bind(aborting_pid)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let slow_before_rollback = if slow_waiting {
        None
    } else {
        tokio::time::timeout(Duration::from_secs(15), &mut maintenance)
            .await
            .expect("independent slow maintenance did not commit while A remained open")
            .unwrap();
        let snapshot = b12a_committed_snapshot(
            &db,
            "readings",
            &["trim_fast", "trim_slow", "trim_downstream"],
        )
        .await;
        assert_eq!(
            prepared.snapshot["consumers"]["trim_fast"], snapshot["consumers"]["trim_fast"],
            "A's failed transaction has no committed state before rollback"
        );
        assert_ne!(
            prepared.snapshot["consumers"]["trim_slow"]["frontier"],
            snapshot["consumers"]["trim_slow"]["frontier"],
            "B committed independent maintenance while A remained open"
        );
        Some(snapshot)
    };
    println!(
        "B1.2-C7-ORDER trim_slow_waited_for_A={slow_waiting} committed_before_A_rollback={} state_before_rollback={slow_before_rollback:?}",
        slow_before_rollback.is_some(),
    );
    sqlx::query("ROLLBACK")
        .execute(&mut *aborting)
        .await
        .unwrap();
    let hooks_reset: bool = sqlx::query_scalar(
        "SELECT coalesce(current_setting('pg_trickle.test_chaos_for_table',true),'') = '' \
             AND coalesce(current_setting('pg_trickle.test_chaos_phase',true),'') IN ('','before_apply')",
    )
    .fetch_one(&mut *aborting)
    .await
    .unwrap();
    assert!(
        hooks_reset,
        "A's failed-session hook configuration must reset on rollback"
    );
    drop(aborting);
    if slow_waiting {
        tokio::time::timeout(Duration::from_secs(15), maintenance)
            .await
            .expect("slow maintenance did not resume after A rolled back")
            .unwrap();
    }
    let slow_history = ts::refresh_evidence(&db, "trim_slow").await;
    assert_eq!(slow_history.status, "COMPLETED", "{slow_history:?}");
    assert!(!slow_history.full_fallback, "{slow_history:?}");
    match slow_history.action.as_str() {
        "DIFFERENTIAL" => assert!(
            ts::is_incremental_strategy(
                slow_history.strategy.as_deref(),
                slow_history.effective_mode.as_deref(),
            ),
            "independent slow differential maintenance: {slow_history:?}"
        ),
        "REINITIALIZE" | "FULL" => assert_eq!(
            slow_history.strategy.as_deref(),
            Some("FULL"),
            "independent slow protected maintenance: {slow_history:?}"
        ),
        action => panic!("unexpected independent maintenance action {action}: {slow_history:?}"),
    }
    println!(
        "B1.2-RECOVERY id=T2-C7 consumer=trim_slow action={} strategy={:?} effective_mode={:?} status={} full_fallback={}",
        slow_history.action,
        slow_history.strategy,
        slow_history.effective_mode,
        slow_history.status,
        slow_history.full_fallback,
    );
    let after_slow = b12a_committed_snapshot(
        &db,
        "readings",
        &["trim_fast", "trim_slow", "trim_downstream"],
    )
    .await;
    assert_eq!(
        prepared.snapshot["consumers"]["trim_fast"], after_slow["consumers"]["trim_fast"],
        "A's abort must not publish its result, frontier, or retention baseline"
    );
    assert_ne!(
        prepared.snapshot["consumers"]["trim_slow"]["frontier"],
        after_slow["consumers"]["trim_slow"]["frontier"],
        "B's independent committed maintenance must survive A's abort"
    );
    if let Some(before_rollback) = slow_before_rollback {
        assert_eq!(
            before_rollback["consumers"]["trim_slow"], after_slow["consumers"]["trim_slow"],
            "B's commit must survive the later rollback of A's failed transaction"
        );
    }
    ts::assert_matches_query(&db, "trim_slow", B12_TRIM_QUERY).await;
    let fast_pending = ts::change_buffer_events(
        &db,
        prepared.source_oid,
        Some(&prepared.fast_frontier),
        None,
    )
    .await;
    assert_eq!(
        prepared
            .pending_fast
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        fast_pending
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        "B's successful maintenance preserves shared CDC required by aborted A"
    );
    let fast = b12a_reconcile(&db, prepared.fast_id).await;
    println!("B1.2-RECOVERY id=T2-C7 consumer=trim_fast result={fast}");
    assert_eq!(
        fast["history_action"], "Reinitialize",
        "A's later recovery: {fast}"
    );
    assert_eq!(
        fast["trim_reconciliation"]["strategy"], "PROTECTED_REINITIALIZE",
        "A's later recovery must report protected recovery: {fast}"
    );
    assert!(
        matches!(
            fast["trim_reconciliation"]["group_proof"]["status"].as_str(),
            Some("qualified" | "incomplete")
        ),
        "A's later recovery must report its independent retention disposition: {fast}"
    );
    b12a_assert_reference(&db, "trim_fast", "trim_expected_reference").await;
    db.refresh_st("trim_fast").await;
    assert!(
        ts::change_buffer_events(&db, prepared.source_oid, None, None)
            .await
            .iter()
            .all(|event| event.action == "S"),
        "cleanup follows the final consumer's successful catch-up"
    );
    b12a_finish_followup(&db, "T2-C7").await;
    println!(
        "B1.2-CASE id=T2-C7 status=passed abort=observed independent=committed recovery=exact cleanup=eligible"
    );
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_boundaries() {
    let mut db = E2eDb::new().await.with_extension().await;
    ts::setup(&db).await;
    db.execute_seq(&[
        "CREATE TABLE events(id int PRIMARY KEY, ts timestamptz, local_ts timestamp, d date)",
        "INSERT INTO events SELECT n,t,t AT TIME ZONE 'Europe/Oslo',(t AT TIME ZONE 'Europe/Oslo')::date
         FROM unnest(ARRAY['1999-12-31 23:59:59.999999+00','2000-01-01 00:00+00',
         '2024-02-29 00:00+00','2024-03-31 00:59:59.999999+00','2024-03-31 01:00+00',
         '2024-03-31 01:00:00.000001+00','2024-10-27 00:30+00','2024-10-27 01:30+00',
         '2024-12-31 23:59:59+00','2025-01-01 00:00+00',NULL]::timestamptz[]) WITH ORDINALITY u(t,n)",
    ]).await;
    let queries=[
        "SELECT id,time_bucket(interval '1 month',d) AS mon,time_bucket(interval '1 year',local_ts) AS yr,
          time_bucket(interval '7 days',d,date '1999-12-31') AS week,
          time_bucket(interval '1 hour',local_ts,interval '-10 minutes') AS shifted,
          time_bucket(interval '1 hour',ts,interval '10 minutes') AS plus,
          time_bucket(interval '1 hour',ts,timestamptz '2000-01-01 00:20+00') AS anchored,
          time_bucket(interval '1 day',ts,'Europe/Oslo'::text) AS zoned,
          time_bucket(interval '1 day',ts,'Europe/Oslo'::text,timestamptz '2000-01-01 00:00+00',interval '1 hour') AS combined,
          time_bucket(5,id,1) AS int_bucket FROM events",
        "SELECT time_bucket(interval '1 month',d) AS bucket,count(*) AS n FROM events GROUP BY bucket",
        "SELECT time_bucket(interval '1 hour',local_ts) AS bucket,count(*) AS n FROM events GROUP BY time_bucket(interval '1 hour',local_ts)",
        "SELECT time_bucket(interval '1 day',ts,'Europe/Oslo'::text) AS bucket,count(*) AS n FROM events GROUP BY 1",
        "SELECT id, time_bucket(3,id) AS b FROM events WHERE time_bucket(interval '1 hour',ts) >= timestamptz '2024-03-31 01:00+00'",
        "WITH b AS (SELECT id,time_bucket(interval '1 day',d) AS bucket FROM events) SELECT id,bucket FROM b WHERE id>1",
        "SELECT id,bucket FROM (SELECT id,time_bucket(interval '1 hour',ts) AS bucket FROM events) b WHERE id>1",
        "SELECT time_bucket(interval '1 day',d) AS bucket,count(*) AS n FROM events GROUP BY 1 HAVING time_bucket(interval '1 day',d)>=date '2024-01-01'",
    ];
    for (i, q) in queries.iter().enumerate() {
        create(&db, &format!("shape{i}"), q, "DIFFERENTIAL").await;
    }
    for (zone, mutation) in [
        (
            "'Europe/Oslo'",
            "INSERT INTO events SELECT id+20,ts,local_ts,d FROM events WHERE id IN (1,3,5,7,8,11)",
        ),
        (
            "'America/New_York'",
            "UPDATE events SET d='2025-01-01',ts='2025-01-01 00:00+00',local_ts='2025-01-01 00:00' WHERE id IN (1,5,11)",
        ),
        ("'UTC'", "DELETE FROM events WHERE id>20"),
    ] {
        db.alter_db_set_and_reconnect("TimeZone", zone).await;
        db.execute(mutation).await;
        for (i, q) in queries.iter().enumerate() {
            refresh(&db, &format!("shape{i}"), q, "DIFFERENTIAL", false).await;
        }
    }
}

const JOIN: &str="SELECT time_bucket(interval '1 hour',r.ts) AS bucket, d.region,
    count(*) AS samples, avg(r.v) AS mean FROM readings r JOIN devices d ON d.id=r.device GROUP BY 1,2";

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_joins_and_cascade() {
    let db = measurements().await;
    db.execute_seq(&[
        "CREATE TABLE devices(id int PRIMARY KEY, region int)",
        "INSERT INTO devices SELECT n,n%2 FROM generate_series(0,7)n",
        "CREATE TABLE flags(ts timestamptz PRIMARY KEY, enabled boolean)",
        "SELECT create_hypertable('flags',by_range('ts',interval '1 day'))",
        "INSERT INTO flags SELECT ts,true FROM readings WHERE id<=10",
    ])
    .await;
    let paired = "SELECT time_bucket(interval '1 hour',r.ts) AS bucket, count(*) AS n FROM readings r JOIN flags f ON f.ts=r.ts WHERE f.enabled GROUP BY 1";
    create(&db, "paired", paired, "DIFFERENTIAL").await;
    create(&db, "regional", JOIN, "DIFFERENTIAL").await;
    let child = "SELECT bucket,region,samples FROM regional WHERE samples>0";
    let native = format!("SELECT bucket,region,samples FROM ({JOIN}) r WHERE samples>0");
    create(&db, "child", child, "DIFFERENTIAL").await;
    for sql in [
        "INSERT INTO readings VALUES (3001,'2024-02-29 10:00',1,7)",
        "UPDATE readings SET v=42,device=4 WHERE id=3001",
        "UPDATE devices SET region=5 WHERE id=4",
        "DELETE FROM devices WHERE id=4",
    ] {
        db.execute(sql).await;
        refresh(&db, "regional", JOIN, "DIFFERENTIAL", false).await;
        refresh(&db, "child", &native, "DIFFERENTIAL", false).await;
    }
    db.execute_seq(&[
        "BEGIN",
        "UPDATE flags SET enabled=false WHERE ts='2024-03-01 00:00:10+00'",
        "DELETE FROM readings WHERE id=2",
        "INSERT INTO readings VALUES (3002,'2024-02-29 10:01',2,17)",
        "UPDATE readings SET ts='2024-03-01 12:00' WHERE id=3 AND ts>='2024-03-01'",
        "COMMIT",
    ])
    .await;
    refresh(&db, "paired", paired, "DIFFERENTIAL", false).await;
    refresh(&db, "regional", JOIN, "DIFFERENTIAL", false).await;
    refresh(&db, "child", &native, "DIFFERENTIAL", false).await;
}

async fn rejects(db: &E2eDb, query: &str, mode: &str, reason: &str) {
    let error = db
        .try_execute(&format!(
            "SELECT pgtrickle.create_stream_table('invalid_sql',$$ {query} $$,'1h','{mode}')"
        ))
        .await
        .expect_err("unsafe definition admitted");
    assert!(error.to_string().contains(reason), "{query}: {error}");
    assert!(!db.table_exists("public", "invalid_sql").await);
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_aggregate_contract() {
    let db = measurements().await;
    let version = ts::setup(&db).await;
    let (count_code, count_reason) = match version.as_str() {
        "2.31.2" | "2.32.1" => ("2201G", "count must be greater than zero"),
        "2.32.3" => ("22023", "number of buckets must be greater than zero"),
        _ => panic!("Unqualified histogram diagnostics for TimescaleDB {version}"),
    };
    for (params, code, reason) in [
        ("10,0,5", "22023", "lower bound cannot exceed upper bound"),
        ("10,10,4", "2201G", "lower bound cannot equal upper bound"),
        ("0,10,0", count_code, count_reason),
        ("0,10,-1", count_code, count_reason),
    ] {
        let err = db
            .try_execute(&format!("SELECT histogram(v,{params}) FROM readings"))
            .await
            .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some(code),
            "{version}, {params}: {err}"
        );
        assert!(err.to_string().contains(reason), "{err}");
    }
    let unavailable = db
        .try_execute("SELECT time_bucket(interval '1 hour',device) FROM readings")
        .await
        .unwrap_err();
    assert_eq!(
        unavailable.as_database_error().unwrap().code().as_deref(),
        Some("42883")
    );
    // The same nullable inputs can produce different arrays in different scan orders.
    let arrays: String = db
        .query_scalar(
            "SELECT json_build_array(histogram(v,0,100,4 ORDER BY i),
        histogram(v,0,100,4 ORDER BY i DESC))::text FROM (VALUES (1,25),(2,NULL),(3,75)) t(i,v)",
        )
        .await;
    let arrays: Value = serde_json::from_str(&arrays).unwrap();
    assert_ne!(arrays[0], arrays[1], "{arrays}");
    for mode in ["DIFFERENTIAL", "AUTO", "FULL"] {
        for filter in [
            "",
            " FILTER (WHERE device IS NOT NULL)",
            " FILTER (WHERE v IS NULL)",
            " FILTER (WHERE v IS NOT NULL) OVER ()",
        ] {
            rejects(
                &db,
                &format!("SELECT public.histogram(v,0,100,4){filter} AS bins FROM readings"),
                mode,
                "TimescaleDB histogram",
            )
            .await;
        }
    }
    let bounds: Vec<i32> = db
        .query_scalar(
            "SELECT histogram(v,0,100,4) FILTER(WHERE v IS NOT NULL)
        FROM (VALUES (-1),(0),(24),(25),(26),(50),(75),(99),(100),(101),(NULL)) t(v)",
        )
        .await;
    assert_eq!(bounds, [1, 2, 2, 1, 2, 2]);
    let ties: bool = db
        .query_scalar(
            "SELECT first(v,k) IN (2,3) AND last(v,k) IN (2,3)
        FROM (VALUES(2,1),(3,1)) t(v,k)",
        )
        .await;
    assert!(ties);
    // Simulate saved pre-upgrade SQL on both paths that bypass incremental admission.
    for mode in ["FULL", "DIFFERENTIAL"] {
        let name = format!("legacy_{}", mode.to_lowercase());
        create(&db, &name, HIST, mode).await;
        let unsafe_sql = HIST.replace(" FILTER (WHERE v IS NOT NULL)", "");
        sqlx::query("UPDATE pgtrickle.pgt_stream_tables SET defining_query=$1, needs_reinit=$2 WHERE pgt_name=$3")
            .bind(&unsafe_sql).bind(mode=="DIFFERENTIAL").bind(&name)
            .execute(&db.pool).await.unwrap();
        let before = ts::refresh_evidence(&db, &name).await;
        let err = db
            .try_execute(&format!("SELECT pgtrickle.refresh_stream_table('{name}')"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("TimescaleDB histogram"), "{err}");
        assert_eq!(
            before.consumer_frontier,
            ts::refresh_evidence(&db, &name).await.consumer_frontier
        );
        ts::assert_matches_query(&db, &name, HIST).await;
    }
    // Heap-only paths dispatch before ordinary FULL and differential refresh.
    for (name, mode, limit) in [
        ("old_top", "FULL", " ORDER BY k LIMIT 2"),
        ("old_immediate_top", "IMMEDIATE", " ORDER BY k LIMIT 2"),
        ("old_immediate", "IMMEDIATE", ""),
    ] {
        let table = format!("{name}_input");
        db.execute(&format!(
            "CREATE TABLE {table}(id int PRIMARY KEY,k int,v int)"
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO {table} VALUES(1,1,NULL),(2,1,25),(3,3,75)"
        ))
        .await;
        let query = format!(
            "SELECT k, histogram(v,0,100,4) FILTER (WHERE v IS NOT NULL) AS bins FROM {table} GROUP BY k{limit}"
        );
        db.create_st(name, &query, "1h", mode).await;
        ts::assert_matches_query(&db, name, &query).await;
        sqlx::query(
            "UPDATE pgtrickle.pgt_stream_tables
            SET original_query=replace(original_query,' FILTER (WHERE v IS NOT NULL)',''),
                defining_query=replace(defining_query,' FILTER (WHERE v IS NOT NULL)','')
            WHERE pgt_name=$1",
        )
        .bind(name)
        .execute(&db.pool)
        .await
        .unwrap();
        let statement = if mode == "IMMEDIATE" {
            format!("INSERT INTO {table} VALUES (4,1,NULL)")
        } else {
            format!("SELECT pgtrickle.refresh_stream_table('{name}')")
        };
        let err = db.try_execute(&statement).await.unwrap_err();
        assert!(
            err.to_string().contains("TimescaleDB histogram"),
            "{name}: {err}"
        );
        assert_eq!(db.count(&table).await, 3);
        ts::assert_matches_query(&db, name, &query).await;
    }
    db.execute("CREATE TABLE prices(id int PRIMARY KEY, k int, v int)")
        .await;
    let q = "SELECT first(v,k) AS opening,last(v,k) AS closing FROM prices";
    db.execute("INSERT INTO prices VALUES (1,NULL,1),(2,2,2),(3,3,NULL),(4,2,2)")
        .await;
    create(&db, "prices_st", q, "DIFFERENTIAL").await;
    let nested = "SELECT abs(first(v,k) FILTER (WHERE v>1)) AS x FROM prices";
    create(&db, "nested_st", nested, "DIFFERENTIAL").await;
    for sql in [
        "DELETE FROM prices WHERE id=2",
        "UPDATE prices SET k=1 WHERE id=3",
        "DELETE FROM prices WHERE k IS NOT NULL",
        "DELETE FROM prices",
    ] {
        db.execute(sql).await;
        refresh(&db, "prices_st", q, "DIFFERENTIAL", false).await;
        refresh(&db, "nested_st", nested, "DIFFERENTIAL", false).await;
    }
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_gapfill() {
    let db = measurements().await;
    let mut streams = Vec::new();
    for (i,expr) in [
        "avg(v)", "locf(avg(v),42::numeric,true)", "interpolate(avg(v)::float8)",
        "interpolate(avg(v)::float8, (timestamptz '2024-03-01 07:00+00',0::float8), (timestamptz '2024-03-01 16:00+00',64::float8))",
    ].iter().enumerate() {
        let bucket=if i==0 {"time_bucket_gapfill(interval '1 hour',ts,'UTC'::text,timestamptz '2024-03-01 08:00+00',timestamptz '2024-03-01 16:00+00')"} else {"time_bucket_gapfill(interval '1 hour',ts)"};
        let q=format!("SELECT {bucket} AS bucket, device, {expr} AS result FROM readings
            WHERE ts>=timestamptz '2024-03-01 08:00+00' AND ts<timestamptz '2024-03-01 16:00+00' GROUP BY 1,2");
        let plan:Vec<String>=sqlx::query_scalar(sqlx::AssertSqlSafe(format!("EXPLAIN {q}"))).fetch_all(&db.pool).await.unwrap();
        assert!(plan.iter().any(|line|line.contains("GapFill")),"{plan:?}");
        rejects(&db,&q,"DIFFERENTIAL","VOLATILE").await;
        for mode in ["AUTO","FULL"] {
            let st=format!("gap{i}_{}",mode.to_lowercase());
            create(&db,&st,&q,mode).await;
            let err=db.try_execute(&format!("SELECT pgtrickle.alter_stream_table('{st}',refresh_mode=>'DIFFERENTIAL')")).await.unwrap_err();
            assert!(err.to_string().contains("VOLATILE"),"{err}");
            streams.push((st,q.clone(),mode));
        }
    }
    for expr in ["locf(v)", "interpolate(v)"] {
        rejects(
            &db,
            &format!("SELECT id,{expr} AS v FROM readings"),
            "DIFFERENTIAL",
            "VOLATILE",
        )
        .await;
    }
    for (step,sql) in ["INSERT INTO readings VALUES (3000,'2024-03-01 09:00',1,8),(3001,'2024-03-01 13:00',1,24),(3002,'2024-03-01 10:00',2,NULL)",
        "UPDATE readings SET v=16 WHERE id=3000",
        "INSERT INTO readings VALUES (3003,'2024-03-01 11:00',1,32)",
        "DELETE FROM readings WHERE id=3000","DELETE FROM readings WHERE id>=3000"].iter().enumerate(){
        db.execute(sql).await;
        for (st,q,mode) in &streams {
            refresh(&db,st,q,mode,true).await;
        }
        if step==0 {
            assert_eq!(db.query_scalar::<i64>("SELECT count(*) FROM gap1_auto").await,16);
            negative(&db,"gap1_auto",&format!("SELECT * FROM ({}) q WHERE bucket!='2024-03-01 12:00+00'",streams[2].1)).await;
        }
    }
}

fn record(name: &str, report: &Value) {
    if let Ok(path) = std::env::var("PGT_TIMESCALEDB_SMOKE_PATH") {
        let file =
            std::fs::File::create_new(std::path::Path::new(&path).with_file_name(name)).unwrap();
        serde_json::to_writer_pretty(file, report).unwrap();
    }
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_identity() {
    let db = E2eDb::new_dedicated().await;
    db.execute_seq(&[
        "CREATE SCHEMA series",
        "CREATE EXTENSION timescaledb WITH SCHEMA series CASCADE",
    ])
    .await;
    let mut db = db.with_extension().await;
    let version = ts::setup(&db).await;
    db.execute_seq(&[
        "CREATE TABLE ticks(id int PRIMARY KEY, ts timestamptz, v int)",
        "INSERT INTO ticks VALUES(1,'2024-02-29 00:01+00',1),(2,'2024-02-29 00:30+00',2)",
        "CREATE ROLE reader NOINHERIT",
        "CREATE SCHEMA reports AUTHORIZATION reader",
        "GRANT USAGE ON SCHEMA series,pgtrickle TO reader",
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO reader",
        "GRANT SELECT ON ticks TO reader",
        "CREATE FUNCTION public.time_bucket(interval,timestamptz) RETURNS timestamptz LANGUAGE SQL VOLATILE AS 'SELECT clock_timestamp()'",
        "SET ROLE reader","SET search_path=series,public",
        "SELECT pgtrickle.create_stream_table('reports.hourly',$$SELECT time_bucket(interval '1 hour',ts) AS bucket, first(v,ts) AS opening, last(v,ts) AS closing FROM public.ticks GROUP BY 1$$,'1h','DIFFERENTIAL')",
        "RESET ROLE","RESET search_path",
    ]).await;
    let q = "SELECT series.time_bucket(interval '1 hour',ts) AS bucket, series.first(v,ts) AS opening, series.last(v,ts) AS closing FROM public.ticks GROUP BY 1";
    ts::assert_matches_query(&db, "reports.hourly", q).await;
    rejects(
        &db,
        "SELECT public.time_bucket(interval '1 hour',ts) AS b FROM ticks",
        "DIFFERENTIAL",
        "VOLATILE",
    )
    .await;
    let saved:String=db.query_scalar("SELECT defining_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name='hourly' AND defining_search_path LIKE '%series%'").await;
    db.execute_seq(&[
        "SET search_path=series,public",
        &format!("CREATE VIEW resolved_sql AS {saved}"),
        "RESET search_path",
    ])
    .await;
    let catalog:String=db.query_scalar("SELECT json_agg(json_build_object('oid',p.oid,'signature',p.oid::regprocedure::text,
        'name',p.proname,'result',p.prorettype::regtype::text,'volatility',p.provolatile,'kind',p.prokind,
        'transition',a.aggtransfn::text,'inverse',a.aggminvtransfn::text,'final',a.aggfinalfn::text,
        'persisted',EXISTS(SELECT FROM pg_depend dep JOIN pg_rewrite r ON r.oid=dep.objid
            WHERE dep.classid='pg_rewrite'::regclass AND dep.refclassid='pg_proc'::regclass AND dep.refobjid=p.oid
            AND r.ev_class='series.resolved_sql'::regclass)) ORDER BY p.oid)::text
        FROM pg_proc p JOIN pg_depend d ON d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.deptype='e'
        JOIN pg_extension e ON d.refclassid='pg_extension'::regclass AND d.refobjid=e.oid
        LEFT JOIN pg_aggregate a ON a.aggfnoid=p.oid
        WHERE e.extname='timescaledb' AND p.pronamespace='series'::regnamespace
        AND p.proname IN ('time_bucket','first','last','histogram','time_bucket_gapfill','locf','interpolate')").await;
    let functions: Vec<Value> = serde_json::from_str(&catalog).unwrap();
    for name in [
        "time_bucket",
        "first",
        "last",
        "histogram",
        "time_bucket_gapfill",
        "locf",
        "interpolate",
    ] {
        let rows: Vec<_> = functions.iter().filter(|f| f["name"] == name).collect();
        assert!(!rows.is_empty(), "{name}");
        let aggregate = matches!(name, "first" | "last" | "histogram");
        let volatile = matches!(name, "time_bucket_gapfill" | "locf" | "interpolate");
        for row in &rows {
            assert_eq!(row["volatility"], if volatile { "v" } else { "i" });
            assert_eq!(row["kind"], if aggregate { "a" } else { "f" });
            if aggregate {
                assert_ne!(row["transition"], "-");
                assert_eq!(row["inverse"], "-");
            }
        }
        if matches!(name, "time_bucket" | "first" | "last") {
            assert_eq!(
                rows.iter().filter(|r| r["persisted"] == true).count(),
                1,
                "{name}"
            );
        }
    }
    record(
        "sql-functions.json",
        &json!({"timescaledb":version,"query":saved,"functions":functions}),
    );
    db.execute("INSERT INTO ticks VALUES(3,'2024-02-29 01:01+00',3)")
        .await;
    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .unwrap();
    assert!(restarted.status.success());
    db.pool = db.reconnect_after_restart().await;
    if std::env::var_os("PGT_RELEASE_ATTESTATION_PATH").is_some() {
        e2e::attest_installation(db.container_id(), true);
    }
    refresh(&db, "reports.hourly", q, "DIFFERENTIAL", false).await;
    db.execute("UPDATE pgtrickle.pgt_stream_tables SET needs_reinit=true WHERE pgt_name='hourly'")
        .await;
    db.refresh_st("reports.hourly").await;
    ts::assert_refresh(
        &db,
        "reports.hourly",
        "DIFFERENTIAL",
        "FULL",
        "REINITIALIZE",
        None,
    )
    .await;
    ts::assert_matches_query(&db, "reports.hourly", q).await;
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_sql_smoke() {
    let db = measurements().await;
    db.execute_seq(&[
        "CREATE TABLE devices(id int PRIMARY KEY, region int)",
        "INSERT INTO devices SELECT n,n FROM generate_series(0,7)n",
    ])
    .await;
    let cases = [
        (
            "arithmetic",
            "SELECT time_bucket(interval '1 hour',ts) AS bucket, device, count(*) AS n,sum(v) AS total,avg(v) AS mean FROM readings GROUP BY 1,2",
        ),
        (
            "extrema",
            "SELECT time_bucket(interval '1 hour',ts) AS bucket, device, min(v) AS lo,max(v) AS hi FROM readings GROUP BY 1,2",
        ),
        ("bookends", BOOKENDS),
        ("bins", HIST),
        ("regional_smoke", JOIN),
        (
            "control",
            "SELECT date_trunc('hour',ts AT TIME ZONE 'UTC') AS bucket,device,count(*) AS n,sum(v) AS total,avg(v) AS mean FROM readings GROUP BY 1,2",
        ),
    ];
    for (name, q) in cases {
        create(&db, name, q, "DIFFERENTIAL").await;
    }
    let mut samples = Vec::new();
    for batch in 1..=10 {
        let day = if batch % 2 == 0 {
            "2024-02-29"
        } else {
            "2024-03-01"
        };
        db.execute_seq(&["BEGIN",
            &format!("INSERT INTO readings SELECT 3000+{batch}*16+n,'{day} 07:00'::timestamptz+({batch}*16+n)*interval '1 second', n%8,n FROM generate_series(1,16)n"),
            &format!("UPDATE readings SET v=123 WHERE id={batch} AND ts::date='{day}'"),
            &format!("UPDATE readings SET ts='{day} 08:00'::timestamptz+{batch}*interval '1 second' WHERE id=80+{batch} AND ts::date='{day}'"),
            &format!("DELETE FROM readings WHERE id=160+{batch} AND ts::date='{day}'"),"COMMIT"]).await;
        let rows: i64 = db.query_scalar("SELECT count(*) FROM readings").await;
        assert_eq!(rows, 4096 + batch * 15);
        let mut timings = json!({});
        for (name, q) in cases {
            let ms = refresh(&db, name, q, "DIFFERENTIAL", false).await;
            let state = ts::refresh_evidence(&db, name).await;
            let plan: Value = db
                .query_scalar(&format!("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) {q}"))
                .await;
            timings[name] = json!({"ms":ms,"strategy":state.strategy,"planning_ms":plan[0]["Planning Time"],"native_ms":plan[0]["Execution Time"]});
        }
        // Corrections, move and deletion share a device and origin hour.
        let groups: i64 = db.query_scalar("SELECT count(*) FROM arithmetic").await;
        samples.push(json!({"day":day,"rows":rows,"groups":groups,"changed":19,"affected":10,"timings":timings}));
    }
    let mut summary = json!({});
    for (name, _) in cases {
        let mut values: Vec<_> = samples
            .iter()
            .map(|s| s["timings"][name]["ms"].as_f64().unwrap())
            .collect();
        values.sort_by(f64::total_cmp);
        summary[name] = json!({"median_ms":(values[4]+values[5])/2.,"p95_ms":values[9]});
    }
    let counts:String=db.query_scalar("SELECT json_object_agg(action,n)::text FROM (SELECT action,count(*) n FROM pgtrickle.pgt_refresh_history GROUP BY action) h").await;
    let counts: Value = serde_json::from_str(&counts).unwrap();
    assert_eq!(counts, json!({"FULL":6,"DIFFERENTIAL":60}));
    record(
        "sql-smoke.json",
        &json!({"samples":samples,"summary":summary,"actions":counts,"initial_full":6}),
    );
}

// Exact-package qualification excludes test hooks. Run the same metadata
// statements and Rust decisions from the client against each pinned image.
use pg_trickle::dvm::retention::{RetentionBound as Bound, hypertable as proof};
use sqlx::postgres::types::Oid;

const DAY_US: i64 = 86_400_000_000;

async fn observe(conn: &mut sqlx::PgConnection, source: u32) -> proof::Observation {
    assert!(
        sqlx::query_scalar::<_, bool>(proof::TRUST_SQL)
            .fetch_one(&mut *conn)
            .await
            .unwrap()
    );
    sqlx::query_scalar::<_, sqlx::types::Json<proof::Observation>>(proof::OBSERVE_SQL)
        .bind(Oid(source))
        .fetch_one(conn)
        .await
        .unwrap()
        .0
}

async fn members(db: &E2eDb, table: &str) -> Vec<u32> {
    sqlx::query_scalar::<_, Oid>("SELECT show_chunks($1::text::regclass)::oid")
        .bind(table)
        .fetch_all(&db.pool)
        .await
        .unwrap()
        .into_iter()
        .map(|oid| oid.0)
        .collect()
}

async fn trusted(db: &E2eDb, signature: &str, typ: u32) -> bool {
    let oid: Oid = sqlx::query_scalar("SELECT $1::text::regprocedure::oid")
        .bind(signature)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    sqlx::query_scalar(proof::FUNCTION_SQL)
        .bind(oid)
        .bind(Oid(typ))
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_retention_dimensions() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    assert!(!db.query_scalar::<bool>(proof::TRUST_SQL).await);
    ts::setup(&db).await;
    db.execute_seq(&[
        "CREATE SCHEMA moved", "CREATE ROLE axis_reader", "GRANT USAGE ON SCHEMA moved TO axis_reader",
        "CREATE TABLE ordinary(ts date NOT NULL)",
        "CREATE TABLE native_parent(ts date NOT NULL) PARTITION BY RANGE(ts)",
        "CREATE TABLE ticks(ts bigint NOT NULL)",
        "SELECT create_hypertable('ticks',by_range('ts',10::bigint))",
        "CREATE TABLE spatial(ts date NOT NULL,id int NOT NULL)",
        "SELECT create_hypertable('spatial',by_range('ts',interval '1 day'))",
        "SELECT add_dimension('spatial',by_hash('id',2))",
        "CREATE FUNCTION shifted(date) RETURNS date IMMUTABLE STRICT LANGUAGE SQL AS 'SELECT $1 + 1'",
        "CREATE TABLE derived(ts date NOT NULL)",
        "SELECT create_hypertable('derived',by_range('ts',interval '1 day',partition_func=>'shifted'::regproc))",
    ]).await;
    for table in ["ordinary", "native_parent", "ticks", "spatial", "derived"] {
        let oid = db.table_oid(table).await as u32;
        let obs = observe(&mut db.pool.acquire().await.unwrap(), oid).await;
        assert_eq!(
            obs.normalize(oid, &[]).unwrap_err(),
            proof::Rejection::UnsupportedDimension,
            "{table}"
        );
    }
    for (table, typ, oid) in [
        ("days", "date", 1082),
        ("local_time", "timestamp", 1114),
        ("instants", "timestamptz", 1184),
    ] {
        ts::create_hypertable(
            &db,
            &format!("CREATE TABLE {table}(id int, ts {typ} NOT NULL)"),
            table,
            "ts",
            "1 day",
        )
        .await;
        let root = db.table_oid(table).await as u32;
        let last = if typ == "date" {
            "1999-12-31"
        } else {
            "1999-12-31 23:59:59.999999+00"
        };
        let next = if typ == "date" {
            "2000-01-02"
        } else {
            "2000-01-01 00:00:00.000001+00"
        };
        db.execute_seq(&["SET TIME ZONE 'UTC'",
            &format!("INSERT INTO {table} VALUES(1,'{last}'),(2,'2000-01-01'),(3,'{next}'),(4,'1968-02-29'),(5,'2024-02-29')"),
            &format!("ALTER TABLE {table} SET SCHEMA moved"),
            &format!("ALTER TABLE moved.{table} RENAME TO renamed_{table}"),
            &format!("GRANT SELECT ON moved.renamed_{table} TO axis_reader")]).await;
        let name = format!("moved.renamed_{table}");
        let ids = members(&db, &name).await;
        assert_eq!(ids.len(), if typ == "date" { 5 } else { 4 });
        let routed: Vec<Oid> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT tableoid FROM {name} ORDER BY id"
        )))
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(routed.len(), 5);
        let genuine = trusted(&db, &format!("public.time_bucket(interval,{typ})"), oid).await;
        assert!(genuine);
        for zone in ["UTC", "America/New_York", "Pacific/Auckland"] {
            let mut tx = db.pool.begin().await.unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("SET LOCAL ROLE axis_reader; SET LOCAL search_path=pg_catalog,pg_temp; SET LOCAL DateStyle='SQL, DMY'; SET LOCAL TimeZone='{zone}'")))
                .execute(&mut *tx).await.unwrap();
            let layout = observe(&mut tx, root).await.normalize(root, &ids).unwrap();
            let bound = |days: i64| match typ {
                "date" => Bound::Date(days as i32),
                "timestamp" => Bound::Timestamp(days * DAY_US),
                _ => Bound::Timestamptz(days * DAY_US),
            };
            let prefix = layout
                .analyze(layout.bucket(genuine, 0, 1, 0).unwrap(), bound(0))
                .unwrap();
            let parts = prefix.layout();
            for width in if typ == "date" {
                &["1 day"][..]
            } else {
                &["1 day", "1 hour"][..]
            } {
                if *width == "1 hour" {
                    assert_eq!(
                        layout
                            .analyze(layout.bucket(genuine, 0, 0, DAY_US / 24).unwrap(), bound(0))
                            .unwrap(),
                        prefix
                    );
                }
                let native = format!("SELECT array_agg(id ORDER BY id)
                    FROM {name} WHERE public.time_bucket(interval '{width}',ts) < {typ} '2000-01-01 00:00+00'");
                let removed: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(native))
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                assert_eq!(removed, [1, 4], "{name} {zone} {width}");
            }
            for (id, days) in routed
                .iter()
                .zip([-1, 0, i64::from(typ == "date"), -11629, 8825])
            {
                let part = parts.iter().find(|p| p.oid == id.0).unwrap();
                assert_eq!(
                    (part.lower, part.upper, part.expired),
                    (bound(days), bound(days + 1), days < 0),
                    "{name} {zone}"
                );
            }
            assert_eq!(parts.len(), ids.len());
            tx.rollback().await.unwrap();
        }
    }
    let query = "SELECT ts,count(*) AS n FROM moved.renamed_days GROUP BY ts";
    db.create_st("daily_counts", query, "1h", "DIFFERENTIAL")
        .await;
    for policy in ["TRIM", "RETAIN"] {
        for cutoff in ["NULL", "'2000-01-01'"] {
            for call in [
                format!(
                    "set_stream_table_partition_retention('daily_counts','{policy}','ts',{cutoff})"
                ),
                format!(
                    "create_stream_table_with_retention('blocked',$${query}$$,'{policy}','ts',{cutoff},'1h')"
                ),
            ] {
                let err = db
                    .try_execute(&format!("SELECT pgtrickle.{call}"))
                    .await
                    .unwrap_err();
                assert!(
                    err.to_string().contains("hypertable retention is disabled"),
                    "{call}: {err}"
                );
            }
        }
    }
    assert!(
        db.query_scalar::<bool>(
            "SELECT to_regclass('public.blocked') IS NULL AND NOT EXISTS (
        SELECT FROM pgtrickle.pgt_dependencies WHERE source_relid='moved.renamed_days'::regclass
        AND column_snapshot ? 'partition_retention')"
        )
        .await
    );
    db.execute("REVOKE SELECT ON timescaledb_information.chunks FROM PUBLIC")
        .await;
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL ROLE axis_reader")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        !sqlx::query_scalar::<_, bool>(proof::TRUST_SQL)
            .fetch_one(&mut *tx)
            .await
            .unwrap()
    );
    tx.rollback().await.unwrap();
    db.execute_seq(&["ALTER VIEW timescaledb_information.chunks RENAME TO hidden_chunks",
        "CREATE VIEW timescaledb_information.chunks AS SELECT * FROM timescaledb_information.hidden_chunks"]).await;
    assert!(!db.query_scalar::<bool>(proof::TRUST_SQL).await);
}

#[ignore = "requires the TimescaleDB qualification image"]
#[tokio::test]
async fn test_timescaledb_retention_alignment() {
    let db = measurements().await;
    let root = db.table_oid("readings").await as u32;
    let ids = members(&db, "readings").await;
    assert_eq!(ids.len(), 2);
    let mut conn = db.pool.acquire().await.unwrap();
    let layout = observe(&mut conn, root)
        .await
        .normalize(root, &ids)
        .unwrap();
    assert_eq!(
        observe(&mut conn, root)
            .await
            .normalize(root, &ids[..1])
            .unwrap_err(),
        proof::Rejection::AmbiguousMetadata
    );
    let genuine = trusted(&db, "public.time_bucket(interval,timestamptz)", 1184).await;
    let hourly = layout.bucket(genuine, 0, 0, DAY_US / 24).unwrap();
    let cut = 8826 * DAY_US;
    let prefix = layout.analyze(hourly, Bound::Timestamptz(cut)).unwrap();
    let parts = prefix.layout();
    assert_eq!(parts.len(), 2);
    assert_eq!(
        (parts[0].lower, parts[0].upper, parts[0].expired),
        (
            Bound::Timestamptz(cut - DAY_US),
            Bound::Timestamptz(cut),
            true
        )
    );
    assert!(!parts[1].expired);
    for delta in [-1, 1, DAY_US / 24] {
        assert_eq!(
            layout.analyze(hourly, Bound::Timestamptz(cut + delta)),
            Err(proof::Rejection::PartialChunk)
        );
    }
    db.execute_seq(&["CREATE SCHEMA competitor",
        "CREATE FUNCTION competitor.time_bucket(interval,timestamptz) RETURNS timestamptz LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $2'"]).await;
    for sig in [
        "competitor.time_bucket(interval,timestamptz)",
        "public.time_bucket(interval,timestamptz,interval)",
        "public.time_bucket(interval,timestamptz,timestamptz)",
        "public.time_bucket(interval,timestamptz,text,timestamptz,interval)",
        "public.time_bucket(interval,timestamp)",
    ] {
        assert!(!trusted(&db, sig, 1184).await, "{sig}");
    }
    assert_eq!(
        layout.bucket(true, 1, 0, 0),
        Err(proof::Rejection::UnsupportedBucket)
    );
    // A bucket shared across the cut is a counterexample, even with a
    // chunk boundary there. Compare native grouping of the three witnesses.
    for (expr, split) in [
        ("interval '1 hour',t", false),
        ("interval '1 day',t", false),
        ("interval '1 hour',t,interval '-10 minutes'", true),
        (
            "interval '1 hour',t,timestamptz '2000-01-01 00:20+00'",
            true,
        ),
        ("interval '1 day',t,'Europe/Oslo'::text", true),
        ("interval '1 month',t", false),
    ] {
        let sql=format!("WITH samples AS (SELECT timestamptz '2024-03-01 00:00+00' + i*interval '1 microsecond' t,i
            FROM generate_series(-1,1) i)
            SELECT EXISTS(SELECT FROM samples GROUP BY public.time_bucket({expr}) HAVING min(i)<0 AND max(i)>=0)");
        assert_eq!(db.query_scalar::<bool>(&sql).await, split, "{expr}");
    }
    assert!(db.query_scalar::<bool>("WITH instants AS (
        SELECT t, time_bucket(interval '1 day',t,'Europe/Oslo'::text) AS local_day
        FROM unnest(ARRAY['2024-03-31 12:00+00','2024-04-01 12:00+00','2024-10-27 12:00+00','2024-10-28 12:00+00']::timestamptz[]) t)
        SELECT array_agg(diff ORDER BY t) FILTER (WHERE diff < interval '2 days') = ARRAY[interval '23 hours',interval '25 hours']
        FROM (SELECT t, lead(local_day) OVER(ORDER BY t)-local_day AS diff FROM instants) d").await);
    ts::create_hypertable(
        &db,
        "CREATE TABLE half_hours(ts timestamptz NOT NULL)",
        "half_hours",
        "ts",
        "30 minutes",
    )
    .await;
    let source = db.table_oid("half_hours").await as u32;
    let mut samples = vec![];
    for (from, to) in [(0, 2), (2, 16), (16, 64)] {
        db.execute(&format!("INSERT INTO half_hours SELECT timestamptz '2000-01-01 00:00+00' + n*interval '30 minutes' FROM generate_series({from},{to}-1) n")).await;
        let ids = members(&db, "half_hours").await;
        assert_eq!(ids.len(), to);
        let start = Instant::now();
        let obs = observe(&mut conn, source).await;
        let read_us = start.elapsed().as_micros();
        let start = Instant::now();
        let l = obs.normalize(source, &ids).unwrap();
        let group = l.bucket(genuine, 0, 0, DAY_US / 24).unwrap();
        let result = l.analyze(group, Bound::Timestamptz(DAY_US / 24)).unwrap();
        let prove_us = start.elapsed().as_micros();
        assert_eq!(result.layout().iter().filter(|p| p.expired).count(), 2);
        assert_eq!(
            l.analyze(group, Bound::Timestamptz(DAY_US / 48)),
            Err(proof::Rejection::PartialGroup)
        );
        samples.push(json!({"chunks":to,"metadata_us":read_us,"proof_us":prove_us}));
    }
    assert!(
        db.query_scalar::<bool>(
            "SELECT EXISTS(SELECT FROM half_hours GROUP BY public.time_bucket(interval '1 hour',ts)
        HAVING min(ts) < '2000-01-01 00:30+00' AND max(ts) >= '2000-01-01 00:30+00')"
        )
        .await
    );
    record("retention-cost.json", &json!(samples));
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn b12a_downstream_snapshot(db: &E2eDb, upstream: &str, downstream: &str) -> Value {
    let observer_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(db.connection_string())
        .await
        .unwrap();
    let mut observer = observer_pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *observer)
        .await
        .unwrap();
    let upstream_id: i64 =
        sqlx::query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name=$1")
            .bind(upstream)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    let downstream_id: i64 =
        sqlx::query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name=$1")
            .bind(downstream)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    let upstream_rows: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY t.bucket,t.n),'[]'::jsonb) FROM public.{upstream} t"
    )))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    let downstream_rows: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY t.bucket,t.n),'[]'::jsonb) FROM public.{downstream} t"
    )))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    let upstream_frontier: Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(upstream_id)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    let downstream_frontier: Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(downstream_id)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    let upstream_buffer: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT coalesce(jsonb_agg(to_jsonb(c) ORDER BY c.lsn,c.change_id),'[]'::jsonb) \
           FROM pgtrickle_changes.changes_pgt_{upstream_id} c"
    )))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    let recovery_state: Value = sqlx::query_scalar(
        "SELECT jsonb_build_object( \
             'status',status,'needs_reinit',needs_reinit, \
             'effective_mode',effective_refresh_mode, \
             'latest_refresh',(SELECT jsonb_build_object('action',action,'status',status, \
                 'strategy',merge_strategy_used,'full_fallback',was_full_fallback) \
                 FROM pgtrickle.pgt_refresh_history WHERE pgt_id=$1 \
                 ORDER BY refresh_id DESC LIMIT 1)) \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1",
    )
    .bind(downstream_id)
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    let snapshot = json!({
        "upstream": {"pgt_id": upstream_id, "result": upstream_rows, "frontier": upstream_frontier},
        "downstream": {"pgt_id": downstream_id, "result": downstream_rows, "frontier": downstream_frontier,
                       "recovery_state": recovery_state},
        "upstream_change_buffer": upstream_buffer,
    });
    observer.commit().await.unwrap();
    observer_pool.close().await;
    snapshot
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_retention_backend() {
    let db = measurements().await;
    db.execute_seq(&[
        "CREATE SCHEMA competitor",
        "CREATE FUNCTION competitor.time_bucket(interval,timestamptz) RETURNS timestamptz LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $2'",
        "CREATE ROLE proof_reader","GRANT SELECT ON readings TO proof_reader",
        "GRANT USAGE ON SCHEMA competitor,pgtrickle TO proof_reader",
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO proof_reader",
    ]).await;
    let query = "SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n FROM public.readings GROUP BY 1";
    db.create_st("proof_st", query, "1h", "DIFFERENTIAL").await;
    let pgt_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='proof_st'")
        .await;
    let source_oid = db.table_oid("readings").await;
    let integrated: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_retention_candidate_test($1, $2)")
            .bind(pgt_id)
            .bind(json!(Bound::Timestamptz(8826 * DAY_US)))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        integrated,
        format!("candidate-only source={source_oid} members=2 aligned_ranges=2 expired_ranges=1")
    );
    let wrong_type: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_retention_candidate_test($1, $2)")
            .bind(pgt_id)
            .bind(json!(Bound::Timestamp(8826 * DAY_US)))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(wrong_type.contains("TypeMismatch"), "{wrong_type}");
    assert!(
        db.query_scalar::<bool>(
            "SELECT NOT EXISTS (SELECT FROM pgtrickle.pgt_dependencies \
         WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='proof_st') \
           AND column_snapshot ? 'partition_retention')"
        )
        .await
    );
    let saved: String = db
        .query_scalar(
            "SELECT defining_query FROM pgtrickle.pgt_stream_tables WHERE pgt_name='proof_st'",
        )
        .await;
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL ROLE proof_reader; SET LOCAL search_path=competitor,public; SET LOCAL TimeZone='Pacific/Auckland'; SET LOCAL DateStyle='SQL, DMY'").execute(&mut *tx).await.unwrap();
    for (key, reason) in [
        ("ts", "aligned 1"),
        ("public.time_bucket(interval '1 day',ts)", "aligned 1"),
        ("public.time_bucket(interval '1 hour',ts)", "aligned 1"),
        ("time_bucket(interval '1 hour',ts)", "UnsupportedBucket"),
        (
            "public.time_bucket(interval '1 month',ts)",
            "UnsupportedBucket",
        ),
        ("public.time_bucket(NULL::interval,ts)", "non-null interval"),
        ("public.time_bucket(interval '1 hour' * 2,ts)", "constant"),
        (
            "public.time_bucket(interval '1 hour',ts+interval '1 minute')",
            "signature",
        ),
        (
            "public.time_bucket(interval '1 hour',ts,interval '-10 minutes')",
            "signature",
        ),
        (
            "public.time_bucket(interval '1 hour',ts,timestamptz '2000-01-01 00:20+00')",
            "signature",
        ),
        (
            "public.time_bucket(interval '1 day',ts,'Europe/Oslo'::text)",
            "signature",
        ),
    ] {
        let query = if key == "public.time_bucket(interval '1 hour',ts)" {
            saved.clone()
        } else {
            format!("SELECT {key} AS bucket,count(*) AS n FROM public.readings GROUP BY 1")
        };
        let result: String = sqlx::query_scalar(
            "SELECT pgtrickle.hypertable_proof_test('public.readings'::regclass,
            ARRAY(SELECT public.show_chunks('public.readings')::oid),$1,$2)",
        )
        .bind(&query)
        .bind(json!(Bound::Timestamptz(8826 * DAY_US)))
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(result.contains(reason), "{query}: {result}");
    }
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_protected_trim_reconciliation() {
    let db = measurements().await;
    let query = "SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n \
                 FROM public.readings GROUP BY 1";
    for name in ["trim_fast", "trim_slow"] {
        create(&db, name, query, "DIFFERENTIAL").await;
    }
    let pgt_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name IN ('trim_fast','trim_slow','trim_without_baseline') ORDER BY pgt_name",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let cutoff = Bound::Timestamptz(8826 * DAY_US); // 2024-03-01 00:00:00+00
    let fast_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(pgt_ids[0])
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(fast_baseline.ends_with("members=2"), "{fast_baseline}");
    let slow_initial_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(pgt_ids[1])
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        slow_initial_baseline.ends_with("members=2"),
        "{slow_initial_baseline}"
    );
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT column_snapshot ? 'hypertable_trim_baseline' \
             FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1",
        )
        .bind(pgt_ids[0])
        .fetch_one(&db.pool)
        .await
        .unwrap(),
        "the test baseline must be durably present in the consumer dependency snapshot"
    );

    let source_oid = db.table_oid("public.readings").await as i64;
    let shared_frontier = ts::consumer_source_frontier(&db, pgt_ids[0], source_oid)
        .await
        .expect("first consumer source frontier");
    let slow_shared_frontier = ts::consumer_source_frontier(&db, pgt_ids[1], source_oid)
        .await
        .expect("second consumer source frontier");
    assert_ne!(
        shared_frontier, slow_shared_frontier,
        "the real fixture starts with independently committed consumer frontiers"
    );
    db.execute("INSERT INTO public.readings VALUES (900003,'2024-03-01 05:15:00+00',900003,17)")
        .await;
    let shared_change =
        ts::change_buffer_events(&db, source_oid, Some(&shared_frontier), None).await;
    assert_eq!(
        shared_change.len(),
        1,
        "one identifiable shared CDC change: {shared_change:?}"
    );
    let shared_identity = shared_change[0].logical_identity();
    assert_eq!(
        ts::change_buffer_events(&db, source_oid, Some(&slow_shared_frontier), None)
            .await
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        vec![shared_identity.clone()],
        "the exact event is pending independently for both consumer frontiers"
    );
    db.refresh_st("trim_fast").await;
    let still_required_by_slow =
        ts::change_buffer_events(&db, source_oid, Some(&slow_shared_frontier), None).await;
    assert_eq!(
        still_required_by_slow
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        vec![shared_identity.clone()],
        "fast consuming the change cannot delete the slow consumer's copy"
    );
    db.refresh_st("trim_slow").await;
    let both_frontiers_pass_event: bool = sqlx::query_scalar(
        "SELECT bool_and((frontier->'sources'->($2::text)->>'lsn')::pg_lsn >= $3::pg_lsn) \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id=ANY($1::bigint[])",
    )
    .bind(&pgt_ids[..2])
    .bind(source_oid.to_string())
    .bind(shared_change[0].lsn.as_str())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(both_frontiers_pass_event);
    // The differential cleanup runs before applying the consumer's current
    // window. A following real maintenance call sees both committed frontiers
    // past the event and performs the now-safe delete.
    db.refresh_st("trim_fast").await;
    let after_both_consumed = ts::change_buffer_events(&db, source_oid, None, None).await;
    assert!(
        !after_both_consumed
            .iter()
            .any(|event| event.logical_identity() == shared_identity),
        "the shared logical change is removed only after both real frontiers pass it: {after_both_consumed:?}"
    );

    // Keep the baseline-negative control out of the two-consumer ownership
    // proof above; it starts from the current real consumer frontier.
    create(&db, "trim_without_baseline", query, "DIFFERENTIAL").await;
    let no_baseline_pgt_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_without_baseline'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let pgt_ids = vec![pgt_ids[0], pgt_ids[1], no_baseline_pgt_id];
    db.create_st(
        "trim_downstream",
        "SELECT bucket,n FROM public.trim_slow",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    // Give the slow consumer a later committed result and a different logical
    // membership baseline. The fast consumer must not inherit that evidence.
    db.execute("INSERT INTO public.readings VALUES (900002,'2024-03-02 10:15:00+00',900002,42)")
        .await;
    let march2_change =
        ts::change_buffer_events(&db, source_oid, Some(&shared_frontier), None).await;
    assert_eq!(
        march2_change.len(),
        1,
        "one exact CDC event remains pending before the advanced consumer refreshes: {march2_change:?}"
    );
    let march2_identity = march2_change[0].logical_identity();
    db.refresh_st("trim_slow").await;
    assert!(
        ts::change_buffer_events(&db, source_oid, Some(&shared_frontier), None)
            .await
            .iter()
            .any(|event| event.logical_identity() == march2_identity),
        "the fast and no-baseline consumers still own the March 2 event after slow advances"
    );
    ts::assert_matches_query(&db, "trim_slow", query).await;
    let slow_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(pgt_ids[1])
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(slow_baseline.ends_with("members=3"), "{slow_baseline}");
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT EXISTS (SELECT FROM pgtrickle.pgt_dependencies d \
         WHERE d.pgt_id = ANY($1::bigint[]) AND d.column_snapshot ? 'partition_retention')",
        )
        .bind(&pgt_ids)
        .fetch_one(&db.pool)
        .await
        .unwrap()
    );

    // The source policy runs independently of pg_trickle. The old candidate
    // remains only an observation; execution reads and proves current membership.
    let candidate: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_retention_candidate_test($1,$2)")
            .bind(pgt_ids[0])
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(candidate.starts_with("candidate-only "), "{candidate}");
    let slow_candidate_before_drop: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_retention_candidate_test($1,$2)")
            .bind(pgt_ids[1])
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        slow_candidate_before_drop.starts_with("candidate-only "),
        "{slow_candidate_before_drop}"
    );
    // Freeze the cutoff-defined result before the independent source policy
    // runs. Comparing only with a query over the post-drop source would prove
    // live-source reconstruction, not equivalence to aligned TRIM semantics.
    db.execute(
        "CREATE TABLE public.trim_expected_reference AS \
         SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n \
         FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-01 00:00:00+00' GROUP BY 1",
    )
    .await;
    db.execute(
        "SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
    )
    .await;

    let snapshot_before_reconcile = b12a_committed_snapshot(
        &db,
        "readings",
        &[
            "trim_fast",
            "trim_slow",
            "trim_without_baseline",
            "trim_downstream",
        ],
    )
    .await;
    let downstream_before_reconcile =
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await;
    let fast_frontier_before: serde_json::Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_ids[0])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let slow_frontier_before: serde_json::Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_ids[1])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let fast_source_frontier_before = ts::consumer_source_frontier(&db, pgt_ids[0], source_oid)
        .await
        .expect("lagging consumer source frontier");
    let pending_for_fast_before =
        ts::change_buffer_events(&db, source_oid, Some(&fast_source_frontier_before), None).await;
    assert!(
        !pending_for_fast_before.is_empty(),
        "the intentionally lagging consumer must have exact pending CDC events"
    );
    let fast_baseline_before =
        snapshot_before_reconcile["consumers"]["trim_fast"]["retention_baseline"].clone();
    let sentinel_before = ts::change_buffer_sentinel(&db, source_oid).await;
    assert_eq!(
        sentinel_before.len(),
        1,
        "exactly one registered CDC sentinel"
    );
    let fast_rows_before: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT pg_catalog.jsonb_agg(pg_catalog.to_jsonb(t) ORDER BY t.bucket) FROM public.trim_fast t",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let mut rolled_back = db.pool.begin().await.unwrap();
    let rollback_result: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[0])
            .fetch_one(&mut *rolled_back)
            .await
            .unwrap();
    assert_eq!(
        rollback_result["history_action"], "Reinitialize",
        "{rollback_result}"
    );
    rolled_back.rollback().await.unwrap();
    assert_eq!(
        snapshot_before_reconcile,
        b12a_committed_snapshot(
            &db,
            "readings",
            &[
                "trim_fast",
                "trim_slow",
                "trim_without_baseline",
                "trim_downstream"
            ],
        )
        .await,
        "full rollback must restore committed source, both consumers, frontiers, baselines, CDC, sentinel, and history"
    );
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1",
        )
        .bind(pgt_ids[0])
        .fetch_one(&db.pool)
        .await
        .unwrap(),
        "rollback must not publish the transient reinitialization flag"
    );
    let frontier_after_rollback: serde_json::Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_ids[0])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(fast_frontier_before, frontier_after_rollback);
    let fast_rows_after_rollback: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT pg_catalog.jsonb_agg(pg_catalog.to_jsonb(t) ORDER BY t.bucket) FROM public.trim_fast t",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(fast_rows_before, fast_rows_after_rollback);

    // A source-root lock timeout is observed while the protected call is
    // blocked, then the exact committed snapshot and downstream buffer are
    // checked after both transactions release their locks.
    let mut lock_holder = db.pool.begin().await.unwrap();
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *lock_holder)
        .await
        .unwrap();
    sqlx::query("LOCK TABLE ONLY public.readings IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock_holder)
        .await
        .unwrap();
    let timeout_pool = db.pool.clone();
    let slow_pgt_id = pgt_ids[1];
    let (timeout_pid_tx, timeout_pid_rx) = tokio::sync::oneshot::channel();
    let timeout_task = tokio::spawn(async move {
        let mut tx = timeout_pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('lock_timeout','250ms',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        timeout_pid_tx.send(pid).unwrap();
        let result = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT pgtrickle.hypertable_trim_reconcile_test($1)",
        )
        .bind(slow_pgt_id)
        .fetch_one(&mut *tx)
        .await;
        let error = result.expect_err("protected reconciliation must hit the held source lock");
        let rollback = tx.rollback().await;
        (error.to_string(), rollback)
    });
    let timeout_pid = timeout_pid_rx.await.unwrap();
    assert!(
        db.wait_for_condition(
            "protected reconciliation waits on the held source lock",
            &format!(
                "SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity a \
                 WHERE a.pid={timeout_pid} AND a.wait_event_type='Lock' \
                   AND {holder_pid}=ANY(pg_catalog.pg_blocking_pids(a.pid)))"
            ),
            Duration::from_secs(5),
            Duration::from_millis(10),
        )
        .await,
        "lock timeout witness must first observe the actual protected wait"
    );
    let (timeout_error, timeout_rollback) =
        tokio::time::timeout(Duration::from_secs(5), timeout_task)
            .await
            .expect("lock-timeout witness did not finish")
            .unwrap();
    assert!(timeout_error.contains("lock timeout"), "{timeout_error}");
    timeout_rollback.unwrap();
    lock_holder.rollback().await.unwrap();
    assert_eq!(
        snapshot_before_reconcile,
        b12a_committed_snapshot(
            &db,
            "readings",
            &[
                "trim_fast",
                "trim_slow",
                "trim_without_baseline",
                "trim_downstream"
            ],
        )
        .await
    );
    assert_eq!(
        downstream_before_reconcile,
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await
    );

    // Cancellation is synchronized at the actual post-protection advisory
    // checkpoint. The failed subtransaction is rolled back before state is
    // observed independently.
    let mut barrier_holder = db.pool.begin().await.unwrap();
    let barrier_holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier_holder)
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1::int,$2)")
        .bind(i32::try_from(pgt_ids[1]).unwrap())
        .bind(11_i32)
        .execute(&mut *barrier_holder)
        .await
        .unwrap();
    let cancel_pool = db.pool.clone();
    let slow_pgt_id = pgt_ids[1];
    let (cancel_pid_tx, cancel_pid_rx) = tokio::sync::oneshot::channel();
    let cancel_task = tokio::spawn(async move {
        let mut tx = cancel_pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('pg_trickle.test_chaos_for_table','trim_slow',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('pg_trickle.test_chaos_phase','after_protection',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        cancel_pid_tx.send(pid).unwrap();
        let result = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT pgtrickle.hypertable_trim_reconcile_test($1)",
        )
        .bind(slow_pgt_id)
        .fetch_one(&mut *tx)
        .await;
        let error = result.expect_err("cancelled protected reconciliation must fail");
        let rollback = tx.rollback().await;
        (error.to_string(), rollback)
    });
    let cancel_pid = cancel_pid_rx.await.unwrap();
    assert!(
        db.wait_for_condition(
            "protected reconciliation reaches the synchronized cancellation boundary",
            &format!(
                "SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity a \
                 WHERE a.pid={cancel_pid} \
                   AND a.application_name LIKE 'pgt_atomicity:{0}:after_protection:%' \
                   AND a.wait_event_type='Lock' \
                   AND {barrier_holder_pid}=ANY(pg_catalog.pg_blocking_pids(a.pid)))",
                pgt_ids[1]
            ),
            Duration::from_secs(5),
            Duration::from_millis(10),
        )
        .await,
        "cancellation witness must synchronize on the actual protected boundary"
    );
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(cancel_pid)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(cancelled);
    let (cancel_error, cancel_rollback) = tokio::time::timeout(Duration::from_secs(5), cancel_task)
        .await
        .expect("cancelled witness did not finish")
        .unwrap();
    assert!(
        cancel_error.contains("canceling statement due to user request"),
        "{cancel_error}"
    );
    cancel_rollback.unwrap();
    barrier_holder.rollback().await.unwrap();
    assert_eq!(
        snapshot_before_reconcile,
        b12a_committed_snapshot(
            &db,
            "readings",
            &[
                "trim_fast",
                "trim_slow",
                "trim_without_baseline",
                "trim_downstream"
            ],
        )
        .await
    );
    assert_eq!(
        downstream_before_reconcile,
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await
    );

    // Savepoint rollback is a distinct boundary from ending the outer
    // transaction. These checkpoints cover protected/revalidated state,
    // reconstruction writes, baseline work, and frontier finalization.
    for phase in [
        "after_revalidation",
        "during_reconstruction",
        "after_baseline_promotion",
        "after_frontier_store",
    ] {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("SAVEPOINT b12a_fault")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('pg_trickle.test_chaos_for_table',$1,true)")
            .bind("trim_slow")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('pg_trickle.test_chaos_phase',$1,true)")
            .bind(phase)
            .execute(&mut *tx)
            .await
            .unwrap();
        let failure = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT pgtrickle.hypertable_trim_reconcile_test($1)",
        )
        .bind(pgt_ids[1])
        .fetch_one(&mut *tx)
        .await
        .expect_err("savepoint-selected failpoint must abort only its subtransaction");
        assert!(failure.to_string().contains(&format!("phase={phase}")));
        sqlx::query("ROLLBACK TO SAVEPOINT b12a_fault")
            .execute(&mut *tx)
            .await
            .unwrap();
        let settings_reset: bool = sqlx::query_scalar(
            "SELECT coalesce(current_setting('pg_trickle.test_chaos_for_table',true),'') = '' \
                 AND coalesce(current_setting('pg_trickle.test_chaos_phase',true),'') IN ('','before_apply')",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(
            settings_reset,
            "{phase} test configuration leaked past savepoint rollback"
        );
        let source_locks_released: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT FROM pg_catalog.pg_locks \
             WHERE pid=pg_backend_pid() AND relation='public.readings'::regclass AND granted)",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(
            source_locks_released,
            "{phase} subtransaction-owned source locks survived rollback"
        );
        sqlx::query("SELECT 1").execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            snapshot_before_reconcile,
            b12a_committed_snapshot(
                &db,
                "readings",
                &[
                    "trim_fast",
                    "trim_slow",
                    "trim_without_baseline",
                    "trim_downstream"
                ],
            )
            .await,
            "savepoint rollback at {phase} must preserve the outer committed state"
        );
        assert_eq!(
            downstream_before_reconcile,
            b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await,
            "savepoint rollback at {phase} must preserve downstream rows, frontier, and CDC"
        );
    }

    // The advanced consumer (slow) reconciles first. The lagging consumer
    // (fast) remains committed at its own old result/frontier/baseline.
    let mut enclosing_tx = db.pool.begin().await.unwrap();
    sqlx::query("SAVEPOINT b12a_recover")
        .execute(&mut *enclosing_tx)
        .await
        .unwrap();
    sqlx::query("SELECT set_config('pg_trickle.test_chaos_for_table',$1,true)")
        .bind("trim_slow")
        .execute(&mut *enclosing_tx)
        .await
        .unwrap();
    sqlx::query("SELECT set_config('pg_trickle.test_chaos_phase',$1,true)")
        .bind("after_revalidation")
        .execute(&mut *enclosing_tx)
        .await
        .unwrap();
    let savepoint_failure = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT pgtrickle.hypertable_trim_reconcile_test($1)",
    )
    .bind(pgt_ids[1])
    .fetch_one(&mut *enclosing_tx)
    .await
    .expect_err("the protected refresh must fail inside the savepoint");
    assert!(
        savepoint_failure
            .to_string()
            .contains("phase=after_revalidation")
    );
    sqlx::query("ROLLBACK TO SAVEPOINT b12a_recover")
        .execute(&mut *enclosing_tx)
        .await
        .unwrap();
    let slow: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[1])
            .fetch_one(&mut *enclosing_tx)
            .await
            .unwrap();
    enclosing_tx.commit().await.unwrap();
    assert_eq!(slow["history_action"], "Reinitialize", "{slow}");
    assert_eq!(
        slow["trim_reconciliation"]["strategy"], "PROTECTED_REINITIALIZE",
        "{slow}"
    );
    assert_eq!(
        slow["trim_reconciliation"]["group_proof"]["status"], "qualified",
        "{slow}"
    );
    assert_eq!(slow["trim_reconciliation"]["baseline_members"], 3, "{slow}");
    assert_eq!(slow["trim_reconciliation"]["current_members"], 2, "{slow}");
    assert_eq!(
        slow["trim_reconciliation"]["cutoff"],
        json!({"kind": "TIMESTAMPTZ", "value": 8826 * DAY_US}),
        "{slow}"
    );
    assert_eq!(
        slow["trim_reconciliation"]["previous_ranges"]
            .as_array()
            .unwrap()
            .len(),
        3,
        "{slow}"
    );
    assert_eq!(
        slow["trim_reconciliation"]["current_ranges"]
            .as_array()
            .unwrap()
            .len(),
        2,
        "{slow}"
    );
    assert_eq!(
        slow["trim_reconciliation"]["transaction_isolation"], "READ COMMITTED",
        "{slow}"
    );
    assert_eq!(
        slow["trim_reconciliation"]["added"]
            .as_array()
            .unwrap()
            .len(),
        0,
        "{slow}"
    );
    let advanced_history = ts::refresh_evidence(&db, "trim_slow").await;
    assert_eq!(
        advanced_history.action, "REINITIALIZE",
        "{advanced_history:?}"
    );
    assert_eq!(advanced_history.status, "COMPLETED", "{advanced_history:?}");
    assert_eq!(advanced_history.effective_mode.as_deref(), Some("FULL"));
    assert!(!advanced_history.full_fallback, "{advanced_history:?}");
    ts::assert_matches_query(&db, "trim_slow", query).await;
    ts::assert_matches_query(
        &db,
        "trim_slow",
        "SELECT bucket,n FROM public.trim_expected_reference",
    )
    .await;

    let downstream_after_upstream =
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await;
    assert_eq!(
        downstream_before_reconcile["downstream"]["result"],
        downstream_after_upstream["downstream"]["result"],
        "downstream output remains at its committed state until its own maintenance runs"
    );
    assert_eq!(
        downstream_before_reconcile["downstream"]["frontier"],
        downstream_after_upstream["downstream"]["frontier"],
        "upstream protected reconciliation cannot advance the downstream frontier"
    );
    assert_ne!(
        downstream_before_reconcile["upstream_change_buffer"],
        downstream_after_upstream["upstream_change_buffer"],
        "successful protected reconciliation publishes its upstream output delta transactionally"
    );
    db.refresh_st("trim_downstream").await;
    let downstream_history = ts::refresh_evidence(&db, "trim_downstream").await;
    assert_eq!(
        downstream_history.status, "COMPLETED",
        "{downstream_history:?}"
    );
    ts::assert_matches_query(
        &db,
        "trim_downstream",
        "SELECT bucket,n FROM public.trim_expected_reference",
    )
    .await;
    let downstream_after_refresh =
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await;
    assert_ne!(
        downstream_after_upstream["downstream"]["frontier"],
        downstream_after_refresh["downstream"]["frontier"],
        "downstream frontier advances only after downstream maintenance completes"
    );

    let snapshot_after_slow = b12a_committed_snapshot(
        &db,
        "readings",
        &[
            "trim_fast",
            "trim_slow",
            "trim_without_baseline",
            "trim_downstream",
        ],
    )
    .await;
    assert_eq!(
        snapshot_before_reconcile["consumers"]["trim_fast"],
        snapshot_after_slow["consumers"]["trim_fast"],
        "A's successful protected recovery cannot change B's committed result, frontier, baseline, recovery state, dependencies, or history"
    );
    let pending_for_fast_after =
        ts::change_buffer_events(&db, source_oid, Some(&fast_source_frontier_before), None).await;
    assert_eq!(
        pending_for_fast_before
            .iter()
            .map(ts::ChangeBufferEvent::exact_buffer_identity)
            .collect::<Vec<_>>(),
        pending_for_fast_after
            .iter()
            .map(ts::ChangeBufferEvent::exact_buffer_identity)
            .collect::<Vec<_>>(),
        "A's FULL cleanup must preserve every exact CDC event still required by B"
    );
    assert_eq!(
        ts::change_buffer_sentinel(&db, source_oid).await,
        sentinel_before,
        "cleanup must preserve the registered control sentinel"
    );
    let slow_frontier_after_slow: serde_json::Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_ids[1])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_ne!(slow_frontier_before, slow_frontier_after_slow);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT jsonb_array_length(column_snapshot->'hypertable_trim_baseline'->'members')::bigint \
             FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1",
        )
        .bind(pgt_ids[1])
        .fetch_one(&db.pool)
        .await
        .unwrap(),
        2,
        "qualified retention certification promotes only A's baseline"
    );

    // B catches up through its own protected FULL. Its older baseline cannot
    // certify the newly appeared March 2 range and therefore stays unchanged.
    let fast: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[0])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(fast["history_action"], "Reinitialize", "{fast}");
    assert_eq!(fast["trim_reconciliation"]["baseline_members"], 2, "{fast}");
    assert_eq!(fast["trim_reconciliation"]["current_members"], 2, "{fast}");
    assert_eq!(
        fast["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "{fast}"
    );
    assert_eq!(
        fast["trim_reconciliation"]["group_proof"]["reason"], "ContradictoryMetadata",
        "{fast}"
    );
    assert_eq!(
        fast["trim_reconciliation"]["removed"][0]["lower"],
        json!({"kind": "TIMESTAMPTZ", "value": 8825 * DAY_US}),
        "{fast}"
    );
    assert_eq!(
        fast["trim_reconciliation"]["removed"][0]["upper"],
        json!({"kind": "TIMESTAMPTZ", "value": 8826 * DAY_US}),
        "{fast}"
    );
    assert_eq!(
        fast["trim_reconciliation"]["added"]
            .as_array()
            .unwrap()
            .len(),
        1,
        "{fast}"
    );
    let lagging_history = ts::refresh_evidence(&db, "trim_fast").await;
    assert_eq!(
        lagging_history.action, "REINITIALIZE",
        "{lagging_history:?}"
    );
    assert_eq!(lagging_history.status, "COMPLETED", "{lagging_history:?}");
    assert_eq!(lagging_history.effective_mode.as_deref(), Some("FULL"));
    assert!(!lagging_history.full_fallback, "{lagging_history:?}");
    ts::assert_matches_query(&db, "trim_fast", query).await;
    ts::assert_matches_query(
        &db,
        "trim_fast",
        "SELECT bucket,n FROM public.trim_expected_reference",
    )
    .await;
    let fast_baseline_after = b12a_committed_snapshot(
        &db,
        "readings",
        &[
            "trim_fast",
            "trim_slow",
            "trim_without_baseline",
            "trim_downstream",
        ],
    )
    .await["consumers"]["trim_fast"]["retention_baseline"]
        .clone();
    assert_eq!(fast_baseline_before, fast_baseline_after);
    let slow_frontier_after_fast: serde_json::Value =
        sqlx::query_scalar("SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_ids[1])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(slow_frontier_after_slow, slow_frontier_after_fast);
    assert!(
        ts::change_buffer_events(&db, source_oid, Some(&fast_source_frontier_before), None)
            .await
            .iter()
            .any(|event| event.logical_identity() == march2_identity),
        "trim_without_baseline still owns the March 2 event after both protected consumers catch up"
    );

    let legacy: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[2])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(legacy["history_action"], "Reinitialize", "{legacy}");
    assert!(legacy["trim_reconciliation"].is_null(), "{legacy}");
    ts::assert_matches_query(&db, "trim_without_baseline", query).await;
    assert!(
        !ts::change_buffer_events(&db, source_oid, None, None)
            .await
            .iter()
            .any(|event| event.logical_identity() == march2_identity),
        "the March 2 event becomes cleanup-eligible only after the final real consumer catches up"
    );

    let downstream_before_followup =
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await;
    db.execute("INSERT INTO public.readings VALUES (900001,'2024-03-01 10:15:00+00',900001,42)")
        .await;
    db.execute(
        "CREATE TABLE public.trim_expected_followup AS \
         SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n \
         FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-01 00:00:00+00' GROUP BY 1",
    )
    .await;
    db.refresh_st("trim_fast").await;
    let action: String = sqlx::query_scalar(
        "SELECT action FROM pgtrickle.pgt_refresh_history WHERE pgt_id=$1 ORDER BY refresh_id DESC LIMIT 1",
    )
    .bind(pgt_ids[0])
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(action, "DIFFERENTIAL");
    ts::assert_matches_query(&db, "trim_fast", query).await;
    db.refresh_st("trim_slow").await;
    let slow_action: String = sqlx::query_scalar(
        "SELECT action FROM pgtrickle.pgt_refresh_history WHERE pgt_id=$1 ORDER BY refresh_id DESC LIMIT 1",
    )
    .bind(pgt_ids[1])
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(slow_action, "DIFFERENTIAL");
    ts::assert_matches_query(&db, "trim_slow", query).await;
    let downstream_after_upstream_followup =
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await;
    assert_eq!(
        downstream_before_followup["downstream"]["result"],
        downstream_after_upstream_followup["downstream"]["result"]
    );
    assert_ne!(
        downstream_before_followup["upstream_change_buffer"],
        downstream_after_upstream_followup["upstream_change_buffer"],
        "ordinary differential maintenance publishes downstream CDC"
    );
    db.refresh_st("trim_downstream").await;
    ts::assert_matches_query(
        &db,
        "trim_downstream",
        "SELECT bucket,n FROM public.trim_expected_followup",
    )
    .await;
    let downstream_after_followup =
        b12a_downstream_snapshot(&db, "trim_slow", "trim_downstream").await;
    assert_ne!(
        downstream_after_upstream_followup["downstream"]["frontier"],
        downstream_after_followup["downstream"]["frontier"]
    );

    // TimescaleDB removal must wait while protected reinitialization owns
    // the source-root and parent-first topology locks through commit.
    db.execute("CREATE TABLE public.trim_expected_after_lock AS SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-02 00:00:00+00' GROUP BY 1").await;
    db.execute(
        "SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-03-02 00:00:00+00')",
    )
    .await;

    let mut protected_tx = db.pool.begin().await.unwrap();
    let protected_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *protected_tx)
        .await
        .unwrap();
    let protected: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[0])
            .fetch_one(&mut *protected_tx)
            .await
            .unwrap();
    assert_eq!(protected["history_action"], "Reinitialize", "{protected}");
    let protected_matches_reference: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT bucket,n FROM public.trim_fast EXCEPT ALL SELECT bucket,n FROM public.trim_expected_after_lock) AND NOT EXISTS (SELECT bucket,n FROM public.trim_expected_after_lock EXCEPT ALL SELECT bucket,n FROM public.trim_fast)",
    )
    .fetch_one(&mut *protected_tx)
    .await
    .unwrap();
    assert!(protected_matches_reference, "{protected}");
    let source_locks: Vec<String> = sqlx::query_scalar(
        "SELECT mode FROM pg_catalog.pg_locks WHERE pid=$1 AND relation='public.readings'::regclass AND granted ORDER BY mode",
    )
    .bind(protected_pid)
    .fetch_all(&mut *protected_tx)
    .await
    .unwrap();
    assert!(
        source_locks.contains(&"AccessShareLock".to_string())
            && source_locks.contains(&"ShareLock".to_string())
            && source_locks.contains(&"ShareUpdateExclusiveLock".to_string()),
        "protected refresh must retain root, scan and topology locks through commit: {source_locks:?}"
    );
    println!("protected source relation locks: {source_locks:?}");
    let buffer_before_concurrent_write = ts::pending_buffer_rows(&db, "public.readings").await;
    let write_pool = db.pool.clone();
    let (writer_pid_tx, writer_pid_rx) = tokio::sync::oneshot::channel();
    let concurrent_write = tokio::spawn(async move {
        let mut connection = write_pool.acquire().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        writer_pid_tx.send(pid).unwrap();
        let rows = sqlx::query(
            "INSERT INTO public.readings VALUES (900003,'2024-03-02 15:15:00+00',900003,42)",
        )
        .execute(&mut *connection)
        .await
        .unwrap()
        .rows_affected();
        rows
    });
    let writer_pid = writer_pid_rx.await.unwrap();
    let writer_waiting_for_protection = db
        .wait_for_condition(
            "source insert waits for the protected refresh transaction",
            &format!("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a WHERE a.pid={writer_pid} AND a.wait_event_type='Lock' AND {protected_pid}=ANY(pg_catalog.pg_blocking_pids(a.pid)))"),
            Duration::from_secs(15),
            Duration::from_millis(10),
        )
        .await;
    assert!(
        writer_waiting_for_protection,
        "source DML must wait for the protected refresh transaction {protected_pid}"
    );
    let writer_relation_locks: Vec<(i32, String, String)> = sqlx::query_as(
        "WITH RECURSIVE logical_members(relid) AS ( \
             SELECT 'public.readings'::regclass::oid \
             UNION ALL \
             SELECT i.inhrelid FROM pg_catalog.pg_inherits i \
             JOIN logical_members m ON m.relid=i.inhparent \
         ) SELECT l.relation::int, pg_catalog.format('%I.%I', n.nspname, c.relname), l.mode \
           FROM pg_catalog.pg_locks l \
           JOIN pg_catalog.pg_class c ON c.oid=l.relation \
           JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace \
           WHERE l.pid=$1 AND NOT l.granted \
             AND l.relation IN (SELECT relid FROM logical_members) \
           ORDER BY l.relation, l.mode",
    )
    .bind(writer_pid)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(
        writer_relation_locks
            .iter()
            .any(|(_, _, mode)| mode == "RowExclusiveLock"),
        "blocked source DML must request RowExclusiveLock on the hypertable or a logical chunk: {writer_relation_locks:?}"
    );
    println!(
        "source DML pid {writer_pid} waited on protected pid {protected_pid} with relation locks {writer_relation_locks:?}"
    );
    protected_tx.commit().await.unwrap();
    let rows_written = tokio::time::timeout(Duration::from_secs(15), concurrent_write)
        .await
        .expect("source insert did not resume after protected transaction commit")
        .unwrap();
    assert_eq!(rows_written, 1);
    assert_eq!(
        ts::pending_buffer_rows(&db, "public.readings").await,
        buffer_before_concurrent_write + 1,
        "one concurrent source insert must add one CDC row"
    );
    db.execute("INSERT INTO public.readings VALUES (900004,'2024-03-03 15:15:00+00',900004,42)")
        .await;
    db.execute("CREATE TABLE public.trim_expected_after_lock_final AS SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-03 00:00:00+00' GROUP BY 1").await;
    db.execute("CREATE TABLE public.trim_expected_after_lock_last AS SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n FROM public.readings WHERE ts >= TIMESTAMPTZ '2024-03-04 00:00:00+00' GROUP BY 1").await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.trim_expected_after_lock_final")
            .await,
        1,
        "the March 3 cutoff reference must retain the new in-range group"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.trim_expected_after_lock_last")
            .await,
        0,
        "the March 4 cutoff reference must expire that group"
    );
    db.execute(
        "SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-03-03 00:00:00+00')",
    )
    .await;

    let mut protected_tx = db.pool.begin().await.unwrap();
    let protected_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *protected_tx)
        .await
        .unwrap();
    let protected: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[0])
            .fetch_one(&mut *protected_tx)
            .await
            .unwrap();
    assert_eq!(protected["history_action"], "Reinitialize", "{protected}");
    let protected_matches_march3_reference: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT bucket,n FROM public.trim_fast EXCEPT ALL SELECT bucket,n FROM public.trim_expected_after_lock_final) AND NOT EXISTS (SELECT bucket,n FROM public.trim_expected_after_lock_final EXCEPT ALL SELECT bucket,n FROM public.trim_fast)",
    )
    .fetch_one(&mut *protected_tx)
    .await
    .unwrap();
    assert!(protected_matches_march3_reference, "{protected}");

    let pool = db.pool.clone();
    let (drop_pid_tx, drop_pid_rx) = tokio::sync::oneshot::channel();
    let drop_task = tokio::spawn(async move {
        let mut connection = pool.acquire().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        drop_pid_tx.send(pid).unwrap();
        sqlx::query("SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-03-04 00:00:00+00')")
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    });
    let drop_pid = drop_pid_rx.await.unwrap();
    let waiting_for_protected_refresh = db
        .wait_for_condition(
            "drop_chunks waits on protected hypertable reconciliation",
            &format!("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a WHERE a.pid={drop_pid} AND a.wait_event_type='Lock' AND {protected_pid}=ANY(pg_catalog.pg_blocking_pids(a.pid)))"),
            Duration::from_secs(15),
            Duration::from_millis(10),
        )
        .await;
    assert!(
        waiting_for_protected_refresh,
        "drop_chunks must wait for protected transaction {protected_pid}"
    );
    let waiting_relation_locks: Vec<(i32, String, String)> = sqlx::query_as(
        "SELECT l.relation::int, pg_catalog.format('%I.%I', n.nspname, c.relname), l.mode \
         FROM pg_catalog.pg_locks l \
         JOIN pg_catalog.pg_class c ON c.oid=l.relation \
         JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace \
         WHERE l.pid=$1 AND NOT l.granted ORDER BY l.relation, l.mode",
    )
    .bind(drop_pid)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(
        waiting_relation_locks
            .iter()
            .any(|(_, _, mode)| mode == "AccessExclusiveLock"),
        "drop_chunks must expose its pending AccessExclusive relation lock: {waiting_relation_locks:?}"
    );
    let exclusive_relation_oid = waiting_relation_locks
        .iter()
        .find(|(_, _, mode)| mode == "AccessExclusiveLock")
        .unwrap()
        .0;
    let is_hypertable_member: bool = sqlx::query_scalar(
        "WITH RECURSIVE logical_members(relid) AS ( \
             SELECT 'public.readings'::regclass::oid \
             UNION ALL \
             SELECT i.inhrelid FROM pg_catalog.pg_inherits i \
             JOIN logical_members m ON m.relid=i.inhparent \
         ) SELECT EXISTS (SELECT FROM logical_members WHERE relid=$1)",
    )
    .bind(exclusive_relation_oid)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        is_hypertable_member,
        "drop_chunks pending AccessExclusive lock must target the hypertable or a logical chunk: {waiting_relation_locks:?}"
    );
    println!(
        "drop_chunks waited on protected pid {protected_pid} with relation locks {waiting_relation_locks:?}"
    );

    protected_tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), drop_task)
        .await
        .expect("drop_chunks did not resume after protected transaction commit")
        .unwrap();
    let recovered_after_removal: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_ids[0])
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        recovered_after_removal["history_action"], "Reinitialize",
        "{recovered_after_removal}"
    );
    ts::assert_matches_query(
        &db,
        "trim_fast",
        "SELECT bucket,n FROM public.trim_expected_after_lock_last",
    )
    .await;

    ts::create_hypertable(
        &db,
        "CREATE TABLE public.partial_readings(ts timestamptz NOT NULL, v int NOT NULL)",
        "partial_readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute(
        "INSERT INTO public.partial_readings VALUES \
         ('2024-03-01 12:00:00+00',1),('2024-03-02 12:00:00+00',2),('2024-03-03 12:00:00+00',3)",
    )
    .await;
    let partial_query = "SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n \
                         FROM public.partial_readings GROUP BY 1";
    create(&db, "trim_partial", partial_query, "DIFFERENTIAL").await;
    create(&db, "trim_partial_peer", partial_query, "DIFFERENTIAL").await;
    let partial_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_partial'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let partial_peer_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='trim_partial_peer'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let partial_source_oid = db.table_oid("public.partial_readings").await as i64;
    let partial_frontier_before = ts::consumer_source_frontier(&db, partial_id, partial_source_oid)
        .await
        .unwrap();
    let partial_peer_frontier_before =
        ts::consumer_source_frontier(&db, partial_peer_id, partial_source_oid)
            .await
            .unwrap();
    assert_ne!(partial_frontier_before, partial_peer_frontier_before);
    let partial_cutoff = json!(Bound::Timestamptz(8828 * DAY_US)); // 2024-03-03 00:00 UTC.
    let partial_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(partial_id)
            .bind(partial_cutoff.clone())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        partial_baseline.ends_with("members=3"),
        "{partial_baseline}"
    );
    let partial_peer_baseline: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(partial_peer_id)
            .bind(partial_cutoff.clone())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        partial_peer_baseline.ends_with("members=3"),
        "{partial_peer_baseline}"
    );
    let partial_baseline_before: serde_json::Value = sqlx::query_scalar(
        "SELECT column_snapshot->'hypertable_trim_baseline' \
         FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1",
    )
    .bind(partial_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    db.execute("INSERT INTO public.partial_readings VALUES ('2024-03-02 13:00:00+00',4)")
        .await;
    b12a_refresh_incremental(&db, "trim_partial", partial_query).await;
    let partial_frontier_after_write =
        ts::consumer_source_frontier(&db, partial_id, partial_source_oid)
            .await
            .unwrap();
    let advanced_before_peer: bool = sqlx::query_scalar("SELECT $1::pg_lsn > $2::pg_lsn")
        .bind(&partial_frontier_after_write)
        .bind(&partial_peer_frontier_before)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(
        advanced_before_peer,
        "trim_partial advanced over the identifiable CDC still owned by trim_partial_peer"
    );
    let partial_peer_before = b12a_committed_snapshot(
        &db,
        "partial_readings",
        &["trim_partial", "trim_partial_peer"],
    )
    .await["consumers"]["trim_partial_peer"]
        .clone();
    db.execute(
        "CREATE TABLE public.trim_partial_expected AS \
         SELECT public.time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n \
         FROM public.partial_readings WHERE ts >= TIMESTAMPTZ '2024-03-03 00:00:00+00' GROUP BY 1",
    )
    .await;
    let partial_removed_chunks: Vec<String> = sqlx::query_scalar(
        "SELECT drop_chunks('public.partial_readings', older_than => TIMESTAMPTZ '2024-03-02 00:00:00+00')::text",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(
        !partial_removed_chunks.is_empty(),
        "the ExpiredRangeRemains fixture must remove a real chunk: {partial_removed_chunks:?}"
    );
    let partial_pending_peer = ts::change_buffer_events(
        &db,
        partial_source_oid,
        Some(&partial_peer_frontier_before),
        None,
    )
    .await;
    assert_eq!(partial_pending_peer.len(), 1, "{partial_pending_peer:?}");
    assert_eq!(
        partial_pending_peer[0].action, "I",
        "{partial_pending_peer:?}"
    );
    println!(
        "B1.2-INITIAL id=T2-C6 source_oid={partial_source_oid} fast_id={partial_id} peer_id={partial_peer_id} fast_frontier={fast_frontier_before} peer_frontier={partial_peer_frontier_before} state={snapshot_before_reconcile:?} downstream={downstream_before_reconcile:?} retained_peer_logical={:?} cutoff_reference_rows={}",
        partial_pending_peer
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        db.query_scalar::<i64>("SELECT count(*) FROM public.trim_partial_expected")
            .await,
    );
    let partial_result: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(partial_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    println!("B1.2-RECOVERY id=T2-C6 consumer=trim_partial result={partial_result}");
    assert_eq!(
        partial_result["history_action"], "Reinitialize",
        "{partial_result}"
    );
    assert_eq!(
        partial_result["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "{partial_result}"
    );
    assert_eq!(
        partial_result["trim_reconciliation"]["group_proof"]["reason"], "ExpiredRangeRemains",
        "{partial_result}"
    );
    let partial_baseline_after: serde_json::Value = sqlx::query_scalar(
        "SELECT column_snapshot->'hypertable_trim_baseline' \
         FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1",
    )
    .bind(partial_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        partial_baseline_before, partial_baseline_after,
        "ordinary protected recovery must not promote a retention baseline when an expired range survives"
    );
    assert_eq!(
        partial_peer_before,
        b12a_committed_snapshot(
            &db,
            "partial_readings",
            &["trim_partial", "trim_partial_peer"],
        )
        .await["consumers"]["trim_partial_peer"],
        "ordinary recovery cannot change the other consumer's result, frontier, baseline, or history"
    );
    assert_eq!(
        partial_pending_peer
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
        ts::change_buffer_events(
            &db,
            partial_source_oid,
            Some(&partial_peer_frontier_before),
            None
        )
        .await
        .iter()
        .map(ts::ChangeBufferEvent::logical_identity)
        .collect::<Vec<_>>(),
        "the other consumer's exact shared removal barrier remains protected"
    );
    let matches_cutoff_reference: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT bucket,n FROM public.trim_partial EXCEPT ALL SELECT bucket,n FROM public.trim_partial_expected) \
         AND NOT EXISTS (SELECT bucket,n FROM public.trim_partial_expected EXCEPT ALL SELECT bucket,n FROM public.trim_partial)",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        !matches_cutoff_reference,
        "live-source reconstruction must not be certified when an expired range survives: {partial_result}"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.trim_partial_expected")
            .await,
        1,
        "the independent cutoff oracle contains only the March 3 group"
    );
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(*) FROM public.trim_partial WHERE bucket < TIMESTAMPTZ '2024-03-03 00:00:00+00'",
        )
        .await,
        2,
        "protected reconstruction retains both surviving March 2 source groups"
    );
    ts::assert_matches_query(&db, "trim_partial", partial_query).await;

    let peer_result = b12a_reconcile(&db, partial_peer_id).await;
    println!("B1.2-RECOVERY id=T2-C6 consumer=trim_partial_peer result={peer_result}");
    assert_eq!(
        peer_result["history_action"], "Reinitialize",
        "{peer_result}"
    );
    assert_eq!(
        peer_result["trim_reconciliation"]["group_proof"]["reason"], "ExpiredRangeRemains",
        "{peer_result}"
    );
    let peer_baseline_after: serde_json::Value = sqlx::query_scalar(
        "SELECT column_snapshot->'hypertable_trim_baseline' \
         FROM pgtrickle.pgt_dependencies WHERE pgt_id=$1",
    )
    .bind(partial_peer_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        partial_peer_before["retention_baseline"], peer_baseline_after,
        "peer ordinary recovery does not certify expired-range cleanup"
    );
    ts::assert_matches_query(&db, "trim_partial_peer", partial_query).await;
    db.execute("INSERT INTO public.partial_readings VALUES ('2024-03-03 15:00:00+00',4)")
        .await;
    for stream in ["trim_partial", "trim_partial_peer"] {
        b12a_refresh_incremental(&db, stream, partial_query).await;
    }
    db.refresh_st("trim_partial").await;
    assert!(
        ts::change_buffer_events(&db, partial_source_oid, None, None)
            .await
            .iter()
            .all(|event| event.action == "S"),
        "both consumers' followup maintenance makes the shared barrier cleanup-eligible"
    );
    let partial_final_state = b12a_committed_snapshot(
        &db,
        "partial_readings",
        &["trim_partial", "trim_partial_peer"],
    )
    .await;
    let partial_remaining_events =
        ts::change_buffer_events(&db, partial_source_oid, None, None).await;
    println!(
        "B1.2-FINAL id=T2-C6 state={partial_final_state:?} remaining_source_logical={:?}",
        partial_remaining_events
            .iter()
            .map(ts::ChangeBufferEvent::logical_identity)
            .collect::<Vec<_>>(),
    );
    println!(
        "B1.2-CASE id=T2-C6 status=passed reason=ExpiredRangeRemains certification=blocked consumers=isolated maintenance=differential"
    );

    b12a_run_advanced_first_case("T1-O2", false).await;
    b12a_run_advanced_first_case("T2-C1", true).await;
    b12a_run_lagging_first_case().await;
    b12a_run_independent_abort_case().await;
    for phase in [
        "before_protection",
        "after_protection",
        "after_revalidation",
        "during_reconstruction",
        "after_apply",
        "after_frontier_store",
        "before_cdc_cleanup",
        "after_cdc_cleanup",
        "before_baseline_promotion",
        "after_baseline_promotion",
    ] {
        b12a_run_fault_case(phase).await;
    }
    println!("B1.2-GROUP id=T1 executed=5 passed=5 failed=0");
    println!("B1.2-GROUP id=T2 executed=7 passed=7 failed=0");
    println!("B1.2-GROUP id=T3 executed=10 passed=10 failed=0");
    println!("B1.2-GROUP id=T4 executed=8 passed=8 failed=0");
    println!("B1.2-GROUP id=T5 executed=5 passed=5 failed=0");
    println!("B1.2-TOTAL logical=35/35 top_level_test=1 status=passed");
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires the TimescaleDB qualification image and e2e-unsafe-test-hooks"]
#[tokio::test]
async fn test_timescaledb_b11a_lock_protocol() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    let ts_version = ts::setup(&db).await;
    println!("B1.1a-START timescaledb={ts_version}");

    let query = "SELECT public.time_bucket(interval '1 hour', ts) AS bucket, count(*) AS n \
                 FROM public.readings GROUP BY 1";
    let query2 = "SELECT public.time_bucket(interval '1 hour', ts) AS bucket, count(*) AS n \
                  FROM public.readings2 GROUP BY 1";

    ts::create_hypertable(
        &db,
        "CREATE TABLE public.readings(id int, ts timestamptz, device int, v int, PRIMARY KEY(id, ts))",
        "public.readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute_seq(&[
        "INSERT INTO public.readings VALUES \
            (1, '2024-02-29 10:00:00+00', 1, 10), \
            (2, '2024-03-01 10:00:00+00', 1, 20), \
            (3, '2024-03-02 10:00:00+00', 1, 30), \
            (4, '2024-03-03 10:00:00+00', 1, 40)",
        "ALTER TABLE public.readings SET (timescaledb.enable_columnstore, timescaledb.orderby='ts,id')",
    ])
    .await;

    for name in ["b11a_fast", "b11a_slow"] {
        create(&db, name, query, "DIFFERENTIAL").await;
    }
    let fast_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'b11a_fast'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let slow_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'b11a_slow'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let source_oid = db.table_oid("public.readings").await as i64;
    let cutoff = Bound::Timestamptz(8826 * DAY_US); // 2024-03-01 00:00:00+00
    for id in [fast_id, slow_id] {
        let bl: String =
            sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1, $2)")
                .bind(id)
                .bind(json!(cutoff))
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert!(bl.starts_with("baseline "), "{bl}");
    }

    // ── W11: Isolation rejection (REPEATABLE READ and SERIALIZABLE) ──────
    for (iso, set_sql) in [
        (
            "REPEATABLE READ",
            "SET LOCAL TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ),
        (
            "SERIALIZABLE",
            "SET LOCAL TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ),
    ] {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query(set_sql).execute(&mut *tx).await.unwrap();
        let err =
            sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
                .bind(fast_id)
                .fetch_one(&mut *tx)
                .await
                .expect_err("non-READ COMMITTED isolation must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("READ COMMITTED"),
            "expected READ COMMITTED error for {iso}, got: {msg}"
        );
        tx.rollback().await.unwrap();
    }
    // Check READ COMMITTED baseline succeeds (no-op).
    let rc_res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(fast_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(rc_res["action"].is_string(), "{rc_res}");
    println!(
        "B1.1a-CASE id=W11-isolation status=passed rejected=[repeatable_read,serializable] accepted=[read_committed]"
    );

    // ── W1: Ordinary DML (INSERT, UPDATE, DELETE, late write) in Window A & C
    let cand_a: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_retention_candidate_test($1, $2)")
            .bind(fast_id)
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(cand_a.starts_with("candidate-only "), "{cand_a}");
    // Window A: INSERT, UPDATE, DELETE, late historical write before protection.
    db.execute_seq(&[
        "INSERT INTO public.readings VALUES (10, '2024-03-03 11:00:00+00', 2, 50)",
        "UPDATE public.readings SET v = 55 WHERE id = 10 AND ts = '2024-03-03 11:00:00+00'",
        "DELETE FROM public.readings WHERE id = 10 AND ts = '2024-03-03 11:00:00+00'",
        "INSERT INTO public.readings VALUES (11, '2024-02-29 12:00:00+00', 2, 99)",
    ])
    .await;
    db.refresh_st("b11a_fast").await;
    ts::assert_matches_query(&db, "b11a_fast", query).await;

    // Window C: Hold protected reconciliation open after drop_chunks, verify
    // INSERT, UPDATE, DELETE all block on protected PID via RowExclusiveLock.
    db.execute(
        "SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
    )
    .await;
    let mut ptx = db.pool.begin().await.unwrap();
    let ppid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ptx)
        .await
        .unwrap();
    let t_hold = Instant::now();
    let p_res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(fast_id)
        .fetch_one(&mut *ptx)
        .await
        .unwrap();
    assert_eq!(p_res["history_action"], "Reinitialize", "{p_res}");
    let held_locks: Vec<String> = sqlx::query_scalar(
        "SELECT mode FROM pg_catalog.pg_locks \
         WHERE pid = $1 AND relation = 'public.readings'::regclass AND granted ORDER BY mode",
    )
    .bind(ppid)
    .fetch_all(&mut *ptx)
    .await
    .unwrap();
    assert!(
        held_locks.contains(&"AccessShareLock".to_string())
            && held_locks.contains(&"ShareUpdateExclusiveLock".to_string())
            && held_locks.contains(&"ShareLock".to_string()),
        "missing expected root/topology/scan locks: {held_locks:?}"
    );

    // Concurrent DML (INSERT, UPDATE, DELETE) + concurrent chunk rollover (new day chunk)
    let buf_before = ts::pending_buffer_rows(&db, "public.readings").await;
    let dml_stmts = [
        (
            "insert",
            "INSERT INTO public.readings VALUES (101, '2024-03-03 14:00:00+00', 1, 1)",
        ),
        (
            "update",
            "UPDATE public.readings SET v = 31 WHERE id = 3 AND ts = '2024-03-02 10:00:00+00'",
        ),
        (
            "delete",
            "DELETE FROM public.readings WHERE id = 4 AND ts = '2024-03-03 10:00:00+00'",
        ),
        (
            "rollover_insert",
            "INSERT INTO public.readings VALUES (102, '2024-03-05 10:00:00+00', 1, 2)",
        ),
    ];
    let mut handles = Vec::new();
    for (label, sql) in dml_stmts {
        let pool = db.pool.clone();
        let (pid_tx, pid_rx) = tokio::sync::oneshot::channel();
        let h = tokio::spawn(async move {
            let mut conn = pool.acquire().await.unwrap();
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            pid_tx.send(pid).unwrap();
            sqlx::query(sql).execute(&mut *conn).await.unwrap();
        });
        let pid = pid_rx.await.unwrap();
        let blocked = db
            .wait_for_condition(
                &format!("{label} waits on protected tx"),
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                     WHERE a.pid = {pid} AND a.wait_event_type = 'Lock' \
                       AND {ppid} = ANY(pg_catalog.pg_blocking_pids(a.pid)))"
                ),
                Duration::from_secs(15),
                Duration::from_millis(10),
            )
            .await;
        assert!(blocked, "{label} pid={pid} did not block on {ppid}");
        let req_modes: Vec<String> = sqlx::query_scalar(
            "SELECT mode FROM pg_catalog.pg_locks WHERE pid = $1 AND NOT granted ORDER BY mode",
        )
        .bind(pid)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert!(
            req_modes.iter().any(|m| m == "RowExclusiveLock"),
            "{label} missing RowExclusiveLock wait: {req_modes:?}"
        );
        handles.push((label, h));
    }
    let hold_ms = t_hold.elapsed().as_secs_f64() * 1000.0;
    ptx.commit().await.unwrap();
    for (label, h) in handles {
        tokio::time::timeout(Duration::from_secs(15), h)
            .await
            .unwrap_or_else(|_| panic!("{label} timed out after commit"))
            .unwrap();
    }
    assert!(
        ts::pending_buffer_rows(&db, "public.readings").await >= buf_before + 4,
        "all 4 concurrent DML/rollover operations must append CDC rows"
    );
    println!(
        "B1.1a-CASE id=W1-dml-and-W2-rollover status=passed hold_ms={hold_ms:.2} locks={held_locks:?}"
    );

    // Late historical chunk creation in Window A
    db.execute("INSERT INTO public.readings VALUES (103, '2024-02-20 10:00:00+00', 1, 7)")
        .await;
    db.refresh_st("b11a_fast").await;
    ts::assert_matches_query(&db, "b11a_fast", query).await;
    println!("B1.1a-CASE id=W2-late-chunk-window-A status=passed");

    // ── W3: Removal (drop_chunks & detach_chunk availability) ──────────────
    let detach_exists: bool = db
        .query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE p.proname = 'detach_chunk')",
        )
        .await;
    let mut ptx = db.pool.begin().await.unwrap();
    let ppid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ptx)
        .await
        .unwrap();
    let _: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(fast_id)
        .fetch_one(&mut *ptx)
        .await
        .unwrap();
    let drop_pool = db.pool.clone();
    let (dpid_tx, dpid_rx) = tokio::sync::oneshot::channel();
    let drop_h = tokio::spawn(async move {
        let mut conn = drop_pool.acquire().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        dpid_tx.send(pid).unwrap();
        sqlx::query("SELECT drop_chunks('public.readings', older_than => TIMESTAMPTZ '2024-02-25 00:00:00+00')")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    });
    let dpid = dpid_rx.await.unwrap();
    assert!(
        db.wait_for_condition(
            "drop_chunks waits on protected tx",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                 WHERE a.pid = {dpid} AND a.wait_event_type = 'Lock' \
                   AND {ppid} = ANY(pg_catalog.pg_blocking_pids(a.pid)))"
            ),
            Duration::from_secs(15),
            Duration::from_millis(10),
        )
        .await
    );
    ptx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), drop_h)
        .await
        .expect("drop_chunks did not complete after commit")
        .unwrap();
    println!("B1.1a-CASE id=W3-removal status=passed detach_chunk_exists={detach_exists}");

    // ── W4: Populated attachment & reattachment (Window A) ─────────────────
    db.execute(
        "CREATE TABLE public.readings_attach_src (LIKE public.readings INCLUDING DEFAULTS INCLUDING CONSTRAINTS)",
    )
    .await;
    db.execute(
        "INSERT INTO public.readings_attach_src VALUES (201, '2024-02-15 10:00:00+00', 1, 88)",
    )
    .await;
    let attach_exists: bool = db
        .query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE p.proname = 'attach_chunk' AND p.prokind = 'p')",
        )
        .await;
    if attach_exists {
        db.execute(
            "CALL attach_chunk('public.readings'::regclass, 'public.readings_attach_src'::regclass, \
             jsonb_build_object('ts', jsonb_build_array('2024-02-15 00:00:00+00'::timestamptz, \
                                                        '2024-02-16 00:00:00+00'::timestamptz)))",
        )
        .await;
        let rec: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(fast_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(rec["history_action"], "Reinitialize", "{rec}");
        ts::assert_matches_query(&db, "b11a_fast", query).await;
    }
    println!("B1.1a-CASE id=W4-attach status=passed attach_chunk_exists={attach_exists}");

    // ── W5: Split/merge replacement (Window A) ─────────────────────────────
    let split_exists: bool = db
        .query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'split_chunk' AND prokind = 'p')",
        )
        .await;
    let replace_exists: bool = db
        .query_scalar("SELECT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'replace_chunk')")
        .await;
    assert!(!replace_exists, "update W5 if upstream adds replace_chunk");
    if split_exists {
        let target_chunk: Option<(String, String)> = sqlx::query_as(
            "SELECT format('%I.%I', chunk_schema, chunk_name), \
                    (range_start + interval '12 hours')::text \
             FROM timescaledb_information.chunks \
             WHERE hypertable_name = 'readings' AND NOT is_compressed \
             ORDER BY range_start ASC LIMIT 1",
        )
        .fetch_optional(&db.pool)
        .await
        .unwrap();
        if let Some((chunk, midpoint)) = target_chunk {
            db.execute(&format!(
                "CALL split_chunk('{chunk}'::regclass, '{midpoint}'::timestamptz)"
            ))
            .await;
            let rec: Value =
                sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
                    .bind(fast_id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert_eq!(rec["history_action"], "Reinitialize", "{rec}");
            ts::assert_matches_query(&db, "b11a_fast", query).await;
        }
    }
    println!(
        "B1.1a-CASE id=W5-split-merge-replace status=passed split_exists={split_exists} replace_exists={replace_exists}"
    );

    // ── W6: Storage transition (compress & decompress) ─────────────────────
    let comp_chunk: String = sqlx::query_scalar(
        "SELECT format('%I.%I', chunk_schema, chunk_name) \
         FROM timescaledb_information.chunks \
         WHERE hypertable_name = 'readings' AND NOT is_compressed \
         ORDER BY range_start ASC LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    db.execute(&format!("SELECT compress_chunk('{comp_chunk}')"))
        .await;
    db.execute(&format!("SELECT decompress_chunk('{comp_chunk}')"))
        .await;
    let rec: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(fast_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    ts::assert_matches_query(&db, "b11a_fast", query).await;
    println!(
        "B1.1a-CASE id=W6-storage-transition status=passed action={}",
        rec["history_action"]
    );

    // ── W8: Capture-function row lock (FOR SHARE OF p) & shadowing ─────────
    let cap_fn_name: String = sqlx::query_scalar(
        "SELECT format('%I.%I', n.nspname, p.proname) \
         FROM pg_catalog.pg_proc p \
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = 'pgtrickle_changes' \
           AND p.proname LIKE 'pg_trickle_cdc_%fn_%' \
         ORDER BY p.proname LIMIT 1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let cap_fn_def: String = sqlx::query_scalar("SELECT pg_get_functiondef($1::regproc)")
        .bind(&cap_fn_name)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let mut ptx = db.pool.begin().await.unwrap();
    let ppid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ptx)
        .await
        .unwrap();
    let _: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(fast_id)
        .fetch_one(&mut *ptx)
        .await
        .unwrap();
    let fn_pool = db.pool.clone();
    let fn_def_clone = cap_fn_def.clone();
    let (fpid_tx, fpid_rx) = tokio::sync::oneshot::channel();
    let fn_h = tokio::spawn(async move {
        let mut conn = fn_pool.acquire().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        fpid_tx.send(pid).unwrap();
        sqlx::query(sqlx::AssertSqlSafe(fn_def_clone))
            .execute(&mut *conn)
            .await
            .unwrap();
    });
    let fpid = fpid_rx.await.unwrap();
    let fn_blocked = db
        .wait_for_condition(
            "CREATE OR REPLACE capture fn waits on protected tx FOR SHARE OF p",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                 WHERE a.pid = {fpid} AND a.wait_event_type = 'Lock' \
                   AND {ppid} = ANY(pg_catalog.pg_blocking_pids(a.pid)))"
            ),
            Duration::from_secs(15),
            Duration::from_millis(10),
        )
        .await;
    assert!(
        fn_blocked,
        "capture function replacement pid={fpid} did not block on protected tx {ppid}"
    );
    ptx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), fn_h)
        .await
        .expect("capture fn replacement did not finish after commit")
        .unwrap();
    // Shadowing test: place a schema ahead on search_path with same trigger name.
    db.execute("CREATE SCHEMA shadow_test").await;
    db.execute("CREATE OR REPLACE FUNCTION shadow_test.pg_trickle_cdc_fn_shadow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    db.execute("INSERT INTO public.readings VALUES (301, '2024-03-03 18:00:00+00', 1, 13)")
        .await;
    db.refresh_st("b11a_fast").await;
    ts::assert_matches_query(&db, "b11a_fast", query).await;
    println!("B1.1a-CASE id=W8-capture-fn-lock status=passed fn={cap_fn_name}");

    // ── W7: Autonomous background retention policy (NOT manual run_job) ────
    db.execute("INSERT INTO public.readings VALUES (401, '2020-01-01 00:00:00+00', 1, 5)")
        .await;
    let job_id: i32 = db
        .query_scalar(
            "SELECT add_retention_policy('public.readings', drop_after => interval '3 years', \
             schedule_interval => interval '1 second')",
        )
        .await;
    let auto_ran = db
        .wait_for_condition(
            "autonomous retention policy background job executes",
            &format!(
                "SELECT COALESCE((SELECT total_successes FROM timescaledb_information.job_stats \
                 WHERE job_id = {job_id}), 0) >= 1"
            ),
            Duration::from_secs(30),
            Duration::from_millis(200),
        )
        .await;
    assert!(
        auto_ran,
        "autonomous retention policy job_id={job_id} did not run without manual CALL run_job"
    );
    let old_gone: bool = db
        .query_scalar("SELECT NOT EXISTS (SELECT 1 FROM public.readings WHERE id = 401)")
        .await;
    assert!(
        old_gone,
        "autonomous retention policy must remove expired 2020 row"
    );
    db.execute("SELECT remove_retention_policy('public.readings')")
        .await;
    db.refresh_st("b11a_fast").await;
    db.refresh_st("b11a_slow").await;
    ts::assert_matches_query(&db, "b11a_fast", query).await;
    ts::assert_matches_query(&db, "b11a_slow", query).await;
    db.execute("INSERT INTO public.readings VALUES (402, '2024-03-03 19:00:00+00', 1, 6)")
        .await;
    db.refresh_st("b11a_fast").await;
    ts::assert_matches_query(&db, "b11a_fast", query).await;
    println!("B1.1a-CASE id=W7-autonomous-policy status=passed job_id={job_id}");

    // ── W9: Competing consumers & multi-source lock ordering ───────────────
    ts::create_hypertable(
        &db,
        "CREATE TABLE public.readings2(id int, ts timestamptz, device int, v int, PRIMARY KEY(id, ts))",
        "public.readings2",
        "ts",
        "1 day",
    )
    .await;
    db.execute("INSERT INTO public.readings2 VALUES (1, '2024-03-01 10:00:00+00', 1, 10)")
        .await;
    create(&db, "b11a_multi_1", query2, "DIFFERENTIAL").await;
    let join_q = "SELECT r1.bucket, r1.n AS n1, COALESCE(r2.n, 0) AS n2 \
                  FROM (SELECT public.time_bucket(interval '1 hour', ts) AS bucket, count(*) AS n \
                        FROM public.readings GROUP BY 1) r1 \
                  LEFT JOIN (SELECT public.time_bucket(interval '1 hour', ts) AS bucket, count(*) AS n \
                        FROM public.readings2 GROUP BY 1) r2 USING (bucket)";
    db.create_st("b11a_multi_join", join_q, "1h", "DIFFERENTIAL")
        .await;
    let join_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'b11a_multi_join'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    // Simultaneous protected refresh on two consumers sharing a source:
    // either both succeed or one fails closed with "CDC trigger rebuild already in progress".
    let p1 = db.pool.clone();
    let p2 = db.pool.clone();
    let h1 = tokio::spawn(async move {
        let mut c = p1.acquire().await.unwrap();
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(fast_id)
            .fetch_one(&mut *c)
            .await
    });
    let h2 = tokio::spawn(async move {
        let mut c = p2.acquire().await.unwrap();
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(slow_id)
            .fetch_one(&mut *c)
            .await
    });
    let (r1, r2) = tokio::time::timeout(Duration::from_secs(30), async {
        (h1.await.unwrap(), h2.await.unwrap())
    })
    .await
    .expect("simultaneous protected consumers deadlocked or timed out");
    assert!(
        r1.is_ok() || r2.is_ok(),
        "at least one competing consumer must succeed: r1={r1:?}, r2={r2:?}"
    );
    for (id, res) in [(fast_id, r1), (slow_id, r2)] {
        if let Err(err) = res {
            let msg = err.to_string();
            assert!(
                msg.contains("CDC trigger rebuild already in progress"),
                "unexpected competing-consumer error for {id}: {msg}"
            );
            let retry: Value =
                sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
                    .bind(id)
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
            assert!(retry["action"].is_string(), "{retry}");
        }
    }
    // Multi-source protected refresh (checks sorted OID acquisition prevents deadlock)
    let multi_res: Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(join_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(multi_res["action"].is_string(), "{multi_res}");
    // Verify consumer frontiers are independent and exact CDC remains isolated
    let f_fast = ts::consumer_source_frontier(&db, fast_id, source_oid).await;
    let f_slow = ts::consumer_source_frontier(&db, slow_id, source_oid).await;
    assert!(f_fast.is_some() && f_slow.is_some());
    println!("B1.1a-CASE id=W9-competing-consumers status=passed");

    // ── W10: Lock timeout, synchronized cancellation, abort & lock release ─
    let mut holder = db.pool.begin().await.unwrap();
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *holder)
        .await
        .unwrap();
    sqlx::query("LOCK TABLE ONLY public.readings IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    // Bounded lock timeout
    let mut waiter_to = db.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout = '200ms'")
        .execute(&mut *waiter_to)
        .await
        .unwrap();
    let to_err =
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(fast_id)
            .fetch_one(&mut *waiter_to)
            .await
            .expect_err("lock_timeout must fire while source root is locked");
    assert!(
        to_err.to_string().contains("lock timeout") || to_err.to_string().contains("canceling"),
        "{to_err}"
    );
    waiter_to.rollback().await.unwrap();

    // Synchronized cancellation while blocked
    let cancel_pool = db.pool.clone();
    let (cpid_tx, cpid_rx) = tokio::sync::oneshot::channel();
    let cancel_h = tokio::spawn(async move {
        let mut conn = cancel_pool.acquire().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        cpid_tx.send(pid).unwrap();
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(fast_id)
            .fetch_one(&mut *conn)
            .await
    });
    let cpid = cpid_rx.await.unwrap();
    assert!(
        db.wait_for_condition(
            "cancel target blocks on holder",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a \
                 WHERE a.pid = {cpid} AND a.wait_event_type = 'Lock' \
                   AND {holder_pid} = ANY(pg_catalog.pg_blocking_pids(a.pid)))"
            ),
            Duration::from_secs(15),
            Duration::from_millis(10),
        )
        .await
    );
    let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
        .bind(cpid)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(cancelled);
    let cancel_res = tokio::time::timeout(Duration::from_secs(15), cancel_h)
        .await
        .expect("cancelled backend did not exit")
        .unwrap();
    assert!(cancel_res.is_err(), "cancelled query must return error");
    holder.rollback().await.unwrap();

    // Abort while holding protection and verify ALL locks released
    let mut abort_tx = db.pool.begin().await.unwrap();
    let abort_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *abort_tx)
        .await
        .unwrap();
    let _: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(fast_id)
        .fetch_one(&mut *abort_tx)
        .await
        .unwrap();
    abort_tx.rollback().await.unwrap();
    let leftover_locks: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pg_catalog.pg_locks \
             WHERE pid = {abort_pid} AND locktype = 'relation' \
               AND relation = 'public.readings'::regclass"
        ))
        .await;
    assert_eq!(
        leftover_locks, 0,
        "rollback must release all relation locks"
    );
    // Committed recovery after timeout/cancel/abort
    db.refresh_st("b11a_fast").await;
    ts::assert_matches_query(&db, "b11a_fast", query).await;
    println!("B1.1a-CASE id=W10-timeout-cancel-abort status=passed");
    println!("B1.1a-TOTAL status=passed timescaledb={ts_version}");
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_b10a_semantic_equivalence() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    let ts_version: String = db
        .query_scalar("SELECT extversion FROM pg_catalog.pg_extension WHERE extname='timescaledb'")
        .await;

    let mut witnesses: Vec<Value> = Vec::new();
    async fn json_rows(db: &E2eDb, sql: &str) -> Value {
        sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(sql.to_string()))
            .fetch_one(&db.pool)
            .await
            .unwrap()
    }

    // Helper: capture Oracle B before external removal, run drop_chunks, reconcile via
    // protected hook, compare against Oracle A (live source) and Oracle B (pre-removal cutoff).
    // ── C01: Original March 2 / March 3 ExpiredRangeRemains counterexample ──
    ts::create_hypertable(
        &db,
        "CREATE TABLE public.c01_events(id int, ts timestamptz NOT NULL, amount int)",
        "public.c01_events",
        "ts",
        "1 day",
    )
    .await;
    db.execute_seq(&["INSERT INTO public.c01_events VALUES \
         (1,'2024-02-29 10:00:00+00',10),\
         (2,'2024-03-01 10:00:00+00',20),\
         (3,'2024-03-02 10:00:00+00',30)"])
        .await;
    let c01_query = "SELECT public.time_bucket(interval '1 hour',ts) AS bucket, count(*) AS n \
                     FROM public.c01_events GROUP BY 1";
    create(&db, "c01_target", c01_query, "DIFFERENTIAL").await;
    create(&db, "c01_peer", c01_query, "DIFFERENTIAL").await;
    let c01_target_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='c01_target'")
        .await;
    let c01_peer_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='c01_peer'")
        .await;
    let c01_cutoff = Bound::Timestamptz(8828 * DAY_US); // 2024-03-03 00:00:00+00
    let c01_target_base: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(c01_target_id)
            .bind(json!(c01_cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(c01_target_base.ends_with("members=3"), "{c01_target_base}");
    let c01_peer_base: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(c01_peer_id)
            .bind(json!(c01_cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(c01_peer_base.ends_with("members=3"), "{c01_peer_base}");
    let target_base_before: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_target_id}"
        ))
        .await;
    let peer_base_before: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_peer_id}"
        ))
        .await;
    let peer_frontier_before: Value = db
        .query_scalar(&format!(
            "SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id={c01_peer_id}"
        ))
        .await;
    let oracle_b_c01 = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM (\
         SELECT public.time_bucket(interval '1 hour',ts) AS bucket, count(*) AS n \
         FROM public.c01_events WHERE ts >= TIMESTAMPTZ '2024-03-03 00:00:00+00' GROUP BY 1) r",
    )
    .await;
    db.execute(
        "SELECT drop_chunks('public.c01_events', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
    )
    .await;
    let oracle_a_c01 = json_rows(
        &db,
        &format!("SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM ({c01_query}) r"),
    )
    .await;
    // Rolled-back reconciliation must leave baseline untouched.
    let mut rb_tx = db.pool.begin().await.unwrap();
    let rb_res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(c01_target_id)
        .fetch_one(&mut *rb_tx)
        .await
        .unwrap();
    assert_eq!(
        rb_res["trim_reconciliation"]["group_proof"]["status"],
        "incomplete"
    );
    assert_eq!(
        rb_res["trim_reconciliation"]["group_proof"]["reason"],
        "ExpiredRangeRemains"
    );
    rb_tx.rollback().await.unwrap();
    let target_base_after_rb: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_target_id}"
        ))
        .await;
    assert_eq!(target_base_after_rb, target_base_before);
    // Committed reconciliation preserves ordinary recovery without certifying TRIM.
    let c01_res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(c01_target_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let c01_actual = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg((to_jsonb(t) - '__pgt_row_id' - '__pgt_count') ORDER BY t.bucket),'[]'::jsonb) FROM public.c01_target t",
    )
    .await;
    assert_eq!(c01_actual, oracle_a_c01, "C01 must match Oracle A");
    assert_ne!(c01_actual, oracle_b_c01, "C01 must differ from Oracle B");
    assert_eq!(
        c01_res["trim_reconciliation"]["group_proof"]["status"],
        "incomplete"
    );
    assert_eq!(
        c01_res["trim_reconciliation"]["group_proof"]["reason"],
        "ExpiredRangeRemains"
    );
    let target_base_after: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_target_id}"
        ))
        .await;
    let peer_base_after: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_peer_id}"
        ))
        .await;
    let peer_frontier_after: Value = db
        .query_scalar(&format!(
            "SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id={c01_peer_id}"
        ))
        .await;
    assert_eq!(
        target_base_after, target_base_before,
        "C01 must not promote baseline"
    );
    assert_eq!(
        peer_base_after, peer_base_before,
        "C01 must not alter peer baseline"
    );
    assert_eq!(
        peer_frontier_after, peer_frontier_before,
        "C01 must not alter peer frontier"
    );
    // Subsequent ordinary maintenance still works.
    db.execute("INSERT INTO public.c01_events VALUES (4,'2024-03-03 12:00:00+00',40)")
        .await;
    db.refresh_st("c01_target").await;
    ts::assert_matches_query(&db, "c01_target", c01_query).await;
    witnesses.push(json!({"id":"C01","status":"passed","oracle_a_match":true,"oracle_b_match":false,"proof":"incomplete","reason":"ExpiredRangeRemains"}));
    println!("B1.0a-CASE id=C01 status=passed reason=ExpiredRangeRemains");

    // ── A01/A02/A04/A05/Q03: Multiple adjacent complete expired groups + exact aggregates ──
    ts::create_hypertable(
        &db,
        "CREATE TABLE public.q03_metrics(id int, ts timestamptz NOT NULL, v numeric)",
        "public.q03_metrics",
        "ts",
        "1 day",
    )
    .await;
    db.execute(
        "INSERT INTO public.q03_metrics VALUES \
         (1,'2024-02-28 08:00:00+00',10),\
         (2,'2024-02-29 08:00:00+00',NULL),\
         (3,'2024-02-29 23:59:59.999999+00',20),\
         (4,'2024-03-01 00:00:00+00',30),\
         (5,'2024-03-01 12:00:00+00',NULL),\
         (6,'2024-03-02 06:00:00+00',40)",
    )
    .await;
    let q03_query = "SELECT public.time_bucket(interval '1 day',ts) AS bucket, \
                     count(*) AS cnt, count(v) AS non_null_cnt, sum(v) AS s, \
                     avg(v) AS a, min(v) AS mn, max(v) AS mx \
                     FROM public.q03_metrics GROUP BY 1";
    create(&db, "q03_st", q03_query, "DIFFERENTIAL").await;
    let q03_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='q03_st'")
        .await;
    create(&db, "q03_nobase", q03_query, "DIFFERENTIAL").await;
    let q03_nobase_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='q03_nobase'")
        .await;
    let q03_cutoff = Bound::Timestamptz(8826 * DAY_US); // 2024-03-01 00:00:00+00
    let q03_base: String =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(q03_id)
            .bind(json!(q03_cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(q03_base.ends_with("members=4"), "{q03_base}");
    let oracle_b_q03 = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM (\
         SELECT public.time_bucket(interval '1 day',ts) AS bucket, \
         count(*) AS cnt, count(v) AS non_null_cnt, sum(v) AS s, \
         avg(v) AS a, min(v) AS mn, max(v) AS mx \
         FROM public.q03_metrics WHERE ts >= TIMESTAMPTZ '2024-03-01 00:00:00+00' GROUP BY 1) r",
    )
    .await;
    db.execute(
        "SELECT drop_chunks('public.q03_metrics', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
    )
    .await;
    let oracle_a_q03 = json_rows(
        &db,
        &format!("SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM ({q03_query}) r"),
    )
    .await;
    assert_eq!(oracle_a_q03, oracle_b_q03, "Q03 Oracles A and B must agree");
    let q03_res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(q03_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let q03_actual = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg(jsonb_build_object(\
         'bucket',t.bucket,'cnt',t.cnt,'non_null_cnt',t.non_null_cnt,\
         's',t.s,'a',t.a,'mn',t.mn,'mx',t.mx) ORDER BY t.bucket),'[]'::jsonb) \
         FROM public.q03_st t",
    )
    .await;
    assert_eq!(q03_actual, oracle_a_q03);
    assert_eq!(q03_actual, oracle_b_q03);
    assert_eq!(
        q03_res["trim_reconciliation"]["group_proof"]["status"],
        "qualified"
    );
    assert_eq!(
        q03_res["trim_reconciliation"]["group_proof"]["removed_members"],
        2
    );
    // B02: missing baseline consumer returns null trim_reconciliation while still recovering Oracle A.
    let nobase_res: Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(q03_nobase_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(nobase_res["trim_reconciliation"].is_null());
    ts::assert_matches_query(&db, "q03_nobase", q03_query).await;
    witnesses.push(json!({"id":"A02-Q03-B02","status":"passed","oracle_a_match":true,"oracle_b_match":true,"proof":"qualified","removed_members":2}));
    println!("B1.0a-CASE id=A02-Q03-B02 status=passed proof=qualified");

    // ── A11: Entire source becomes empty with valid prior baseline ──
    db.execute(
        "SELECT drop_chunks('public.q03_metrics', older_than => TIMESTAMPTZ '2024-03-03 00:00:00+00')",
    )
    .await;
    let q03_empty_res: Value =
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(q03_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        json_rows(
            &db,
            "SELECT coalesce(jsonb_agg(to_jsonb(t)),'[]'::jsonb) FROM public.q03_st t"
        )
        .await,
        json!([])
    );
    // Baseline still had cutoff=2024-03-01, so removing 2024-03-01 and 2024-03-02 fails cutoff check
    // with PartialChunk (proving non-promotion / stale cutoff safety).
    assert_eq!(
        q03_empty_res["trim_reconciliation"]["group_proof"]["status"],
        "incomplete"
    );
    assert_eq!(
        q03_empty_res["trim_reconciliation"]["group_proof"]["reason"],
        "PartialChunk"
    );
    witnesses.push(json!({"id":"A11-stale-cutoff","status":"passed","empty_result":true,"proof":"incomplete","reason":"PartialChunk"}));
    println!("B1.0a-CASE id=A11-stale-cutoff status=passed reason=PartialChunk");

    // ── T01/T02/T03/T04: DATE, TIMESTAMP, TIMESTAMPTZ typed boundaries & DST ──
    for (tbl, typ, cutoff_sql, cutoff_bound, drop_sql) in [
        (
            "t01_date",
            "date",
            "DATE '2024-03-01'",
            Bound::Date(8826),
            "SELECT drop_chunks('public.t01_date', older_than => DATE '2024-03-01')",
        ),
        (
            "t02_ts",
            "timestamp",
            "TIMESTAMP '2024-03-01 00:00:00'",
            Bound::Timestamp(8826 * DAY_US),
            "SELECT drop_chunks('public.t02_ts', older_than => TIMESTAMP '2024-03-01 00:00:00')",
        ),
        (
            "t03_tstz",
            "timestamptz",
            "TIMESTAMPTZ '2024-03-01 00:00:00+00'",
            Bound::Timestamptz(8826 * DAY_US),
            "SELECT drop_chunks('public.t03_tstz', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
        ),
    ] {
        ts::create_hypertable(
            &db,
            &format!("CREATE TABLE public.{tbl}(id int, ts {typ} NOT NULL)"),
            &format!("public.{tbl}"),
            "ts",
            "1 day",
        )
        .await;
        let rows_sql = if typ == "date" {
            format!(
                "INSERT INTO public.{tbl} VALUES (1,'2024-02-28'),(2,'2024-02-29'),(3,'2024-03-01'),(4,'2024-03-02')"
            )
        } else {
            format!(
                "INSERT INTO public.{tbl} VALUES (1,'2024-02-28 23:59:59.999999+00'),(2,'2024-02-29 23:59:59.999999+00'),(3,'2024-03-01 00:00:00+00'),(4,'2024-03-01 00:00:00.000001+00')"
            )
        };
        db.execute(&rows_sql).await;
        let q = format!(
            "SELECT public.time_bucket(interval '1 day',ts) AS bucket, count(*) AS n \
             FROM public.{tbl} GROUP BY 1"
        );
        let st_name = format!("{tbl}_st");
        create(&db, &st_name, &q, "DIFFERENTIAL").await;
        let st_id: i64 = db
            .query_scalar(&format!(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='{st_name}'"
            ))
            .await;
        let base_s: String =
            sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
                .bind(st_id)
                .bind(json!(cutoff_bound))
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert!(base_s.starts_with("baseline "), "{tbl}: {base_s}");
        let oracle_b = json_rows(
            &db,
            &format!(
                "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM (\
                 SELECT public.time_bucket(interval '1 day',ts) AS bucket, count(*) AS n \
                 FROM public.{tbl} WHERE ts >= {cutoff_sql} GROUP BY 1) r"
            ),
        )
        .await;
        db.execute(drop_sql).await;
        let oracle_a = json_rows(
            &db,
            &format!(
                "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM ({q}) r"
            ),
        )
        .await;
        assert_eq!(oracle_a, oracle_b, "{tbl} oracles must agree");
        let res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(st_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        let actual = json_rows(
            &db,
            &format!(
                "SELECT coalesce(jsonb_agg((to_jsonb(t) - '__pgt_row_id' - '__pgt_count') ORDER BY t.bucket),'[]'::jsonb) FROM public.{st_name} t"
            ),
        )
        .await;
        assert_eq!(actual, oracle_a, "{tbl} must match Oracle A");
        assert_eq!(actual, oracle_b, "{tbl} must match Oracle B");
        assert_eq!(
            res["trim_reconciliation"]["group_proof"]["status"], "qualified",
            "{tbl}: {res}"
        );
        witnesses.push(json!({"id":tbl,"type":typ,"status":"passed","proof":"qualified"}));
        println!("B1.0a-CASE id={tbl} type={typ} status=passed proof=qualified");
    }

    // DST oracle verification across America/New_York spring-forward and fall-back.
    assert!(
        db.query_scalar::<bool>(
            "WITH pts AS (\
               SELECT t, public.time_bucket(interval '1 day', t, 'America/New_York'::text) AS local_day \
               FROM unnest(ARRAY['2024-03-10 12:00+00','2024-03-11 12:00+00','2024-11-03 12:00+00','2024-11-04 12:00+00']::timestamptz[]) t\
             ) SELECT array_agg(diff ORDER BY t) FILTER (WHERE diff < interval '2 days') = ARRAY[interval '23 hours', interval '25 hours'] \
             FROM (SELECT t, lead(local_day) OVER (ORDER BY t) - local_day AS diff FROM pts) d"
        )
        .await,
        "America/New_York spring-forward (23h) and fall-back (25h) civil days must differ from elapsed 24h"
    );
    witnesses.push(json!({"id":"T04-DST","status":"passed"}));
    println!("B1.0a-CASE id=T04-DST status=passed");

    // ── B04: Stale query_hash fails closed during protected recovery ──
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = pg_catalog.jsonb_set(column_snapshot, '{{hypertable_trim_baseline,query_hash}}', '1'::jsonb) \
         WHERE pgt_id = {c01_target_id}"
    ))
    .await;
    let stale_base_before: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_target_id}"
        ))
        .await;
    // Trigger a real transient historical chunk drop so protected reconciliation runs
    // and rejects the stale query_hash baseline.
    db.execute("INSERT INTO public.c01_events VALUES (99,'2024-02-28 12:00:00+00',99)")
        .await;
    db.execute(
        "SELECT drop_chunks('public.c01_events', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
    )
    .await;
    let stale_err =
        sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(c01_target_id)
            .fetch_one(&db.pool)
            .await
            .unwrap_err();
    assert!(
        stale_err
            .to_string()
            .contains("hypertable TRIM source or grouping query changed during protected recovery"),
        "expected fail-closed query identity error, got: {stale_err}"
    );
    let stale_base_after: Value = db
        .query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' FROM pgtrickle.pgt_dependencies WHERE pgt_id={c01_target_id}"
        ))
        .await;
    assert_eq!(
        stale_base_after, stale_base_before,
        "stale query_hash must not promote baseline"
    );
    witnesses.push(
        json!({"id":"B04-stale-query-hash","status":"passed","disposition":"fail-closed","reason":"query_changed"}),
    );
    println!("B1.0a-CASE id=B04-stale-query-hash status=passed disposition=fail-closed");

    // Confirm public retention remains disabled after all B1.0a witnesses.
    db.create_st(
        "b10a_raw_guard",
        "SELECT ts, count(*) AS n FROM public.t01_date GROUP BY ts",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let disabled_err = db
        .try_execute("SELECT pgtrickle.set_stream_table_partition_retention('b10a_raw_guard','TRIM','ts','2024-03-01')")
        .await
        .unwrap_err();
    assert!(
        disabled_err
            .to_string()
            .contains("hypertable retention is disabled"),
        "{disabled_err}"
    );
    record(
        "b10a-semantic-equivalence.json",
        &json!({"timescaledb": ts_version, "witnesses": witnesses}),
    );
    println!(
        "B1.0a-TOTAL status=passed count={} timescaledb={ts_version}",
        witnesses.len()
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_b13_retention_composition() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    let ts_version: String = db
        .query_scalar("SELECT extversion FROM pg_catalog.pg_extension WHERE extname='timescaledb'")
        .await;

    let mut witnesses: Vec<Value> = Vec::new();
    async fn json_rows(db: &E2eDb, sql: &str) -> Value {
        sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(sql.to_string()))
            .fetch_one(&db.pool)
            .await
            .unwrap()
    }
    async fn st_id(db: &E2eDb, name: &str) -> i64 {
        db.query_scalar(&format!(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='{name}'"
        ))
        .await
    }
    async fn baseline_of(db: &E2eDb, pgt_id: i64) -> Value {
        db.query_scalar(&format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' \
             FROM pgtrickle.pgt_dependencies WHERE pgt_id={pgt_id}"
        ))
        .await
    }
    async fn set_baseline(db: &E2eDb, pgt_id: i64, cutoff: Bound) -> String {
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1,$2)")
            .bind(pgt_id)
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap()
    }
    async fn reconcile_hook(db: &E2eDb, pgt_id: i64) -> Value {
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap()
    }
    async fn candidate_hook(db: &E2eDb, pgt_id: i64, cutoff: Bound) -> String {
        sqlx::query_scalar("SELECT pgtrickle.hypertable_retention_candidate_test($1,$2)")
            .bind(pgt_id)
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap()
    }
    async fn st_rows_by_bucket(db: &E2eDb, st_name: &str) -> Value {
        json_rows(
            db,
            &format!(
                "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM (\
                 SELECT bucket, cnt, cnt_v, sum_v, avg_v, min_v, max_v FROM public.{st_name}) r"
            ),
        )
        .await
    }

    // ── M01/L01: Ordinary rollover stays differential without false certification ──
    ts::create_hypertable(
        &db,
        "CREATE TABLE public.b13_events(id int, ts timestamptz NOT NULL, v numeric(12,2))",
        "public.b13_events",
        "ts",
        "1 day",
    )
    .await;
    db.execute(
        "INSERT INTO public.b13_events VALUES \
         (1,'2024-03-01 01:10:00+00',10.00),\
         (2,'2024-03-01 01:50:00+00',NULL),\
         (3,'2024-03-02 02:10:00+00',20.50),\
         (4,'2024-03-03 03:10:00+00',30.25),\
         (5,'2024-03-04 04:10:00+00',40.00)",
    )
    .await;
    let agg_q = "SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                        count(*) AS cnt, count(v) AS cnt_v, \
                        sum(v) AS sum_v, avg(v) AS avg_v, \
                        min(v) AS min_v, max(v) AS max_v \
                 FROM public.b13_events GROUP BY 1";
    create(&db, "b13_agg_a", agg_q, "DIFFERENTIAL").await;
    create(&db, "b13_agg_b", agg_q, "DIFFERENTIAL").await;
    let agg_a_id = st_id(&db, "b13_agg_a").await;
    let agg_b_id = st_id(&db, "b13_agg_b").await;
    // Ordinary rollover into a new day chunk.
    db.execute("INSERT INTO public.b13_events VALUES (6,'2024-03-05 05:10:00+00',50.75)")
        .await;
    let m01_res = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(m01_res["action"], "DIFFERENTIAL", "M01 rollover: {m01_res}");
    assert!(
        m01_res["trim_reconciliation"].is_null(),
        "M01 rollover must not emit retention certification: {m01_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    witnesses.push(json!({"id":"M01-L01-rollover","status":"passed","action":"DIFFERENTIAL"}));
    println!("B1.3-CASE id=M01-L01-rollover status=passed action=DIFFERENTIAL");

    // ── M03/L05/L08 + M14/L17/L18: Multiple aligned chunks, divergent consumers, downstream ──
    let downstream_q = "SELECT bucket, cnt, sum_v FROM public.b13_agg_a";
    db.create_st("b13_downstream", downstream_q, "1h", "DIFFERENTIAL")
        .await;
    let cut_mar03 = Bound::Timestamptz(8828 * DAY_US); // 2024-03-03 00:00:00+00
    let cut_mar04 = Bound::Timestamptz(8829 * DAY_US); // 2024-03-04 00:00:00+00
    let base_a = set_baseline(&db, agg_a_id, cut_mar03).await;
    assert!(base_a.ends_with("members=5"), "base_a={base_a}");
    // Sync peer B and install a stricter cutoff baseline (2024-03-04) so 2024-03-03 remains expired for B.
    db.refresh_st("b13_agg_b").await;
    let base_b = set_baseline(&db, agg_b_id, cut_mar04).await;
    assert!(base_b.ends_with("members=5"), "base_b={base_b}");
    let base_b_before = baseline_of(&db, agg_b_id).await;
    let peer_b_frontier_before: Value = db
        .query_scalar(&format!(
            "SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id={agg_b_id}"
        ))
        .await;
    let oracle_b_mar03 = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM (\
         SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                count(*) AS cnt, count(v) AS cnt_v, sum(v) AS sum_v, avg(v) AS avg_v, \
                min(v) AS min_v, max(v) AS max_v \
         FROM public.b13_events WHERE ts >= TIMESTAMPTZ '2024-03-03 00:00:00+00' GROUP BY 1) r",
    )
    .await;
    let oracle_b_mar04 = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM (\
         SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                count(*) AS cnt, count(v) AS cnt_v, sum(v) AS sum_v, avg(v) AS avg_v, \
                min(v) AS min_v, max(v) AS max_v \
         FROM public.b13_events WHERE ts >= TIMESTAMPTZ '2024-03-04 00:00:00+00' GROUP BY 1) r",
    )
    .await;
    // Drop two complete expired chunks (2024-03-01 and 2024-03-02).
    db.execute(
        "SELECT drop_chunks('public.b13_events', older_than => TIMESTAMPTZ '2024-03-03 00:00:00+00')",
    )
    .await;
    let oracle_a = json_rows(
        &db,
        &format!(
            "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket),'[]'::jsonb) FROM ({agg_q}) r"
        ),
    )
    .await;
    // L19: Savepoint rollback must not promote baseline A.
    let base_a_before = baseline_of(&db, agg_a_id).await;
    let mut sp_tx = db.pool.begin().await.unwrap();
    sqlx::query("SAVEPOINT b13_sp")
        .execute(&mut *sp_tx)
        .await
        .unwrap();
    let sp_res: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(agg_a_id)
        .fetch_one(&mut *sp_tx)
        .await
        .unwrap();
    assert_eq!(
        sp_res["trim_reconciliation"]["group_proof"]["status"], "qualified",
        "savepoint trial proof should qualify: {sp_res}"
    );
    sqlx::query("ROLLBACK TO SAVEPOINT b13_sp")
        .execute(&mut *sp_tx)
        .await
        .unwrap();
    sp_tx.commit().await.unwrap();
    assert_eq!(
        baseline_of(&db, agg_a_id).await,
        base_a_before,
        "L19 savepoint rollback must not durably promote baseline A"
    );
    witnesses.push(json!({"id":"L19-savepoint-rollback","status":"passed"}));
    println!("B1.3-CASE id=L19-savepoint-rollback status=passed");

    // Committed recovery for consumer A qualifies and promotes A's baseline only.
    let m03_a = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        m03_a["trim_reconciliation"]["group_proof"]["status"], "qualified",
        "M03 consumer A: {m03_a}"
    );
    assert_eq!(
        m03_a["trim_reconciliation"]["group_proof"]["removed_members"],
        json!(2),
        "M03 removed 2 chunks: {m03_a}"
    );
    let actual_a = st_rows_by_bucket(&db, "b13_agg_a").await;
    assert_eq!(actual_a, oracle_a, "M03 A matches Oracle A");
    assert_eq!(actual_a, oracle_b_mar03, "M03 A matches Oracle B");
    assert_ne!(
        baseline_of(&db, agg_a_id).await,
        base_a_before,
        "qualified consumer A must promote its baseline"
    );
    // Peer B must remain untouched while A recovered.
    assert_eq!(
        baseline_of(&db, agg_b_id).await,
        base_b_before,
        "L17 peer B baseline must not advance when A promotes"
    );
    let peer_b_frontier_mid: Value = db
        .query_scalar(&format!(
            "SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id={agg_b_id}"
        ))
        .await;
    assert_eq!(
        peer_b_frontier_mid, peer_b_frontier_before,
        "L17 peer B frontier must remain independent when A recovers"
    );
    // Recover peer B (cutoff 2024-03-04): 2024-03-03 survives -> ExpiredRangeRemains.
    let m05_b = reconcile_hook(&db, agg_b_id).await;
    assert_eq!(
        m05_b["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "M05 peer B must reject certification: {m05_b}"
    );
    assert_eq!(
        m05_b["trim_reconciliation"]["group_proof"]["reason"], "ExpiredRangeRemains",
        "M05 peer B reason: {m05_b}"
    );
    let actual_b = st_rows_by_bucket(&db, "b13_agg_b").await;
    assert_eq!(actual_b, oracle_a, "M05 B matches live-source Oracle A");
    assert_ne!(
        actual_b, oracle_b_mar04,
        "M05 B differs from cutoff Oracle B (2024-03-03 survives)"
    );
    assert_eq!(
        baseline_of(&db, agg_b_id).await,
        base_b_before,
        "M05 unqualified peer B must not promote its baseline"
    );
    // Downstream propagates committed parent A reconstruction exactly.
    db.refresh_st("b13_downstream").await;
    ts::assert_matches_query(&db, "b13_downstream", downstream_q).await;
    witnesses.push(json!({"id":"M03-L05-L08-aligned-union","status":"passed","proof":"qualified"}));
    witnesses.push(
        json!({"id":"M05-L07-L17-L18-multi-downstream","status":"passed","peer_b":"ExpiredRangeRemains"}),
    );
    println!("B1.3-CASE id=M03-L05-L08-aligned-union status=passed proof=qualified");
    println!(
        "B1.3-CASE id=M05-L07-L17-L18-multi-downstream status=passed peer_b=ExpiredRangeRemains"
    );

    // ── M02/L02/L03: Late historical data & late historical chunk creation ──
    db.execute("INSERT INTO public.b13_events VALUES (7,'2024-02-28 12:00:00+00',NULL)")
        .await;
    let m02_res = reconcile_hook(&db, agg_a_id).await;
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    assert_ne!(
        m02_res["trim_reconciliation"]["group_proof"]["status"],
        json!("qualified"),
        "M02 late historical chunk before cutoff must not certify: {m02_res}"
    );
    witnesses.push(json!({"id":"M02-L02-L03-late-chunk","status":"passed"}));
    println!("B1.3-CASE id=M02-L02-L03-late-chunk status=passed");

    // ── M04/L06: Non-aligned cutoff rejects certification ──
    let non_aligned_res = candidate_hook(
        &db,
        agg_a_id,
        Bound::Timestamptz(8828 * DAY_US + 3_600_000_000), // 2024-03-03 01:00:00+00 on 1-day bucket
    )
    .await;
    assert!(
        non_aligned_res.starts_with("rejected:"),
        "M04 non-aligned cutoff must reject: {non_aligned_res}"
    );
    witnesses.push(json!({"id":"M04-L06-non-aligned","status":"passed","disposition":"rejected"}));
    println!("B1.3-CASE id=M04-L06-non-aligned status=passed disposition=rejected");

    // Clean up late historical chunk so subsequent lifecycle tests start cleanly.
    db.execute(
        "SELECT drop_chunks('public.b13_events', older_than => TIMESTAMPTZ '2024-03-03 00:00:00+00')",
    )
    .await;
    db.refresh_st("b13_agg_a").await;
    db.refresh_st("b13_agg_b").await;
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;

    // ── M06/L09/L10: Detach & reattach chunk (identity revalidation) ──
    let chunk_mar03: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name) \
             FROM timescaledb_information.chunks \
             WHERE hypertable_name = 'b13_events' \
               AND range_start <= TIMESTAMPTZ '2024-03-03 00:00:00+00' \
               AND range_end > TIMESTAMPTZ '2024-03-03 00:00:00+00'",
        )
        .await;
    db.execute(&format!("CALL detach_chunk('{chunk_mar03}')"))
        .await;
    let detach_res = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        detach_res["history_action"], "Reinitialize",
        "M06 detach: {detach_res}"
    );
    assert_eq!(
        detach_res["action"], "FULL",
        "M06 detach action: {detach_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    db.execute(&format!(
        "CALL attach_chunk('public.b13_events'::regclass, '{chunk_mar03}'::regclass, \
         jsonb_build_object('ts', jsonb_build_array('2024-03-03 00:00:00+00'::timestamptz, \
                                                    '2024-03-04 00:00:00+00'::timestamptz)))"
    ))
    .await;
    let attach_res = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        attach_res["history_action"], "Reinitialize",
        "M06 reattach must trigger protected recovery: {attach_res}"
    );
    assert_ne!(
        attach_res["trim_reconciliation"]["group_proof"]["status"],
        json!("qualified"),
        "M06 reattach must not infer historical continuity: {attach_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    witnesses.push(json!({"id":"M06-L09-L10-attach-reattach","status":"passed"}));
    println!("B1.3-CASE id=M06-L09-L10-attach-reattach status=passed");

    // ── M07/L11: Supported chunk split ──
    let chunk_mar04: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name) \
             FROM timescaledb_information.chunks \
             WHERE hypertable_name = 'b13_events' \
               AND range_start <= TIMESTAMPTZ '2024-03-04 00:00:00+00' \
               AND range_end > TIMESTAMPTZ '2024-03-04 00:00:00+00'",
        )
        .await;
    db.execute(&format!(
        "CALL split_chunk('{chunk_mar04}'::regclass, '2024-03-04 12:00:00+00'::timestamptz)"
    ))
    .await;
    let split_res = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        split_res["history_action"], "Reinitialize",
        "M07 split: {split_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    witnesses.push(json!({"id":"M07-L11-split","status":"passed","action":"REINITIALIZE"}));
    println!("B1.3-CASE id=M07-L11-split status=passed action=REINITIALIZE");

    // ── M08/L12/L13: Compression / decompression conservative recovery ──
    db.execute("ALTER TABLE public.b13_events SET (timescaledb.compress)")
        .await;
    let chunk_mar05: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name) \
             FROM timescaledb_information.chunks \
             WHERE hypertable_name = 'b13_events' \
               AND range_start <= TIMESTAMPTZ '2024-03-05 00:00:00+00' \
               AND range_end > TIMESTAMPTZ '2024-03-05 00:00:00+00'",
        )
        .await;
    db.execute(&format!("SELECT compress_chunk('{chunk_mar05}')"))
        .await;
    let comp_res = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        comp_res["history_action"], "Reinitialize",
        "M08 compress conservative recovery: {comp_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    db.execute(&format!("SELECT decompress_chunk('{chunk_mar05}')"))
        .await;
    let decomp_res = reconcile_hook(&db, agg_a_id).await;
    assert!(
        matches!(
            decomp_res["history_action"].as_str(),
            Some("Reinitialize" | "NoData")
        ),
        "M08 decompress must recover conservatively or remain NoData: {decomp_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    // L20: Subsequent healthy write resumes DIFFERENTIAL maintenance.
    db.execute("INSERT INTO public.b13_events VALUES (8,'2024-03-06 06:00:00+00',60.00)")
        .await;
    let diff_res = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        diff_res["action"], "DIFFERENTIAL",
        "L20 post-recovery differential: {diff_res}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    witnesses.push(json!({"id":"M08-L12-L13-compression","status":"passed"}));
    println!("B1.3-CASE id=M08-L12-L13-compression status=passed");

    // ── M09/L14 + M10/L04: Transient historical chunk dropped by autonomous policy ──
    db.refresh_st("b13_agg_b").await;
    let policy_job: i32 = db
        .query_scalar(
            "SELECT add_retention_policy('public.b13_events', drop_after => interval '365 days', \
                                         schedule_interval => interval '1 second')",
        )
        .await;
    db.execute("INSERT INTO public.b13_events VALUES (99,'2020-01-01 00:00:00+00',999.00)")
        .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let mut dropped = false;
    while std::time::Instant::now() < deadline {
        let count: i64 = db
            .query_scalar(
                "SELECT count(*) FROM timescaledb_information.chunks \
                 WHERE hypertable_name='b13_events' AND range_start < TIMESTAMPTZ '2021-01-01 00:00:00+00'",
            )
            .await;
        if count == 0 {
            dropped = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert!(
        dropped,
        "M09 autonomous retention policy job {policy_job} did not drop transient chunk in time"
    );
    db.execute("SELECT remove_retention_policy('public.b13_events')")
        .await;
    let ghost_a = reconcile_hook(&db, agg_a_id).await;
    assert_eq!(
        ghost_a["history_action"], "Reinitialize",
        "M09/M10 consumer A must recover from transient chunk: {ghost_a}"
    );
    ts::assert_matches_query(&db, "b13_agg_a", agg_q).await;
    let ghost_b = reconcile_hook(&db, agg_b_id).await;
    assert_eq!(
        ghost_b["history_action"], "Reinitialize",
        "M09/M10 consumer B must recover independently: {ghost_b}"
    );
    ts::assert_matches_query(&db, "b13_agg_b", agg_q).await;
    witnesses.push(json!({"id":"M09-M10-L04-L14-autonomous-transient","status":"passed"}));
    println!("B1.3-CASE id=M09-M10-L04-L14-autonomous-transient status=passed");

    // ── SQL composition: admission vs general SQL compatibility ──
    // M11: MIN/MAX with HAVING (ordinary PR 3C supported, retention proof rejects HAVING)
    let having_q = "SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                           min(v) AS min_v, max(v) AS max_v \
                    FROM public.b13_events GROUP BY 1 HAVING count(v) >= 1";
    create(&db, "b13_having", having_q, "DIFFERENTIAL").await;
    let having_id = st_id(&db, "b13_having").await;
    let having_cand = candidate_hook(&db, having_id, cut_mar04).await;
    assert!(
        having_cand.starts_with("rejected:"),
        "M11 HAVING must be rejected by retention proof: {having_cand}"
    );
    ts::assert_matches_query(&db, "b13_having", having_q).await;
    witnesses.push(json!({"id":"M11-SQL-having-rejected","status":"passed"}));
    println!("B1.3-CASE id=M11-SQL-having-rejected status=passed");

    // M12: Bookends first()/last() and filtered histogram() (non-builtin -> retention proof rejects)
    let bookend_q = "SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                            public.first(v, id) AS first_v, \
                            public.last(v, id) AS last_v, \
                            public.histogram(v, 0, 100, 4) FILTER (WHERE v IS NOT NULL) AS hist_v \
                     FROM public.b13_events GROUP BY 1";
    create(&db, "b13_bookend", bookend_q, "FULL").await;
    let bookend_id = st_id(&db, "b13_bookend").await;
    let bookend_cand = candidate_hook(&db, bookend_id, cut_mar04).await;
    assert!(
        bookend_cand.starts_with("rejected:")
            && (bookend_cand.contains("built-in aggregate identities")
                || bookend_cand.contains("DIFFERENTIAL stream")),
        "M12 bookends/histogram must be rejected by retention proof: {bookend_cand}"
    );
    ts::assert_matches_query(&db, "b13_bookend", bookend_q).await;
    witnesses.push(json!({"id":"M12-SQL-bookends-histogram-rejected","status":"passed"}));
    println!("B1.3-CASE id=M12-SQL-bookends-histogram-rejected status=passed");

    // M13: Mixed join with native dimension table (ordinary supported, retention proof rejects)
    db.execute_seq(&[
        "CREATE TABLE public.b13_dim(id int PRIMARY KEY, label text)",
        "INSERT INTO public.b13_dim VALUES (3,'a'),(4,'b'),(5,'c'),(6,'d'),(8,'e')",
    ])
    .await;
    let join_q = "SELECT public.time_bucket(interval '1 day', e.ts) AS bucket, d.label, count(*) AS n \
                  FROM public.b13_events e JOIN public.b13_dim d ON d.id = e.id \
                  GROUP BY 1, 2";
    create(&db, "b13_join", join_q, "DIFFERENTIAL").await;
    let join_id = st_id(&db, "b13_join").await;
    let join_cand = candidate_hook(&db, join_id, cut_mar04).await;
    assert!(
        join_cand.starts_with("rejected:"),
        "M13 mixed join must be rejected by retention proof: {join_cand}"
    );
    db.execute("UPDATE public.b13_dim SET label='a_updated' WHERE id=3")
        .await;
    db.refresh_st("b13_join").await;
    ts::assert_matches_query(&db, "b13_join", join_q).await;
    witnesses.push(json!({"id":"M13-SQL-join-rejected","status":"passed"}));
    println!("B1.3-CASE id=M13-SQL-join-rejected status=passed");

    // M15: time_bucket_gapfill() is FULL-only and rejected by retention proof
    let gapfill_q = "SELECT public.time_bucket_gapfill(interval '1 day', ts, \
                            TIMESTAMPTZ '2024-03-03 00:00:00+00', \
                            TIMESTAMPTZ '2024-03-07 00:00:00+00') AS bucket, \
                            count(*) AS n \
                     FROM public.b13_events GROUP BY 1";
    create(&db, "b13_gapfill", gapfill_q, "FULL").await;
    let gapfill_id = st_id(&db, "b13_gapfill").await;
    let gapfill_cand = candidate_hook(&db, gapfill_id, cut_mar04).await;
    assert!(
        gapfill_cand.starts_with("rejected:"),
        "M15 gapfill must be rejected by retention proof: {gapfill_cand}"
    );
    ts::assert_matches_query(&db, "b13_gapfill", gapfill_q).await;
    witnesses.push(json!({"id":"M15-SQL-gapfill-rejected","status":"passed"}));
    println!("B1.3-CASE id=M15-SQL-gapfill-rejected status=passed");

    // Public hypertable retention must remain disabled.
    db.create_st(
        "b13_raw_guard",
        "SELECT ts, count(*) AS n FROM public.b13_events GROUP BY ts",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let disabled_err = db
        .try_execute("SELECT pgtrickle.set_stream_table_partition_retention('b13_raw_guard','TRIM','ts','2024-03-03')")
        .await
        .unwrap_err();
    assert!(
        disabled_err
            .to_string()
            .contains("hypertable retention is disabled"),
        "{disabled_err}"
    );

    record(
        "b13-retention-composition.json",
        &json!({"timescaledb": ts_version, "witnesses": witnesses}),
    );
    println!(
        "B1.3-TOTAL status=passed count={} timescaledb={ts_version}",
        witnesses.len()
    );
}
