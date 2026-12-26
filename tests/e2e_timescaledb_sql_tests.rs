//! Real TimescaleDB SQL qualification (#1665). Fixed membership, manual refresh.
#![cfg(not(feature = "light-e2e"))]
mod e2e;

use e2e::{E2eDb, oracle, timescaledb as ts};
use serde_json::{Value, json};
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
