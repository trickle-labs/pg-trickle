//! Composition qualification for TimescaleDB SQL and lifecycle behavior.
#![cfg(not(feature = "light-e2e"))]

mod e2e;

use e2e::{E2eDb, oracle, timescaledb as ts};
use std::time::Duration;

async fn refresh_exact(
    db: &E2eDb,
    stream: &str,
    query: &str,
    requested: &str,
    effective: &str,
    action: &str,
) -> ts::RefreshEvidence {
    let before = ts::refresh_evidence(db, stream).await;
    db.refresh_st(stream).await;
    let observed_action = if action == "FULL" {
        let observed = ts::refresh_evidence(db, stream).await.action;
        assert!(
            matches!(observed.as_str(), "FULL" | "REINITIALIZE"),
            "{stream}: expected a full execution, observed {observed}"
        );
        observed
    } else {
        action.to_owned()
    };
    let after = ts::assert_refresh(db, stream, requested, effective, &observed_action, None).await;
    if action == "DIFFERENTIAL" {
        assert!(
            ts::is_incremental_strategy(after.strategy.as_deref(), after.effective_mode.as_deref()),
            "{stream}: expected an incremental strategy, got {after:?}"
        );
        assert_ne!(
            before.consumer_frontier, after.consumer_frontier,
            "{stream}: differential refresh did not advance its consumer frontier"
        );
    }
    if matches!(action, "FULL" | "REINITIALIZE") {
        assert_eq!(
            after.strategy.as_deref(),
            Some("FULL"),
            "{stream}: {after:?}"
        );
    }
    ts::assert_matches_query(db, stream, query).await;
    after
}

async fn assert_exact(db: &E2eDb, stream: &str, query: &str) {
    oracle::assert_st_query_exact(db, stream, query, "TimescaleDB SQL/lifecycle composition").await;
}

async fn refresh_propagated(db: &E2eDb, stream: &str, query: &str) {
    db.refresh_st(stream).await;
    let evidence = ts::refresh_evidence(db, stream).await;
    assert_eq!(evidence.stream_status, "ACTIVE", "{stream}: {evidence:?}");
    assert_eq!(evidence.status, "COMPLETED", "{stream}: {evidence:?}");
    assert_eq!(
        evidence.requested_mode, "DIFFERENTIAL",
        "{stream}: {evidence:?}"
    );
    assert!(!evidence.full_fallback, "{stream}: {evidence:?}");
    match evidence.action.as_str() {
        "NO_DATA" => assert_eq!(evidence.effective_mode.as_deref(), Some("NO_DATA")),
        "DIFFERENTIAL" => {
            assert!(
                ts::is_incremental_strategy(
                    evidence.strategy.as_deref(),
                    evidence.effective_mode.as_deref(),
                ),
                "{stream}: {evidence:?}"
            );
        }
        "REINITIALIZE" => {
            assert_eq!(evidence.effective_mode.as_deref(), Some("FULL"));
            assert_eq!(
                evidence.strategy.as_deref(),
                Some("FULL"),
                "{stream}: {evidence:?}"
            );
        }
        action => panic!("unexpected downstream action {action} for {stream}: {evidence:?}"),
    }
    assert!(!evidence.needs_reinit, "{stream}: {evidence:?}");
    assert_exact(db, stream, query).await;
}

async fn assert_rollup_extrema(db: &E2eDb, hour: u8, expected: Option<(i32, i32)>) {
    let bucket = format!("2024-03-02 {hour:02}:00+00");
    let actual: Option<(i32, i32)> = sqlx::query_as(
        "SELECT lo, hi FROM compose.roll_fast WHERE bucket = $1::timestamptz AND device = 1",
    )
    .bind(bucket)
    .fetch_optional(&db.pool)
    .await
    .expect("read exact MIN/MAX state for the selected group");
    assert_eq!(actual, expected, "unexpected MIN/MAX state for hour {hour}");
}

async fn refresh_rollup_graph(db: &E2eDb, roll_query: &str, downstream_query: &str) {
    refresh_exact(
        db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        db,
        "compose.roll_slow",
        roll_query,
        "AUTO",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        db,
        "compose.bookends",
        BOOKENDS,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        db,
        "compose.histogram",
        HISTOGRAM,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        db,
        "compose.roll_downstream",
        downstream_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
}

const BOOKENDS: &str = "SELECT time_bucket(interval '1 hour', ts) AS bucket,
    device, first(v, ts) AS opening, last(v, ts) AS closing
    FROM compose.readings GROUP BY 1,2";
const HISTOGRAM: &str = "SELECT time_bucket(interval '1 hour', ts) AS bucket,
    device, histogram(v, 0, 100, 4) FILTER (WHERE v IS NOT NULL) AS bins
    FROM compose.readings GROUP BY 1,2";

#[ignore = "requires an installed TimescaleDB qualification image and Docker"]
#[tokio::test]
async fn test_timescaledb_composition_rollups_survive_lifecycle_and_restart() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    db.execute("CREATE SCHEMA compose").await;
    ts::create_hypertable(
        &db,
        "CREATE TABLE compose.readings(id bigint NOT NULL, ts timestamptz NOT NULL, device int NOT NULL, v int, PRIMARY KEY(id, ts))",
        "compose.readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute_seq(&[
        "CREATE TABLE compose.devices(id int PRIMARY KEY, region int NOT NULL, enabled boolean NOT NULL)",
        "INSERT INTO compose.devices VALUES (1,10,true),(2,20,true),(3,30,true)",
        "INSERT INTO compose.readings VALUES
            (1,'2024-03-01 10:00+00',1,10),(2,'2024-03-01 10:20+00',1,20),
            (3,'2024-03-01 11:00+00',2,30)",
    ])
    .await;

    let roll_query = "SELECT time_bucket(interval '1 hour', r.ts) AS bucket,
        r.device, d.region, count(*) AS samples, sum(r.v) AS total, avg(r.v) AS mean,
        min(r.v) AS lo, max(r.v) AS hi
        FROM compose.readings r JOIN compose.devices d ON d.id=r.device
        WHERE d.enabled GROUP BY 1,2,3 HAVING count(*) >= 2 ORDER BY 1,2,3";
    let downstream_query = "SELECT bucket,device,region,samples,total FROM (
        SELECT time_bucket(interval '1 hour', r.ts) AS bucket,
            r.device,d.region,count(*) AS samples,sum(r.v) AS total
        FROM compose.readings r JOIN compose.devices d ON d.id=r.device
        WHERE d.enabled GROUP BY 1,2,3 HAVING count(*) >= 2
    ) q ORDER BY 1,2,3";
    db.create_st("compose.roll_fast", roll_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("compose.roll_slow", roll_query, "1h", "AUTO")
        .await;
    db.create_st("compose.bookends", BOOKENDS, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("compose.histogram", HISTOGRAM, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "compose.roll_downstream",
        "SELECT bucket,device,region,samples,total FROM compose.roll_fast WHERE samples >= 2 ORDER BY 1,2,3",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    for (name, query) in [
        ("compose.roll_fast", roll_query),
        ("compose.roll_slow", roll_query),
        ("compose.bookends", BOOKENDS),
        ("compose.histogram", HISTOGRAM),
        ("compose.roll_downstream", downstream_query),
    ] {
        assert_exact(&db, name, query).await;
    }
    ts::assert_cdc_mode(&db, "compose.readings", ts::CdcMode::Row).await;

    // Bulk COPY creates a new chunk and new HAVING groups; the lagging AUTO
    // consumer deliberately retains the shared CDC window for the next step.
    {
        let mut conn = db.pool.acquire().await.unwrap();
        let mut copy = conn
            .copy_in_raw("COPY compose.readings (id, ts, device, v) FROM STDIN")
            .await
            .unwrap();
        copy.send(
            b"5\t2024-03-02 10:20:00+00\t1\t50\n6\t2024-03-02 11:00:00+00\t2\t60\n7\t2024-03-02 11:20:00+00\t2\t70\n"
                .as_slice(),
        )
        .await
        .unwrap();
        copy.finish().await.unwrap();
    }
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(*) FROM timescaledb_information.chunks
             WHERE hypertable_schema='compose' AND hypertable_name='readings'"
        )
        .await,
        2,
        "the first write into the next day must create an ordinary rollover chunk"
    );
    let slow_before = ts::refresh_evidence(&db, "compose.roll_slow")
        .await
        .consumer_frontier;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        &db,
        "compose.bookends",
        BOOKENDS,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_exact(&db, "compose.roll_fast", roll_query).await;
    refresh_exact(
        &db,
        "compose.histogram",
        HISTOGRAM,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        &db,
        "compose.roll_downstream",
        downstream_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_eq!(
        slow_before,
        ts::refresh_evidence(&db, "compose.roll_slow")
            .await
            .consumer_frontier,
        "the unrefreshed consumer must retain its independent frontier"
    );
    assert!(ts::pending_buffer_rows(&db, "compose.readings").await > 0);

    let pending_before_abort = ts::pending_buffer_rows(&db, "compose.readings").await;
    let failed_insert = db
        .try_execute("INSERT INTO compose.readings VALUES (1,'2024-03-01 10:00+00',1,999)")
        .await;
    assert!(failed_insert.is_err(), "duplicate source key must fail");
    assert_eq!(
        ts::pending_buffer_rows(&db, "compose.readings").await,
        pending_before_abort,
        "a failed source statement must not publish CDC"
    );
    let mut rolled_back = db.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO compose.readings VALUES (99,'2024-03-02 15:00+00',1,999)")
        .execute(&mut *rolled_back)
        .await
        .unwrap();
    rolled_back.rollback().await.unwrap();
    assert_eq!(
        ts::pending_buffer_rows(&db, "compose.readings").await,
        pending_before_abort,
        "source DML and its CDC must roll back together"
    );
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "NO_DATA",
        "NO_DATA",
    )
    .await;
    assert_exact(&db, "compose.bookends", BOOKENDS).await;
    assert_exact(&db, "compose.histogram", HISTOGRAM).await;
    assert_exact(&db, "compose.roll_downstream", downstream_query).await;

    // A late historical chunk plus UPSERT, updates, deletes, and a dimension
    // transition exercise affected groups and disappearance through the join.
    db.execute_seq(&[
        "INSERT INTO compose.readings VALUES
            (8,'2024-02-28 10:00+00',3,5),(9,'2024-02-28 10:20+00',3,NULL)",
        "INSERT INTO compose.readings VALUES (5,'2024-03-02 10:20+00',1,55)
            ON CONFLICT (id,ts) DO UPDATE SET v=EXCLUDED.v",
        "UPDATE compose.readings SET v=31 WHERE id=2",
        "DELETE FROM compose.readings WHERE device=2 AND ts >= timestamptz '2024-03-02'",
        "UPDATE compose.devices SET enabled=false WHERE id=3",
    ])
    .await;
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(*) FROM timescaledb_information.chunks
             WHERE hypertable_schema='compose' AND hypertable_name='readings'"
        )
        .await,
        3,
        "late historical data must create a separate logical chunk"
    );
    refresh_rollup_graph(&db, roll_query, downstream_query).await;
    let caught_up = ts::refresh_evidence(&db, "compose.roll_slow")
        .await
        .consumer_frontier;
    assert_ne!(
        slow_before, caught_up,
        "the slow consumer must catch up independently"
    );

    // A topology split is not ordinary DML: every direct consumer establishes
    // its own protected baseline, then downstream output is checked exactly.
    db.execute("INSERT INTO compose.readings VALUES (90,'2024-03-02 11:40+00',1,90)")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "DO $$ DECLARE c regclass; BEGIN
             SELECT format('%I.%I', chunk_schema, chunk_name)::regclass INTO c
             FROM timescaledb_information.chunks
             WHERE hypertable_schema='compose' AND hypertable_name='readings'
               AND range_start <= timestamptz '2024-03-02'
               AND range_end > timestamptz '2024-03-02';
             CALL split_chunk(c, timestamptz '2024-03-02 12:00+00');
         END $$",
    )
    .await;
    for (stream, query, mode) in [
        ("compose.roll_fast", roll_query, "DIFFERENTIAL"),
        ("compose.roll_slow", roll_query, "AUTO"),
        ("compose.bookends", BOOKENDS, "DIFFERENTIAL"),
        ("compose.histogram", HISTOGRAM, "DIFFERENTIAL"),
    ] {
        refresh_exact(&db, stream, query, mode, "FULL", "REINITIALIZE").await;
        if stream == "compose.roll_fast" {
            assert!(
                ts::pending_buffer_rows(&db, "compose.readings").await > 0,
                "fast recovery must preserve CDC needed by other consumers"
            );
        }
    }
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;
    db.execute(
        "DO $$ DECLARE cs regclass[]; BEGIN
             SELECT array_agg(format('%I.%I', chunk_schema, chunk_name)::regclass ORDER BY range_start)
             INTO cs
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'compose' AND hypertable_name = 'readings'
               AND range_start >= timestamptz '2024-03-02'
               AND range_end <= timestamptz '2024-03-03';
             CALL merge_chunks(cs);
         END $$",
    )
    .await;
    for (stream, query, mode) in [
        ("compose.roll_fast", roll_query, "DIFFERENTIAL"),
        ("compose.roll_slow", roll_query, "AUTO"),
        ("compose.bookends", BOOKENDS, "DIFFERENTIAL"),
        ("compose.histogram", HISTOGRAM, "DIFFERENTIAL"),
    ] {
        refresh_exact(&db, stream, query, mode, "FULL", "REINITIALIZE").await;
    }
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;
    // Bucket-aligned source removal exercises ordinary protected current-live
    // recovery without configuring pg_trickle hypertable retention.
    db.execute("INSERT INTO compose.readings VALUES (91,'2024-03-02 14:00+00',1,12)")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "SELECT drop_chunks('compose.readings', older_than => timestamptz '2024-03-02 00:00+00')",
    )
    .await;
    for (stream, query, mode) in [
        ("compose.roll_fast", roll_query, "DIFFERENTIAL"),
        ("compose.roll_slow", roll_query, "AUTO"),
        ("compose.bookends", BOOKENDS, "DIFFERENTIAL"),
        ("compose.histogram", HISTOGRAM, "DIFFERENTIAL"),
    ] {
        refresh_exact(&db, stream, query, mode, "FULL", "REINITIALIZE").await;
        if stream == "compose.roll_fast" {
            assert!(
                ts::pending_buffer_rows(&db, "compose.readings").await > 0,
                "protected removal recovery must preserve pending shared CDC"
            );
        }
    }
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;
    for (stream, query) in [
        ("compose.roll_fast", roll_query),
        ("compose.roll_slow", roll_query),
        ("compose.bookends", BOOKENDS),
        ("compose.histogram", HISTOGRAM),
        ("compose.roll_downstream", downstream_query),
    ] {
        assert_exact(&db, stream, query).await;
    }

    // Protected source-removal recovery omitted the one-row groups at 10:00
    // and 11:00. The first transition must seed its extrema from all source
    // rows in that group while leaving the independent 11:00 group hidden.
    assert_rollup_extrema(&db, 10, None).await;
    assert_rollup_extrema(&db, 11, None).await;
    // Leave committed CDC pending for the slow consumer across restart.
    db.execute("INSERT INTO compose.readings VALUES (10,'2024-03-02 10:30+00',1,80)")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 10, Some((55, 80))).await;
    assert_rollup_extrema(&db, 11, None).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    db.execute("UPDATE compose.readings SET v=75 WHERE id=5")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 10, Some((75, 80))).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    db.execute("UPDATE compose.readings SET v=60 WHERE id=10")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 10, Some((60, 75))).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    db.execute("DELETE FROM compose.readings WHERE id=5").await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 10, None).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    // The other previously hidden group becomes visible independently, then
    // deletes and updates to its extrema continue to recompute only that group.
    db.execute("INSERT INTO compose.readings VALUES (92,'2024-03-02 11:50+00',1,40)")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 11, Some((40, 90))).await;
    assert_rollup_extrema(&db, 10, None).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    db.execute("DELETE FROM compose.readings WHERE id=90").await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 11, None).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    db.execute("UPDATE compose.readings SET v=35 WHERE id=92")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 11, None).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    db.execute("DELETE FROM compose.readings WHERE id=92").await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 11, None).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;

    let fast_frontier = ts::refresh_evidence(&db, "compose.roll_fast")
        .await
        .consumer_frontier;
    let slow_frontier = ts::refresh_evidence(&db, "compose.roll_slow")
        .await
        .consumer_frontier;
    assert_ne!(fast_frontier, slow_frontier);
    assert!(ts::pending_buffer_rows(&db, "compose.readings").await > 0);
    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL with time-series CDC pending");
    assert!(
        restarted.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    assert_eq!(
        ts::refresh_evidence(&db, "compose.roll_fast")
            .await
            .consumer_frontier,
        fast_frontier
    );
    assert_eq!(
        ts::refresh_evidence(&db, "compose.roll_slow")
            .await
            .consumer_frontier,
        slow_frontier
    );
    assert!(ts::pending_buffer_rows(&db, "compose.readings").await > 0);
    assert_exact(&db, "compose.roll_fast", roll_query).await;
    db.execute("INSERT INTO compose.readings VALUES (93,'2024-03-02 10:55+00',1,30)")
        .await;
    refresh_exact(
        &db,
        "compose.roll_fast",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_rollup_extrema(&db, 10, Some((30, 60))).await;
    refresh_exact(
        &db,
        "compose.roll_slow",
        roll_query,
        "AUTO",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_exact(&db, "compose.roll_fast", roll_query).await;
    refresh_exact(
        &db,
        "compose.bookends",
        BOOKENDS,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_exact(&db, "compose.roll_fast", roll_query).await;
    refresh_exact(
        &db,
        "compose.histogram",
        HISTOGRAM,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    assert_exact(&db, "compose.roll_fast", roll_query).await;
    refresh_propagated(&db, "compose.roll_downstream", downstream_query).await;
}

#[ignore = "requires an installed TimescaleDB qualification image and Docker"]
#[tokio::test]
async fn test_timescaledb_composition_full_gapfill_tracks_late_data_and_removal() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    ts::create_hypertable(
        &db,
        "CREATE TABLE gap_source(id int, ts timestamptz NOT NULL, device int NOT NULL, v numeric, PRIMARY KEY(id,ts))",
        "gap_source",
        "ts",
        "1 day",
    )
    .await;
    db.execute(
        "INSERT INTO gap_source VALUES
        (1,'2024-03-01 08:00+00',1,10),(2,'2024-03-01 10:00+00',1,20),
        (3,'2024-03-01 14:00+00',1,40),(4,'2024-03-02 08:00+00',1,5)",
    )
    .await;

    let expressions = [
        "avg(v)::float8",
        "locf(avg(v)::float8, 42::float8, true)",
        "interpolate(avg(v)::float8)",
    ];
    let mut cases = Vec::new();
    for (i, expression) in expressions.into_iter().enumerate() {
        let bucket = if i == 0 {
            "time_bucket_gapfill(interval '1 hour',ts,'UTC'::text,
                timestamptz '2024-03-01 08:00+00',timestamptz '2024-03-01 16:00+00')"
        } else {
            "time_bucket_gapfill(interval '1 hour',ts)"
        };
        let query = format!(
            "SELECT {bucket} AS bucket,device,{expression} AS result FROM gap_source
             WHERE ts >= timestamptz '2024-03-01 08:00+00'
               AND ts < timestamptz '2024-03-01 16:00+00' GROUP BY 1,2"
        );
        for mode in ["AUTO", "FULL"] {
            let stream = format!("gap_{i}_{}", mode.to_ascii_lowercase());
            db.create_st(&stream, &query, "1h", mode).await;
            ts::assert_matches_query(&db, &stream, &query).await;
            cases.push((stream, query.clone(), mode));
        }
    }
    let auto_query = cases[0].1.clone();
    let downstream_query =
        format!("SELECT bucket,device,result FROM ({auto_query}) q ORDER BY 1,2");
    db.create_st(
        "gap_downstream",
        "SELECT bucket,device,result FROM gap_0_auto ORDER BY 1,2",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    assert_exact(&db, "gap_downstream", &downstream_query).await;

    let rejected = db
        .try_execute(&format!(
            "SELECT pgtrickle.create_stream_table('gap_diff_rejected',$$ {} $$,'1h','DIFFERENTIAL')",
            cases[0].1
        ))
        .await
        .expect_err("explicit DIFFERENTIAL must reject gapfill");
    assert!(rejected.to_string().contains("VOLATILE"), "{rejected}");
    assert!(!db.table_exists("public", "gap_diff_rejected").await);

    for (step, mutation) in [
        "INSERT INTO gap_source VALUES (5,'2024-03-01 09:00+00',1,15),(6,'2024-03-01 13:00+00',1,35)",
        "UPDATE gap_source SET v=25 WHERE id=2",
        "DELETE FROM gap_source WHERE id=3",
    ]
    .into_iter()
    .enumerate()
    {
        db.execute(mutation).await;
        for (stream, query, mode) in &cases {
            refresh_exact(&db, stream, query, mode, "FULL", "FULL").await;
        }
        refresh_propagated(&db, "gap_downstream", &downstream_query).await;
        if step == 0 {
            let rows: i64 = db.query_scalar("SELECT count(*) FROM gap_0_auto").await;
            assert_eq!(rows, 8, "bounded gapfill must return every requested hour");
        }
    }

    // Removal changes the last interpolation/LOCF boundaries. The query stays
    // FULL-only, the downstream table remains exact, and the source is not
    // configured with pg_trickle retention.
    db.execute("SELECT drop_chunks('gap_source', older_than => timestamptz '2024-03-02 00:00+00')")
        .await;
    for (stream, query, mode) in &cases {
        refresh_exact(&db, stream, query, mode, "FULL", "FULL").await;
    }
    refresh_propagated(&db, "gap_downstream", &downstream_query).await;

    // A late row recreates a historical chunk and moves the filled/interpolated
    // values again; AUTO must still choose FULL.
    db.execute("INSERT INTO gap_source VALUES (7,'2024-03-01 12:00+00',1,30)")
        .await;
    for (stream, query, mode) in &cases {
        refresh_exact(&db, stream, query, mode, "FULL", "FULL").await;
    }
    refresh_propagated(&db, "gap_downstream", &downstream_query).await;
}

#[ignore = "requires an installed TimescaleDB qualification image and Docker"]
#[tokio::test]
async fn test_timescaledb_composition_typed_bucket_boundaries_remain_differential() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    for (name, typ, interval, values, bucket) in [
        (
            "date_series",
            "date",
            "1 month",
            "(1,date '2024-02-29',10),(2,date '2024-03-01',NULL),(3,date '2024-03-31',30),(4,date '2024-10-27',40)",
            "time_bucket(interval '1 month',ts)",
        ),
        (
            "timestamp_series",
            "timestamp",
            "1 day",
            "(1,timestamp '2024-03-31 00:59:59.999999',10),(2,timestamp '2024-03-31 01:00',20),(3,timestamp '2024-10-27 01:00',30)",
            "time_bucket(interval '1 hour',ts,interval '10 minutes')",
        ),
        (
            "timestamptz_series",
            "timestamptz",
            "1 day",
            "(1,timestamptz '2024-03-31 00:30+00',10),(2,timestamptz '2024-03-31 01:30+00',20),(3,timestamptz '2024-10-27 00:30+00',30),(4,timestamptz '2024-10-27 01:30+00',40)",
            "time_bucket(interval '1 day',ts,'Europe/Oslo'::text)",
        ),
    ] {
        let create = format!(
            "CREATE TABLE {name}(id int NOT NULL, ts {typ} NOT NULL, v int, PRIMARY KEY(id,ts))"
        );
        ts::create_hypertable(&db, &create, name, "ts", interval).await;
        db.execute(&format!("INSERT INTO {name} VALUES {values}"))
            .await;
        let query = format!(
            "SELECT {bucket} AS bucket,count(*) AS n,sum(v) AS total,min(v) AS lo,max(v) AS hi
             FROM {name} GROUP BY 1"
        );
        let stream = format!("st_{name}");
        db.create_st(&stream, &query, "1h", "DIFFERENTIAL").await;
        assert_exact(&db, &stream, &query).await;
        db.execute(&format!("INSERT INTO {name} VALUES (10, (SELECT min(ts) FROM {name}), 99) ON CONFLICT (id,ts) DO UPDATE SET v=EXCLUDED.v")).await;
        db.execute(&format!("DELETE FROM {name} WHERE id=1")).await;
        refresh_exact(
            &db,
            &stream,
            &query,
            "DIFFERENTIAL",
            "DIFFERENTIAL",
            "DIFFERENTIAL",
        )
        .await;
        let remaining: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM {name}"))
            .await;
        assert!(
            remaining > 0,
            "the boundary fixture must retain nonempty groups"
        );
    }

    // Keep the two occurrences of Oslo's autumn 02:00 hour distinct, and
    // exercise the spring-forward boundary with the timezone-aware overload.
    let query = "SELECT time_bucket(interval '1 hour',ts,'Europe/Oslo'::text) AS bucket,
        count(*) AS n,sum(v) AS total FROM timestamptz_series GROUP BY 1";
    db.create_st("st_timestamptz_hourly_oslo", query, "1h", "DIFFERENTIAL")
        .await;
    assert_exact(&db, "st_timestamptz_hourly_oslo", query).await;
    db.execute("INSERT INTO timestamptz_series VALUES (11,'2024-03-31 01:00+00',25)")
        .await;
    refresh_exact(
        &db,
        "st_timestamptz_hourly_oslo",
        query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
}

#[ignore = "requires an installed TimescaleDB qualification image and Docker"]
#[tokio::test]
async fn test_timescaledb_composition_storage_and_attachment_recover_aggregates() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    db.execute("CREATE SCHEMA storage").await;
    ts::create_hypertable(
        &db,
        "CREATE TABLE storage.readings(id int NOT NULL, ts timestamptz NOT NULL, device int NOT NULL, v int, PRIMARY KEY(id,ts))",
        "storage.readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute_seq(&[
        "ALTER TABLE storage.readings SET (timescaledb.enable_columnstore, timescaledb.orderby='ts,id')",
        "INSERT INTO storage.readings VALUES
            (1,'2024-03-01 10:00+00',1,10),(2,'2024-03-01 10:20+00',1,20),
            (3,'2024-03-02 10:00+00',1,30),(4,'2024-03-02 10:20+00',1,NULL)",
    ])
    .await;
    let roll_query = "SELECT time_bucket(interval '1 hour',ts) AS bucket,device,
        count(*) AS samples,sum(v) AS total,avg(v) AS mean,min(v) AS lo,max(v) AS hi
        FROM storage.readings GROUP BY 1,2 HAVING count(*) >= 2";
    let bookends = "SELECT time_bucket(interval '1 hour',ts) AS bucket,device,
        first(v,ts) AS opening,last(v,ts) AS closing FROM storage.readings GROUP BY 1,2";
    let histogram = "SELECT time_bucket(interval '1 hour',ts) AS bucket,device,
        histogram(v,0,100,4) FILTER (WHERE v IS NOT NULL) AS bins
        FROM storage.readings GROUP BY 1,2";
    let downstream = "SELECT bucket,device,samples,total FROM storage.rollup WHERE samples >= 2";
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
    ] {
        db.create_st(stream, query, "1h", "DIFFERENTIAL").await;
        assert_exact(&db, stream, query).await;
    }
    db.create_st("storage.downstream", downstream, "1h", "DIFFERENTIAL")
        .await;
    let native_downstream =
        format!("SELECT bucket,device,samples,total FROM ({roll_query}) q WHERE samples >= 2");
    assert_exact(&db, "storage.downstream", &native_downstream).await;

    // Run the autonomous TimescaleDB columnstore policy and preserve the
    // conservative reinitialization that proves the storage transition.
    db.execute("CALL add_columnstore_policy('storage.readings', after => interval '1 hour', schedule_interval => interval '1 second')")
        .await;
    let job_id: i32 = db
        .query_scalar(
            "SELECT job_id FROM timescaledb_information.jobs
             WHERE hypertable_schema='storage' AND hypertable_name='readings'
               AND proc_name LIKE '%compress%'",
        )
        .await;
    assert!(
        db.wait_for_condition(
            "autonomous columnstore policy execution",
            &format!(
                "SELECT COALESCE((SELECT last_run_started_at IS NOT NULL
                   AND lower(last_run_status)='success'
                   FROM timescaledb_information.job_stats WHERE job_id={job_id}), false)
                 AND EXISTS (SELECT 1 FROM timescaledb_information.chunks
                   WHERE hypertable_schema='storage' AND hypertable_name='readings' AND is_compressed)"
            ),
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await,
        "the TimescaleDB policy job must complete successfully"
    );
    db.execute("CALL remove_columnstore_policy('storage.readings')")
        .await;
    assert!(
        db.query_scalar::<i64>(
            "SELECT count(*) FROM timescaledb_information.chunks
             WHERE hypertable_schema='storage' AND hypertable_name='readings' AND is_compressed",
        )
        .await
            > 0
    );
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
    ] {
        refresh_exact(&db, stream, query, "DIFFERENTIAL", "FULL", "REINITIALIZE").await;
    }
    refresh_propagated(&db, "storage.downstream", &native_downstream).await;

    let compressed_chunk: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name)
             FROM timescaledb_information.chunks
             WHERE hypertable_schema='storage' AND hypertable_name='readings' AND is_compressed
             ORDER BY range_start LIMIT 1",
        )
        .await;
    db.execute(&format!(
        "CALL convert_to_rowstore('{compressed_chunk}'::regclass)"
    ))
    .await;
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
    ] {
        refresh_exact(&db, stream, query, "DIFFERENTIAL", "NO_DATA", "NO_DATA").await;
    }
    refresh_propagated(&db, "storage.downstream", &native_downstream).await;

    // New rowstore chunk DML after policy recovery returns to differential
    // maintenance for every SQL shape.
    db.execute(
        "INSERT INTO storage.readings VALUES
        (5,'2024-03-03 10:00+00',1,40),(6,'2024-03-03 10:20+00',1,50)",
    )
    .await;
    refresh_exact(
        &db,
        "storage.rollup",
        roll_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        &db,
        "storage.bookends",
        bookends,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        &db,
        "storage.histogram",
        histogram,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_exact(
        &db,
        "storage.downstream",
        &native_downstream,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;

    // Populated attachment and reattachment do not have root CDC. Each
    // transition therefore requires a protected baseline for every consumer.
    db.execute_seq(&[
        "CREATE TABLE storage.attached(id int NOT NULL, ts timestamptz NOT NULL, device int NOT NULL, v int,
            PRIMARY KEY(id,ts), CHECK(ts >= timestamptz '2024-03-04 00:00+00' AND ts < timestamptz '2024-03-05 00:00+00'))",
        "INSERT INTO storage.attached VALUES (7,'2024-03-04 10:00+00',1,60),(8,'2024-03-04 10:20+00',1,70)",
        "CALL attach_chunk('storage.readings'::regclass,'storage.attached'::regclass,
            jsonb_build_object('ts',jsonb_build_array(timestamptz '2024-03-04 00:00+00',timestamptz '2024-03-05 00:00+00')))",
    ])
    .await;
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
    ] {
        refresh_exact(&db, stream, query, "DIFFERENTIAL", "FULL", "REINITIALIZE").await;
    }
    refresh_propagated(&db, "storage.downstream", &native_downstream).await;
    db.execute("CALL detach_chunk('storage.attached'::regclass)")
        .await;
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
    ] {
        refresh_exact(&db, stream, query, "DIFFERENTIAL", "FULL", "REINITIALIZE").await;
    }
    refresh_propagated(&db, "storage.downstream", &native_downstream).await;
    db.execute("CALL attach_chunk('storage.readings'::regclass,'storage.attached'::regclass,
        jsonb_build_object('ts',jsonb_build_array(timestamptz '2024-03-04 00:00+00',timestamptz '2024-03-05 00:00+00')))")
        .await;
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
    ] {
        refresh_exact(&db, stream, query, "DIFFERENTIAL", "FULL", "REINITIALIZE").await;
    }
    refresh_propagated(&db, "storage.downstream", &native_downstream).await;
    for (stream, query) in [
        ("storage.rollup", roll_query),
        ("storage.bookends", bookends),
        ("storage.histogram", histogram),
        ("storage.downstream", &native_downstream),
    ] {
        assert_exact(&db, stream, query).await;
    }
}

#[ignore = "requires an installed TimescaleDB qualification image and Docker"]
#[tokio::test]
async fn test_timescaledb_composition_autonomous_retention_recovers_rollups() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    ts::create_hypertable(
        &db,
        "CREATE TABLE retention_readings(id int NOT NULL, ts timestamptz NOT NULL, v int, PRIMARY KEY(id,ts))",
        "retention_readings",
        "ts",
        "1 day",
    )
    .await;
    db.execute(
        "INSERT INTO retention_readings VALUES
        (1,'2000-01-05 10:00+00',10),(2,'2000-01-05 10:20+00',20),
        (3,'2099-01-05 10:00+00',30),(4,'2099-01-05 10:20+00',40)",
    )
    .await;
    let query = "SELECT time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n,
        sum(v) AS total,avg(v) AS mean,min(v) AS lo,max(v) AS hi
        FROM retention_readings GROUP BY 1";
    db.create_st("retention_fast", query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("retention_slow", query, "1h", "AUTO").await;
    db.create_st(
        "retention_downstream",
        "SELECT bucket,n,total FROM retention_fast ORDER BY 1",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    for stream in ["retention_fast", "retention_slow"] {
        assert_exact(&db, stream, query).await;
    }
    let downstream_query =
        "SELECT bucket,n,total FROM (SELECT time_bucket(interval '1 hour',ts) AS bucket,
        count(*) AS n,sum(v) AS total FROM retention_readings GROUP BY 1) q ORDER BY 1";
    assert_exact(&db, "retention_downstream", downstream_query).await;

    let slow_before = ts::refresh_evidence(&db, "retention_slow")
        .await
        .consumer_frontier;
    db.execute("INSERT INTO retention_readings VALUES (5,'2099-01-05 10:40+00',50)")
        .await;
    refresh_exact(
        &db,
        "retention_fast",
        query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
    refresh_propagated(&db, "retention_downstream", downstream_query).await;
    assert_eq!(
        slow_before,
        ts::refresh_evidence(&db, "retention_slow")
            .await
            .consumer_frontier
    );
    assert!(ts::pending_buffer_rows(&db, "retention_readings").await > 0);

    let job_id: i32 = db
        .query_scalar(
            "SELECT add_retention_policy('retention_readings', drop_after => interval '1 year',
                schedule_interval => interval '1 second')",
        )
        .await;
    assert!(
        db.wait_for_condition(
            "autonomous source retention after protected rollups",
            &format!(
                "SELECT COALESCE((SELECT last_run_started_at IS NOT NULL
                    AND lower(last_run_status)='success'
                    FROM timescaledb_information.job_stats WHERE job_id={job_id}), false)
                 AND NOT EXISTS (SELECT 1 FROM timescaledb_information.chunks
                    WHERE hypertable_schema='public' AND hypertable_name='retention_readings'
                      AND range_end <= timestamptz '2001-01-01')
                 AND EXISTS (SELECT 1 FROM timescaledb_information.chunks
                    WHERE hypertable_schema='public' AND hypertable_name='retention_readings'
                      AND range_start >= timestamptz '2099-01-01')"
            ),
            Duration::from_secs(45),
            Duration::from_millis(50),
        )
        .await,
        "the autonomous retention job must remove only the expired historical chunk"
    );
    for (stream, mode) in [
        ("retention_fast", "DIFFERENTIAL"),
        ("retention_slow", "AUTO"),
    ] {
        refresh_exact(&db, stream, query, mode, "FULL", "REINITIALIZE").await;
        assert_exact(&db, stream, query).await;
        if stream == "retention_fast" {
            assert!(
                ts::pending_buffer_rows(&db, "retention_readings").await > 0,
                "fast protected recovery must preserve CDC for the lagging consumer"
            );
        }
    }
    refresh_propagated(&db, "retention_downstream", downstream_query).await;

    db.execute("INSERT INTO retention_readings VALUES (6,'2099-01-05 11:00+00',60)")
        .await;
    for (stream, mode) in [
        ("retention_fast", "DIFFERENTIAL"),
        ("retention_slow", "AUTO"),
    ] {
        refresh_exact(&db, stream, query, mode, "DIFFERENTIAL", "DIFFERENTIAL").await;
    }
    refresh_exact(
        &db,
        "retention_downstream",
        downstream_query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
}

#[ignore = "requires an installed TimescaleDB qualification image and Docker"]
#[tokio::test]
async fn test_timescaledb_composition_non_aligned_removal_recovers_then_diffs() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    ts::setup(&db).await;
    ts::create_hypertable(
        &db,
        "CREATE TABLE partial_readings(id int NOT NULL, ts timestamptz NOT NULL, v int, PRIMARY KEY(id,ts))",
        "partial_readings",
        "ts",
        "30 minutes",
    )
    .await;
    db.execute(
        "INSERT INTO partial_readings VALUES
        (1,'2024-03-01 10:10+00',10),(2,'2024-03-01 10:40+00',20),
        (3,'2024-03-01 11:10+00',30)",
    )
    .await;
    let query = "SELECT time_bucket(interval '1 hour',ts) AS bucket,count(*) AS n,
        sum(v) AS total FROM partial_readings GROUP BY 1";
    db.create_st("partial_rollup", query, "1h", "DIFFERENTIAL")
        .await;
    assert_exact(&db, "partial_rollup", query).await;
    let chunks: i64 = db
        .query_scalar(
            "SELECT count(*) FROM timescaledb_information.chunks
             WHERE hypertable_name='partial_readings'",
        )
        .await;
    assert_eq!(chunks, 3, "fixture must span three half-hour chunks");

    db.execute(
        "SELECT drop_chunks('partial_readings', older_than => timestamptz '2024-03-01 10:30+00')",
    )
    .await;
    refresh_exact(
        &db,
        "partial_rollup",
        query,
        "DIFFERENTIAL",
        "FULL",
        "REINITIALIZE",
    )
    .await;
    let count: i64 = db
        .query_scalar("SELECT n FROM partial_rollup WHERE bucket=timestamptz '2024-03-01 10:00+00'")
        .await;
    assert_eq!(count, 1, "only part of the 10:00 bucket remains live");

    // A late historical write recreates the removed chunk. Once protected
    // recovery establishes continuity, ordinary captured DML is differential.
    db.execute("INSERT INTO partial_readings VALUES (4,'2024-03-01 10:15+00',15)")
        .await;
    refresh_exact(
        &db,
        "partial_rollup",
        query,
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
    )
    .await;
}
