//! Standalone SQL-level stable-OID publication prototype.
//!
//! This test intentionally does not call any Shadow FULL API. It exercises
//! PostgreSQL MVCC, row DML, signed-image storage, and transactional rename on
//! an isolated 61-column #1612-shaped fixture while main's containment gate
//! remains in force.

mod e2e;

use e2e::E2eDb;
use sqlx::{Acquire, AssertSqlSafe, Postgres, pool::PoolConnection};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

const BASE_ROWS: i32 = 20_000;
const PAYLOAD_COLUMNS: usize = 52;

macro_rules! q {
    ($sql:expr $(,)?) => {
        sqlx::query(AssertSqlSafe(($sql).to_string()))
    };
}

macro_rules! q_scalar {
    ($sql:expr $(,)?) => {
        sqlx::query_scalar(AssertSqlSafe(($sql).to_string()))
    };
}

macro_rules! q_as {
    ($sql:expr $(,)?) => {
        sqlx::query_as(AssertSqlSafe(($sql).to_string()))
    };
}

fn output_columns() -> Vec<String> {
    [
        "fa_nr_src",
        "satz_id",
        "erst_ae_dat",
        "satz_art",
        "kto_nr",
        "stat_menge",
        "ges_wert",
        "konto_roh",
        "ingested_at",
    ]
    .into_iter()
    .map(str::to_string)
    .chain((1..=PAYLOAD_COLUMNS).map(|n| format!("payload_{n:03}")))
    .collect()
}

fn output_definitions() -> String {
    output_columns()
        .iter()
        .map(|column| match column.as_str() {
            "fa_nr_src" | "erst_ae_dat" => format!("{column} bigint NOT NULL"),
            "satz_id" => format!("{column} bigint NOT NULL"),
            "satz_art" => format!("{column} smallint NOT NULL"),
            "kto_nr" => format!("{column} integer NOT NULL"),
            "stat_menge" => format!("{column} numeric(12,2) NOT NULL"),
            "ges_wert" => format!("{column} numeric(14,2) NOT NULL"),
            "ingested_at" => format!("{column} timestamptz NOT NULL"),
            _ => format!("{column} text NOT NULL"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn source_definitions() -> String {
    output_columns()
        .iter()
        .map(|column| match column.as_str() {
            "fa_nr_src" | "erst_ae_dat" | "kto_nr" => format!("{column} integer NOT NULL"),
            "satz_id" => format!("{column} bigint NOT NULL PRIMARY KEY"),
            "satz_art" => format!("{column} smallint NOT NULL"),
            "stat_menge" => format!("{column} numeric(12,2) NOT NULL"),
            "ges_wert" => format!("{column} numeric(14,2) NOT NULL"),
            "ingested_at" => format!("{column} timestamptz NOT NULL"),
            _ => format!("{column} text NOT NULL"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn projected_query() -> String {
    let project = |alias: &str, branch: &str| {
        let mut expressions = vec![
            format!(
                "pg_catalog.decode(pg_catalog.md5('{branch}:' || {alias}.satz_id::text), 'hex') AS __pgt_row_id"
            ),
            format!("{alias}.fa_nr_src::bigint AS fa_nr_src"),
            format!("{alias}.satz_id"),
            format!("{alias}.erst_ae_dat::bigint AS erst_ae_dat"),
            format!("{alias}.satz_art"),
            format!("{alias}.kto_nr"),
            format!("{alias}.stat_menge"),
            format!("{alias}.ges_wert"),
            format!(
                "pg_catalog.rtrim(pg_catalog.translate({alias}.konto_roh, E'\\t\\n\\r', '   ')) AS konto_roh"
            ),
            format!("{alias}.ingested_at"),
        ];
        expressions.extend((1..=PAYLOAD_COLUMNS).map(|n| {
            format!("pg_catalog.rtrim(pg_catalog.translate({alias}.payload_{n:03}, E'\\t\\n\\r', '   ')) AS payload_{n:03}")
        }));
        expressions.join(", ")
    };
    format!(
        "SELECT {} FROM public.stable_source_a a UNION ALL SELECT {} FROM public.stable_source_b b",
        project("a", "branch-a"),
        project("b", "branch-b")
    )
}

fn cdc_watch_query(query_with_identity: &str) -> String {
    query_with_identity
        .replace(
            "pg_catalog.decode(pg_catalog.md5('branch-a:' || a.satz_id::text), 'hex') AS __pgt_row_id, ",
            "",
        )
        .replace(
            "pg_catalog.decode(pg_catalog.md5('branch-b:' || b.satz_id::text), 'hex') AS __pgt_row_id, ",
            "",
        )
}

fn source_values(start: i32, end: i32) -> String {
    let mut values = vec![
        "1 + (g % 500)".to_string(),
        "g::bigint".to_string(),
        "20200101 + (g % 365)".to_string(),
        "(g % 8)::smallint".to_string(),
        "g % 200000".to_string(),
        "(g % 100000)::numeric / 100".to_string(),
        "(g % 1000000)::numeric / 100".to_string(),
        "lpad((g % 1000)::text, 3, '0') || E'\\t '".to_string(),
        "TIMESTAMPTZ '2026-01-01 00:00:00+00'".to_string(),
    ];
    values.extend((1..=PAYLOAD_COLUMNS).map(|n| {
        format!(
            "pg_catalog.md5(g::text || ':{n}:1') || pg_catalog.md5(g::text || ':{n}:2') || pg_catalog.md5(g::text || ':{n}:3') || pg_catalog.md5(g::text || ':{n}:4')"
        )
    }));
    format!(
        "SELECT {} FROM generate_series({start}, {end}) AS rows(g)",
        values.join(", ")
    )
}

fn changed_sql() -> String {
    let old = std::iter::once("old.__pgt_row_id".to_string())
        .chain(
            output_columns()
                .iter()
                .map(|column| format!("old.{column}")),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let new = std::iter::once("new.__pgt_row_id".to_string())
        .chain(
            output_columns()
                .iter()
                .map(|column| format!("new.{column}")),
        )
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "pg_catalog.record_send(ROW({old})) IS DISTINCT FROM pg_catalog.record_send(ROW({new}))"
    )
}

fn exact_image(alias: &str) -> String {
    format!("pg_catalog.record_send({alias})")
}

fn output_image(alias: &str) -> String {
    let fields = std::iter::once(format!("{alias}.__pgt_row_id"))
        .chain(
            output_columns()
                .iter()
                .map(|column| format!("{alias}.{column}")),
        )
        .collect::<Vec<_>>()
        .join(", ");
    format!("pg_catalog.record_send(ROW({fields}))")
}

fn signed_image_query(old: &str, new: &str) -> String {
    let changed = changed_sql();
    format!(
        "SELECT 'D'::character(1) AS action, old.__pgt_row_id, {old_cols}
           FROM {old} old LEFT JOIN {new} new USING (__pgt_row_id)
          WHERE new.__pgt_row_id IS NULL OR ({changed})
         UNION ALL
         SELECT 'I'::character(1) AS action, new.__pgt_row_id, {new_cols}
           FROM {new} new LEFT JOIN {old} old USING (__pgt_row_id)
          WHERE old.__pgt_row_id IS NULL OR ({changed})",
        old_cols = output_columns()
            .iter()
            .map(|c| format!("old.{c}"))
            .collect::<Vec<_>>()
            .join(", "),
        new_cols = output_columns()
            .iter()
            .map(|c| format!("new.{c}"))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

async fn create_reporting_indexes(conn: &mut PoolConnection<Postgres>, table: &str) {
    for (suffix, columns) in [
        ("row", "(satz_id)"),
        ("company_date", "(fa_nr_src, erst_ae_dat)"),
        ("account", "(kto_nr, satz_art)"),
        ("freshness", "(ingested_at)"),
    ] {
        q!(&format!(
            "CREATE INDEX {table}_{suffix} ON public.{table} {columns}"
        ))
        .execute(&mut **conn)
        .await
        .expect("create #1612 reporting index");
    }
}

async fn multiset_difference(conn: &mut PoolConnection<Postgres>, left: &str, right: &str) -> i64 {
    let left_image = exact_image("l");
    let right_image = exact_image("r");
    q_scalar!(&format!(
        "SELECT count(*) FROM (
           (SELECT {left_image} FROM public.{left} AS l EXCEPT ALL SELECT {right_image} FROM public.{right} AS r)
           UNION ALL
           (SELECT {right_image} FROM public.{right} AS r EXCEPT ALL SELECT {left_image} FROM public.{left} AS l)
         ) exact_difference"
    ))
    .fetch_one(&mut **conn)
    .await
    .expect("compare exact row-ID and column multisets")
}

async fn signed_multiset_difference(conn: &mut PoolConnection<Postgres>) -> i64 {
    let cols = output_columns().join(", ");
    let image = format!("pg_catalog.record_send(ROW(action,__pgt_row_id,{cols}))");
    q_scalar!(&format!(
        "SELECT count(*) FROM (
           (SELECT {image} FROM stable_diff EXCEPT ALL SELECT {image} FROM rename_diff)
           UNION ALL
           (SELECT {image} FROM rename_diff EXCEPT ALL SELECT {image} FROM stable_diff)
         ) exact_signed_difference"
    ))
    .fetch_one(&mut **conn)
    .await
    .expect("compare exact binary signed multisets")
}

fn preimage_mismatch_sql() -> String {
    let exact = format!("{} = {}", output_image("live"), output_image("diff"));
    format!(
        "SELECT count(*) FROM stable_diff diff WHERE diff.action='D' AND
         (SELECT count(*) FROM public.stable_live live
           WHERE pgtrickle.row_probe_v1(live.__pgt_row_id) = pgtrickle.row_probe_v1(diff.__pgt_row_id)
             AND live.__pgt_row_id=diff.__pgt_row_id AND {exact}) <> 1"
    )
}

async fn apply_stable_oid(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    frontier: &str,
    fail_after_dml: bool,
) -> Result<(u64, u64, u64, u64, u64, u64, u64), sqlx::Error> {
    let mut tx = conn.begin().await?;
    q!("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .execute(&mut *tx)
        .await?;
    let lock_start = Instant::now();
    q!("LOCK TABLE public.stable_live IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let lock_us = lock_start.elapsed().as_micros() as u64;
    let lock_held_start = Instant::now();
    let ambiguous_ids: i64 = q_scalar!("SELECT count(*) FROM (SELECT __pgt_row_id FROM public.stable_live GROUP BY 1 HAVING count(*) > 1) d")
        .fetch_one(&mut *tx).await?;
    assert_eq!(
        ambiguous_ids, 0,
        "specialization requires a unique current identity domain"
    );
    let mismatched_preimages: i64 = q_scalar!(&preimage_mismatch_sql())
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(
        mismatched_preimages, 0,
        "every signed delete must match exactly one current full image before mutation"
    );
    let lsn: String = q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut *tx)
        .await?;
    let cols = output_columns().join(", ");
    let append_start = Instant::now();
    let appended = q!(&format!(
        "INSERT INTO pgtrickle_changes.changes_pgt_{pgt_id}(lsn, action, source_xid, source_commit_at, __pgt_row_id, {cols})
         SELECT $1::pg_lsn, action, NULL::xid, pg_catalog.clock_timestamp(), __pgt_row_id, {cols} FROM stable_diff"
    ))
    .bind(&lsn)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let append_us = append_start.elapsed().as_micros() as u64;
    let live_dml_start = Instant::now();
    let deleted = q!("DELETE FROM public.stable_live live USING stable_diff diff
          WHERE diff.action = 'D'
            AND pgtrickle.row_probe_v1(live.__pgt_row_id) = pgtrickle.row_probe_v1(diff.__pgt_row_id)
            AND live.__pgt_row_id = diff.__pgt_row_id",)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let inserted = q!(&format!(
        "INSERT INTO public.stable_live (__pgt_row_id, {cols})
         SELECT __pgt_row_id, {cols} FROM stable_diff WHERE action = 'I'"
    ))
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let live_dml_us = live_dml_start.elapsed().as_micros() as u64;
    if fail_after_dml {
        let error = q!("SELECT 1 / 0")
            .execute(&mut *tx)
            .await
            .expect_err("injected failure must occur after live DML");
        tx.rollback().await?;
        return Err(error);
    }
    q!("UPDATE pgtrickle.pgt_stream_tables SET frontier=$1::jsonb, last_refresh_at=now(), data_timestamp=now(), effective_refresh_mode='FULL' WHERE pgt_id=$2")
        .bind(frontier)
        .bind(pgt_id)
        .execute(&mut *tx)
        .await?;
    let lock_held_precommit_us = lock_held_start.elapsed().as_micros() as u64;
    let commit_start = Instant::now();
    tx.commit().await?;
    let commit_us = commit_start.elapsed().as_micros() as u64;
    Ok((
        appended,
        deleted + inserted,
        lock_us,
        append_us,
        live_dml_us,
        lock_held_precommit_us,
        commit_us,
    ))
}

async fn relation_size(conn: &mut PoolConnection<Postgres>, relation: &str) -> i64 {
    q_scalar!("SELECT pg_catalog.pg_total_relation_size($1::regclass)::bigint")
        .bind(relation)
        .fetch_one(&mut **conn)
        .await
        .expect("measure relation and index storage")
}

#[tokio::test]
async fn test_stable_oid_publication_bounded_mvcc_and_resource_prototype() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let mut conn = db.pool.acquire().await.expect("acquire fixture connection");
    let output_defs = output_definitions();
    let source_defs = source_definitions();
    let columns = output_columns().join(", ");
    let query = projected_query();

    q!(&format!(
        "CREATE TABLE public.stable_source_a ({source_defs})"
    ))
    .execute(&mut *conn)
    .await
    .expect("create source A");
    q!(&format!(
        "CREATE TABLE public.stable_source_b ({source_defs})"
    ))
    .execute(&mut *conn)
    .await
    .expect("create source B");
    q!(&format!(
        "INSERT INTO public.stable_source_a {values}",
        values = source_values(1, BASE_ROWS / 2)
    ))
    .execute(&mut *conn)
    .await
    .expect("seed source A");
    q!(&format!(
        "INSERT INTO public.stable_source_b {values}",
        values = source_values(BASE_ROWS / 2 + 1, BASE_ROWS)
    ))
    .execute(&mut *conn)
    .await
    .expect("seed source B");
    // The engine's ordinary locked FULL path installs statement CDC capture.
    // No Shadow FULL API is called in this prototype.
    let watch_query = cdc_watch_query(&query);
    db.create_st("stable_live", &watch_query, "1h", "FULL")
        .await;
    db.create_st(
        "stable_gold_a",
        "SELECT satz_id, payload_001 FROM public.stable_live",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "stable_gold_b",
        "SELECT satz_id, payload_001 FROM public.stable_live",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let live_pgt_id: i64 =
        q_scalar!("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='stable_live'")
            .fetch_one(&mut *conn)
            .await
            .expect("read live stream ID");
    let stable_buffer = format!("pgtrickle_changes.changes_pgt_{live_pgt_id}");
    let source_a_oid: i64 = q_scalar!("SELECT 'public.stable_source_a'::regclass::oid::bigint")
        .fetch_one(&mut *conn)
        .await
        .expect("read source A OID");
    let source_b_oid: i64 = q_scalar!("SELECT 'public.stable_source_b'::regclass::oid::bigint")
        .fetch_one(&mut *conn)
        .await
        .expect("read source B OID");
    let source_b_buffer = db.change_buffer_table(source_b_oid).await;
    create_reporting_indexes(&mut conn, "stable_live").await;
    for (table, source) in [
        ("rename_live", "stable_live"),
        ("stable_expected", "stable_live"),
        ("rename_candidate", "stable_live"),
    ] {
        q!(&format!(
            "CREATE TABLE public.{table} (LIKE public.{source} INCLUDING ALL)"
        ))
        .execute(&mut *conn)
        .await
        .expect("clone complete relation topology");
        q!(&format!(
            "INSERT INTO public.{table} SELECT * FROM public.{source}"
        ))
        .execute(&mut *conn)
        .await
        .expect("copy initial relation state");
    }
    let live_frontier: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(live_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read live frontier");
    q!("CREATE TABLE public.rename_state(singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), relation_oid oid NOT NULL, frontier jsonb NOT NULL)")
        .execute(&mut *conn).await.expect("create rename state");
    q!("INSERT INTO public.rename_state(relation_oid,frontier) VALUES ('public.rename_live'::regclass,$1::jsonb)")
        .bind(live_frontier).execute(&mut *conn).await.expect("seed rename state");
    q!(&format!("CREATE TABLE public.rename_changes(change_id bigserial PRIMARY KEY, lsn pg_lsn NOT NULL, action character(1) NOT NULL, source_xid xid, source_commit_at timestamptz, __pgt_row_id bytea NOT NULL, {output_defs})"))
        .execute(&mut *conn).await.expect("create rename output buffer");

    let base_oid: i64 = q_scalar!("SELECT 'public.stable_live'::regclass::oid::bigint")
        .fetch_one(&mut *conn)
        .await
        .expect("read stable relation OID");
    let guarded = q!("UPDATE public.stable_live SET payload_001=payload_001 WHERE satz_id=1")
        .execute(&mut *conn)
        .await
        .expect_err("ordinary user DML must remain guarded");
    assert!(guarded.to_string().contains("Direct DML on stream table"));
    let mut measurements = Vec::new();
    for repetition in 0..2 {
        for (density, changed_per_source) in [
            ("sparse", 100),
            ("moderate", 1_000),
            ("dense", BASE_ROWS / 2),
        ] {
            if repetition != 0 || density != "sparse" {
                db.drop_st("stable_gold_expected").await;
                db.drop_st("stable_expected_stage").await;
            }
            for source in ["stable_source_a", "stable_source_b"] {
                let (first_id, last_id) = if source == "stable_source_a" {
                    (1, changed_per_source)
                } else {
                    (BASE_ROWS / 2 + 1, BASE_ROWS / 2 + changed_per_source)
                };
                q!(format!(
                    "UPDATE public.{source} SET payload_001 = payload_001 || $1 WHERE satz_id BETWEEN $2 AND $3"
                ))
                .bind(format!("-r{repetition}-{density}"))
                .bind(first_id)
                .bind(last_id)
                .execute(&mut *conn)
                .await
                .expect("prepare bounded change window");
            }
            // Each candidate is an ordinary locked FULL refresh, which supplies
            // the complete writer-fenced source boundary for this SQL prototype.
            db.create_st("stable_expected_stage", &watch_query, "1h", "FULL")
                .await;
            let expected_frontier: String = q_scalar!(
                "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='stable_expected_stage'"
            )
            .fetch_one(&mut *conn)
            .await
            .expect("read candidate's complete writer-fenced frontier");
            let frontier_json: serde_json::Value =
                serde_json::from_str(&expected_frontier).expect("decode candidate frontier");
            let frontier_a = frontier_json["sources"][source_a_oid.to_string()]["lsn"]
                .as_str()
                .expect("candidate source A frontier")
                .to_owned();
            let frontier_b = frontier_json["sources"][source_b_oid.to_string()]["lsn"]
                .as_str()
                .expect("candidate source B frontier")
                .to_owned();
            assert!(!frontier_a.is_empty() && !frontier_b.is_empty());
            q!("TRUNCATE public.stable_expected")
                .execute(&mut *conn)
                .await
                .expect("reset expected copy");
            q!("INSERT INTO public.stable_expected SELECT * FROM public.stable_expected_stage")
                .execute(&mut *conn)
                .await
                .expect("copy exact engine row identities and projected values");
            db.create_st(
                "stable_gold_expected",
                "SELECT satz_id, payload_001 FROM public.stable_expected_stage",
                "1h",
                "FULL",
            )
            .await;
            let stable_diff = signed_image_query("public.stable_live", "public.stable_expected");
            q!("DROP TABLE IF EXISTS stable_diff")
                .execute(&mut *conn)
                .await
                .expect("clear prior signed images");
            let stable_diff_start = Instant::now();
            q!(&format!(
                "CREATE TEMP TABLE stable_diff ON COMMIT PRESERVE ROWS AS {stable_diff}"
            ))
            .execute(&mut *conn)
            .await
            .expect("materialize stable signed images");
            let stable_diff_materialization_ms = stable_diff_start.elapsed().as_millis() as u64;
            let rename_diff = signed_image_query("public.rename_live", "public.stable_expected");
            q!("DROP TABLE IF EXISTS rename_diff")
                .execute(&mut *conn)
                .await
                .expect("clear rename signed images");
            let initial_rename_diff_start = Instant::now();
            q!(&format!(
                "CREATE TEMP TABLE rename_diff ON COMMIT PRESERVE ROWS AS {rename_diff}"
            ))
            .execute(&mut *conn)
            .await
            .expect("materialize rename signed images");
            let initial_rename_diff_materialization_ms =
                initial_rename_diff_start.elapsed().as_millis() as u64;
            let signed_difference = signed_multiset_difference(&mut conn).await;
            assert_eq!(
                signed_difference, 0,
                "both publication methods consume identical signed images"
            );
            let signed_rows: i64 = q_scalar!("SELECT count(*) FROM stable_diff")
                .fetch_one(&mut *conn)
                .await
                .expect("count signed images");
            let pending_writer_images = if repetition == 0 && density == "moderate" {
                2
            } else {
                0
            };
            assert_eq!(
                signed_rows,
                i64::from(changed_per_source) * 4 + pending_writer_images,
                "the concurrent source write belongs to the next complete window"
            );
            let duplicate_ids: i64 = q_scalar!("SELECT count(*) FROM (SELECT __pgt_row_id FROM public.stable_expected GROUP BY 1 HAVING count(*) > 1) d")
                .fetch_one(&mut *conn).await.expect("verify keyed branch identities");
            assert_eq!(
                duplicate_ids, 0,
                "#1612 keyed UNION ALL fixture has a unique branch-tagged identity domain"
            );

            if repetition == 0 && density == "sparse" {
                let state_before: (String, i64) = q_as!("SELECT frontier::text, pgt_relid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
                    .bind(live_pgt_id).fetch_one(&mut *conn).await.expect("read pre-failure publication state");
                let images_before: i64 =
                    q_scalar!(&format!("SELECT count(*) FROM {stable_buffer}"))
                        .fetch_one(&mut *conn)
                        .await
                        .expect("read output buffer before failure");
                assert!(
                    apply_stable_oid(&mut conn, live_pgt_id, &expected_frontier, true)
                        .await
                        .is_err()
                );
                let state_after: (String, i64) = q_as!("SELECT frontier::text, pgt_relid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
                    .bind(live_pgt_id).fetch_one(&mut *conn).await.expect("read publication state after rollback");
                assert_eq!(
                    state_after, state_before,
                    "failure after row DML preserves frontier and relation identity"
                );
                let images_after: i64 = q_scalar!(&format!("SELECT count(*) FROM {stable_buffer}"))
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read output buffer after failure");
                assert_eq!(
                    images_after, images_before,
                    "failure rolls back signed output images"
                );
                assert_eq!(
                    multiset_difference(&mut conn, "stable_live", "rename_live").await,
                    0,
                    "failed publication leaves the old live multiset intact"
                );
            }

            let stable_metrics = if repetition == 0 && density == "sparse" {
                let mut rr = db
                    .pool
                    .acquire()
                    .await
                    .expect("acquire retained repeatable reader");
                q!("BEGIN ISOLATION LEVEL REPEATABLE READ")
                    .execute(&mut *rr)
                    .await
                    .expect("begin retained reader");
                let identity: Vec<u8> =
                    q_scalar!("SELECT __pgt_row_id FROM public.stable_live WHERE satz_id = 1",)
                        .fetch_one(&mut *rr)
                        .await
                        .expect("read old snapshot identity");
                let old_value: String = q_scalar!(
                    "SELECT payload_001 FROM public.stable_live WHERE __pgt_row_id = $1",
                )
                .bind(&identity)
                .fetch_one(&mut *rr)
                .await
                .expect("read old snapshot value");
                let new_value: String = q_scalar!(
                    "SELECT payload_001 FROM public.stable_expected WHERE __pgt_row_id = $1",
                )
                .bind(&identity)
                .fetch_one(&mut *conn)
                .await
                .expect("read expected new value");
                let read_running = Arc::new(AtomicBool::new(true));
                let publication_active = Arc::new(AtomicBool::new(false));
                let read_count = Arc::new(AtomicU64::new(0));
                let read_errors = Arc::new(AtomicU64::new(0));
                let overlap_read_count = Arc::new(AtomicU64::new(0));
                let overlap_max_latency_us = Arc::new(AtomicU64::new(0));
                let mut readers = Vec::new();
                for _ in 0..3 {
                    let pool = db.pool.clone();
                    let running = Arc::clone(&read_running);
                    let active = Arc::clone(&publication_active);
                    let count = Arc::clone(&read_count);
                    let errors = Arc::clone(&read_errors);
                    let overlap_count = Arc::clone(&overlap_read_count);
                    let max_latency = Arc::clone(&overlap_max_latency_us);
                    let key = identity.clone();
                    let old = old_value.clone();
                    let new = new_value.clone();
                    readers.push(tokio::spawn(async move {
                        while running.load(Ordering::Relaxed) {
                            let during_publication = active.load(Ordering::Relaxed);
                            let query_start = Instant::now();
                            let current: Result<String, sqlx::Error> = q_scalar!(
                                "SELECT payload_001 FROM public.stable_live WHERE __pgt_row_id = $1"
                            )
                            .bind(&key)
                            .fetch_one(&pool)
                            .await;
                            if during_publication {
                                overlap_count.fetch_add(1, Ordering::Relaxed);
                                max_latency.fetch_max(
                                    query_start.elapsed().as_micros() as u64,
                                    Ordering::Relaxed,
                                );
                            }
                            match current {
                                Ok(value) if value == old || value == new => {
                                    count.fetch_add(1, Ordering::Relaxed);
                                }
                                _ => {
                                    errors.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    }));
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
                let start_lsn: String =
                    q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
                        .fetch_one(&mut *conn)
                        .await
                        .expect("read pre-publication WAL LSN");
                let stable_size_before = relation_size(&mut conn, "public.stable_live").await;
                let temp_before: i64 = q_scalar!("SELECT temp_bytes::bigint FROM pg_catalog.pg_stat_database WHERE datname=current_database()")
                    .fetch_one(&mut *conn).await.expect("read executor temp bytes before publication");
                publication_active.store(true, Ordering::Relaxed);
                let round_start = Instant::now();
                let mut tx = conn.begin().await.expect("begin stable-OID publication");
                q!("SET LOCAL pg_trickle.internal_refresh='true'")
                    .execute(&mut *tx)
                    .await
                    .expect("satisfy DML guard");
                let lock_start = Instant::now();
                q!("LOCK TABLE public.stable_live IN SHARE ROW EXCLUSIVE MODE")
                    .execute(&mut *tx)
                    .await
                    .expect("acquire MVCC-compatible publication writer fence");
                let stable_lock_us = lock_start.elapsed().as_micros() as u64;
                let stable_lock_held_start = Instant::now();
                let ambiguous_ids: i64 = q_scalar!("SELECT count(*) FROM (SELECT __pgt_row_id FROM public.stable_live GROUP BY 1 HAVING count(*) > 1) d")
                    .fetch_one(&mut *tx).await.expect("verify unique live identities under writer fence");
                assert_eq!(
                    ambiguous_ids, 0,
                    "unique row IDs are required for the direct delete join"
                );
                let mismatched_preimages: i64 = q_scalar!(&preimage_mismatch_sql())
                    .fetch_one(&mut *tx)
                    .await
                    .expect("verify exact delete preimages under writer fence");
                assert_eq!(
                    mismatched_preimages, 0,
                    "stale or conflicting identity falls back before mutation"
                );
                let append_start = Instant::now();
                let lsn: String = q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
                    .fetch_one(&mut *tx)
                    .await
                    .expect("choose output buffer LSN");
                q!(&format!("INSERT INTO {stable_buffer}(lsn,action,source_xid,source_commit_at,__pgt_row_id,{columns}) SELECT $1::pg_lsn,action,NULL::xid,pg_catalog.clock_timestamp(),__pgt_row_id,{columns} FROM stable_diff"))
                    .bind(&lsn).execute(&mut *tx).await.expect("append signed images atomically");
                let append_us = append_start.elapsed().as_micros() as u64;
                let live_dml_start = Instant::now();
                let delete_count = q!("DELETE FROM public.stable_live live USING stable_diff diff WHERE diff.action='D' AND pgtrickle.row_probe_v1(live.__pgt_row_id)=pgtrickle.row_probe_v1(diff.__pgt_row_id) AND live.__pgt_row_id=diff.__pgt_row_id")
                    .execute(&mut *tx).await.expect("apply exact signed deletes").rows_affected();
                let insert_count = q!(&format!("INSERT INTO public.stable_live(__pgt_row_id,{columns}) SELECT __pgt_row_id,{columns} FROM stable_diff WHERE action='I'"))
                    .execute(&mut *tx).await.expect("apply exact signed inserts").rows_affected();
                let live_dml_us = live_dml_start.elapsed().as_micros() as u64;
                let source_writer_pool = db.pool.clone();
                let source_writer = tokio::spawn(async move {
                    q!(format!("UPDATE public.stable_source_b SET payload_001=payload_001||'-concurrent' WHERE satz_id={BASE_ROWS}"))
                        .execute(&source_writer_pool).await
                });
                let mut spanning_reader = db
                    .pool
                    .acquire()
                    .await
                    .expect("acquire spanning statement connection");
                let spanning_key = identity.clone();
                let spanning = tokio::spawn(async move {
                    let result: Result<String, sqlx::Error> = q_scalar!("SELECT live.payload_001 FROM public.stable_live live CROSS JOIN LATERAL (SELECT pg_catalog.pg_sleep(0.15)) wait WHERE live.__pgt_row_id=$1")
                        .bind(spanning_key).fetch_one(&mut *spanning_reader).await
                    ;
                    result
                });
                let overlap_wait_start = Instant::now();
                tokio::time::sleep(Duration::from_millis(35)).await;
                let overlap_wait_us = overlap_wait_start.elapsed().as_micros() as u64;
                let transaction_precommit_wall_us = round_start.elapsed().as_micros() as u64;
                let before_commit_ms =
                    transaction_precommit_wall_us.saturating_sub(overlap_wait_us) / 1_000;
                q!("UPDATE pgtrickle.pgt_stream_tables SET frontier=$1::jsonb, last_refresh_at=now(), data_timestamp=now(), effective_refresh_mode='FULL' WHERE pgt_id=$2")
                    .bind(&expected_frontier).bind(live_pgt_id).execute(&mut *tx).await.expect("advance complete frontier atomically with live rows");
                let lock_held_precommit_wall_us =
                    stable_lock_held_start.elapsed().as_micros() as u64;
                let lock_held_precommit_us =
                    lock_held_precommit_wall_us.saturating_sub(overlap_wait_us);
                let commit_start = Instant::now();
                tx.commit().await.expect("commit stable-OID publication");
                let publication_transaction_wall_us = round_start.elapsed().as_micros() as u64;
                let stable_round_ms =
                    publication_transaction_wall_us.saturating_sub(overlap_wait_us) / 1_000;
                let commit_us = commit_start.elapsed().as_micros() as u64;
                publication_active.store(false, Ordering::Relaxed);
                let temp_after: i64 = q_scalar!("SELECT temp_bytes::bigint FROM pg_catalog.pg_stat_database WHERE datname=current_database()")
                    .fetch_one(&mut *conn).await.expect("read temp writes after publication transaction");
                let spanning_value = spanning
                    .await
                    .expect("join spanning reader")
                    .expect("spanning query succeeds");
                assert_eq!(
                    spanning_value, old_value,
                    "one READ COMMITTED statement retains its start snapshot"
                );
                let writer_result = source_writer.await.expect("join concurrent source writer");
                assert!(
                    writer_result.is_ok(),
                    "source writer commits while stable-OID publication runs"
                );
                let pending_source_events: i64 = q_scalar!(&format!("SELECT count(*) FROM {source_b_buffer} WHERE lsn > $1::pg_lsn AND action IN ('I','D')"))
                    .bind(&frontier_b).fetch_one(&db.pool).await.expect("verify post-window source CDC remains pending");
                assert!(
                    pending_source_events > 0,
                    "concurrent source write is beyond the atomically advanced window"
                );
                let after_lsn: String = q_scalar!("SELECT pg_catalog.pg_current_wal_lsn()::text")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read post-publication WAL LSN before vacuum probes");
                let wal_bytes: i64 =
                    q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint",)
                        .bind(after_lsn)
                        .bind(start_lsn)
                        .fetch_one(&mut *conn)
                        .await
                        .expect("measure isolated-cluster WAL");
                let committed_value: String =
                    q_scalar!("SELECT payload_001 FROM public.stable_live WHERE __pgt_row_id=$1",)
                        .bind(&identity)
                        .fetch_one(&db.pool)
                        .await
                        .expect("read committed new state");
                assert_eq!(committed_value, new_value);
                let repeatable_value: String =
                    q_scalar!("SELECT payload_001 FROM public.stable_live WHERE __pgt_row_id=$1",)
                        .bind(&identity)
                        .fetch_one(&mut *rr)
                        .await
                        .expect("read retained old MVCC snapshot");
                assert_eq!(
                    repeatable_value, old_value,
                    "repeatable snapshot remains on the old published version"
                );
                q!("VACUUM public.stable_live")
                    .execute(&mut *conn)
                    .await
                    .expect("vacuum while an old repeatable-read snapshot is retained");
                q!("SELECT pg_catalog.pg_stat_clear_snapshot()")
                    .execute(&mut *conn)
                    .await
                    .expect("refresh statistics after retained-snapshot vacuum");
                let dead_tuples_with_snapshot: i64 = q_scalar!("SELECT COALESCE(n_dead_tup,0)::bigint FROM pg_catalog.pg_stat_user_tables WHERE relid='public.stable_live'::regclass")
                    .fetch_one(&mut *conn).await.expect("measure dead tuples with retained snapshot");
                let relation_bytes_with_snapshot =
                    relation_size(&mut conn, "public.stable_live").await;
                q!("COMMIT")
                    .execute(&mut *rr)
                    .await
                    .expect("release retained snapshot");
                let oid_after: i64 =
                    q_scalar!("SELECT 'public.stable_live'::regclass::oid::bigint")
                        .fetch_one(&db.pool)
                        .await
                        .expect("read stable OID after mutation");
                assert_eq!(
                    oid_after, base_oid,
                    "stable-OID publication retains the live relation OID"
                );
                read_running.store(false, Ordering::Relaxed);
                for reader in readers {
                    reader.await.expect("join short reader");
                }
                assert!(
                    read_count.load(Ordering::Relaxed) > 0,
                    "overlapping readers completed"
                );
                assert!(
                    overlap_read_count.load(Ordering::Relaxed) > 0,
                    "at least one reader query overlapped stable-OID publication"
                );
                assert_eq!(
                    read_errors.load(Ordering::Relaxed),
                    0,
                    "overlapping readers had no errors or empty results"
                );
                q!("VACUUM public.stable_live")
                    .execute(&mut *conn)
                    .await
                    .expect("vacuum after releasing the old repeatable-read snapshot");
                q!("SELECT pg_catalog.pg_stat_clear_snapshot()")
                    .execute(&mut *conn)
                    .await
                    .expect("refresh statistics after released-snapshot vacuum");
                let dead_tuples_after_release_vacuum: i64 = q_scalar!("SELECT COALESCE(n_dead_tup,0)::bigint FROM pg_catalog.pg_stat_user_tables WHERE relid='public.stable_live'::regclass")
                    .fetch_one(&mut *conn).await.expect("measure dead tuples after snapshot release");
                let relation_bytes_after_release_vacuum =
                    relation_size(&mut conn, "public.stable_live").await;
                assert_eq!(delete_count, (changed_per_source * 2) as u64);
                assert_eq!(insert_count, delete_count);
                assert_eq!(
                    multiset_difference(&mut conn, "stable_live", "stable_expected").await,
                    0
                );

                let stable_size_after = relation_size(&mut conn, "public.stable_live").await;
                let buffer_bytes: i64 = relation_size(&mut conn, &stable_buffer).await;
                let dead_tuples: i64 = q_scalar!("SELECT COALESCE(n_dead_tup,0)::bigint FROM pg_catalog.pg_stat_user_tables WHERE relid='public.stable_live'::regclass")
                    .fetch_one(&mut *conn).await.expect("measure stable relation dead tuples");
                let diff_bytes: i64 = q_scalar!(
                    "SELECT pg_catalog.pg_total_relation_size('stable_diff'::regclass)::bigint",
                )
                .fetch_one(&mut *conn)
                .await
                .expect("measure explicit signed-image relation");
                let index_bytes: i64 = q_scalar!(
                    "SELECT pg_catalog.pg_indexes_size('public.stable_live'::regclass)::bigint",
                )
                .fetch_one(&mut *conn)
                .await
                .expect("measure live index storage");
                let heap_bytes: i64 = q_scalar!(
                    "SELECT pg_catalog.pg_relation_size('public.stable_live'::regclass)::bigint",
                )
                .fetch_one(&mut *conn)
                .await
                .expect("measure live heap storage");
                serde_json::json!({
                    "publication_transaction_ms": stable_round_ms,
                    "publication_transaction_wall_ms_including_test_wait": publication_transaction_wall_us / 1_000,
                    "test_forced_reader_overlap_wait_us": overlap_wait_us,
                    "signed_diff_materialization_ms": stable_diff_materialization_ms,
                    "rename_diff_materialization_ms": initial_rename_diff_materialization_ms,
                    "transaction_precommit_ms": before_commit_ms,
                    "transaction_precommit_wall_us_including_test_wait": transaction_precommit_wall_us,
                    "row_exclusive_lock_acquire_us": stable_lock_us,
                    "lock_held_before_commit_us": lock_held_precommit_us,
                    "lock_held_before_commit_wall_us_including_test_wait": lock_held_precommit_wall_us,
                    "signed_image_copy_us": append_us,
                    "live_row_dml_us": live_dml_us,
                    "delete_rows": delete_count,
                    "insert_rows": insert_count,
                    "commit_us": commit_us,
                    "isolated_container_wal_lsn_delta_bytes": wal_bytes,
                    "executor_temp_file_write_delta_bytes": temp_after.saturating_sub(temp_before),
                    "signed_diff_temp_relation_bytes": diff_bytes,
                    "output_buffer_bytes": buffer_bytes,
                    "live_total_bytes_before": stable_size_before,
                    "live_total_bytes_after": stable_size_after,
                    "live_heap_bytes_after": heap_bytes,
                    "live_index_bytes_after": index_bytes,
                    "live_dead_tuple_estimate": dead_tuples,
                    "source_writer_completed_inside_transaction": true,
                    "reader_errors": read_errors.load(Ordering::Relaxed),
                    "reader_queries": read_count.load(Ordering::Relaxed),
                    "reader_queries_started_during_publication": overlap_read_count.load(Ordering::Relaxed),
                    "max_reader_query_latency_during_publication_us": overlap_max_latency_us.load(Ordering::Relaxed),
                    "dead_tuples_after_vacuum_with_reader_snapshot": dead_tuples_with_snapshot,
                    "relation_bytes_after_vacuum_with_reader_snapshot": relation_bytes_with_snapshot,
                    "dead_tuples_after_release_and_vacuum": dead_tuples_after_release_vacuum,
                    "relation_bytes_after_release_and_vacuum": relation_bytes_after_release_vacuum,
                    "failure_after_dml_rolled_back_before_retry": true
                })
            } else {
                // Paired stable path for later windows; no reader orchestration is repeated.
                let temp_before: i64 = q_scalar!("SELECT temp_bytes::bigint FROM pg_catalog.pg_stat_database WHERE datname=current_database()")
                    .fetch_one(&mut *conn).await.expect("read temp writes before publication transaction");
                let stable_size_before = relation_size(&mut conn, "public.stable_live").await;
                let start_lsn: String =
                    q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
                        .fetch_one(&mut *conn)
                        .await
                        .expect("read paired pre-publication LSN");
                let start = Instant::now();
                let result = apply_stable_oid(&mut conn, live_pgt_id, &expected_frontier, false)
                    .await
                    .expect("publish stable-OID window");
                let elapsed_ms = start.elapsed().as_millis() as u64;
                let temp_after: i64 = q_scalar!("SELECT temp_bytes::bigint FROM pg_catalog.pg_stat_database WHERE datname=current_database()")
                    .fetch_one(&mut *conn).await.expect("read temp writes after publication transaction");
                let after_lsn: String = q_scalar!("SELECT pg_catalog.pg_current_wal_lsn()::text")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read paired post-publication LSN");
                let wal: i64 =
                    q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint",)
                        .bind(after_lsn)
                        .bind(start_lsn)
                        .fetch_one(&mut *conn)
                        .await
                        .expect("measure paired WAL");
                assert_eq!(
                    multiset_difference(&mut conn, "stable_live", "stable_expected").await,
                    0
                );
                let stable_size = relation_size(&mut conn, "public.stable_live").await;
                let index_bytes: i64 = q_scalar!(
                    "SELECT pg_catalog.pg_indexes_size('public.stable_live'::regclass)::bigint",
                )
                .fetch_one(&mut *conn)
                .await
                .expect("measure live index storage");
                let heap_bytes: i64 = q_scalar!(
                    "SELECT pg_catalog.pg_relation_size('public.stable_live'::regclass)::bigint",
                )
                .fetch_one(&mut *conn)
                .await
                .expect("measure live heap storage");
                let buffer_size = relation_size(&mut conn, &stable_buffer).await;
                let dead_tuples: i64 = q_scalar!("SELECT COALESCE(n_dead_tup,0)::bigint FROM pg_catalog.pg_stat_user_tables WHERE relid='public.stable_live'::regclass")
                    .fetch_one(&mut *conn).await.expect("measure stable relation dead tuples");
                let diff_size: i64 = q_scalar!(
                    "SELECT pg_catalog.pg_total_relation_size('stable_diff'::regclass)::bigint",
                )
                .fetch_one(&mut *conn)
                .await
                .expect("measure signed diff relation");
                serde_json::json!({
                    "publication_transaction_ms": elapsed_ms,
                    "signed_diff_materialization_ms": stable_diff_materialization_ms,
                    "rename_diff_materialization_ms": initial_rename_diff_materialization_ms,
                    "row_exclusive_lock_acquire_us": result.2,
                    "signed_image_copy_us": result.3,
                    "live_row_dml_us": result.4,
                    "lock_held_before_commit_us": result.5,
                    "commit_us": result.6,
                    "isolated_container_wal_lsn_delta_bytes": wal,
                    "executor_temp_file_write_delta_bytes": temp_after.saturating_sub(temp_before),
                    "signed_images_appended": result.0,
                    "live_rows_mutated": result.1,
                    "live_total_bytes_before": stable_size_before,
                    "live_total_bytes_after": stable_size,
                    "live_heap_bytes_after": heap_bytes,
                    "live_index_bytes_after": index_bytes,
                    "live_dead_tuple_estimate": dead_tuples,
                    "output_buffer_bytes": buffer_size,
                    "signed_diff_temp_relation_bytes": diff_size
                })
            };

            let stable_buffer_rows: i64 =
                q_scalar!(&format!("SELECT count(*) FROM {stable_buffer}"))
                    .fetch_one(&mut *conn)
                    .await
                    .expect("count signed images before downstream consumption");
            let buffer_size = relation_size(&mut conn, &stable_buffer).await;

            // The transactional rename control starts from the same old relation and exact diff.
            let rename_old_oid: i64 =
                q_scalar!("SELECT 'public.rename_live'::regclass::oid::bigint")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read rename relation OID");
            let rename_reader_key: Vec<u8> =
                q_scalar!("SELECT __pgt_row_id FROM public.rename_live WHERE satz_id=1")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read rename reader identity");
            let rename_old_value: String =
                q_scalar!("SELECT payload_001 FROM public.rename_live WHERE __pgt_row_id=$1")
                    .bind(&rename_reader_key)
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read old rename reader value");
            let rename_new_value: String =
                q_scalar!("SELECT payload_001 FROM public.stable_expected WHERE __pgt_row_id=$1")
                    .bind(&rename_reader_key)
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read new rename reader value");
            let rename_read_running = Arc::new(AtomicBool::new(true));
            let rename_publication_active = Arc::new(AtomicBool::new(false));
            let rename_reader_queries = Arc::new(AtomicU64::new(0));
            let rename_reader_errors = Arc::new(AtomicU64::new(0));
            let rename_overlap_queries = Arc::new(AtomicU64::new(0));
            let rename_overlap_max_latency_us = Arc::new(AtomicU64::new(0));
            let mut rename_readers = Vec::new();
            for _ in 0..3 {
                let pool = db.pool.clone();
                let running = Arc::clone(&rename_read_running);
                let active = Arc::clone(&rename_publication_active);
                let count = Arc::clone(&rename_reader_queries);
                let errors = Arc::clone(&rename_reader_errors);
                let overlap_count = Arc::clone(&rename_overlap_queries);
                let max_latency = Arc::clone(&rename_overlap_max_latency_us);
                let key = rename_reader_key.clone();
                let old = rename_old_value.clone();
                let new = rename_new_value.clone();
                rename_readers.push(tokio::spawn(async move {
                    while running.load(Ordering::Relaxed) {
                        let during_publication = active.load(Ordering::Relaxed);
                        let query_start = Instant::now();
                        let current: Result<String, sqlx::Error> = q_scalar!(
                            "SELECT payload_001 FROM public.rename_live WHERE __pgt_row_id=$1"
                        )
                        .bind(&key)
                        .fetch_one(&pool)
                        .await;
                        if during_publication {
                            overlap_count.fetch_add(1, Ordering::Relaxed);
                            max_latency.fetch_max(
                                query_start.elapsed().as_micros() as u64,
                                Ordering::Relaxed,
                            );
                        }
                        match current {
                            Ok(value) if value == old || value == new => {
                                count.fetch_add(1, Ordering::Relaxed);
                            }
                            _ => {
                                errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                }));
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
            let candidate_start_lsn: String =
                q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read candidate-build starting LSN");
            let candidate_start = Instant::now();
            q!("DROP TABLE IF EXISTS public.rename_candidate")
                .execute(&mut *conn)
                .await
                .expect("drop prior rename candidate");
            q!("CREATE TABLE public.rename_candidate (LIKE public.stable_expected INCLUDING ALL)",)
                .execute(&mut *conn)
                .await
                .expect("create fully indexed rename candidate");
            q!("INSERT INTO public.rename_candidate SELECT * FROM public.stable_expected")
                .execute(&mut *conn)
                .await
                .expect("populate rename candidate");
            let candidate_build_ms = candidate_start.elapsed().as_millis() as u64;
            let candidate_end_lsn: String =
                q_scalar!("SELECT pg_catalog.pg_current_wal_lsn()::text")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read candidate-build ending LSN");
            let candidate_build_wal_bytes: i64 =
                q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint")
                    .bind(candidate_end_lsn)
                    .bind(candidate_start_lsn)
                    .fetch_one(&mut *conn)
                    .await
                    .expect("measure candidate-build database WAL");
            let rename_diff = signed_image_query("public.rename_live", "public.stable_expected");
            q!("DROP TABLE IF EXISTS rename_diff")
                .execute(&mut *conn)
                .await
                .expect("reset rename signed images");
            let rename_diff_start = Instant::now();
            q!(&format!(
                "CREATE TEMP TABLE rename_diff ON COMMIT PRESERVE ROWS AS {rename_diff}"
            ))
            .execute(&mut *conn)
            .await
            .expect("stage rename signed images");
            let rename_diff_materialization_ms = rename_diff_start.elapsed().as_millis() as u64;
            let rename_start_lsn: String =
                q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read rename start LSN");
            rename_publication_active.store(true, Ordering::Relaxed);
            let rename_start = Instant::now();
            let mut tx = conn.begin().await.expect("begin rename publication");
            let lock_start = Instant::now();
            q!("LOCK TABLE public.rename_live IN ACCESS EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await
                .expect("acquire rename exclusive lock");
            let rename_lock_us = lock_start.elapsed().as_micros() as u64;
            let rename_lock_held_start = Instant::now();
            let rename_lsn: String =
                q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
                    .fetch_one(&mut *tx)
                    .await
                    .expect("read rename buffer LSN");
            q!(&format!("INSERT INTO public.rename_changes(lsn,action,source_xid,source_commit_at,__pgt_row_id,{columns}) SELECT $1::pg_lsn,action,NULL::xid,pg_catalog.clock_timestamp(),__pgt_row_id,{columns} FROM rename_diff"))
                .bind(&rename_lsn).execute(&mut *tx).await.expect("copy rename signed images");
            q!(&format!(
                "ALTER TABLE public.rename_live RENAME TO rename_retired_{repetition}_{density}"
            ))
            .execute(&mut *tx)
            .await
            .expect("retire old named relation transactionally");
            q!("ALTER TABLE public.rename_candidate RENAME TO rename_live")
                .execute(&mut *tx)
                .await
                .expect("publish replacement relation transactionally");
            q!("UPDATE public.rename_state SET relation_oid='public.rename_live'::regclass::oid, frontier=$1::jsonb WHERE singleton")
                .bind(&expected_frontier).execute(&mut *tx).await.expect("advance rename frontier atomically");
            let rename_precommit_ms = rename_start.elapsed().as_millis() as u64;
            let rename_lock_held_precommit_us = rename_lock_held_start.elapsed().as_micros() as u64;
            let rename_commit_start = Instant::now();
            tx.commit().await.expect("commit rename publication");
            let rename_commit_us = rename_commit_start.elapsed().as_micros() as u64;
            let rename_round_ms = rename_start.elapsed().as_millis() as u64;
            rename_publication_active.store(false, Ordering::Relaxed);
            rename_read_running.store(false, Ordering::Relaxed);
            for reader in rename_readers {
                reader.await.expect("join short rename reader");
            }
            assert!(rename_reader_queries.load(Ordering::Relaxed) > 0);
            assert!(rename_overlap_queries.load(Ordering::Relaxed) > 0);
            assert_eq!(rename_reader_errors.load(Ordering::Relaxed), 0);
            let rename_after_lsn: String =
                q_scalar!("SELECT pg_catalog.pg_current_wal_lsn()::text")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read rename post-publication LSN");
            let rename_wal: i64 =
                q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint",)
                    .bind(rename_after_lsn)
                    .bind(rename_start_lsn)
                    .fetch_one(&mut *conn)
                    .await
                    .expect("measure rename WAL");
            let rename_new_oid: i64 =
                q_scalar!("SELECT 'public.rename_live'::regclass::oid::bigint")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("read replacement relation OID");
            assert_ne!(
                rename_new_oid, rename_old_oid,
                "rename publication replaces relation OID"
            );
            assert_eq!(
                multiset_difference(&mut conn, "rename_live", "stable_expected").await,
                0
            );
            let rename_size: i64 = relation_size(&mut conn, "public.rename_live").await;
            let rename_heap_bytes: i64 = q_scalar!(
                "SELECT pg_catalog.pg_relation_size('public.rename_live'::regclass)::bigint",
            )
            .fetch_one(&mut *conn)
            .await
            .expect("measure renamed relation heap storage");
            let rename_index_bytes: i64 = q_scalar!(
                "SELECT pg_catalog.pg_indexes_size('public.rename_live'::regclass)::bigint",
            )
            .fetch_one(&mut *conn)
            .await
            .expect("measure renamed relation index storage");
            let rename_buffer_size: i64 = relation_size(&mut conn, "public.rename_changes").await;
            let rename_diff_size: i64 = q_scalar!(
                "SELECT pg_catalog.pg_total_relation_size('rename_diff'::regclass)::bigint",
            )
            .fetch_one(&mut *conn)
            .await
            .expect("measure rename signed-image relation");
            let mut rename_metrics = serde_json::json!({
                "cutover_transaction_ms": rename_round_ms,
                "candidate_build_ms": candidate_build_ms,
                "candidate_build_wal_lsn_delta_bytes": candidate_build_wal_bytes,
                "signed_diff_materialization_ms": rename_diff_materialization_ms,
                "access_exclusive_lock_acquire_us": rename_lock_us,
                "transaction_precommit_ms": rename_precommit_ms,
                "lock_held_before_commit_us": rename_lock_held_precommit_us,
                "commit_us": rename_commit_us,
                "reader_queries": rename_reader_queries.load(Ordering::Relaxed),
                "reader_queries_started_during_publication": rename_overlap_queries.load(Ordering::Relaxed),
                "reader_errors": rename_reader_errors.load(Ordering::Relaxed),
                "max_reader_query_latency_during_publication_us": rename_overlap_max_latency_us.load(Ordering::Relaxed),
                "isolated_container_wal_lsn_delta_bytes": rename_wal,
                "signed_diff_temp_relation_bytes": rename_diff_size,
                "output_buffer_bytes": rename_buffer_size,
                "replacement_relation_total_bytes": rename_size,
                "replacement_relation_heap_bytes": rename_heap_bytes,
                "replacement_relation_index_bytes": rename_index_bytes,
                "old_relation_oid": rename_old_oid,
                "new_relation_oid": rename_new_oid
            });

            let mut retained_reader_lock_probe_us = None;
            if repetition == 0 && density == "sparse" {
                let mut held = db
                    .pool
                    .acquire()
                    .await
                    .expect("acquire reader for rename lock probe");
                q!("BEGIN ISOLATION LEVEL REPEATABLE READ")
                    .execute(&mut *held)
                    .await
                    .expect("begin rename blocker");
                let _: i64 = q_scalar!("SELECT count(*) FROM public.rename_live")
                    .fetch_one(&mut *held)
                    .await
                    .expect("hold AccessShare lock on current relation");
                let mut blocked = db.pool.begin().await.expect("begin rename lock probe");
                let lock_probe_start = Instant::now();
                let err = q!("LOCK TABLE public.rename_live IN ACCESS EXCLUSIVE MODE NOWAIT")
                    .execute(&mut *blocked)
                    .await
                    .expect_err("retained reader must block rename lock");
                retained_reader_lock_probe_us = Some(lock_probe_start.elapsed().as_micros() as u64);
                assert_eq!(
                    err.as_database_error().and_then(|e| e.code()).as_deref(),
                    Some("55P03")
                );
                blocked
                    .rollback()
                    .await
                    .expect("roll back failed NOWAIT lock probe");
                q!("COMMIT")
                    .execute(&mut *held)
                    .await
                    .expect("release rename blocker");
            }
            rename_metrics["retained_reader_nowait_lock_probe_us"] =
                serde_json::json!(retained_reader_lock_probe_us);

            q!(&format!(
                "DROP TABLE public.rename_retired_{repetition}_{density}"
            ))
            .execute(&mut *conn)
            .await
            .expect("reclaim retired relation after readers release");

            // Real downstream STs consume the engine-owned upstream CDC buffer.
            // Refresh them separately to retain their independent frontiers.
            let child_b_frontier_before: String = q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='stable_gold_b'")
                .fetch_one(&mut *conn).await.expect("read independent child frontier");
            db.refresh_st_with_retry("public.stable_gold_a").await;
            assert_eq!(
                multiset_difference(&mut conn, "stable_gold_a", "stable_gold_expected").await,
                0
            );
            let child_b_frontier_after_a: String = q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='stable_gold_b'")
                .fetch_one(&mut *conn).await.expect("verify child B frontier remains independent");
            assert_eq!(child_b_frontier_after_a, child_b_frontier_before);
            db.refresh_st_with_retry("public.stable_gold_b").await;
            assert_eq!(
                multiset_difference(&mut conn, "stable_gold_b", "stable_gold_expected").await,
                0
            );
            let stable_size = relation_size(&mut conn, "public.stable_live").await;
            let expected_size = relation_size(&mut conn, "public.stable_expected").await;
            measurements.push(serde_json::json!({
                "repetition": repetition + 1,
                "density": density,
                "base_rows": BASE_ROWS,
                "rows_changed": changed_per_source * 2,
                "signed_images": signed_rows,
                "matched_signed_multisets": true,
                "exact_identity_and_column_multiset_oracles": true,
                "stable_oid_preserved": true,
                "rename_oid_replaced": true,
                "stable_buffer_rows": stable_buffer_rows,
                "stable_buffer_bytes": buffer_size,
                "stable_relation_bytes": stable_size,
                "expected_relation_bytes": expected_size,
                "stable_oid": stable_metrics,
                "rename": rename_metrics,
                "warm_storage_only": true,
                "wal_scope": "isolated dedicated container LSN delta; includes concurrent test source writer in first sparse case"
            }));
            if repetition == 1 && density == "dense" {
                break;
            }
        }
    }

    println!(
        "STABLE_OID_PUBLICATION_PROTOTYPE={}",
        serde_json::Value::Array(measurements)
    );
}

#[tokio::test]
async fn test_stable_oid_publication_duplicate_and_representation_sensitive_images() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.oid_duplicate_live(identity bytea NOT NULL, value float8 NOT NULL, payload text NOT NULL)").await;
    db.execute("CREATE TABLE public.oid_duplicate_new(LIKE public.oid_duplicate_live)")
        .await;
    db.execute("INSERT INTO public.oid_duplicate_live VALUES (decode('01','hex'), '-0'::float8, 'same'), (decode('01','hex'), '-0'::float8, 'same')").await;
    db.execute("INSERT INTO public.oid_duplicate_new VALUES (decode('01','hex'), '0'::float8, 'same'), (decode('01','hex'), '0'::float8, 'same')").await;
    let signed_count: i64 = db.query_scalar("SELECT count(*) FROM ((SELECT identity, pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_live EXCEPT ALL SELECT identity, pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_new) UNION ALL (SELECT identity, pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_new EXCEPT ALL SELECT identity, pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_live)) d").await;
    assert_eq!(
        signed_count, 4,
        "two duplicate -0 images and two +0 images remain distinct by binary representation"
    );
    db.execute("CREATE TABLE public.oid_duplicate_diff AS SELECT 'D'::character(1) action, identity, value, payload FROM public.oid_duplicate_live UNION ALL SELECT 'I'::character(1), identity, value, payload FROM public.oid_duplicate_new").await;
    db.execute("WITH old_rows AS (SELECT ctid, identity, pg_catalog.record_send(ROW(value,payload)) image, row_number() OVER (PARTITION BY identity, pg_catalog.record_send(ROW(value,payload)) ORDER BY ctid) occurrence FROM public.oid_duplicate_live), deletes AS (SELECT identity, pg_catalog.record_send(ROW(value,payload)) image, row_number() OVER (PARTITION BY identity, pg_catalog.record_send(ROW(value,payload)) ORDER BY ctid) occurrence FROM public.oid_duplicate_diff WHERE action='D'), victims AS (SELECT old_rows.ctid FROM old_rows JOIN deletes USING(identity,image,occurrence)) DELETE FROM public.oid_duplicate_live live USING victims WHERE live.ctid=victims.ctid").await;
    db.execute("INSERT INTO public.oid_duplicate_live SELECT identity,value,payload FROM public.oid_duplicate_diff WHERE action='I'").await;
    let mismatch: i64 = db.query_scalar("SELECT count(*) FROM ((SELECT identity,pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_live EXCEPT ALL SELECT identity,pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_new) UNION ALL (SELECT identity,pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_new EXCEPT ALL SELECT identity,pg_catalog.record_send(ROW(value,payload)) FROM public.oid_duplicate_live)) x").await;
    assert_eq!(
        mismatch, 0,
        "occurrence-ranked exact binary matching preserves duplicate multiplicities"
    );
}
