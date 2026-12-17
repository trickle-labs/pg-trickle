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

#[cfg(feature = "e2e-unsafe-test-hooks")]
fn quote_test_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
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

async fn payload_storage(conn: &mut PoolConnection<Postgres>, relation: &str) -> i64 {
    q_scalar!(
        "SELECT pg_catalog.pg_relation_size(c.oid)::bigint
              + CASE WHEN c.reltoastrelid=0 THEN 0
                     ELSE pg_catalog.pg_relation_size(c.reltoastrelid)::bigint END
           FROM pg_catalog.pg_class c WHERE c.oid=$1::regclass"
    )
    .bind(relation)
    .fetch_one(&mut **conn)
    .await
    .expect("measure heap and TOAST storage")
}

struct SegmentFixture {
    segment_pgt_id: i64,
    copy_pgt_id: i64,
    segment_buffer: String,
    copy_buffer: String,
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
struct Phase35Stage {
    build_id: i64,
    generation: i64,
    name: String,
    relid: i64,
    signed_rows: i64,
    bytes: i64,
    generation_us: u64,
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn stage_with_phase35_generator(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    generation: i64,
    live: &str,
    candidate: &str,
    create_unique_rowid_index: bool,
    create_reporting: bool,
) -> Phase35Stage {
    let shadow = format!("__pgt_shadow_{pgt_id}_{generation}");
    q!(&format!(
        "CREATE TABLE public.{shadow} (LIKE public.{live} INCLUDING DEFAULTS)"
    ))
    .execute(&mut **conn)
    .await
    .expect("create Phase 3.5 shadow-shaped test relation");
    q!(&format!(
        "INSERT INTO public.{shadow} SELECT * FROM public.{candidate}"
    ))
    .execute(&mut **conn)
    .await
    .expect("populate Phase 3.5 shadow from the candidate snapshot");
    if create_unique_rowid_index {
        q!(&format!(
            "CREATE UNIQUE INDEX {shadow}_row_id ON public.{shadow} (__pgt_row_id)"
        ))
        .execute(&mut **conn)
        .await
        .expect("reproduce the shadow row-identity index");
    }
    if create_reporting {
        create_reporting_indexes(conn, &shadow).await;
    }

    let frontier_before: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_id)
            .fetch_one(&mut **conn)
            .await
            .expect("read live frontier for the Phase 3.5 build row");
    let frontier_after: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name=$1")
            .bind(candidate)
            .fetch_one(&mut **conn)
            .await
            .expect("read candidate frontier");
    let shadow_relid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(format!("public.{shadow}"))
        .fetch_one(&mut **conn)
        .await
        .expect("read Phase 3.5 shadow OID");
    let build_id: i64 = q_scalar!(
        "INSERT INTO pgtrickle.pgt_shadow_builds
          (pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
           owner_lock_key, worker_pid, live_relid, shadow_relid, shadow_table_name,
           start_contract_gen, storage_fingerprint, shadow_fingerprint,
           frozen_sources, frozen_downstreams, baseline_frontier, shadow_frontier)
         SELECT st.pgt_id, st.pgt_schema, st.pgt_name, $2, 'STAGING_DIFF',
                'MANUAL_FULL', 0, pg_catalog.pg_backend_pid(), st.pgt_relid,
                $3::oid, $4, st.contract_generation,
                pg_catalog.decode(pg_catalog.repeat('00', 32), 'hex'),
                pg_catalog.decode(pg_catalog.repeat('00', 32), 'hex'),
                '[]'::jsonb,
                ARRAY(SELECT DISTINCT dep.pgt_id
                        FROM pgtrickle.pgt_dependencies dep
                       WHERE dep.source_relid=st.pgt_relid
                         AND dep.source_type='STREAM_TABLE'
                       ORDER BY dep.pgt_id),
                st.frontier, $5::jsonb
           FROM pgtrickle.pgt_stream_tables st WHERE st.pgt_id=$1
         RETURNING build_id"
    )
    .bind(pgt_id)
    .bind(generation)
    .bind(shadow_relid)
    .bind(&shadow)
    .bind(&frontier_after)
    .fetch_one(&mut **conn)
    .await
    .expect("create isolated Phase 3.5 test build row");

    let generation_start = Instant::now();
    let staged: bool = q_scalar!("SELECT pgtrickle.e2e_stage_shadow_diff($1, $2)")
        .bind(build_id)
        .bind(generation)
        .fetch_one(&mut **conn)
        .await
        .expect("invoke production Phase 3.5 stage function through test-only worker");
    let generation_us = generation_start.elapsed().as_micros() as u64;
    if !staged {
        let (state, detail): (String, Option<String>) = q_as!(
            "SELECT state, error_detail FROM pgtrickle.pgt_shadow_builds
              WHERE build_id=$1 AND generation=$2"
        )
        .bind(build_id)
        .bind(generation)
        .fetch_one(&mut **conn)
        .await
        .expect("read failed Phase 3.5 worker outcome");
        panic!("Phase 3.5 worker ended in {state}: {detail:?}");
    }
    let (name, relid): (String, i64) = q_as!(
        "SELECT diff_table_name, diff_relid::bigint
           FROM pgtrickle.pgt_shadow_builds WHERE build_id=$1 AND generation=$2"
    )
    .bind(build_id)
    .bind(generation)
    .fetch_one(&mut **conn)
    .await
    .expect("read Phase 3.5 stage metadata");
    let stage = format!("pgtrickle_changes.{}", quote_test_identifier(&name));
    let signed_rows: i64 = q_scalar!(&format!("SELECT count(*)::bigint FROM ONLY {stage}"))
        .fetch_one(&mut **conn)
        .await
        .expect("count production Phase 3.5 signed images");
    let bytes = payload_storage(conn, &stage).await;
    let actual_relid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(&stage)
        .fetch_one(&mut **conn)
        .await
        .expect("verify staged relation identity");
    assert_eq!(actual_relid, relid);
    let actual_comment: Option<String> =
        q_scalar!("SELECT pg_catalog.obj_description($1::oid, 'pg_class')")
            .bind(relid)
            .fetch_one(&mut **conn)
            .await
            .expect("read Phase 3.5 relation ownership tag");
    assert_eq!(
        actual_comment.as_deref(),
        Some(format!("pg_trickle:diff:{build_id}:{generation}:{relid}").as_str()),
        "Phase 3.5 artifact carries its engine-owned build and generation tag"
    );
    let frontier_after_stage: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(pgt_id)
            .fetch_one(&mut **conn)
            .await
            .expect("read unchanged source frontier");
    assert_eq!(
        frontier_after_stage, frontier_before,
        "Phase 3.5 generation does not advance the live frontier"
    );
    Phase35Stage {
        build_id,
        generation,
        name,
        relid,
        signed_rows,
        bytes,
        generation_us,
    }
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn create_phase35_manifest(conn: &mut PoolConnection<Postgres>) {
    q!("CREATE TABLE public.test_phase35_segment_manifest (
          pgt_id bigint NOT NULL,
          generation bigint NOT NULL,
          build_id bigint NOT NULL,
          segment_relid oid NOT NULL,
          segment_name text NOT NULL,
          parent_relid oid NOT NULL,
          publish_lsn pg_lsn NOT NULL,
          change_id_first bigint NOT NULL,
          row_count bigint NOT NULL,
          published_at timestamptz NOT NULL,
          previous_frontier jsonb NOT NULL,
          new_frontier jsonb NOT NULL,
          state text NOT NULL CHECK (state IN ('PUBLISHED','RECLAIMED')),
          PRIMARY KEY (pgt_id, generation),
          UNIQUE (segment_relid, generation))")
    .execute(&mut **conn)
    .await
    .expect("create logged test-only Phase 3.5 segment manifest");
    q!("CREATE TABLE public.test_phase35_segment_change_ids (
          pgt_id bigint NOT NULL,
          generation bigint NOT NULL,
          row_offset bigint NOT NULL,
          change_id bigint NOT NULL,
          PRIMARY KEY (pgt_id, generation, row_offset),
          UNIQUE (pgt_id, change_id))")
    .execute(&mut **conn)
    .await
    .expect("create generation-owned CDC identity map without payload columns");
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
fn phase35_reader_view_sql(
    pgt_id: i64,
    generation: i64,
    segment: &str,
    segment_relid: i64,
    parent_relid: i64,
) -> String {
    let columns = output_columns();
    let parent_columns = [
        "b.change_id".to_string(),
        "b.lsn".to_string(),
        "b.action".to_string(),
        "b.source_xid".to_string(),
        "b.source_commit_at".to_string(),
        "b.__pgt_row_id".to_string(),
    ]
    .into_iter()
    .chain(
        columns
            .iter()
            .map(|column| format!("b.{}", quote_test_identifier(column))),
    )
    .chain(["b.__pgt_trace_context".to_string()])
    .collect::<Vec<_>>()
    .join(", ");
    let segment_columns = columns
        .iter()
        .map(|column| format!("s.{}", quote_test_identifier(column)))
        .collect::<Vec<_>>()
        .join(", ");
    let segment = format!("pgtrickle_changes.{}", quote_test_identifier(segment));
    format!(
        "CREATE OR REPLACE VIEW pgtrickle_changes.__pgt_segment_reader_{pgt_id} AS
         WITH staged AS (
             SELECT d.*, row_number() OVER (ORDER BY d.ctid) - 1 AS row_offset
               FROM ONLY {segment} d
         )
         SELECT {parent_columns}
           FROM ONLY pgtrickle_changes.changes_pgt_{pgt_id} b
         UNION ALL
         SELECT ids.change_id, m.publish_lsn, s.action,
                NULL::xid, m.published_at, s.__pgt_row_id, {segment_columns}, NULL::text
           FROM public.test_phase35_segment_manifest m
           JOIN public.test_phase35_segment_change_ids ids
             ON ids.pgt_id=m.pgt_id AND ids.generation=m.generation
           JOIN staged s ON s.row_offset=ids.row_offset
          WHERE m.pgt_id = {pgt_id} AND m.generation = {generation}
            AND m.segment_relid = {segment_relid}::oid
            AND m.parent_relid = {parent_relid}::oid
            AND m.row_count = (SELECT count(*) FROM staged)
            AND m.state = 'PUBLISHED'"
    )
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn actual_phase35_signed_oracle_difference(
    conn: &mut PoolConnection<Postgres>,
    stage: &str,
    live: &str,
    candidate: &str,
) -> i64 {
    let columns = output_columns();
    let signed = |alias: &str| {
        columns
            .iter()
            .map(|column| format!("{alias}.{}", quote_test_identifier(column)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let changed = format!(
        "pg_catalog.record_send(ROW(old.__pgt_row_id, {})) IS DISTINCT FROM
         pg_catalog.record_send(ROW(new.__pgt_row_id, {}))",
        signed("old"),
        signed("new")
    );
    let old_cols = signed("old");
    let new_cols = signed("new");
    let query = format!(
        "WITH old_rows AS (
           SELECT old.*, row_number() OVER (PARTITION BY old.__pgt_row_id ORDER BY old.tableoid, old.ctid) AS occurrence
             FROM ONLY public.{live} old
         ), new_rows AS (
           SELECT new.*, row_number() OVER (PARTITION BY new.__pgt_row_id ORDER BY new.tableoid, new.ctid) AS occurrence
             FROM ONLY public.{candidate} new
         ), expected AS (
           SELECT 'D'::character(1) AS action, old.__pgt_row_id, {old_cols}
             FROM old_rows old LEFT JOIN new_rows new
               ON old.__pgt_row_id = new.__pgt_row_id AND old.occurrence = new.occurrence
            WHERE new.occurrence IS NULL OR ({changed})
           UNION ALL
           SELECT 'I'::character(1), new.__pgt_row_id, {new_cols}
             FROM new_rows new LEFT JOIN old_rows old
               ON new.__pgt_row_id = old.__pgt_row_id AND new.occurrence = old.occurrence
            WHERE old.occurrence IS NULL OR ({changed})
         ), actual AS (
           SELECT action, __pgt_row_id, {cols} FROM ONLY {stage}
         )
         SELECT count(*)::bigint FROM (
           (SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,{cols})) FROM expected
            EXCEPT ALL SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,{cols})) FROM actual)
           UNION ALL
           (SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,{cols})) FROM actual
            EXCEPT ALL SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,{cols})) FROM expected)
         ) signed_difference",
        cols = columns
            .iter()
            .map(|column| quote_test_identifier(column))
            .collect::<Vec<_>>()
            .join(", "),
    );
    q_scalar!(&query)
        .fetch_one(&mut **conn)
        .await
        .expect("compare Phase 3.5 binary signed multiset to occurrence oracle")
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn keyless_phase35_signed_oracle_difference(
    conn: &mut PoolConnection<Postgres>,
    stage: &str,
    live: &str,
    candidate: &str,
) -> i64 {
    let query = format!(
        "WITH old_rows AS (
           SELECT old.*, row_number() OVER (PARTITION BY old.__pgt_row_id ORDER BY old.ctid) AS occurrence
             FROM ONLY public.{live} old
         ), new_rows AS (
           SELECT n.*, row_number() OVER (PARTITION BY n.__pgt_row_id ORDER BY n.ctid) AS occurrence
             FROM ONLY public.{candidate} n
         ), expected AS (
           SELECT 'D'::character(1) AS action, old.__pgt_row_id, old.v, old.label
             FROM old_rows old LEFT JOIN new_rows n
               ON n.__pgt_row_id=old.__pgt_row_id AND n.occurrence=old.occurrence
            WHERE n.occurrence IS NULL OR pg_catalog.record_image_ne(ROW(old.v,old.label),ROW(n.v,n.label))
           UNION ALL
           SELECT 'I'::character(1), n.__pgt_row_id, n.v, n.label
             FROM new_rows n LEFT JOIN old_rows old
               ON old.__pgt_row_id=n.__pgt_row_id AND old.occurrence=n.occurrence
            WHERE old.occurrence IS NULL OR pg_catalog.record_image_ne(ROW(old.v,old.label),ROW(n.v,n.label))
         ), actual AS (
           SELECT action, __pgt_row_id, v, label FROM ONLY {stage}
         )
         SELECT count(*)::bigint FROM (
           (SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,v,label)) FROM expected
            EXCEPT ALL SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,v,label)) FROM actual)
           UNION ALL
           (SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,v,label)) FROM actual
            EXCEPT ALL SELECT pg_catalog.record_send(ROW(action,__pgt_row_id,v,label)) FROM expected)
         ) exact_difference"
    );
    q_scalar!(&query)
        .fetch_one(&mut **conn)
        .await
        .expect("compare keyless duplicate and representation-sensitive signed images")
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn publish_real_phase35_segment(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    live: &str,
    buffer: &str,
    previous_frontier: &str,
    new_frontier: &str,
    stage: &Phase35Stage,
    copy_payload: bool,
    fail_at: Option<&str>,
) -> Result<(), sqlx::Error> {
    let mut tx = conn.begin().await?;
    q!("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .execute(&mut *tx)
        .await?;
    let stage_relation = format!("pgtrickle_changes.{}", quote_test_identifier(&stage.name));
    let published_live_relid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(format!("public.{live}"))
        .fetch_one(&mut *tx)
        .await?;
    let topology_ids: Vec<i64> = q_scalar!(
        "SELECT pgt_id FROM (
           SELECT pgt_id FROM pgtrickle.pgt_dependencies
            WHERE source_relid=$1::oid AND source_type='STREAM_TABLE'
           UNION SELECT $2::bigint
         ) topology ORDER BY pgt_id"
    )
    .bind(published_live_relid)
    .bind(pgt_id)
    .fetch_all(&mut *tx)
    .await?;
    for topology_pgt_id in &topology_ids {
        q!("SELECT pg_catalog.pg_advisory_xact_lock($1)")
            .bind(topology_pgt_id)
            .execute(&mut *tx)
            .await?;
    }
    for topology_pgt_id in &topology_ids {
        let locked_pgt_id: Option<i64> = q_scalar!(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables
              WHERE pgt_id=$1 FOR UPDATE"
        )
        .bind(topology_pgt_id)
        .fetch_optional(&mut *tx)
        .await?;
        if locked_pgt_id != Some(*topology_pgt_id) {
            tx.rollback().await?;
            return Err(sqlx::Error::Protocol(format!(
                "Phase 3.5 publication topology lost stream table {topology_pgt_id}"
            )));
        }
    }
    let locked_topology_ids: Vec<i64> = q_scalar!(
        "SELECT pgt_id FROM (
           SELECT pgt_id FROM pgtrickle.pgt_dependencies
            WHERE source_relid=$1::oid AND source_type='STREAM_TABLE'
           UNION SELECT $2::bigint
         ) topology ORDER BY pgt_id"
    )
    .bind(published_live_relid)
    .bind(pgt_id)
    .fetch_all(&mut *tx)
    .await?;
    if locked_topology_ids != topology_ids {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(
            "Phase 3.5 publication downstream topology changed while acquiring locks".into(),
        ));
    }
    let downstream_ids: Vec<i64> = locked_topology_ids
        .iter()
        .copied()
        .filter(|downstream_pgt_id| *downstream_pgt_id != pgt_id)
        .collect();
    let (live_relid, frontier_matches): (i64, bool) = q_as!(
        "SELECT pgt_relid::bigint, frontier=$1::jsonb
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$2"
    )
    .bind(previous_frontier)
    .bind(pgt_id)
    .fetch_one(&mut *tx)
    .await?;
    let expected_comment = format!(
        "pg_trickle:diff:{}:{}:{}",
        stage.build_id, stage.generation, stage.relid
    );
    let build_matches: Option<bool> = q_scalar!(
        "SELECT pgt_id=$3 AND state='CUTOVER' AND live_relid=$4::oid
                  AND baseline_frontier=$5::jsonb AND shadow_frontier=$6::jsonb
                  AND diff_relid=$7::oid AND diff_table_name=$8
                  AND frozen_downstreams=$9::bigint[]
           FROM pgtrickle.pgt_shadow_builds
          WHERE build_id=$1 AND generation=$2
          FOR UPDATE"
    )
    .bind(stage.build_id)
    .bind(stage.generation)
    .bind(pgt_id)
    .bind(live_relid)
    .bind(previous_frontier)
    .bind(new_frontier)
    .bind(stage.relid)
    .bind(&stage.name)
    .bind(&downstream_ids)
    .fetch_optional(&mut *tx)
    .await?;
    if live_relid != published_live_relid || !frontier_matches || build_matches != Some(true) {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(
            "Phase 3.5 build identity or frontier no longer matches publication inputs".into(),
        ));
    }
    // Production's compatible mode lets CDC trigger inserts finish while the live lock drains writers.
    q!(&format!("LOCK TABLE {buffer} IN ROW EXCLUSIVE MODE"))
        .execute(&mut *tx)
        .await?;
    q!(&format!(
        "LOCK TABLE public.{live} IN SHARE ROW EXCLUSIVE MODE"
    ))
    .execute(&mut *tx)
    .await?;
    let locked_live_relid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(format!("public.{live}"))
        .fetch_one(&mut *tx)
        .await?;
    if locked_live_relid != published_live_relid {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(
            "Phase 3.5 live relation identity changed while acquiring locks".into(),
        ));
    }
    q!(&format!("LOCK TABLE {stage_relation} IN SHARE MODE"))
        .execute(&mut *tx)
        .await?;
    let parent_relid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(buffer)
        .fetch_one(&mut *tx)
        .await?;
    let stage_identity: Option<(i64, Option<String>)> = q_as!(
        "SELECT c.oid::bigint, pg_catalog.obj_description(c.oid, 'pg_class')
           FROM pg_catalog.pg_class c WHERE c.oid=pg_catalog.to_regclass($1)::oid"
    )
    .bind(&stage_relation)
    .fetch_optional(&mut *tx)
    .await?;
    if stage_identity.as_ref().is_none_or(|(oid, comment)| {
        *oid != stage.relid || comment.as_deref() != Some(expected_comment.as_str())
    }) {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(
            "Phase 3.5 relation OID or generation ownership tag changed before publication".into(),
        ));
    }
    let change_id_sequence: String =
        q_scalar!("SELECT pg_catalog.pg_get_serial_sequence($1, 'change_id')")
            .bind(buffer)
            .fetch_one(&mut *tx)
            .await?;
    let first_change_id = if copy_payload {
        0_i64
    } else {
        q!(&format!(
            "WITH staged AS MATERIALIZED (
               SELECT row_number() OVER (ORDER BY d.ctid) - 1 AS row_offset
                 FROM ONLY {stage_relation} d
             )
             INSERT INTO public.test_phase35_segment_change_ids
               (pgt_id, generation, row_offset, change_id)
             SELECT $1, $2, staged.row_offset,
                    pg_catalog.nextval($3::regclass)
               FROM staged"
        ))
        .bind(pgt_id)
        .bind(stage.generation)
        .bind(&change_id_sequence)
        .execute(&mut *tx)
        .await?;
        let (first, count, unique_count): (i64, i64, i64) = q_as!(
            "SELECT min(change_id), count(*), count(DISTINCT change_id)
               FROM public.test_phase35_segment_change_ids
              WHERE pgt_id=$1 AND generation=$2"
        )
        .bind(pgt_id)
        .bind(stage.generation)
        .fetch_one(&mut *tx)
        .await?;
        if count != stage.signed_rows || unique_count != stage.signed_rows || stage.signed_rows <= 0
        {
            tx.rollback().await?;
            return Err(sqlx::Error::Protocol(
                "CDC identity map does not cover each Phase 3.5 row exactly once".into(),
            ));
        }
        first
    };
    let publish_lsn: String = q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut *tx)
        .await?;
    if !copy_payload {
        q!(&phase35_reader_view_sql(
            pgt_id,
            stage.generation,
            &stage.name,
            stage.relid,
            parent_relid
        ))
        .execute(&mut *tx)
        .await?;
    }

    if !copy_payload && fail_at == Some("before_manifest") {
        let error = q!("SELECT 1 / 0")
            .execute(&mut *tx)
            .await
            .expect_err("inject failure before the manifest write");
        tx.rollback().await?;
        return Err(error);
    }

    if !copy_payload {
        q!("INSERT INTO public.test_phase35_segment_manifest
        (pgt_id, generation, build_id, segment_relid, segment_name, parent_relid,
         publish_lsn, change_id_first, row_count, published_at,
         previous_frontier, new_frontier, state)
        VALUES ($1, $2, $3, $4::oid, $5, $6::oid, $7::pg_lsn, $8, $9,
                pg_catalog.clock_timestamp(), $10::jsonb, $11::jsonb, 'PUBLISHED')")
        .bind(pgt_id)
        .bind(stage.generation)
        .bind(stage.build_id)
        .bind(stage.relid)
        .bind(&stage.name)
        .bind(parent_relid)
        .bind(&publish_lsn)
        .bind(first_change_id)
        .bind(stage.signed_rows)
        .bind(previous_frontier)
        .bind(new_frontier)
        .execute(&mut *tx)
        .await?;
    }

    let columns = output_columns();
    let payload = columns
        .iter()
        .map(|column| quote_test_identifier(column))
        .collect::<Vec<_>>();
    let old_image = format!(
        "pg_catalog.record_send(ROW({}))",
        payload
            .iter()
            .map(|column| format!("l.{column}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let delete_image = format!(
        "pg_catalog.record_send(ROW({}))",
        payload
            .iter()
            .map(|column| format!("d.{column}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    if copy_payload {
        let columns = payload.join(", ");
        let stage_columns = payload
            .iter()
            .map(|column| format!("d.{column}"))
            .collect::<Vec<_>>()
            .join(", ");
        q!(&format!(
            "INSERT INTO {buffer}
                (lsn, action, source_xid, source_commit_at, __pgt_row_id, {columns}, __pgt_trace_context)
             SELECT $1::pg_lsn, d.action, NULL::xid, pg_catalog.clock_timestamp(),
                    d.__pgt_row_id, {stage_columns}, NULL::text
               FROM ONLY {stage_relation} d"
        ))
        .bind(&publish_lsn)
        .execute(&mut *tx)
        .await?;
    }
    let (expected_deletes, deleted_preimages): (i64, i64) = q_as!(&format!(
        "WITH live_images AS (
           SELECT l.ctid, l.__pgt_row_id, {old_image} AS image,
                  row_number() OVER (PARTITION BY l.__pgt_row_id, {old_image}
                                     ORDER BY l.tableoid, l.ctid) AS occurrence
             FROM ONLY public.{live} l
         ), delete_images AS (
           SELECT d.__pgt_row_id, {delete_image} AS image,
                  row_number() OVER (PARTITION BY d.__pgt_row_id, {delete_image}
                                     ORDER BY d.tableoid, d.ctid) AS occurrence
             FROM ONLY {stage_relation} d WHERE d.action = 'D'
         ), doomed AS (
           SELECT l.ctid FROM live_images l JOIN delete_images d
             USING (__pgt_row_id, image, occurrence)
         ), deleted AS (
           DELETE FROM ONLY public.{live} l USING doomed d WHERE l.ctid = d.ctid
           RETURNING 1
         )
         SELECT (SELECT count(*) FROM delete_images)::bigint,
                (SELECT count(*) FROM deleted)::bigint"
    ))
    .fetch_one(&mut *tx)
    .await?;
    if expected_deletes != deleted_preimages {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(format!(
            "Phase 3.5 delete preimage mismatch: expected {expected_deletes}, deleted {deleted_preimages}"
        )));
    }
    q!(&format!(
        "INSERT INTO public.{live} (__pgt_row_id, {})
         SELECT __pgt_row_id, {} FROM ONLY {stage_relation} WHERE action = 'I'",
        payload.join(", "),
        payload.join(", ")
    ))
    .execute(&mut *tx)
    .await?;

    if !copy_payload && fail_at == Some("after_manifest") {
        let error = q!("SELECT 1 / 0")
            .execute(&mut *tx)
            .await
            .expect_err("inject failure after manifest and live mutations");
        tx.rollback().await?;
        return Err(error);
    }

    let frontier_rows = q!("UPDATE pgtrickle.pgt_stream_tables
           SET frontier = $1::jsonb, last_refresh_at = now(), data_timestamp = now()
         WHERE pgt_id = $2")
    .bind(new_frontier)
    .bind(pgt_id)
    .execute(&mut *tx)
    .await?;
    if frontier_rows.rows_affected() != 1 {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(
            "Phase 3.5 publication did not update exactly one stream frontier".into(),
        ));
    }
    if copy_payload {
        q!(&format!("DROP TABLE {stage_relation}"))
            .execute(&mut *tx)
            .await?;
    }
    let completed_build = q!("UPDATE pgtrickle.pgt_shadow_builds
           SET state = 'COMPLETED', completed_at = now(),
               diff_relid = NULL, diff_table_name = NULL, updated_at = now()
         WHERE build_id = $1 AND generation = $2 AND state = 'CUTOVER'")
    .bind(stage.build_id)
    .bind(stage.generation)
    .execute(&mut *tx)
    .await?;
    if completed_build.rows_affected() != 1 {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(
            "Phase 3.5 publication did not complete exactly one shadow build".into(),
        ));
    }
    let parent_payload_inserts: i64 =
        q_scalar!("SELECT pg_catalog.pg_stat_get_xact_tuples_inserted($1::oid)::bigint")
            .bind(parent_relid)
            .fetch_one(&mut *tx)
            .await?;
    assert_eq!(
        parent_payload_inserts,
        if copy_payload { stage.signed_rows } else { 0 },
        "transaction instrumentation must match the publication mode's payload writes"
    );
    tx.commit().await
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn refresh_internal(conn: &mut PoolConnection<Postgres>, name: &str) {
    q!("SELECT pgtrickle.refresh_stream_table($1)")
        .bind(name)
        .execute(&mut **conn)
        .await
        .unwrap_or_else(|error| panic!("refresh {name} through installed extension: {error}"));
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn refresh_internal_with_segment_reader(
    conn: &mut PoolConnection<Postgres>,
    child: &str,
    use_segment_reader: bool,
) -> (i64, i64, u64) {
    let (child_id, source_oid): (i64, i64) = q_as!(
        "SELECT child.pgt_id, dependency.source_relid::bigint
           FROM pgtrickle.pgt_stream_tables child
           JOIN pgtrickle.pgt_dependencies dependency USING (pgt_id)
          WHERE child.pgt_name=$1 AND dependency.source_type='STREAM_TABLE'"
    )
    .bind(child)
    .fetch_one(&mut **conn)
    .await
    .expect("resolve the internal CDC window relation");
    let stage = format!(
        "pg_temp.{}",
        quote_test_identifier(&format!("__pgt_cdc_{child_id}_{source_oid}"))
    );
    let direct = use_segment_reader
        && child == "segment_child_a"
        && std::env::var_os("PGT_TEST_DIRECT_SEGMENT").is_some();
    q!("SELECT pg_catalog.pg_stat_force_next_flush()")
        .execute(&mut **conn)
        .await
        .unwrap();
    let io_before: (i64, i64, i64) = q_as!("SELECT COALESCE(read_bytes,0)::bigint, COALESCE(write_bytes,0)::bigint, COALESCE(extend_bytes,0)::bigint FROM pg_catalog.pg_stat_get_backend_io(pg_catalog.pg_backend_pid()) WHERE object='temp relation' AND context='normal'").fetch_one(&mut **conn).await.unwrap();
    let temp_before: i64 = q_scalar!("SELECT pg_catalog.pg_stat_get_db_temp_bytes(oid) FROM pg_catalog.pg_database WHERE datname=current_database()").fetch_one(&mut **conn).await.unwrap();
    let refresh_start = Instant::now();
    let mut tx = conn
        .begin()
        .await
        .expect("begin inspectable refresh transaction");
    q!("SELECT pg_catalog.set_config('pg_trickle.e2e_signed_segment_reader', $1, true)")
        .bind(if use_segment_reader { "on" } else { "off" })
        .execute(&mut *tx)
        .await
        .expect("select the test-only segment or ordinary CDC reader for this refresh");
    q!("SELECT pg_catalog.set_config('pg_trickle.e2e_direct_segment', $1, true)")
        .bind(if direct { "on" } else { "off" })
        .execute(&mut *tx)
        .await
        .expect("select direct input staging for the supported test query");
    q!("SELECT pgtrickle.refresh_stream_table($1)")
        .bind(child)
        .execute(&mut *tx)
        .await
        .expect("refresh downstream through the test-only segment reader");
    let refresh_us = refresh_start.elapsed().as_micros() as u64;
    q!("SELECT pg_catalog.pg_stat_force_next_flush()")
        .execute(&mut *tx)
        .await
        .unwrap();
    q!("SELECT pg_catalog.pg_stat_clear_snapshot()")
        .execute(&mut *tx)
        .await
        .unwrap();
    let io_after: (i64, i64, i64) = q_as!("SELECT COALESCE(read_bytes,0)::bigint, COALESCE(write_bytes,0)::bigint, COALESCE(extend_bytes,0)::bigint FROM pg_catalog.pg_stat_get_backend_io(pg_catalog.pg_backend_pid()) WHERE object='temp relation' AND context='normal'").fetch_one(&mut *tx).await.unwrap();
    let temp_after: i64 = q_scalar!("SELECT pg_catalog.pg_stat_get_db_temp_bytes(oid) FROM pg_catalog.pg_database WHERE datname=current_database()").fetch_one(&mut *tx).await.unwrap();
    println!(
        "DIRECT_READER_IO={{\"child\":\"{child}\",\"direct\":{direct},\"temp_relation_read_bytes\":{},\"temp_relation_write_bytes\":{},\"temp_relation_extend_bytes\":{},\"database_temp_file_bytes\":{}}}",
        io_after.0 - io_before.0,
        io_after.1 - io_before.1,
        io_after.2 - io_before.2,
        temp_after - temp_before
    );
    let staged_rows: i64 = q_scalar!(&format!("SELECT count(*)::bigint FROM {stage}"))
        .fetch_one(&mut *tx)
        .await
        .expect("inspect the real DeltaStage CDC window before commit cleanup");
    let staged_bytes: i64 =
        q_scalar!("SELECT pg_catalog.pg_total_relation_size($1::regclass)::bigint")
            .bind(&stage)
            .fetch_one(&mut *tx)
            .await
            .expect("measure the consumer's temporary CDC staging relation");
    if use_segment_reader {
        let plan: Vec<String> = q_scalar!(&format!("EXPLAIN (ANALYZE, BUFFERS, SUMMARY) SELECT (SELECT count(*) FROM {stage}) + (SELECT count(*) FROM {stage})"))
            .fetch_all(&mut *tx).await.expect("measure two full direct reader scans");
        println!(
            "READER_TWO_SCANS child={child} direct={direct}: {}",
            plan.join(" | ")
        );
    }
    if direct {
        let kind: String = q_scalar!("SELECT relkind::text FROM pg_class WHERE oid=$1::regclass")
            .bind(&stage)
            .fetch_one(&mut *tx)
            .await
            .expect("inspect direct reader relation kind");
        assert_eq!(kind, "v");
        assert_eq!(staged_bytes, 0);
        let anchor = format!(
            "pg_temp.{}",
            quote_test_identifier(&format!("__pgt_cdc_{child_id}_{source_oid}_anchor"))
        );
        let anchor_bytes: i64 =
            q_scalar!("SELECT pg_catalog.pg_total_relation_size($1::regclass)::bigint")
                .bind(&anchor)
                .fetch_one(&mut *tx)
                .await
                .expect("measure transaction-lifetime anchor");
        println!("DIRECT_READER_ANCHOR_BYTES={anchor_bytes}");
        let owner_is_restricted: bool =
            q_scalar!("SELECT pg_catalog.to_regrole('phase35_direct_owner') IS NOT NULL")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        if owner_is_restricted {
            let restricted: bool = q_scalar!("SELECT pg_catalog.has_table_privilege('phase35_direct_owner',$1,'SELECT') AND NOT pg_catalog.has_table_privilege('phase35_direct_owner', format('pgtrickle_changes.__pgt_segment_reader_%s', (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid=$2::oid)), 'SELECT')")
                .bind(&stage).bind(source_oid).fetch_one(&mut *tx).await.expect("verify bounded owner grant does not expose the full reader");
            assert!(restricted);
            let new_lsn: String = q_scalar!("SELECT frontier->'sources'->('pgt_' || (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid=$1::oid)::text)->>'lsn' FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$2")
                .bind(source_oid).bind(child_id).fetch_one(&mut *tx).await.expect("read direct consumer upper frontier");
            let upstream_id: i64 =
                q_scalar!("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid=$1::oid")
                    .bind(source_oid)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
            q!("SAVEPOINT direct_leak_test")
                .execute(&mut *tx)
                .await
                .unwrap();
            q!(&format!("INSERT INTO pgtrickle_changes.changes_pgt_{upstream_id} (lsn,action,__pgt_row_id) VALUES ('FFFFFFFF/FFFFFFFF'::pg_lsn,'I',decode('00','hex'))"))
                .execute(&mut *tx).await.expect("insert a transactional out-of-window sentinel");
            q!("CREATE OR REPLACE FUNCTION pg_temp.direct_leak_probe(value pg_lsn, cutoff pg_lsn) RETURNS boolean LANGUAGE plpgsql VOLATILE COST 0.000001 AS $$ BEGIN IF value > cutoff THEN RAISE EXCEPTION 'out-of-window row exposed'; END IF; RETURN true; END $$")
                .execute(&mut *tx).await.expect("create leaky predicate probe");
            q!("SET LOCAL ROLE phase35_direct_owner")
                .execute(&mut *tx)
                .await
                .unwrap();
            q!(&format!(
                "SELECT count(*) FROM {stage} WHERE pg_temp.direct_leak_probe(lsn, $1::pg_lsn)"
            ))
            .bind(&new_lsn)
            .fetch_one(&mut *tx)
            .await
            .expect("security barrier prevents out-of-window predicate evaluation");
            q!("RESET ROLE").execute(&mut *tx).await.unwrap();
            q!("ROLLBACK TO SAVEPOINT direct_leak_test")
                .execute(&mut *tx)
                .await
                .unwrap();
        }
    }
    let commit_start = Instant::now();
    tx.commit()
        .await
        .expect("commit downstream refresh after reading its staged window");
    let commit_us = commit_start.elapsed().as_micros() as u64;
    if direct {
        let removed: bool = q_scalar!("SELECT pg_catalog.to_regclass($1) IS NULL")
            .bind(&stage)
            .fetch_one(&mut **conn)
            .await
            .expect("check bounded view cleanup after commit");
        assert!(
            removed,
            "direct reader and its owner grant must not outlive the transaction"
        );
    }
    (staged_rows, staged_bytes, refresh_us + commit_us)
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn assert_phase35_reader_shape(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    stage: &Phase35Stage,
) {
    let view = format!("pgtrickle_changes.__pgt_segment_reader_{pgt_id}");
    let view_oid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(&view)
        .fetch_one(&mut **conn)
        .await
        .expect("read manifest-backed CDC reader view OID");
    let shape_mismatches: i64 = q_scalar!(
        "SELECT count(*)::bigint
           FROM pg_catalog.pg_attribute parent
           JOIN pg_catalog.pg_attribute reader USING (attnum)
          WHERE parent.attrelid=$1::regclass::oid AND reader.attrelid=$2::oid
            AND parent.attnum > 0 AND NOT parent.attisdropped AND NOT reader.attisdropped
            AND (parent.attname, parent.atttypid, parent.atttypmod)
                IS DISTINCT FROM (reader.attname, reader.atttypid, reader.atttypmod)"
    )
    .bind(format!("pgtrickle_changes.changes_pgt_{pgt_id}"))
    .bind(view_oid)
    .fetch_one(&mut **conn)
    .await
    .expect("compare CDC parent and segment-reader schema");
    assert_eq!(
        shape_mismatches, 0,
        "segment reader preserves CDC types and typmods"
    );
    let references_stage: bool = q_scalar!(
        "SELECT EXISTS (
           SELECT 1 FROM pg_catalog.pg_rewrite r
           JOIN pg_catalog.pg_depend d ON d.classid='pg_catalog.pg_rewrite'::regclass
                                     AND d.objid=r.oid
          WHERE r.ev_class=$1::oid AND d.refobjid=$2::oid
         )"
    )
    .bind(view_oid)
    .bind(stage.relid)
    .fetch_one(&mut **conn)
    .await
    .expect("verify reader has a catalog dependency on the immutable stage");
    assert!(
        references_stage,
        "reader must scan the real Phase 3.5 relation by reference"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
async fn reap_phase35_generation(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    buffer: &str,
    stage: &Phase35Stage,
) -> Result<bool, sqlx::Error> {
    let mut tx = conn.begin().await?;
    q!("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1 FOR UPDATE")
        .bind(pgt_id)
        .fetch_one(&mut *tx)
        .await?;
    let downstreams: Vec<i64> = q_scalar!(
        "SELECT d.pgt_id FROM pgtrickle.pgt_dependencies d
          WHERE d.source_relid=(SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1)
            AND d.source_type='STREAM_TABLE' ORDER BY d.pgt_id"
    )
    .bind(pgt_id)
    .fetch_all(&mut *tx)
    .await?;
    for downstream in downstreams {
        q!("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1 FOR UPDATE")
            .bind(downstream)
            .fetch_one(&mut *tx)
            .await?;
    }
    let relation = format!("pgtrickle_changes.{}", quote_test_identifier(&stage.name));
    if let Err(error) = q!(&format!(
        "LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE NOWAIT"
    ))
    .execute(&mut *tx)
    .await
    {
        tx.rollback().await?;
        if error
            .as_database_error()
            .is_some_and(|database| database.code().is_some_and(|code| code == "55P03"))
        {
            return Ok(false);
        }
        return Err(error);
    }
    let locked_relid: Option<i64> = q_scalar!("SELECT pg_catalog.to_regclass($1)::oid::bigint")
        .bind(&relation)
        .fetch_one(&mut *tx)
        .await?;
    if locked_relid != Some(stage.relid) {
        tx.rollback().await?;
        return Ok(false);
    }

    let retained: bool = q_scalar!(
        "SELECT EXISTS (
           SELECT 1 FROM pgtrickle.pgt_dependencies d
           JOIN pgtrickle.pgt_stream_tables child USING (pgt_id)
           JOIN public.test_phase35_segment_manifest m ON m.pgt_id=$1 AND m.generation=$2
          WHERE d.source_relid=(SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1)
            AND d.source_type='STREAM_TABLE'
            AND COALESCE((child.frontier->'sources'->('pgt_' || $1::text)->>'lsn')::pg_lsn,
                         '0/0'::pg_lsn) < m.publish_lsn
         )"
    )
    .bind(pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *tx)
    .await?;
    if retained {
        tx.rollback().await?;
        return Ok(false);
    }

    let ownership: Option<(i64, Option<String>)> = q_as!(
        "SELECT c.oid::bigint, pg_catalog.obj_description(c.oid, 'pg_class')
           FROM pg_catalog.pg_class c WHERE c.oid=$1::oid"
    )
    .bind(stage.relid)
    .fetch_optional(&mut *tx)
    .await?;
    let expected_comment = format!(
        "pg_trickle:diff:{}:{}:{}",
        stage.build_id, stage.generation, stage.relid
    );
    if ownership.as_ref().is_none_or(|(oid, comment)| {
        *oid != stage.relid || comment.as_deref() != Some(expected_comment.as_str())
    }) {
        tx.rollback().await?;
        return Ok(false);
    }

    let base_view = format!(
        "CREATE OR REPLACE VIEW pgtrickle_changes.__pgt_segment_reader_{pgt_id} AS
         SELECT * FROM ONLY {buffer}"
    );
    q!(&base_view).execute(&mut *tx).await?;
    q!(
        "UPDATE public.test_phase35_segment_manifest SET state='RECLAIMED'
         WHERE pgt_id=$1 AND generation=$2 AND segment_relid=$3::oid AND state='PUBLISHED'"
    )
    .bind(pgt_id)
    .bind(stage.generation)
    .bind(stage.relid)
    .execute(&mut *tx)
    .await?;
    q!("DELETE FROM public.test_phase35_segment_change_ids
         WHERE pgt_id=$1 AND generation=$2")
    .bind(pgt_id)
    .bind(stage.generation)
    .execute(&mut *tx)
    .await?;
    q!(&format!("DROP TABLE {relation}"))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, Default)]
struct PublicationMetrics {
    total_us: u64,
    // Locks the live stream and its output CDC relation; not upstream sources.
    lock_us: u64,
    preimage_check_us: u64,
    payload_copy_us: u64,
    live_dml_us: u64,
    catalog_manifest_us: u64,
    frontier_us: u64,
    commit_us: u64,
}

impl PublicationMetrics {
    fn json(&self) -> serde_json::Value {
        let measured = self.lock_us
            + self.preimage_check_us
            + self.payload_copy_us
            + self.live_dml_us
            + self.catalog_manifest_us
            + self.frontier_us
            + self.commit_us;
        serde_json::json!({
            "publication_us": self.total_us,
            "publication_lock_us": self.lock_us,
            "preimage_check_us": self.preimage_check_us,
            "payload_copy_us": self.payload_copy_us,
            "live_dml_us": self.live_dml_us,
            "catalog_manifest_us": self.catalog_manifest_us,
            "frontier_update_us": self.frontier_us,
            "commit_us": self.commit_us,
            "transaction_setup_unattributed_us": self.total_us.saturating_sub(measured),
        })
    }
}

async fn create_segment_fixture(db: &E2eDb, base_rows: i32) -> SegmentFixture {
    create_segment_fixture_mode(db, base_rows, "FULL").await
}

async fn create_segment_fixture_mode(
    db: &E2eDb,
    base_rows: i32,
    live_refresh_mode: &str,
) -> SegmentFixture {
    let source_defs = source_definitions();
    let query = projected_query();
    let watch_query = cdc_watch_query(&query);

    db.execute(&format!(
        "CREATE TABLE public.stable_source_a ({source_defs})"
    ))
    .await;
    db.execute(&format!(
        "CREATE TABLE public.stable_source_b ({source_defs})"
    ))
    .await;
    db.execute(&format!(
        "INSERT INTO public.stable_source_a {}",
        source_values(1, base_rows / 2)
    ))
    .await;
    db.execute(&format!(
        "INSERT INTO public.stable_source_b {}",
        source_values(base_rows / 2 + 1, base_rows)
    ))
    .await;

    db.create_st("segment_live", &watch_query, "1h", live_refresh_mode)
        .await;
    db.create_st("copy_live", &watch_query, "1h", "FULL").await;
    for (name, parent) in [
        ("segment_child_a", "segment_live"),
        ("segment_child_b", "segment_live"),
        ("copy_child_a", "copy_live"),
        ("copy_child_b", "copy_live"),
    ] {
        db.create_st(
            name,
            &format!("SELECT satz_id, payload_001 FROM public.{parent}"),
            "1h",
            "DIFFERENTIAL",
        )
        .await;
    }

    let mut conn = db.pool.acquire().await.expect("acquire segment fixture");
    for table in ["segment_live", "copy_live"] {
        create_reporting_indexes(&mut conn, table).await;
    }
    let segment_pgt_id =
        q_scalar!("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_live'")
            .fetch_one(&mut *conn)
            .await
            .expect("read segment stream ID");
    let copy_pgt_id =
        q_scalar!("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='copy_live'")
            .fetch_one(&mut *conn)
            .await
            .expect("read copy stream ID");
    let segment_buffer = format!("pgtrickle_changes.changes_pgt_{segment_pgt_id}");
    let copy_buffer = format!("pgtrickle_changes.changes_pgt_{copy_pgt_id}");
    q!("CREATE TABLE public.test_signed_segment_manifest (
            pgt_id bigint NOT NULL,
            generation bigint NOT NULL,
            batch_token bigint NOT NULL,
            segment_relid oid NOT NULL,
            parent_relid oid NOT NULL,
            publish_lsn pg_lsn NOT NULL,
            row_count bigint NOT NULL,
            state text NOT NULL DEFAULT 'PUBLISHED'
              CHECK (state IN ('PUBLISHED','RECLAIMED')),
            PRIMARY KEY (pgt_id, generation),
            UNIQUE (pgt_id, batch_token))")
    .execute(&mut *conn)
    .await
    .expect("create logged test publication manifest");

    SegmentFixture {
        segment_pgt_id,
        copy_pgt_id,
        segment_buffer,
        copy_buffer,
    }
}

async fn stage_signed_segment(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    generation: i64,
    live_table: &str,
    expected_table: &str,
) -> (String, String, i64, i64) {
    let segment = format!("pgtrickle_changes.__pgt_shadow_diff_{pgt_id}_{generation}");
    let signed = signed_image_query(
        &format!("public.{live_table}"),
        &format!("public.{expected_table}"),
    );
    let columns = output_columns().join(", ");
    q!(&format!(
        "CREATE TABLE {segment} (LIKE pgtrickle_changes.changes_pgt_{pgt_id} INCLUDING ALL)"
    ))
    .execute(&mut **conn)
    .await
    .expect("create logged, CDC-shaped Phase 3.5 segment relation");
    let persistence: String = q_scalar!(
        "SELECT c.relpersistence::text FROM pg_catalog.pg_class c WHERE c.oid=$1::regclass"
    )
    .bind(&segment)
    .fetch_one(&mut **conn)
    .await
    .expect("inspect segment persistence");
    assert_eq!(persistence, "p", "signed segment must be WAL-logged");
    let relid: i64 = q_scalar!("SELECT $1::regclass::oid::bigint")
        .bind(&segment)
        .fetch_one(&mut **conn)
        .await
        .expect("read segment relation OID");
    let publish_lsn: String = q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut **conn)
        .await
        .expect("capture bounded segment LSN");
    let insert_columns =
        format!("lsn, action, source_xid, source_commit_at, __pgt_row_id, {columns}");
    let select_columns = output_columns()
        .iter()
        .map(|column| format!("d.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    q!(&format!(
        "INSERT INTO {segment} ({insert_columns})
         SELECT $1::pg_lsn, d.action, NULL::xid, pg_catalog.clock_timestamp(),
                d.__pgt_row_id, {select_columns}
           FROM ({signed}) d"
    ))
    .bind(&publish_lsn)
    .execute(&mut **conn)
    .await
    .expect("materialize the signed diff once as the durable segment");
    let count: i64 = q_scalar!(&format!("SELECT count(*)::bigint FROM ONLY {segment}"))
        .fetch_one(&mut **conn)
        .await
        .expect("count staged signed images");
    let bytes = relation_size(conn, &segment).await;
    q!(&format!(
        "COMMENT ON TABLE {segment} IS 'pg_trickle:test-segment:{pgt_id}:{generation}:{}'",
        relid as u32
    ))
    .execute(&mut **conn)
    .await
    .expect("tag generation-owned segment");
    (segment, publish_lsn, count, bytes)
}

fn segment_preimage_mismatch_sql(live: &str, segment: &str) -> String {
    format!(
        "SELECT count(*)::bigint FROM ONLY {segment} d WHERE d.action='D' AND
         (SELECT count(*) FROM ONLY {live} l
           WHERE pgtrickle.row_probe_v1(l.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id)
             AND l.__pgt_row_id=d.__pgt_row_id
             AND {} = {}) <> 1",
        output_image("l"),
        output_image("d")
    )
}

#[allow(clippy::too_many_arguments)]
async fn publish_segment(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    buffer: &str,
    live_table: &str,
    segment: &str,
    generation: i64,
    frontier: &str,
    fail_at: Option<&str>,
) -> Result<PublicationMetrics, sqlx::Error> {
    let total_start = Instant::now();
    let mut tx = conn.begin().await?;
    q!("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .execute(&mut *tx)
        .await?;
    let lock_start = Instant::now();
    q!(&format!(
        "LOCK TABLE public.{live_table} IN SHARE ROW EXCLUSIVE MODE"
    ))
    .execute(&mut *tx)
    .await?;
    q!(&format!("LOCK TABLE {buffer} IN SHARE ROW EXCLUSIVE MODE"))
        .execute(&mut *tx)
        .await?;
    let lock_us = lock_start.elapsed().as_micros() as u64;
    let validation_start = Instant::now();
    let mismatches: i64 = q_scalar!(&segment_preimage_mismatch_sql(
        &format!("public.{live_table}"),
        segment
    ))
    .fetch_one(&mut *tx)
    .await?;
    if mismatches != 0 {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(format!(
            "segment preimage mismatch count was {mismatches}"
        )));
    }
    let preimage_check_us = validation_start.elapsed().as_micros() as u64;
    let dml_start = Instant::now();
    q!(&format!(
        "DELETE FROM public.{live_table} l USING ONLY {segment} d
          WHERE d.action='D'
            AND pgtrickle.row_probe_v1(l.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id)
            AND l.__pgt_row_id=d.__pgt_row_id"
    ))
    .execute(&mut *tx)
    .await?;
    let columns = output_columns().join(", ");
    q!(&format!(
        "INSERT INTO public.{live_table} (__pgt_row_id, {columns})
         SELECT __pgt_row_id, {columns} FROM ONLY {segment} WHERE action='I'"
    ))
    .execute(&mut *tx)
    .await?;
    let live_dml_us = dml_start.elapsed().as_micros() as u64;
    let catalog_start = Instant::now();
    q!(&format!("ALTER TABLE {segment} INHERIT {buffer}"))
        .execute(&mut *tx)
        .await?;
    if fail_at == Some("before_manifest") {
        let error = q!("SELECT 1 / 0")
            .execute(&mut *tx)
            .await
            .expect_err("injected pre-manifest error");
        tx.rollback().await?;
        return Err(error);
    }
    let lsn: String = q_scalar!(&format!("SELECT min(lsn)::text FROM ONLY {segment}"))
        .fetch_one(&mut *tx)
        .await?;
    let row_count: i64 = q_scalar!(&format!("SELECT count(*)::bigint FROM ONLY {segment}"))
        .fetch_one(&mut *tx)
        .await?;
    q!("INSERT INTO public.test_signed_segment_manifest
        (pgt_id, generation, batch_token, segment_relid, parent_relid, publish_lsn, row_count)
        VALUES ($1, $2,
          COALESCE((SELECT max(batch_token) FROM public.test_signed_segment_manifest WHERE pgt_id=$1),0)+1,
          $3::regclass::oid, $4::regclass::oid, $5::pg_lsn, $6)")
    .bind(pgt_id)
    .bind(generation)
    .bind(segment)
    .bind(buffer)
    .bind(&lsn)
    .bind(row_count)
    .execute(&mut *tx)
    .await?;
    let catalog_manifest_us = catalog_start.elapsed().as_micros() as u64;
    if fail_at == Some("after_manifest") {
        let error = q!("SELECT 1 / 0")
            .execute(&mut *tx)
            .await
            .expect_err("injected post-manifest error");
        tx.rollback().await?;
        return Err(error);
    }
    let frontier_start = Instant::now();
    q!("UPDATE pgtrickle.pgt_stream_tables
           SET frontier=$1::jsonb, last_refresh_at=now(), data_timestamp=now(),
               effective_refresh_mode='FULL'
         WHERE pgt_id=$2")
    .bind(frontier)
    .bind(pgt_id)
    .execute(&mut *tx)
    .await?;
    let frontier_us = frontier_start.elapsed().as_micros() as u64;
    let commit_start = Instant::now();
    tx.commit().await?;
    Ok(PublicationMetrics {
        total_us: total_start.elapsed().as_micros() as u64,
        lock_us,
        preimage_check_us,
        live_dml_us,
        catalog_manifest_us,
        frontier_us,
        commit_us: commit_start.elapsed().as_micros() as u64,
        ..PublicationMetrics::default()
    })
}

async fn publish_copy_control(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    buffer: &str,
    live_table: &str,
    segment: &str,
    frontier: &str,
) -> Result<PublicationMetrics, sqlx::Error> {
    let total_start = Instant::now();
    let mut tx = conn.begin().await?;
    q!("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .execute(&mut *tx)
        .await?;
    let lock_start = Instant::now();
    q!(&format!(
        "LOCK TABLE public.{live_table} IN SHARE ROW EXCLUSIVE MODE"
    ))
    .execute(&mut *tx)
    .await?;
    q!(&format!("LOCK TABLE {buffer} IN SHARE ROW EXCLUSIVE MODE"))
        .execute(&mut *tx)
        .await?;
    let lock_us = lock_start.elapsed().as_micros() as u64;
    let validation_start = Instant::now();
    let mismatches: i64 = q_scalar!(&segment_preimage_mismatch_sql(
        &format!("public.{live_table}"),
        segment
    ))
    .fetch_one(&mut *tx)
    .await?;
    if mismatches != 0 {
        tx.rollback().await?;
        return Err(sqlx::Error::Protocol(format!(
            "copy control preimage mismatch count was {mismatches}"
        )));
    }
    let preimage_check_us = validation_start.elapsed().as_micros() as u64;
    let copy_start = Instant::now();
    let cols = output_columns().join(", ");
    q!(&format!(
        "INSERT INTO {buffer}(lsn, action, source_xid, source_commit_at, __pgt_row_id, {cols})
         SELECT lsn, action, source_xid, source_commit_at, __pgt_row_id, {cols}
           FROM ONLY {segment}"
    ))
    .execute(&mut *tx)
    .await?;
    let payload_copy_us = copy_start.elapsed().as_micros() as u64;
    let dml_start = Instant::now();
    q!(&format!(
        "DELETE FROM public.{live_table} l USING ONLY {segment} d
          WHERE d.action='D'
            AND pgtrickle.row_probe_v1(l.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id)
            AND l.__pgt_row_id=d.__pgt_row_id"
    ))
    .execute(&mut *tx)
    .await?;
    let cols = output_columns().join(", ");
    q!(&format!(
        "INSERT INTO public.{live_table} (__pgt_row_id, {cols})
         SELECT __pgt_row_id, {cols} FROM ONLY {segment} WHERE action='I'"
    ))
    .execute(&mut *tx)
    .await?;
    let live_dml_us = dml_start.elapsed().as_micros() as u64;
    let frontier_start = Instant::now();
    q!("UPDATE pgtrickle.pgt_stream_tables
           SET frontier=$1::jsonb, last_refresh_at=now(), data_timestamp=now(),
               effective_refresh_mode='FULL'
         WHERE pgt_id=$2")
    .bind(frontier)
    .bind(pgt_id)
    .execute(&mut *tx)
    .await?;
    let frontier_us = frontier_start.elapsed().as_micros() as u64;
    let commit_start = Instant::now();
    tx.commit().await?;
    Ok(PublicationMetrics {
        total_us: total_start.elapsed().as_micros() as u64,
        lock_us,
        preimage_check_us,
        payload_copy_us,
        live_dml_us,
        frontier_us,
        commit_us: commit_start.elapsed().as_micros() as u64,
        ..PublicationMetrics::default()
    })
}

async fn wal_lsn(conn: &mut PoolConnection<Postgres>) -> String {
    q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut **conn)
        .await
        .expect("read WAL endpoint")
}

async fn child_multiset_difference(
    conn: &mut PoolConnection<Postgres>,
    child: &str,
    parent: &str,
) -> i64 {
    let child_image = "pg_catalog.record_send(ROW(c.satz_id,c.payload_001))";
    let parent_image = "pg_catalog.record_send(ROW(p.satz_id,p.payload_001))";
    q_scalar!(&format!(
        "SELECT count(*)::bigint FROM (
          (SELECT {child_image} FROM public.{child} c
           EXCEPT ALL SELECT {parent_image} FROM public.{parent} p)
          UNION ALL
          (SELECT {parent_image} FROM public.{parent} p
           EXCEPT ALL SELECT {child_image} FROM public.{child} c)
        ) d"
    ))
    .fetch_one(&mut **conn)
    .await
    .expect("compare downstream binary multiset")
}

async fn signed_segment_difference(
    conn: &mut PoolConnection<Postgres>,
    segment: &str,
    live: &str,
    expected: &str,
) -> i64 {
    let query = signed_image_query(&format!("public.{live}"), &format!("public.{expected}"));
    let columns = output_columns().join(", ");
    let segment_image = format!("pg_catalog.record_send(ROW(action, __pgt_row_id, {columns}))");
    let expected_image = format!("pg_catalog.record_send(ROW(action, __pgt_row_id, {columns}))");
    q_scalar!(&format!(
        "WITH expected AS ({query}), actual AS (
           SELECT action, __pgt_row_id, {columns} FROM ONLY {segment}
         ) SELECT count(*)::bigint FROM (
           (SELECT {expected_image} FROM expected EXCEPT ALL SELECT {segment_image} FROM actual)
           UNION ALL
           (SELECT {segment_image} FROM actual EXCEPT ALL SELECT {expected_image} FROM expected)
         ) exact_difference"
    ))
    .fetch_one(&mut **conn)
    .await
    .expect("compare binary signed-image multisets")
}

async fn signed_segment_binary_images(
    conn: &mut PoolConnection<Postgres>,
    segment: &str,
) -> Vec<Vec<u8>> {
    let columns = output_columns().join(", ");
    let mut images: Vec<Vec<u8>> = q_scalar!(&format!(
        "SELECT pg_catalog.record_send(ROW(action, __pgt_row_id, {columns}))
           FROM ONLY {segment}"
    ))
    .fetch_all(&mut **conn)
    .await
    .expect("read exact binary signed-image multiset");
    images.sort();
    images
}

async fn consumer_has_reached_segment(
    conn: &mut PoolConnection<Postgres>,
    child: &str,
    pgt_id: i64,
    lsn: &str,
) -> bool {
    let frontier_key = format!("pgt_{pgt_id}");
    q_scalar!(
        "SELECT COALESCE(
        (frontier->'sources'->$1->>'lsn')::pg_lsn >= $2::pg_lsn, false)
        FROM pgtrickle.pgt_stream_tables WHERE pgt_name=$3"
    )
    .bind(frontier_key)
    .bind(lsn)
    .bind(child)
    .fetch_one(&mut **conn)
    .await
    .expect("read downstream source frontier")
}

async fn reap_segment_if_consumed(
    conn: &mut PoolConnection<Postgres>,
    pgt_id: i64,
    buffer: &str,
    generation: i64,
) -> bool {
    let row: Option<(i64, String)> = q_as!(
        "SELECT segment_relid::bigint, publish_lsn::text FROM public.test_signed_segment_manifest
         WHERE pgt_id=$1 AND generation=$2 AND state='PUBLISHED'"
    )
    .bind(pgt_id)
    .bind(generation)
    .fetch_optional(&mut **conn)
    .await
    .expect("read segment manifest");
    let Some((relid, lsn)) = row else {
        return false;
    };
    let frontier_key = format!("pgt_{pgt_id}");
    let lagging: bool = q_scalar!(
        "SELECT EXISTS (
           SELECT 1 FROM pgtrickle.pgt_dependencies d
           JOIN pgtrickle.pgt_stream_tables child ON child.pgt_id=d.pgt_id
          WHERE d.source_relid=(SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1)
            AND d.source_type='STREAM_TABLE' AND child.refresh_mode <> 'IMMEDIATE'
            AND COALESCE((child.frontier->'sources'->$2->>'lsn')::pg_lsn,'0/0'::pg_lsn) < $3::pg_lsn
        )"
    )
    .bind(pgt_id)
    .bind(frontier_key)
    .bind(&lsn)
    .fetch_one(&mut **conn)
    .await
    .expect("check all downstream frontiers before generation cleanup");
    if lagging {
        return false;
    }
    let segment = format!("pgtrickle_changes.__pgt_shadow_diff_{pgt_id}_{generation}");
    let observed: Option<(i64, Option<String>)> = q_as!(
        "SELECT c.oid::bigint, pg_catalog.obj_description(c.oid,'pg_class')
           FROM pg_catalog.pg_class c WHERE c.oid=$1::oid"
    )
    .bind(relid)
    .fetch_optional(&mut **conn)
    .await
    .expect("verify generation-owned segment");
    let Some((observed_oid, comment)) = observed else {
        return false;
    };
    assert_eq!(observed_oid, relid);
    assert_eq!(
        comment.as_deref(),
        Some(format!("pg_trickle:test-segment:{pgt_id}:{generation}:{relid}").as_str()),
        "reaper must refuse a relation from another generation"
    );
    let mut tx = conn.begin().await.expect("begin generation cleanup");
    q!(&format!("ALTER TABLE {segment} NO INHERIT {buffer}"))
        .execute(&mut *tx)
        .await
        .expect("detach fully consumed segment");
    q!(
        "UPDATE public.test_signed_segment_manifest SET state='RECLAIMED'
         WHERE pgt_id=$1 AND generation=$2 AND segment_relid=$3::oid AND state='PUBLISHED'"
    )
    .bind(pgt_id)
    .bind(generation)
    .bind(relid)
    .execute(&mut *tx)
    .await
    .expect("mark consumed manifest generation reclaimed");
    q!(&format!("DROP TABLE {segment}"))
        .execute(&mut *tx)
        .await
        .expect("drop generation-owned relation");
    tx.commit().await.expect("commit segment cleanup");
    true
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[tokio::test]
async fn test_phase35_signed_segment_reference_recovery_and_followup_cycles() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    let fixture = create_segment_fixture_mode(&db, 32, "DIFFERENTIAL").await;
    {
        let mut conn = db.pool.acquire().await.expect("acquire segment consumers");
        refresh_internal(&mut conn, "segment_child_a").await;
        refresh_internal(&mut conn, "segment_child_b").await;
        assert_eq!(
            child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await,
            0,
            "initialize consumer A before publishing a segment"
        );
        assert_eq!(
            child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
            0,
            "initialize consumer B before publishing a segment"
        );
    }
    db.execute("SELECT pgtrickle.pause_stream_table('segment_child_b')")
        .await;
    db.execute(
        "UPDATE public.stable_source_a SET payload_001=payload_001 || '-phase35-a' WHERE satz_id=1",
    )
    .await;
    db.execute("UPDATE public.stable_source_b SET payload_001=payload_001 || '-phase35-b' WHERE satz_id=17")
        .await;
    if std::env::var_os("PGT_TEST_DIRECT_SEGMENT").is_some() {
        db.execute("DELETE FROM public.stable_source_a WHERE satz_id=12")
            .await;
        db.execute(&format!(
            "INSERT INTO public.stable_source_a {}",
            source_values(99, 99)
        ))
        .await;
    }
    db.create_st(
        "segment_expected",
        &cdc_watch_query(&projected_query()),
        "1h",
        "FULL",
    )
    .await;

    let mut barrier_conn = db.pool.acquire().await.expect("acquire Phase 3.5 barrier");
    let barrier_locked: bool = q_scalar!("SELECT pg_catalog.pg_try_advisory_lock($1::int, 110)")
        .bind(fixture.segment_pgt_id as i32)
        .fetch_one(&mut *barrier_conn)
        .await
        .expect("hold actual Phase 3.5 insertion barrier");
    assert!(
        barrier_locked,
        "failed to hold the Phase 3.5 insertion barrier"
    );
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_for_table",
        "'segment_live'",
        "segment_live",
    )
    .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'shadow_diff_insert'",
        "shadow_diff_insert",
    )
    .await;

    let stage_pool = db.pool.clone();
    let pgt_id = fixture.segment_pgt_id;
    let stage_task = tokio::spawn(async move {
        let mut conn = stage_pool
            .acquire()
            .await
            .expect("connect Phase 3.5 staging worker caller");
        stage_with_phase35_generator(
            &mut conn,
            pgt_id,
            1,
            "segment_live",
            "segment_expected",
            true,
            true,
        )
        .await
    });
    let barrier_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let waiting: bool = q_scalar!(
            "SELECT EXISTS (
               SELECT 1 FROM pg_catalog.pg_stat_activity
                WHERE backend_type='pg_trickle e2e Phase 3.5 stage'
                  AND wait_event_type='Lock' AND wait_event='advisory'
             )"
        )
        .fetch_one(&mut *barrier_conn)
        .await
        .expect("observe Phase 3.5 worker at the held barrier");
        if waiting {
            break;
        }
        let failure: Option<(String, Option<String>)> = q_as!(
            "SELECT state, error_detail FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id=$1 AND generation=1"
        )
        .bind(fixture.segment_pgt_id)
        .fetch_optional(&mut *barrier_conn)
        .await
        .expect("inspect Phase 3.5 worker state while awaiting its barrier");
        if let Some((state, detail)) = failure.filter(|(state, _)| state == "FAILED") {
            panic!("Phase 3.5 worker ended in {state}: {detail:?}");
        }
        if Instant::now() >= barrier_deadline {
            let activity: String = q_scalar!(
                "SELECT COALESCE(pg_catalog.json_agg(pg_catalog.json_build_object(
                    'pid', pid, 'backend_type', backend_type, 'application_name', application_name,
                    'state', state, 'wait_event_type', wait_event_type, 'wait_event', wait_event,
                    'query', query))::text, '[]')
                   FROM pg_catalog.pg_stat_activity
                  WHERE datname=current_database() AND pid <> pg_backend_pid()"
            )
            .fetch_one(&mut *barrier_conn)
            .await
            .expect("capture PostgreSQL worker state at Phase 3.5 barrier timeout");
            panic!("Phase 3.5 worker did not reach its insert barrier; activity={activity}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    q!("UPDATE public.stable_source_a
           SET payload_001=payload_001 || '-concurrent-window-write'
         WHERE satz_id=2")
    .execute(&db.pool)
    .await
    .expect("commit a source write while the actual Phase 3.5 stage is paused");
    let unlocked: bool = q_scalar!("SELECT pg_catalog.pg_advisory_unlock($1::int, 110)")
        .bind(fixture.segment_pgt_id as i32)
        .fetch_one(&mut *barrier_conn)
        .await
        .expect("release Phase 3.5 barrier");
    assert!(unlocked);
    drop(barrier_conn);
    db.alter_system_set_and_wait("pg_trickle.test_chaos_for_table", "''", "")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'before_apply'",
        "before_apply",
    )
    .await;
    let stage = stage_task
        .await
        .expect("join actual Phase 3.5 worker invocation");

    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("acquire actual Phase 3.5 evidence connection");
    assert_eq!(
        stage.signed_rows,
        if std::env::var_os("PGT_TEST_DIRECT_SEGMENT").is_some() {
            6
        } else {
            4
        },
        "the changed identities yield exact signed images"
    );
    assert!(
        stage.bytes > 0,
        "logged Phase 3.5 relation has physical payload"
    );
    let stage_relation = format!("pgtrickle_changes.{}", quote_test_identifier(&stage.name));
    let persistence: String =
        q_scalar!("SELECT c.relpersistence::text FROM pg_catalog.pg_class c WHERE c.oid=$1::oid")
            .bind(stage.relid)
            .fetch_one(&mut *conn)
            .await
            .expect("inspect actual Phase 3.5 relation durability");
    assert_eq!(
        persistence, "p",
        "Phase 3.5 signed images must be WAL-logged"
    );
    assert_eq!(
        actual_phase35_signed_oracle_difference(
            &mut conn,
            &stage_relation,
            "segment_live",
            "segment_expected"
        )
        .await,
        0,
        "actual Phase 3.5 SQL emits the exact binary signed multiset"
    );
    let frontier_before: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(fixture.segment_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read live frontier before publication");
    let frontier_after: String = q_scalar!(
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_expected'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read complete candidate frontier");
    let cap: i64 = q_scalar!("SELECT current_setting('pg_trickle.shadow_max_diff_rows')::bigint")
        .fetch_one(&mut *conn)
        .await
        .expect("read the production Phase 3.5 image cap");
    assert_eq!(
        cap, 5_000_000,
        "test uses the unchanged production image cap"
    );

    create_phase35_manifest(&mut conn).await;
    let parent_only_rows_before: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count physical parent CDC rows before publication");
    let parent_size_before = relation_size(&mut conn, &fixture.segment_buffer).await;
    let segment_images_before = signed_segment_binary_images(&mut conn, &stage_relation).await;

    let stale_frontier = "{\"stale\":true}";
    let stale_frontier_error = publish_real_phase35_segment(
        &mut conn,
        fixture.segment_pgt_id,
        "segment_live",
        &fixture.segment_buffer,
        stale_frontier,
        &frontier_after,
        &stage,
        false,
        None,
    )
    .await
    .expect_err("publisher rejects a frontier that is no longer the build baseline");
    assert!(stale_frontier_error.to_string().contains("frontier"));
    let wrong_stage = Phase35Stage {
        build_id: stage.build_id,
        generation: stage.generation,
        name: stage.name.clone(),
        relid: stage.relid + 1,
        signed_rows: stage.signed_rows,
        bytes: stage.bytes,
        generation_us: stage.generation_us,
    };
    let wrong_stage_error = publish_real_phase35_segment(
        &mut conn,
        fixture.segment_pgt_id,
        "segment_live",
        &fixture.segment_buffer,
        &frontier_before,
        &frontier_after,
        &wrong_stage,
        false,
        None,
    )
    .await
    .expect_err("publisher rejects a changed phase-3.5 relation identity");
    assert!(wrong_stage_error.to_string().contains("identity"));
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "copy_live").await,
        0,
        "rejected stale metadata does not mutate live contents"
    );
    let rejected_mapping_rows: i64 = q_scalar!(
        "SELECT count(*)::bigint FROM public.test_phase35_segment_change_ids
          WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *conn)
    .await
    .expect("inspect sequence map after rejected stale metadata");
    assert_eq!(rejected_mapping_rows, 0);

    for fail_at in ["before_manifest", "after_manifest"] {
        let failure = publish_real_phase35_segment(
            &mut conn,
            fixture.segment_pgt_id,
            "segment_live",
            &fixture.segment_buffer,
            &frontier_before,
            &frontier_after,
            &stage,
            false,
            Some(fail_at),
        )
        .await
        .expect_err("failure injection must abort the reference publication");
        assert!(
            failure.to_string().contains("division by zero"),
            "{failure}"
        );
        assert_eq!(
            multiset_difference(&mut conn, "segment_live", "copy_live").await,
            0
        );
        let frontier: String =
            q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
                .bind(fixture.segment_pgt_id)
                .fetch_one(&mut *conn)
                .await
                .expect("read frontier after failed publication");
        assert_eq!(
            frontier, frontier_before,
            "failed publication must not advance frontier"
        );
        let manifests: i64 =
            q_scalar!("SELECT count(*)::bigint FROM public.test_phase35_segment_manifest")
                .fetch_one(&mut *conn)
                .await
                .expect("inspect rolled-back manifest");
        assert_eq!(manifests, 0, "manifest creation rolls back atomically");
        let mapping_rows: i64 = q_scalar!(
            "SELECT count(*)::bigint FROM public.test_phase35_segment_change_ids
              WHERE pgt_id=$1 AND generation=$2"
        )
        .bind(fixture.segment_pgt_id)
        .bind(stage.generation)
        .fetch_one(&mut *conn)
        .await
        .expect("inspect rolled-back CDC identity mapping");
        assert_eq!(
            mapping_rows, 0,
            "CDC identity mapping rolls back atomically"
        );
        assert_eq!(
            signed_segment_binary_images(&mut conn, &stage_relation).await,
            segment_images_before,
            "failed publication leaves the production Phase 3.5 artifact untouched"
        );
    }

    q!(&format!(
        "CREATE TEMP TABLE phase35_stage_backup ON COMMIT PRESERVE ROWS AS
         SELECT * FROM ONLY {stage_relation}"
    ))
    .execute(&mut *conn)
    .await
    .expect("preserve exact generator output for the bad-preimage negative control");
    let corrupted_rows = q!(&format!(
        "WITH target AS (
           SELECT ctid FROM ONLY {stage_relation} WHERE action='D' LIMIT 1
         )
         UPDATE ONLY {stage_relation} d
            SET __pgt_row_id = d.__pgt_row_id || pg_catalog.decode('ff','hex')
           FROM target WHERE d.ctid=target.ctid"
    ))
    .execute(&mut *conn)
    .await
    .expect("corrupt one staged delete identity for the negative control");
    assert_eq!(corrupted_rows.rows_affected(), 1);
    let bad_preimage = publish_real_phase35_segment(
        &mut conn,
        fixture.segment_pgt_id,
        "segment_live",
        &fixture.segment_buffer,
        &frontier_before,
        &frontier_after,
        &stage,
        false,
        None,
    )
    .await
    .expect_err("publication must reject a staged delete without an exact live preimage");
    assert!(bad_preimage.to_string().contains("preimage mismatch"));
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "copy_live").await,
        0,
        "preimage mismatch rolls back every live mutation"
    );
    let frontier: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(fixture.segment_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read frontier after rejected delete preimage");
    assert_eq!(frontier, frontier_before);
    let manifest_rows: i64 =
        q_scalar!("SELECT count(*)::bigint FROM public.test_phase35_segment_manifest")
            .fetch_one(&mut *conn)
            .await
            .expect("verify rejected preimage did not publish a manifest");
    assert_eq!(manifest_rows, 0);
    let mapping_rows: i64 = q_scalar!(
        "SELECT count(*)::bigint FROM public.test_phase35_segment_change_ids
          WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *conn)
    .await
    .expect("verify rejected preimage did not retain CDC identity mappings");
    assert_eq!(mapping_rows, 0);
    q!(&format!("DELETE FROM ONLY {stage_relation}"))
        .execute(&mut *conn)
        .await
        .expect("clear the modified fixture stage");
    q!(&format!(
        "INSERT INTO {stage_relation} SELECT * FROM pg_temp.phase35_stage_backup"
    ))
    .execute(&mut *conn)
    .await
    .expect("restore exact Phase 3.5 generator output after the negative control");
    assert_eq!(
        signed_segment_binary_images(&mut conn, &stage_relation).await,
        segment_images_before,
        "negative control restores the immutable generation before successful retry"
    );

    let wal_before: String = q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut *conn)
        .await
        .expect("mark publication WAL interval start");
    let publication_start = Instant::now();
    publish_real_phase35_segment(
        &mut conn,
        fixture.segment_pgt_id,
        "segment_live",
        &fixture.segment_buffer,
        &frontier_before,
        &frontier_after,
        &stage,
        false,
        None,
    )
    .await
    .expect("publish production Phase 3.5 artifact by manifest reference");
    let publication_us = publication_start.elapsed().as_micros() as u64;
    let wal_after: String = q_scalar!("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut *conn)
        .await
        .expect("mark publication WAL interval end");
    let wal_bytes: i64 =
        q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint")
            .bind(&wal_after)
            .bind(&wal_before)
            .fetch_one(&mut *conn)
            .await
            .expect("measure publication interval WAL");
    let parent_only_rows_after: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count physical parent CDC rows after publication");
    assert_eq!(
        parent_only_rows_after, parent_only_rows_before,
        "no full payload insert to CDC parent"
    );
    assert_eq!(
        relation_size(&mut conn, &fixture.segment_buffer).await,
        parent_size_before,
        "the physical CDC parent heap and indexes are unchanged by segment publication"
    );
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "segment_expected").await,
        0,
        "atomic application of the exact signed images produces the candidate state"
    );
    assert_eq!(
        signed_segment_binary_images(&mut conn, &stage_relation).await,
        segment_images_before,
        "publication does not rewrite Phase 3.5 payload tuples"
    );
    assert_phase35_reader_shape(&mut conn, fixture.segment_pgt_id, &stage).await;
    let reader_rows: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM pgtrickle_changes.__pgt_segment_reader_{}",
        fixture.segment_pgt_id
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("read parent CDC stream plus the referenced Phase 3.5 stage");
    let parent_rows_before: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("read physical CDC rows");
    assert_eq!(reader_rows, parent_rows_before + stage.signed_rows);
    let publication_lsn: String = q_scalar!(
        "SELECT publish_lsn::text FROM public.test_phase35_segment_manifest
          WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *conn)
    .await
    .expect("read manifest LSN");
    let segment_change_id_count: i64 = q_scalar!(&format!(
        "SELECT count(DISTINCT change_id)::bigint
               FROM pgtrickle_changes.__pgt_segment_reader_{}
              WHERE lsn=$1::pg_lsn",
        fixture.segment_pgt_id
    ))
    .bind(&publication_lsn)
    .fetch_one(&mut *conn)
    .await
    .expect("inspect stable CDC identities synthesized for the segment");
    assert_eq!(segment_change_id_count, stage.signed_rows);

    let source_oid: i64 = q_scalar!("SELECT 'public.stable_source_a'::regclass::oid::bigint")
        .fetch_one(&mut *conn)
        .await
        .expect("read source OID");
    let source_buffer_name: String = q_scalar!(
        "SELECT 'changes_' || COALESCE(source_stable_name, source_relid::text)
           FROM pgtrickle.pgt_change_tracking WHERE source_relid=$1::oid"
    )
    .bind(source_oid)
    .fetch_one(&mut *conn)
    .await
    .expect("resolve stable source CDC name");
    let candidate_source_lsn: String = q_scalar!("SELECT $1::jsonb->'sources'->$2->>'lsn'")
        .bind(&frontier_after)
        .bind(source_oid.to_string())
        .fetch_one(&mut *conn)
        .await
        .expect("read candidate frontier for the concurrent source write");
    let late_write_after_frontier: bool = q_scalar!(&format!(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle_changes.{} WHERE lsn > $1::pg_lsn)",
        quote_test_identifier(&source_buffer_name)
    ))
    .bind(&candidate_source_lsn)
    .fetch_one(&mut *conn)
    .await
    .expect("verify source write stayed beyond the candidate CDC boundary");
    assert!(
        late_write_after_frontier,
        "source write during staging remains beyond the candidate CDC frontier"
    );

    drop(conn);
    db.pool.close().await;
    let kill = tokio::process::Command::new("docker")
        .args(["kill", "--signal", "KILL", db.container_id()])
        .output()
        .await
        .expect("crash dedicated PostgreSQL for reference recovery");
    assert!(
        kill.status.success(),
        "PostgreSQL kill failed: {}",
        String::from_utf8_lossy(&kill.stderr)
    );
    let start = tokio::process::Command::new("docker")
        .args(["start", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL for manifest recovery");
    assert!(
        start.status.success(),
        "PostgreSQL restart failed: {}",
        String::from_utf8_lossy(&start.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("reconnect after WAL recovery");
    let recovered_state: (i64, i64, String) = q_as!(
        "SELECT segment_relid::bigint, row_count, state
           FROM public.test_phase35_segment_manifest WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *conn)
    .await
    .expect("read recovered segment manifest");
    assert_eq!(recovered_state.0, stage.relid);
    assert_eq!(recovered_state.1, stage.signed_rows);
    assert_eq!(recovered_state.2, "PUBLISHED");
    assert_eq!(
        signed_segment_binary_images(&mut conn, &stage_relation).await,
        segment_images_before
    );
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "segment_expected").await,
        0
    );
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
        stage.signed_rows,
        "paused consumer remains at its previous frontier after recovery"
    );
    let ordinary_rows = if std::env::var_os("PGT_TEST_DIRECT_SEGMENT").is_some() {
        refresh_internal(&mut conn, "segment_live").await;
        refresh_internal(&mut conn, "segment_expected").await;
        let rows: i64 = q_scalar!(&format!(
            "SELECT count(*)::bigint FROM ONLY {}",
            fixture.segment_buffer
        ))
        .fetch_one(&mut *conn)
        .await
        .expect("count ordinary CDC overlapping the segment window");
        assert!(
            rows > 0,
            "the direct window must include ordinary CDC as well as the segment"
        );
        rows
    } else {
        0
    };
    if ordinary_rows > 0 {
        q!("CREATE ROLE phase35_direct_owner NOLOGIN")
            .execute(&mut *conn)
            .await
            .expect("create unprivileged consumer owner");
        q!("GRANT CREATE ON SCHEMA public TO phase35_direct_owner")
            .execute(&mut *conn)
            .await
            .unwrap();
        q!("GRANT USAGE ON SCHEMA pgtrickle TO phase35_direct_owner")
            .execute(&mut *conn)
            .await
            .unwrap();
        q!("GRANT SELECT ON public.segment_live TO phase35_direct_owner")
            .execute(&mut *conn)
            .await
            .unwrap();
        q!("ALTER TABLE public.segment_child_a OWNER TO phase35_direct_owner")
            .execute(&mut *conn)
            .await
            .expect("assign non-superuser consumer owner");
    }
    let child_a_previous_lsn: String = q_scalar!(
        "SELECT COALESCE(frontier->'sources'->$1->>'lsn', '0/0')
           FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_a'"
    )
    .bind(format!("pgt_{}", fixture.segment_pgt_id))
    .fetch_one(&mut *conn)
    .await
    .expect("read paused-independent consumer's previous segment frontier");
    if ordinary_rows > 0 {
        let (child_id, source_oid): (i64, i64) = q_as!("SELECT child.pgt_id, d.source_relid::bigint FROM pgtrickle.pgt_stream_tables child JOIN pgtrickle.pgt_dependencies d USING (pgt_id) WHERE child.pgt_name='segment_child_a' AND d.source_type='STREAM_TABLE'")
            .fetch_one(&mut *conn).await.expect("resolve rollback test stage");
        let temp_view = format!(
            "pg_temp.{}",
            quote_test_identifier(&format!("__pgt_cdc_{child_id}_{source_oid}"))
        );
        let mut tx = conn
            .begin()
            .await
            .expect("begin direct-reader rollback test");
        q!("SET LOCAL pg_trickle.e2e_signed_segment_reader = 'on'")
            .execute(&mut *tx)
            .await
            .unwrap();
        q!("SET LOCAL pg_trickle.e2e_direct_segment = 'on'")
            .execute(&mut *tx)
            .await
            .unwrap();
        q!("SELECT pgtrickle.refresh_stream_table('segment_child_a')")
            .execute(&mut *tx)
            .await
            .expect("refresh before rollback");
        let mut competing = db.pool.acquire().await.expect("connect competing writer");
        let mut competing_tx = competing.begin().await.expect("begin competing writer");
        let locked = q!(&format!(
            "LOCK TABLE {} IN ROW EXCLUSIVE MODE NOWAIT",
            fixture.segment_buffer
        ))
        .execute(&mut *competing_tx)
        .await;
        let lock_error =
            locked.expect_err("the complete CDC window stays fenced until transaction end");
        assert_eq!(
            lock_error
                .as_database_error()
                .and_then(|error| error.code())
                .as_deref(),
            Some("55P03")
        );
        competing_tx.rollback().await.unwrap();
        tx.rollback()
            .await
            .expect("roll back direct reader and apply");
        let after: String = q_scalar!("SELECT COALESCE(frontier->'sources'->$1->>'lsn', '0/0') FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_a'")
            .bind(format!("pgt_{}", fixture.segment_pgt_id)).fetch_one(&mut *conn).await.unwrap();
        assert_eq!(
            after, child_a_previous_lsn,
            "rollback preserves consumer frontier"
        );
        assert_ne!(
            child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await,
            0,
            "rollback restores consumer rows"
        );
        let removed: bool = q_scalar!("SELECT pg_catalog.to_regclass($1) IS NULL")
            .bind(&temp_view)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(removed, "rollback removes direct view and grant");
    }
    let (staged_window_rows, consumer_temp_bytes, consumer_refresh_us) =
        refresh_internal_with_segment_reader(&mut conn, "segment_child_a", true).await;
    if ordinary_rows > 0 {
        assert!(
            staged_window_rows > stage.signed_rows,
            "the bounded window includes ordinary CDC"
        );
    }
    let child_a_difference =
        child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await;
    let child_a_frontier: String = q_scalar!(
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_a'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read refreshed consumer frontier");
    let window_actions: String = q_scalar!(&format!(
        "SELECT COALESCE(pg_catalog.json_object_agg(action, n)::text, '{{}}')
           FROM (SELECT action, count(*) AS n
                   FROM pgtrickle_changes.__pgt_segment_reader_{}
                  WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn
                  GROUP BY action) cdc_window",
        fixture.segment_pgt_id
    ))
    .bind(&child_a_previous_lsn)
    .bind(&publication_lsn)
    .fetch_one(&mut *conn)
    .await
    .expect("inspect the exact CDC window offered to the consumer");
    let child_a_mode: String = q_scalar!(
        "SELECT effective_refresh_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_a'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read consumer's effective refresh mode");
    assert_eq!(
        child_a_difference, 0,
        "segment consumer did not converge: staged_rows={staged_window_rows}, previous_lsn={child_a_previous_lsn}, frontier={child_a_frontier}, segment_lsn={publication_lsn}, actions={window_actions}, mode={child_a_mode}"
    );
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "segment_child_a",
            fixture.segment_pgt_id,
            &publication_lsn
        )
        .await
    );
    q!("SET pg_trickle.e2e_signed_segment_reader = 'on'")
        .execute(&mut *conn)
        .await
        .expect("enable reference reads for a consumer created after publication");
    let late_child_query = "SELECT satz_id, payload_001 FROM public.segment_live";
    q!(&format!(
        "SELECT pgtrickle.create_stream_table('segment_child_late_full', $${late_child_query}$$, '1h', 'FULL')"
    ))
    .execute(&mut *conn)
    .await
    .expect("create a new full-refresh consumer after segment publication");
    refresh_internal(&mut conn, "segment_child_late_full").await;
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_late_full", "segment_live").await,
        0,
        "a newly initialized full consumer sees the published live state"
    );
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "segment_child_late_full",
            fixture.segment_pgt_id,
            &publication_lsn
        )
        .await,
        "initialization and full-refresh frontiers include the referenced generation"
    );
    q!("SET pg_trickle.e2e_signed_segment_reader = 'off'")
        .execute(&mut *conn)
        .await
        .expect("restore the ordinary CDC reader for unrelated operations");
    assert!(
        !consumer_has_reached_segment(
            &mut conn,
            "segment_child_b",
            fixture.segment_pgt_id,
            &publication_lsn
        )
        .await
    );
    assert!(
        !reap_phase35_generation(
            &mut conn,
            fixture.segment_pgt_id,
            &fixture.segment_buffer,
            &stage
        )
        .await
        .expect("retain generation for paused consumer")
    );

    db.execute("SELECT pgtrickle.resume_stream_table('segment_child_b')")
        .await;
    let child_b_id: i64 = q_scalar!(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_b'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read paused consumer ID for append-only fallback coverage");
    q!("UPDATE pgtrickle.pgt_stream_tables SET is_append_only=true WHERE pgt_id=$1")
        .bind(child_b_id)
        .execute(&mut *conn)
        .await
        .expect("exercise safe append-only reversion on a signed D/I window");
    let (child_b_staged_rows, _, _) =
        refresh_internal_with_segment_reader(&mut conn, "segment_child_b", true).await;
    assert_eq!(child_b_staged_rows, staged_window_rows);
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
        0
    );
    let child_b_append_only: bool =
        q_scalar!("SELECT is_append_only FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(child_b_id)
            .fetch_one(&mut *conn)
            .await
            .expect("inspect append-only fallback state");
    assert!(
        !child_b_append_only,
        "the referenced delete image selects general MERGE semantics"
    );
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "segment_child_b",
            fixture.segment_pgt_id,
            &publication_lsn
        )
        .await
    );

    let mut held_reader = db
        .pool
        .acquire()
        .await
        .expect("acquire retained-reader transaction");
    let mut held_tx = held_reader.begin().await.expect("begin retained reader");
    q!(&format!(
        "SELECT count(*) FROM pgtrickle_changes.__pgt_segment_reader_{}",
        fixture.segment_pgt_id
    ))
    .fetch_one(&mut *held_tx)
    .await
    .expect("read immutable generation from a retained snapshot");
    assert!(
        !reap_phase35_generation(
            &mut conn,
            fixture.segment_pgt_id,
            &fixture.segment_buffer,
            &stage
        )
        .await
        .expect("avoid dropping a relation held by a reader")
    );
    held_tx
        .rollback()
        .await
        .expect("release retained-reader snapshot");
    assert!(
        reap_phase35_generation(
            &mut conn,
            fixture.segment_pgt_id,
            &fixture.segment_buffer,
            &stage
        )
        .await
        .expect("reclaim generation after all frontiers and readers advance")
    );
    let manifest_state: String = q_scalar!(
        "SELECT state FROM public.test_phase35_segment_manifest WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *conn)
    .await
    .expect("read generation cleanup state");
    assert_eq!(manifest_state, "RECLAIMED");
    let remaining_ids: i64 = q_scalar!(
        "SELECT count(*)::bigint FROM public.test_phase35_segment_change_ids
          WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(stage.generation)
    .fetch_one(&mut *conn)
    .await
    .expect("check generation mapping reclamation");
    assert_eq!(
        remaining_ids, 0,
        "cleanup reclaims generation-local CDC IDs"
    );

    q!("SET pg_trickle.e2e_signed_segment_reader = 'off'")
        .execute(&mut *conn)
        .await
        .expect("return internal consumers to the production CDC parent reader");
    for cycle in 1..=5 {
        let source_id = 2 + cycle;
        q!(&format!(
            "UPDATE public.stable_source_a SET payload_001=payload_001 || '-diff-cycle-{cycle}' WHERE satz_id={source_id}"
        ))
        .execute(&mut *conn)
        .await
        .expect("write next regular differential cycle");
        refresh_internal(&mut conn, "segment_live").await;
        refresh_internal(&mut conn, "segment_expected").await;
        assert_eq!(
            multiset_difference(&mut conn, "segment_live", "segment_expected").await,
            0,
            "live DVM cycle {cycle}"
        );
        refresh_internal(&mut conn, "segment_child_a").await;
        refresh_internal(&mut conn, "segment_child_b").await;
        assert_eq!(
            child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await,
            0,
            "child A DVM cycle {cycle}"
        );
        assert_eq!(
            child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
            0,
            "child B DVM cycle {cycle}"
        );
        let mode: String = q_scalar!(
            "SELECT effective_refresh_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_a'"
        )
        .fetch_one(&mut *conn)
        .await
        .expect("inspect downstream refresh mode");
        assert_eq!(
            mode, "DIFFERENTIAL",
            "the five follow-up cycles stay differential"
        );
    }
    db.execute(
        "CREATE TABLE public.keyless_phase35_source (v numeric NOT NULL, label text NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO public.keyless_phase35_source VALUES
             (1.25, 'duplicate'), (1.25, 'duplicate'), (1.00::numeric, 'representation')",
    )
    .await;
    db.create_st(
        "keyless_phase35_live",
        "SELECT v, label FROM public.keyless_phase35_source",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "keyless_phase35_child",
        "SELECT v, label FROM public.keyless_phase35_live",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    refresh_internal(&mut conn, "keyless_phase35_child").await;
    let duplicate_identities: i64 = q_scalar!(
        "SELECT count(*)::bigint FROM (
           SELECT __pgt_row_id FROM public.keyless_phase35_live
            GROUP BY __pgt_row_id HAVING count(*) > 1
         ) duplicate_ids"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("check keyless live contains repeated row identities");
    assert_eq!(duplicate_identities, 1);
    db.execute(
        "DELETE FROM public.keyless_phase35_source
          WHERE ctid=(SELECT ctid FROM public.keyless_phase35_source
                       WHERE label='duplicate' LIMIT 1)",
    )
    .await;
    db.execute(
        "UPDATE public.keyless_phase35_source SET v=1.0::numeric WHERE label='representation'",
    )
    .await;
    db.create_st(
        "keyless_phase35_expected",
        "SELECT v, label FROM public.keyless_phase35_source",
        "1h",
        "FULL",
    )
    .await;
    let keyless_pgt_id: i64 = q_scalar!(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='keyless_phase35_live'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("resolve keyless stream ID");
    let (live_repr, expected_repr): (String, String) = q_as!(
        "SELECT
            (SELECT pg_catalog.encode(pg_catalog.numeric_send(v),'hex')
               FROM public.keyless_phase35_live WHERE label='representation'),
            (SELECT pg_catalog.encode(pg_catalog.numeric_send(v),'hex')
               FROM public.keyless_phase35_expected WHERE label='representation')"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read signed-zero source and candidate representations");
    assert_ne!(
        live_repr, expected_repr,
        "full refresh preserves representation-sensitive numeric scale"
    );
    let keyless_stage = stage_with_phase35_generator(
        &mut conn,
        keyless_pgt_id,
        1,
        "keyless_phase35_live",
        "keyless_phase35_expected",
        false,
        false,
    )
    .await;
    let keyless_relation = format!(
        "pgtrickle_changes.{}",
        quote_test_identifier(&keyless_stage.name)
    );
    assert_eq!(
        keyless_phase35_signed_oracle_difference(
            &mut conn,
            &keyless_relation,
            "keyless_phase35_live",
            "keyless_phase35_expected"
        )
        .await,
        0,
        "real Phase 3.5 generation preserves duplicate occurrences and binary numeric images"
    );
    let duplicate_deletes: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {keyless_relation}
          WHERE action='D' AND label='duplicate' AND v=1.25"
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count the removed duplicate occurrence");
    assert_eq!(duplicate_deletes, 1);
    let representation_images: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {keyless_relation}
          WHERE label='representation'"
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count representation-sensitive signed images");
    assert_eq!(representation_images, 2);
    assert_eq!(keyless_stage.signed_rows, 3);
    println!(
        "PHASE35_SEGMENT_REFERENCE_PROOF={{\"pgt_id\":{},\"build_id\":{},\"generation\":{},\"signed_images\":{},\"phase35_segment_bytes\":{},\"publication_us\":{},\"publication_wal_bytes_cluster_interval\":{},\"consumer_refresh_us\":{},\"consumer_delta_stage_rows\":{},\"consumer_delta_stage_bytes\":{},\"keyless_duplicate_identity_groups\":{},\"keyless_signed_images\":{},\"representation_sensitive_images\":{},\"cdc_parent_row_delta\":0,\"cdc_parent_size_delta_bytes\":0,\"cdc_parent_transaction_payload_inserts\":0,\"reader_by_reference\":true,\"exact_signed_multiset\":true,\"stale_frontier_rejected\":true,\"stage_oid_and_generation_fenced\":true,\"bad_delete_preimage_rollback\":true,\"sequence_identity_map_unique\":true,\"late_full_consumer_frontier\":true,\"append_only_reverted_for_delete_image\":true,\"restart_recovery\":true,\"paused_consumer_retention\":true,\"reader_lock_cleanup_race\":true,\"five_differential_cycles\":true,\"production_image_cap\":{}}}",
        fixture.segment_pgt_id,
        stage.build_id,
        stage.generation,
        stage.signed_rows,
        stage.bytes,
        publication_us,
        wal_bytes,
        consumer_refresh_us,
        staged_window_rows,
        consumer_temp_bytes,
        duplicate_identities,
        keyless_stage.signed_rows,
        representation_images,
        cap
    );
}

#[tokio::test]
async fn test_shadow_signed_segment_small_atomic_reference_and_recovery() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    let fixture = create_segment_fixture(&db, 32).await;
    db.execute("SELECT pgtrickle.pause_stream_table('segment_child_b')")
        .await;
    db.execute("UPDATE public.stable_source_a SET payload_001=payload_001 || '-segment-small-a' WHERE satz_id=1")
        .await;
    db.execute("UPDATE public.stable_source_b SET payload_001=payload_001 || '-segment-small-b' WHERE satz_id=17")
        .await;
    db.create_st(
        "segment_expected",
        &cdc_watch_query(&projected_query()),
        "1h",
        "FULL",
    )
    .await;
    let mut conn = db.pool.acquire().await.expect("acquire small fixture");
    let frontier_before: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(fixture.segment_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read original frontier");
    let frontier_after: String = q_scalar!(
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_expected'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read complete candidate frontier");
    let generation = 1;
    let (segment, segment_lsn, signed_count, segment_bytes) = stage_signed_segment(
        &mut conn,
        fixture.segment_pgt_id,
        generation,
        "segment_live",
        "segment_expected",
    )
    .await;
    let segment_payload_bytes = payload_storage(&mut conn, &segment).await;
    assert_eq!(signed_count, 4, "each update must publish a D/I pair");
    assert_eq!(
        signed_segment_difference(&mut conn, &segment, "segment_live", "segment_expected").await,
        0,
        "durable Phase 3.5 relation must contain the exact signed binary multiset"
    );
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "segment_expected").await,
        4,
        "pre-publication live state must still be the old state"
    );
    let parent_rows_before: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("read physical CDC parent rows before publication");
    let buffer_rows_before: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("read CDC rows before publication");

    for fail_at in ["before_manifest", "after_manifest"] {
        let error = publish_segment(
            &mut conn,
            fixture.segment_pgt_id,
            &fixture.segment_buffer,
            "segment_live",
            &segment,
            generation,
            &frontier_after,
            Some(fail_at),
        )
        .await
        .expect_err("injected publication failure must abort");
        assert!(error.to_string().contains("division by zero"), "{error}");
        assert_eq!(
            multiset_difference(&mut conn, "segment_live", "copy_live").await,
            0,
            "failed publication must preserve the previously committed live rows"
        );
        let observed_frontier: String =
            q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
                .bind(fixture.segment_pgt_id)
                .fetch_one(&mut *conn)
                .await
                .expect("read frontier after abort");
        assert_eq!(observed_frontier, frontier_before);
        let manifest_count: i64 = q_scalar!(
            "SELECT count(*)::bigint FROM public.test_signed_segment_manifest WHERE pgt_id=$1"
        )
        .bind(fixture.segment_pgt_id)
        .fetch_one(&mut *conn)
        .await
        .expect("inspect aborted manifest");
        assert_eq!(
            manifest_count, 0,
            "aborted manifest must not become visible"
        );
        let attached: bool = q_scalar!(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits
              WHERE inhrelid=$1::regclass AND inhparent=$2::regclass)"
        )
        .bind(&segment)
        .bind(&fixture.segment_buffer)
        .fetch_one(&mut *conn)
        .await
        .expect("inspect inheritance after abort");
        assert!(
            !attached,
            "aborted publication must detach the staged relation"
        );
        let staged_rows_after_abort: i64 =
            q_scalar!(&format!("SELECT count(*)::bigint FROM ONLY {segment}"))
                .fetch_one(&mut *conn)
                .await
                .expect("verify staged rows survived rollback");
        assert_eq!(
            staged_rows_after_abort, signed_count,
            "failed publication must leave the durable staged generation available for retry"
        );
    }

    let publication = publish_segment(
        &mut conn,
        fixture.segment_pgt_id,
        &fixture.segment_buffer,
        "segment_live",
        &segment,
        generation,
        &frontier_after,
        None,
    )
    .await
    .expect("retry publication using the same durable generation");
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "segment_expected").await,
        0,
        "successful retry must publish exact live contents once"
    );
    let published_batch: (i64, i64, i64, String) = q_as!(
        "SELECT batch_token, row_count, segment_relid::bigint, state
           FROM public.test_signed_segment_manifest WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(generation)
    .fetch_one(&mut *conn)
    .await
    .expect("read committed segment manifest");
    assert_eq!(
        published_batch.0, 1,
        "retry publishes exactly one contiguous token"
    );
    assert_eq!(published_batch.1, signed_count);
    assert_eq!(published_batch.3, "PUBLISHED");
    let committed_frontier: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(fixture.segment_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read committed frontier");
    assert_eq!(committed_frontier, frontier_after);
    let only_parent_rows: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count physically stored parent-buffer rows");
    assert_eq!(
        only_parent_rows, parent_rows_before,
        "publication must not copy images into the parent heap"
    );
    let inherited_rows: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("read inherited segment rows through the actual CDC source relation");
    assert_eq!(
        inherited_rows,
        buffer_rows_before + signed_count,
        "a normal CDC parent scan must expose the segment to downstream ST refresh"
    );
    let segment_images_before_restart = signed_segment_binary_images(&mut conn, &segment).await;
    let segment_window_rows: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM {} WHERE lsn=$1::pg_lsn",
        fixture.segment_buffer
    ))
    .bind(&segment_lsn)
    .fetch_one(&mut *conn)
    .await
    .expect("read segment rows by published LSN");
    assert_eq!(segment_window_rows, signed_count);

    let stable_relation_oid: i64 = q_scalar!("SELECT 'public.segment_live'::regclass::oid::bigint")
        .fetch_one(&mut *conn)
        .await
        .expect("read stable live relation OID");
    drop(conn);
    db.pool.close().await;
    let kill = tokio::process::Command::new("docker")
        .args(["kill", "--signal", "KILL", db.container_id()])
        .output()
        .await
        .expect("crash the dedicated PostgreSQL container");
    assert!(
        kill.status.success(),
        "container kill failed: {}",
        String::from_utf8_lossy(&kill.stderr)
    );
    let start = tokio::process::Command::new("docker")
        .args(["start", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL for WAL recovery");
    assert!(
        start.status.success(),
        "container start failed: {}",
        String::from_utf8_lossy(&start.stderr)
    );
    db.pool = db.reconnect_after_restart().await;

    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("reconnect after crash recovery");
    let recovered_relation_oid: i64 =
        q_scalar!("SELECT 'public.segment_live'::regclass::oid::bigint")
            .fetch_one(&mut *conn)
            .await
            .expect("read recovered live OID");
    assert_eq!(
        recovered_relation_oid, stable_relation_oid,
        "committed segment publication must preserve live OID"
    );
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "segment_expected").await,
        0,
        "committed publication must survive crash recovery exactly"
    );
    assert_eq!(
        signed_segment_binary_images(&mut conn, &segment).await,
        segment_images_before_restart,
        "the exact signed-image multiset must survive restart unchanged"
    );
    assert_eq!(
        payload_storage(&mut conn, &segment).await,
        segment_payload_bytes,
        "restart recovery must not rewrite segment heap or TOAST tuples"
    );
    assert!(
        !consumer_has_reached_segment(
            &mut conn,
            "segment_child_b",
            fixture.segment_pgt_id,
            &segment_lsn
        )
        .await,
        "paused consumer must retain its independent old frontier"
    );
    db.refresh_st_with_retry("segment_child_a").await;
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("reacquire after consumer refresh");
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await,
        0,
        "active downstream stream must consume the inherited segment exactly"
    );
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "segment_child_a",
            fixture.segment_pgt_id,
            &segment_lsn
        )
        .await
    );
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
        4,
        "paused consumer remains at the previous committed contents"
    );
    let retained_segment_rows: i64 =
        q_scalar!(&format!("SELECT count(*)::bigint FROM ONLY {segment}"))
            .fetch_one(&mut *conn)
            .await
            .expect("verify retained segment storage");
    assert_eq!(
        retained_segment_rows, signed_count,
        "one lagging consumer must retain the whole immutable generation"
    );
    assert_eq!(
        signed_segment_binary_images(&mut conn, &segment).await,
        segment_images_before_restart,
        "consumer reads must preserve the immutable signed-image payload"
    );
    assert_eq!(
        payload_storage(&mut conn, &segment).await,
        segment_payload_bytes,
        "publication and consumer reads must not rewrite segment heap or TOAST tuples"
    );
    assert!(
        !reap_segment_if_consumed(
            &mut conn,
            fixture.segment_pgt_id,
            &fixture.segment_buffer,
            generation,
        )
        .await,
        "generation cleanup must wait for every downstream frontier"
    );
    let retained_total_bytes = relation_size(&mut conn, &segment).await;

    db.execute("SELECT pgtrickle.resume_stream_table('segment_child_b')")
        .await;
    db.refresh_st_with_retry("segment_child_b").await;
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("reacquire after second consumer");
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
        0,
        "second downstream stream must independently consume the same segment"
    );
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "segment_child_b",
            fixture.segment_pgt_id,
            &segment_lsn
        )
        .await
    );
    assert!(
        reap_segment_if_consumed(
            &mut conn,
            fixture.segment_pgt_id,
            &fixture.segment_buffer,
            generation,
        )
        .await,
        "generation-aware cleanup may reclaim only after both frontiers advance"
    );
    let reclaimed: String = q_scalar!(
        "SELECT state FROM public.test_signed_segment_manifest WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(generation)
    .fetch_one(&mut *conn)
    .await
    .expect("read retained manifest tombstone");
    assert_eq!(reclaimed, "RECLAIMED");
    let reclaimed_relation_exists: bool = q_scalar!(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE oid=pg_catalog.to_regclass($1))"
    )
    .bind(&segment)
    .fetch_one(&mut *conn)
    .await
    .expect("inspect reclaimed relation");
    assert!(
        !reclaimed_relation_exists,
        "reaper removes the generation-owned table after all consumers pass it"
    );

    db.execute("UPDATE public.stable_source_a SET payload_001=payload_001 || '-after-segment-reap' WHERE satz_id=2")
        .await;
    db.refresh_st_with_retry("segment_live").await;
    db.refresh_st_with_retry("segment_child_a").await;
    db.refresh_st_with_retry("segment_child_b").await;
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("reacquire after later differential refresh");
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await,
        0
    );
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
        0
    );
    let effective_mode: String = q_scalar!(
        "SELECT effective_refresh_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_child_a'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("inspect follow-up refresh mode");
    assert_eq!(effective_mode, "DIFFERENTIAL");
    println!(
        "SIGNED_SEGMENT_SMALL_PROOF={{\"base_rows\":32,\"signed_images\":{signed_count},\"segment_total_bytes_initial\":{segment_bytes},\"segment_payload_heap_toast_bytes\":{segment_payload_bytes},\"segment_total_bytes_after_consumer_read\":{retained_total_bytes},\"publication_us\":{},\"restart_recovered\":true,\"rollback_before_and_after_manifest\":true,\"two_independent_consumers\":true,\"paused_consumer_retained_segment\":true,\"later_differential_refresh_exact\":true}}",
        publication.total_us
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[tokio::test]
async fn test_phase35_signed_segment_reference_20k_bounded_measurement() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    let fixture = create_segment_fixture_mode(&db, BASE_ROWS, "DIFFERENTIAL").await;
    for name in ["segment_live", "copy_live"] {
        db.refresh_st_with_retry(name).await;
    }
    for name in [
        "segment_child_a",
        "segment_child_b",
        "copy_child_a",
        "copy_child_b",
    ] {
        db.refresh_st_with_retry(name).await;
    }

    for (source, low, high) in [
        ("stable_source_a", 1, 100),
        ("stable_source_b", BASE_ROWS / 2 + 1, BASE_ROWS / 2 + 100),
    ] {
        q!(&format!(
            "UPDATE public.{source} SET payload_001=payload_001 || '-phase35-20k' WHERE satz_id BETWEEN $1 AND $2"
        ))
        .bind(low)
        .bind(high)
        .execute(&db.pool)
        .await
        .expect("prepare identical sparse changes for both worker paths");
    }
    let defining_query = cdc_watch_query(&projected_query());
    db.create_st("segment_expected", &defining_query, "1h", "FULL")
        .await;
    db.create_st("copy_expected", &defining_query, "1h", "FULL")
        .await;

    let mut conn = db.pool.acquire().await.expect("acquire 20K worker fixture");
    let segment_frontier_before: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(fixture.segment_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read segment live frontier");
    let copy_frontier_before: String =
        q_scalar!("SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id=$1")
            .bind(fixture.copy_pgt_id)
            .fetch_one(&mut *conn)
            .await
            .expect("read copy live frontier");
    let segment_frontier_after: String = q_scalar!(
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_expected'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read candidate frontier for reference path");
    let copy_frontier_after: String = q_scalar!(
        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='copy_expected'"
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read candidate frontier for copy path");

    let generation = 1;
    let segment_stage = stage_with_phase35_generator(
        &mut conn,
        fixture.segment_pgt_id,
        generation,
        "segment_live",
        "segment_expected",
        true,
        true,
    )
    .await;
    let segment_generation_us = segment_stage.generation_us;
    let copy_stage = stage_with_phase35_generator(
        &mut conn,
        fixture.copy_pgt_id,
        generation,
        "copy_live",
        "copy_expected",
        true,
        true,
    )
    .await;
    let copy_generation_us = copy_stage.generation_us;
    assert_eq!(segment_stage.signed_rows, 400);
    assert_eq!(copy_stage.signed_rows, segment_stage.signed_rows);
    let segment_relation = format!(
        "pgtrickle_changes.{}",
        quote_test_identifier(&segment_stage.name)
    );
    let copy_relation = format!(
        "pgtrickle_changes.{}",
        quote_test_identifier(&copy_stage.name)
    );
    assert_eq!(
        actual_phase35_signed_oracle_difference(
            &mut conn,
            &segment_relation,
            "segment_live",
            "segment_expected"
        )
        .await,
        0,
        "actual Phase 3.5 generator exactly matches the reference path oracle"
    );
    assert_eq!(
        actual_phase35_signed_oracle_difference(
            &mut conn,
            &copy_relation,
            "copy_live",
            "copy_expected"
        )
        .await,
        0,
        "actual Phase 3.5 generator exactly matches the copy path oracle"
    );
    assert_eq!(
        signed_segment_binary_images(&mut conn, &segment_relation).await,
        signed_segment_binary_images(&mut conn, &copy_relation).await,
        "matched live relations produce identical signed image multisets"
    );

    create_phase35_manifest(&mut conn).await;
    let segment_parent_rows_before: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count reference CDC parent payload rows before publication");
    let copy_parent_rows_before: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.copy_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count copy CDC parent payload rows before publication");
    let segment_parent_bytes_before = relation_size(&mut conn, &fixture.segment_buffer).await;
    let copy_parent_bytes_before = relation_size(&mut conn, &fixture.copy_buffer).await;
    let segment_payload_bytes_before = payload_storage(&mut conn, &segment_relation).await;
    let copy_payload_bytes_before = payload_storage(&mut conn, &copy_relation).await;

    let segment_wal_before = wal_lsn(&mut conn).await;
    let publication_start = Instant::now();
    publish_real_phase35_segment(
        &mut conn,
        fixture.segment_pgt_id,
        "segment_live",
        &fixture.segment_buffer,
        &segment_frontier_before,
        &segment_frontier_after,
        &segment_stage,
        false,
        None,
    )
    .await
    .expect("publish actual Phase 3.5 stage through the immutable manifest");
    let segment_publication_us = publication_start.elapsed().as_micros() as u64;
    let segment_wal_after = wal_lsn(&mut conn).await;
    let segment_wal_bytes: i64 =
        q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint")
            .bind(&segment_wal_after)
            .bind(&segment_wal_before)
            .fetch_one(&mut *conn)
            .await
            .expect("measure isolated-container reference publication WAL");

    let copy_wal_before = wal_lsn(&mut conn).await;
    let publication_start = Instant::now();
    publish_real_phase35_segment(
        &mut conn,
        fixture.copy_pgt_id,
        "copy_live",
        &fixture.copy_buffer,
        &copy_frontier_before,
        &copy_frontier_after,
        &copy_stage,
        true,
        None,
    )
    .await
    .expect("publish matched Phase 3.5 output through the CDC payload-copy control");
    let copy_publication_us = publication_start.elapsed().as_micros() as u64;
    let copy_wal_after = wal_lsn(&mut conn).await;
    let copy_wal_bytes: i64 =
        q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint")
            .bind(&copy_wal_after)
            .bind(&copy_wal_before)
            .fetch_one(&mut *conn)
            .await
            .expect("measure isolated-container copy publication WAL");

    let segment_parent_rows_after: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.segment_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count reference CDC parent payload rows after publication");
    let copy_parent_rows_after: i64 = q_scalar!(&format!(
        "SELECT count(*)::bigint FROM ONLY {}",
        fixture.copy_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("count copy CDC parent payload rows after publication");
    assert_eq!(segment_parent_rows_after, segment_parent_rows_before);
    assert_eq!(
        copy_parent_rows_after - copy_parent_rows_before,
        copy_stage.signed_rows
    );
    assert!(
        relation_size(&mut conn, &fixture.copy_buffer).await > copy_parent_bytes_before,
        "copy control writes payload into the physical CDC parent"
    );
    assert_eq!(
        payload_storage(&mut conn, &segment_relation).await,
        segment_payload_bytes_before,
        "manifest publication does not rewrite the Phase 3.5 payload"
    );
    assert_eq!(
        multiset_difference(&mut conn, "segment_live", "segment_expected").await,
        0
    );
    assert_eq!(
        multiset_difference(&mut conn, "copy_live", "copy_expected").await,
        0
    );

    let (segment_window_rows, segment_delta_stage_bytes, segment_consumer_us) =
        refresh_internal_with_segment_reader(&mut conn, "segment_child_a", true).await;
    let (same_window_rows, same_window_bytes, same_window_us) =
        refresh_internal_with_segment_reader(&mut conn, "segment_child_b", true).await;
    assert_eq!(same_window_rows, segment_stage.signed_rows);
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_b", "segment_live").await,
        0
    );
    let (copy_window_rows, copy_delta_stage_bytes, copy_consumer_us) =
        refresh_internal_with_segment_reader(&mut conn, "copy_child_a", false).await;
    assert_eq!(segment_window_rows, segment_stage.signed_rows);
    assert_eq!(copy_window_rows, copy_stage.signed_rows);
    assert_eq!(
        child_multiset_difference(&mut conn, "segment_child_a", "segment_live").await,
        0
    );
    assert_eq!(
        child_multiset_difference(&mut conn, "copy_child_a", "copy_live").await,
        0
    );
    let segment_publish_lsn: String = q_scalar!(
        "SELECT publish_lsn::text FROM public.test_phase35_segment_manifest
          WHERE pgt_id=$1 AND generation=$2"
    )
    .bind(fixture.segment_pgt_id)
    .bind(generation)
    .fetch_one(&mut *conn)
    .await
    .expect("read reference publication frontier boundary");
    let copy_publish_lsn: String = q_scalar!(&format!(
        "SELECT max(lsn)::text FROM ONLY {}",
        fixture.copy_buffer
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("read copied CDC parent frontier boundary");
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "segment_child_a",
            fixture.segment_pgt_id,
            &segment_publish_lsn
        )
        .await
    );
    assert!(
        consumer_has_reached_segment(
            &mut conn,
            "copy_child_a",
            fixture.copy_pgt_id,
            &copy_publish_lsn
        )
        .await
    );
    let retained_segment_bytes = relation_size(&mut conn, &segment_relation).await;
    let change_id_map_bytes =
        relation_size(&mut conn, "public.test_phase35_segment_change_ids").await;
    assert!(
        relation_size(&mut conn, &fixture.copy_buffer).await >= copy_parent_bytes_before,
        "copied CDC parent storage remains measurable after consumption"
    );

    let evidence = serde_json::json!({
        "base_rows": BASE_ROWS,
        "changed_keys": 200,
        "signed_images": segment_stage.signed_rows,
        "phase35_generation_us": {
            "reference": segment_generation_us,
            "copy_control": copy_generation_us,
        },
        "publication_us": {
            "reference": segment_publication_us,
            "copy_control": copy_publication_us,
        },
        "cluster_lsn_delta_bytes": {
            "reference": segment_wal_bytes,
            "copy_control": copy_wal_bytes,
        },
        "cdc_parent_rows_added": {
            "reference": segment_parent_rows_after - segment_parent_rows_before,
            "copy_control": copy_parent_rows_after - copy_parent_rows_before,
        },
        "cdc_parent_bytes_before": {
            "reference": segment_parent_bytes_before,
            "copy_control": copy_parent_bytes_before,
        },
        "cdc_parent_bytes_after": {
            "reference": relation_size(&mut conn, &fixture.segment_buffer).await,
            "copy_control": relation_size(&mut conn, &fixture.copy_buffer).await,
        },
        "phase35_payload_heap_toast_bytes": {
            "reference_unchanged": segment_payload_bytes_before,
            "copy_control_before_parent_copy": copy_payload_bytes_before,
        },
        "segment_retained_total_bytes": retained_segment_bytes,
        "generation_identity_map_bytes": change_id_map_bytes,
        "copy_stage_dropped_after_append": true,
        "consumer_window_rows": {
            "reference": segment_window_rows,
            "copy_control": copy_window_rows,
        },
        "delta_stage_bytes": {
            "reference": segment_delta_stage_bytes,
            "same_segment_materialized": same_window_bytes,
            "copy_control": copy_delta_stage_bytes,
        },
        "consumer_refresh_us": {
            "reference": segment_consumer_us,
            "same_segment_materialized": same_window_us,
            "copy_control": copy_consumer_us,
        },
        "consumer_frontiers": true,
        "exact_oracles": true,
        "scope": "single bounded isolated PostgreSQL container; WAL LSN distance is cluster-wide",
    });
    println!("PHASE35_SIGNED_SEGMENT_20K={evidence}");
}

#[tokio::test]
async fn test_shadow_signed_segment_20k_topology_bounded_comparison() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    let fixture = create_segment_fixture(&db, BASE_ROWS).await;
    let query = cdc_watch_query(&projected_query());
    let mut observations = Vec::new();
    for repetition in 0..2 {
        if repetition > 0 {
            db.drop_st("segment_expected").await;
        }
        let first_id = repetition * 100 + 1;
        let last_id = first_id + 99;
        for (source, low, high) in [
            ("stable_source_a", first_id, last_id),
            (
                "stable_source_b",
                BASE_ROWS / 2 + first_id,
                BASE_ROWS / 2 + last_id,
            ),
        ] {
            q!(&format!(
                "UPDATE public.{source} SET payload_001=payload_001 || $1 WHERE satz_id BETWEEN $2 AND $3"
            ))
            .bind(format!("-segment-r{repetition}"))
            .bind(low)
            .bind(high)
            .execute(&db.pool)
            .await
            .expect("prepare matched 20K-topology source changes");
        }
        db.create_st("segment_expected", &query, "1h", "FULL").await;
        let mut conn = db.pool.acquire().await.expect("acquire benchmark fixture");
        let frontier: String = q_scalar!(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name='segment_expected'"
        )
        .fetch_one(&mut *conn)
        .await
        .expect("read complete candidate source boundary");
        let generation = i64::from(repetition + 1);
        let (segment, lsn, image_count, segment_bytes) = stage_signed_segment(
            &mut conn,
            fixture.segment_pgt_id,
            generation,
            "segment_live",
            "segment_expected",
        )
        .await;
        assert_eq!(image_count, 400, "200 updated keys yield 400 signed images");
        assert_eq!(
            signed_segment_difference(&mut conn, &segment, "segment_live", "segment_expected")
                .await,
            0
        );
        assert_eq!(
            signed_segment_difference(&mut conn, &segment, "copy_live", "segment_expected").await,
            0,
            "matched live relations must produce the same exact signed segment"
        );
        let copy_parent_rows_before: i64 = q_scalar!(&format!(
            "SELECT count(*)::bigint FROM ONLY {}",
            fixture.copy_buffer
        ))
        .fetch_one(&mut *conn)
        .await
        .expect("measure copy-path buffer rows before publication");
        let segment_parent_rows_before: i64 = q_scalar!(&format!(
            "SELECT count(*)::bigint FROM ONLY {}",
            fixture.segment_buffer
        ))
        .fetch_one(&mut *conn)
        .await
        .expect("measure segment parent rows before publication");
        let segment_payload_size_before = payload_storage(&mut conn, &segment).await;
        let copy_buffer_size_before = relation_size(&mut conn, &fixture.copy_buffer).await;

        let mut pair = Vec::new();
        for path in if repetition == 0 {
            ["copy", "segment"]
        } else {
            ["segment", "copy"]
        } {
            let before_lsn = wal_lsn(&mut conn).await;
            let metrics = if path == "copy" {
                publish_copy_control(
                    &mut conn,
                    fixture.copy_pgt_id,
                    &fixture.copy_buffer,
                    "copy_live",
                    &segment,
                    &frontier,
                )
                .await
                .expect("publish matched copy control")
            } else {
                publish_segment(
                    &mut conn,
                    fixture.segment_pgt_id,
                    &fixture.segment_buffer,
                    "segment_live",
                    &segment,
                    generation,
                    &frontier,
                    None,
                )
                .await
                .expect("publish signed segment by reference")
            };
            let after_lsn = wal_lsn(&mut conn).await;
            let wal_bytes: i64 =
                q_scalar!("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn,$2::pg_lsn)::bigint")
                    .bind(&after_lsn)
                    .bind(&before_lsn)
                    .fetch_one(&mut *conn)
                    .await
                    .expect("measure isolated-container WAL distance");
            let mut result = metrics.json();
            result["path"] = serde_json::json!(path);
            result["cluster_lsn_delta_bytes"] = serde_json::json!(wal_bytes);
            pair.push(result);
        }
        assert_eq!(
            multiset_difference(&mut conn, "segment_live", "segment_expected").await,
            0,
            "segment path live relation must match the defining-query oracle"
        );
        assert_eq!(
            multiset_difference(&mut conn, "copy_live", "segment_expected").await,
            0,
            "copy path live relation must match the defining-query oracle"
        );
        let copy_parent_rows_after: i64 = q_scalar!(&format!(
            "SELECT count(*)::bigint FROM ONLY {}",
            fixture.copy_buffer
        ))
        .fetch_one(&mut *conn)
        .await
        .expect("measure copied parent rows");
        let segment_parent_rows_after: i64 = q_scalar!(&format!(
            "SELECT count(*)::bigint FROM ONLY {}",
            fixture.segment_buffer
        ))
        .fetch_one(&mut *conn)
        .await
        .expect("measure segment parent rows after publication");
        assert_eq!(
            copy_parent_rows_after - copy_parent_rows_before,
            image_count
        );
        assert_eq!(
            segment_parent_rows_after, segment_parent_rows_before,
            "reference publication must insert no full images into the buffer heap"
        );
        let segment_total_after_publication = relation_size(&mut conn, &segment).await;
        let segment_payload_after_publication = payload_storage(&mut conn, &segment).await;
        assert_eq!(
            segment_payload_after_publication, segment_payload_size_before,
            "inheritance and manifest publication must not rewrite heap or TOAST tuples"
        );
        let copy_buffer_growth =
            relation_size(&mut conn, &fixture.copy_buffer).await - copy_buffer_size_before;

        let mut read_costs = Vec::new();
        let consumer_order = if repetition == 0 {
            [
                "segment_child_a",
                "segment_child_b",
                "copy_child_a",
                "copy_child_b",
            ]
        } else {
            [
                "copy_child_a",
                "copy_child_b",
                "segment_child_a",
                "segment_child_b",
            ]
        };
        for child in consumer_order {
            let started = Instant::now();
            db.refresh_st_with_retry(child).await;
            read_costs.push(serde_json::json!({
                "consumer": child,
                "refresh_us": started.elapsed().as_micros() as u64,
            }));
        }
        let mut conn = db
            .pool
            .acquire()
            .await
            .expect("acquire after consumer reads");
        for (child, parent) in [
            ("segment_child_a", "segment_live"),
            ("segment_child_b", "segment_live"),
            ("copy_child_a", "copy_live"),
            ("copy_child_b", "copy_live"),
        ] {
            assert_eq!(
                child_multiset_difference(&mut conn, child, parent).await,
                0,
                "{child} must read the exact published rows"
            );
        }
        assert!(
            consumer_has_reached_segment(
                &mut conn,
                "segment_child_a",
                fixture.segment_pgt_id,
                &lsn,
            )
            .await
        );
        let retained_rows: i64 = q_scalar!(&format!("SELECT count(*)::bigint FROM ONLY {segment}"))
            .fetch_one(&mut *conn)
            .await
            .expect("measure retained segment images");
        assert_eq!(
            retained_rows, image_count,
            "segment stays immutable until reaped"
        );
        let retained_bytes = relation_size(&mut conn, &segment).await;
        let retained_payload_bytes = payload_storage(&mut conn, &segment).await;
        assert_eq!(retained_payload_bytes, segment_payload_size_before);
        assert!(
            reap_segment_if_consumed(
                &mut conn,
                fixture.segment_pgt_id,
                &fixture.segment_buffer,
                generation,
            )
            .await
        );
        observations.push(serde_json::json!({
            "repetition": repetition + 1,
            "base_rows_per_stream": BASE_ROWS,
            "changed_rows": 200,
            "signed_images": image_count,
            "phase35_segment_bytes": segment_bytes,
            "segment_payload_heap_toast_bytes_before": segment_payload_size_before,
            "segment_payload_heap_toast_bytes_after_publication": segment_payload_after_publication,
            "segment_total_bytes_after_publication": segment_total_after_publication,
            "segment_bytes_retained_until_both_frontiers": retained_bytes,
            "segment_payload_heap_toast_bytes_retained": retained_payload_bytes,
            "copy_buffer_relation_growth_bytes": copy_buffer_growth,
            "publication": pair,
            "consumer_refreshes": read_costs,
            "segment_parent_payload_inserts": segment_parent_rows_after - segment_parent_rows_before,
            "copy_parent_payload_inserts": copy_parent_rows_after - copy_parent_rows_before,
            "exact_live_and_child_oracles": true,
            "generation_reclaimed_after_frontiers": true,
            "wal_scope": "isolated container cluster LSN delta; not backend-attributed"
        }));
        drop(conn);
    }
    println!(
        "SIGNED_SEGMENT_20K_COMPARISON={}",
        serde_json::Value::Array(observations)
    );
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
