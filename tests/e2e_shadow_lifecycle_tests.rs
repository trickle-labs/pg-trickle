//! Phase 1 E2E tests for #1519 / #1558: durable shadow-build lifecycle,
//! ownership fencing, unified CDC retention synchronization, crash/reaper
//! cleanup, cancellation API, and §6.5 operational GUCs.

mod e2e;

use e2e::E2eDb;
use sqlx::{Acquire, AssertSqlSafe};
use std::time::Duration;

const RETENTION_LOCK_NS: i32 = 0x5047_5254;
const SHADOW_BUILD_LOCK_PREFIX: i64 = 0x5342_0000_0000_0000;

fn owner_lock_key_for(build_id: i64) -> i64 {
    SHADOW_BUILD_LOCK_PREFIX | (build_id & 0x0000_FFFF_FFFF_FFFF)
}

async fn setup_fast_scheduler(db: &E2eDb) {
    db.execute("ALTER SYSTEM SET pg_trickle.scheduler_interval_ms = 100")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.min_schedule_seconds = 1")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.auto_backoff = off")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.fuse_default_ceiling = 0")
        .await;
    db.reload_config_and_wait().await;
    db.wait_for_setting("pg_trickle.scheduler_interval_ms", "100")
        .await;
    db.wait_for_setting("pg_trickle.min_schedule_seconds", "1")
        .await;
    let sched_running = db.wait_for_scheduler(Duration::from_secs(90)).await;
    assert!(
        sched_running,
        "pg_trickle scheduler did not appear within 90 s"
    );
}

struct ShadowBuildInsert<'a> {
    pgt_id: i64,
    schema: &'a str,
    name: &'a str,
    live_relid: u32,
    state: &'a str,
    shadow_relid: Option<u32>,
    shadow_table_name: &'a str,
    diff_relid: Option<u32>,
    diff_table_name: Option<&'a str>,
    retired_relid: Option<u32>,
    retired_table_name: Option<&'a str>,
    frozen_sources_json: &'a str,
    pin_frontier_json: Option<&'a str>,
}

async fn insert_shadow_build_row(db: &E2eDb, spec: ShadowBuildInsert<'_>) -> i64 {
    let pin_sql = spec
        .pin_frontier_json
        .map(|j| format!("'{j}'::jsonb"))
        .unwrap_or_else(|| "NULL::jsonb".to_string());
    let shadow_oid_sql = spec
        .shadow_relid
        .map(|o| format!("{o}::oid"))
        .unwrap_or_else(|| "NULL::oid".to_string());
    let diff_oid_sql = spec
        .diff_relid
        .map(|o| format!("{o}::oid"))
        .unwrap_or_else(|| "NULL::oid".to_string());
    let diff_name_sql = spec
        .diff_table_name
        .map(|n| format!("'{n}'"))
        .unwrap_or_else(|| "NULL::text".to_string());
    let retired_oid_sql = spec
        .retired_relid
        .map(|o| format!("{o}::oid"))
        .unwrap_or_else(|| "NULL::oid".to_string());
    let retired_name_sql = spec
        .retired_table_name
        .map(|n| format!("'{n}'"))
        .unwrap_or_else(|| "NULL::text".to_string());

    let build_id: i64 = db
        .query_scalar(&format!(
            "INSERT INTO pgtrickle.pgt_shadow_builds (
                 pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
                 owner_lock_key, live_relid, shadow_relid, shadow_table_name,
                 diff_relid, diff_table_name, retired_relid, retired_table_name,
                 start_contract_gen, storage_fingerprint, frozen_sources, pin_frontier
             ) VALUES (
                 {}, '{}', '{}', 1, '{}', 'MANUAL_FULL',
                 1, {}::oid, {shadow_oid_sql}, '{}',
                 {diff_oid_sql}, {diff_name_sql}, {retired_oid_sql}, {retired_name_sql},
                 1, '\\x01'::bytea, '{}'::jsonb, {pin_sql}
             )
             RETURNING build_id",
            spec.pgt_id,
            spec.schema,
            spec.name,
            spec.state,
            spec.live_relid,
            spec.shadow_table_name,
            spec.frozen_sources_json,
        ))
        .await;

    let key = owner_lock_key_for(build_id);
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_shadow_builds SET owner_lock_key = {key} WHERE build_id = {build_id}"
    ))
    .await;
    build_id
}

#[tokio::test]
async fn test_shadow_lifecycle_schema_privileges_and_gucs() {
    let db = E2eDb::new().await.with_extension().await;

    // 1. Catalog table, partial indexes, non-cascading FK, and config_dump filter.
    let table_exists: bool = db
        .query_scalar("SELECT pg_catalog.to_regclass('pgtrickle.pgt_shadow_builds') IS NOT NULL")
        .await;
    assert!(table_exists, "pgtrickle.pgt_shadow_builds must exist");

    let has_cascading_fk: bool = db
        .query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_constraint
                  WHERE conrelid = 'pgtrickle.pgt_shadow_builds'::regclass
                    AND contype = 'f'
             )",
        )
        .await;
    assert!(
        !has_cascading_fk,
        "pgt_shadow_builds must not use ON DELETE CASCADE FK to pgt_stream_tables"
    );

    let has_one_active_idx: bool = db
        .query_scalar(
            "SELECT pg_catalog.to_regclass('pgtrickle.pgt_shadow_builds_one_active_per_st_idx') IS NOT NULL",
        )
        .await;
    let has_active_pins_idx: bool = db
        .query_scalar(
            "SELECT pg_catalog.to_regclass('pgtrickle.pgt_shadow_builds_active_pins_idx') IS NOT NULL",
        )
        .await;
    assert!(has_one_active_idx && has_active_pins_idx);

    let config_dump_excluded: bool = db
        .query_scalar(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pg_catalog.pg_extension e,
                        LATERAL unnest(e.extconfig, e.extcondition) AS t(tbl, cond)
                  WHERE e.extname = 'pg_trickle'
                    AND t.tbl = 'pgtrickle.pgt_shadow_builds'::regclass
                    AND t.cond = 'WHERE false'
             )",
        )
        .await;
    assert!(
        config_dump_excluded,
        "pgt_shadow_builds must be excluded from pg_dump via WHERE false"
    );

    // 2. Privilege boundaries on pgt_shadow_builds and cancel_shadow_refresh(text).
    let public_table_privs: i64 = db
        .query_scalar(
            "SELECT count(*)
               FROM information_schema.role_table_grants
              WHERE table_schema = 'pgtrickle'
                AND table_name = 'pgt_shadow_builds'
                AND grantee = 'PUBLIC'",
        )
        .await;
    assert_eq!(public_table_privs, 0);

    let public_cancel_exec: bool = db
        .query_scalar(
            "SELECT has_function_privilege('public', 'pgtrickle.cancel_shadow_refresh(text)', 'EXECUTE')",
        )
        .await;
    assert!(
        !public_cancel_exec,
        "PUBLIC must not execute cancel_shadow_refresh"
    );

    let operator_cancel_exec: bool = db
        .query_scalar(
            "SELECT has_function_privilege('pgtrickle_operator', 'pgtrickle.cancel_shadow_refresh(text)', 'EXECUTE')",
        )
        .await;
    assert!(
        operator_cancel_exec,
        "pgtrickle_operator must be able to execute cancel_shadow_refresh"
    );

    // 3. All 16 §6.5 operational GUCs and catalog defaults.
    let expected_gucs = [
        ("pg_trickle.full_refresh_strategy", "locked"),
        ("pg_trickle.shadow_full_fallback", "defer"),
        ("pg_trickle.shadow_full_min_bytes", "67108864"),
        ("pg_trickle.shadow_snapshot_lock_wait_ms", "25"),
        ("pg_trickle.shadow_snapshot_deadline_ms", "5000"),
        ("pg_trickle.shadow_cutover_lock_wait_ms", "25"),
        ("pg_trickle.shadow_cutover_deadline_ms", "10000"),
        ("pg_trickle.shadow_max_catchup_rounds", "10"),
        ("pg_trickle.shadow_max_no_progress_rounds", "3"),
        ("pg_trickle.shadow_catchup_cutover_rows", "10000"),
        ("pg_trickle.shadow_max_build_duration_s", "1800"),
        ("pg_trickle.shadow_min_disk_headroom_factor", "2.5"),
        ("pg_trickle.shadow_max_concurrent_builds", "1"),
        ("pg_trickle.shadow_max_pending_retirements", "1"),
        ("pg_trickle.shadow_max_diff_rows", "5000000"),
    ];
    for (name, expected_default) in expected_gucs {
        let actual = db.show_setting(name).await;
        assert_eq!(actual, expected_default, "unexpected default for {name}");
    }
    let max_pin_bytes: f64 = db
        .query_scalar(
            "SELECT pg_catalog.current_setting('pg_trickle.shadow_max_pin_buffer_bytes')::float8",
        )
        .await;
    // PostgreSQL formats GUC double values via %.6g (2.14748e+09).
    assert!(
        (max_pin_bytes - 2_147_483_648.0).abs() <= 10_000.0,
        "unexpected shadow_max_pin_buffer_bytes default: {max_pin_bytes}"
    );
}

#[tokio::test]
async fn test_shadow_lifecycle_pin_blocks_sibling_gc_and_compaction() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE public.pin_src (id int PRIMARY KEY, val text)")
        .await;
    db.execute("INSERT INTO public.pin_src VALUES (1, 'v1')")
        .await;

    db.create_st(
        "st_pin_sibling",
        "SELECT id, val FROM public.pin_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "st_pin_target",
        "SELECT id, val FROM public.pin_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("st_pin_sibling").await;
    db.refresh_st("st_pin_target").await;

    let src_oid: i64 = db
        .query_scalar("SELECT 'public.pin_src'::regclass::oid::bigint")
        .await;
    let target_pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_pin_target'",
        )
        .await;
    let target_relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id = (
                 SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_pin_target'
             )",
        )
        .await as u32;

    // Advance sibling and target to a known baseline LSN (LSN1).
    db.execute("INSERT INTO public.pin_src VALUES (2, 'v2')")
        .await;
    db.refresh_st("st_pin_sibling").await;
    db.refresh_st("st_pin_target").await;
    let lsn1: String = db
        .query_scalar(&format!(
            "SELECT frontier->'sources'->'{src_oid}'->>'lsn'
               FROM pgtrickle.pgt_stream_tables
              WHERE pgt_id = {target_pgt_id}"
        ))
        .await;

    // Produce new changes above LSN1 and establish a SNAPSHOT_FENCING pin (NULL pin_frontier).
    db.execute("INSERT INTO public.pin_src VALUES (3, 'v3'), (4, 'v4')")
        .await;
    db.execute("DELETE FROM public.pin_src WHERE id = 3").await;

    let frozen_json = format!(r#"[{{"source_oid": {src_oid}, "relkind": "r"}}]"#);
    let shadow_name = format!("__pgt_shadow_{target_pgt_id}_1");
    let build_id = insert_shadow_build_row(
        &db,
        ShadowBuildInsert {
            pgt_id: target_pgt_id,
            schema: "public",
            name: "st_pin_target",
            live_relid: target_relid,
            state: "SNAPSHOT_FENCING",
            shadow_relid: None,
            shadow_table_name: &shadow_name,
            diff_relid: None,
            diff_table_name: None,
            retired_relid: None,
            retired_table_name: None,
            frozen_sources_json: &frozen_json,
            pin_frontier_json: None,
        },
    )
    .await;

    // Even with compaction threshold lowered to 1 row, both GC and compaction
    // must fail-closed during SNAPSHOT_FENCING (retaining all buffered rows).
    let buf_name = db.change_buffer_table(src_oid).await;
    let count_before: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {buf_name}"))
        .await;
    assert!(count_before >= 3, "expected >= 3 buffered change rows");

    db.execute_seq(&[
        "SET pg_trickle.compact_threshold = 1",
        "SELECT pgtrickle.refresh_stream_table('st_pin_sibling')",
        "SELECT pgtrickle.refresh_stream_table('st_pin_target')",
        "RESET pg_trickle.compact_threshold",
    ])
    .await;

    let count_during_fence: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {buf_name}"))
        .await;
    assert_eq!(
        count_during_fence, count_before,
        "SNAPSHOT_FENCING must preserve all change buffer rows even after both STs refresh"
    );

    // Move build to BUILDING with pin_frontier anchored at LSN1, then insert row 5 (LSN2 > LSN1)
    // and refresh both STs past LSN2. Rows at LSN > LSN1 must remain pinned and un-compacted.
    let pin_json = format!(r#"{{"sources": {{"{src_oid}": {{"lsn": "{lsn1}"}}}}}}"#);
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_shadow_builds
            SET state = 'BUILDING',
                pin_frontier = '{pin_json}'::jsonb
          WHERE build_id = {build_id}"
    ))
    .await;

    db.execute("INSERT INTO public.pin_src VALUES (5, 'v5'), (6, 'v6')")
        .await;
    db.execute("DELETE FROM public.pin_src WHERE id = 5").await;
    db.execute_seq(&[
        "SET pg_trickle.compact_threshold = 1",
        "SELECT pgtrickle.refresh_stream_table('st_pin_sibling')",
        "SELECT pgtrickle.refresh_stream_table('st_pin_target')",
        "RESET pg_trickle.compact_threshold",
    ])
    .await;

    let pinned_rows_remaining: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buf_name} WHERE lsn > '{lsn1}'::pg_lsn"
        ))
        .await;
    assert!(
        pinned_rows_remaining >= 3,
        "rows above pin_frontier must not be GC'd or compacted while BUILDING pin is active (got {pinned_rows_remaining})"
    );

    // Clear pin into COMPLETED and verify sibling refresh now drains the backlog.
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_shadow_builds
            SET state = 'COMPLETED', pin_frontier = NULL, completed_at = now()
          WHERE build_id = {build_id}"
    ))
    .await;
    db.refresh_st("st_pin_sibling").await;

    let remaining_after_release: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buf_name} WHERE action IN ('I', 'D', 'T')"
        ))
        .await;
    assert_eq!(
        remaining_after_release, 0,
        "once shadow build completes, subsequent GC must drain previously pinned rows"
    );
}

#[tokio::test]
async fn test_shadow_lifecycle_pin_blocks_skip_changes_and_upstream_st_buffer() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    setup_fast_scheduler(&db).await;

    db.execute("CREATE TABLE public.fuse_pin_src (id int PRIMARY KEY, val text)")
        .await;
    db.execute("INSERT INTO public.fuse_pin_src SELECT g, 'r' || g FROM generate_series(1, 5) g")
        .await;

    db.create_st(
        "st_up_pin",
        "SELECT id, val FROM public.fuse_pin_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "st_down_pin",
        "SELECT id, val FROM public.st_up_pin",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("st_up_pin").await;
    db.refresh_st("st_down_pin").await;

    let up_pgt_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_up_pin'")
        .await;
    let up_relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_up_pin'",
        )
        .await as u32;
    let down_pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_down_pin'",
        )
        .await;
    let down_relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_down_pin'",
        )
        .await as u32;

    // 1. Upstream ST change buffer (changes_pgt_<up_pgt_id>) pin protection.
    let up_frontier_key = pg_trickle::version::FrontierSourceKey::StreamTable(up_pgt_id).encoded();
    let up_lsn1: String = sqlx::query_scalar(
        "SELECT frontier->'sources'->$1::text->>'lsn'
           FROM pgtrickle.pgt_stream_tables
          WHERE pgt_id = $2",
    )
    .bind(&up_frontier_key)
    .bind(down_pgt_id)
    .fetch_one(&db.pool)
    .await
    .expect("lookup upstream stream frontier with typed key");
    let st_frozen = format!(r#"[{{"source_oid": {up_relid}, "relkind": "r"}}]"#);
    let st_pin = format!(r#"{{"sources": {{"{up_frontier_key}": {{"lsn": "{up_lsn1}"}}}}}}"#);
    let down_shadow_name = format!("__pgt_shadow_{down_pgt_id}_1");
    let st_build_id = insert_shadow_build_row(
        &db,
        ShadowBuildInsert {
            pgt_id: down_pgt_id,
            schema: "public",
            name: "st_down_pin",
            live_relid: down_relid,
            state: "BUILDING",
            shadow_relid: None,
            shadow_table_name: &down_shadow_name,
            diff_relid: None,
            diff_table_name: None,
            retired_relid: None,
            retired_table_name: None,
            frozen_sources_json: &st_frozen,
            pin_frontier_json: Some(&st_pin),
        },
    )
    .await;

    db.execute("INSERT INTO public.fuse_pin_src VALUES (6, 'r6'), (7, 'r7')")
        .await;
    db.refresh_st("st_up_pin").await;
    db.refresh_st("st_down_pin").await;

    let st_buf_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.changes_pgt_{up_pgt_id}"
        ))
        .await;
    assert!(
        st_buf_rows > 0,
        "upstream ST change buffer rows above pin_frontier must stay pinned"
    );

    db.execute(&format!(
        "UPDATE pgtrickle.pgt_shadow_builds
            SET state = 'COMPLETED', pin_frontier = NULL, completed_at = now()
          WHERE build_id = {st_build_id}"
    ))
    .await;

    // 2. reset_fuse(..., 'skip_changes') acquires (RETENTION_LOCK_NS, src_oid) in
    //    blocking wait mode and fails closed while a shadow pin holds fuse_pin_src.
    db.execute(
        "SELECT pgtrickle.alter_stream_table('st_up_pin', fuse => 'on', fuse_ceiling => 10, schedule => '1s')",
    )
    .await;
    db.execute(
        "INSERT INTO public.fuse_pin_src SELECT g, 'spike-' || g FROM generate_series(10, 50) g",
    )
    .await;

    let blown = db
        .wait_for_condition(
            "st_up_pin fuse blows",
            "SELECT fuse_state = 'blown' FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_up_pin'",
            Duration::from_secs(30),
            Duration::from_millis(200),
        )
        .await;
    assert!(blown, "st_up_pin fuse must blow");

    let src_oid: u32 = db
        .query_scalar::<i64>("SELECT 'public.fuse_pin_src'::regclass::oid::bigint")
        .await as u32;
    let src_oid_i32 = src_oid as i32;
    let src_frozen = format!(r#"[{{"source_oid": {src_oid}, "relkind": "r"}}]"#);

    // Race window: Session A holds the unified retention lock while Session B
    // runs reset_fuse('st_up_pin', 'skip_changes'). Session B blocks behind
    // Session A in pg_locks, then reads Session A's newly committed pin and
    // refuses to truncate/drain the change buffer.
    let mut sess_a = db.pool.acquire().await.expect("acquire session A");
    sqlx::query("BEGIN").execute(&mut *sess_a).await.unwrap();
    let sess_a_pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(&mut *sess_a)
        .await
        .unwrap();
    sqlx::query("SELECT pg_catalog.pg_advisory_xact_lock($1, $2)")
        .bind(RETENTION_LOCK_NS)
        .bind(src_oid_i32)
        .execute(&mut *sess_a)
        .await
        .unwrap();

    let pool_b = db.pool.clone();
    let sess_b = tokio::spawn(async move {
        sqlx::query("SELECT pgtrickle.reset_fuse('st_up_pin', 'skip_changes')")
            .execute(&pool_b)
            .await
    });

    let wait_cond = format!(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_locks l
              WHERE l.locktype = 'advisory'
                AND l.classid = {RETENTION_LOCK_NS}
                AND l.objid = {src_oid_i32}
                AND NOT l.granted
                AND {sess_a_pid} = ANY(pg_catalog.pg_blocking_pids(l.pid))
         )"
    );
    let saw_wait = db
        .wait_for_condition(
            "reset_fuse('skip_changes') waits on unified retention advisory lock",
            &wait_cond,
            Duration::from_secs(15),
            Duration::from_millis(25),
        )
        .await;
    assert!(
        saw_wait,
        "reset_fuse('skip_changes') must serialize on (RETENTION_LOCK_NS, source_oid)"
    );

    let fuse_shadow_name = format!("__pgt_shadow_{up_pgt_id}_2");
    let fuse_build_id: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "INSERT INTO pgtrickle.pgt_shadow_builds (
             pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
             owner_lock_key, live_relid, shadow_table_name, start_contract_gen,
             storage_fingerprint, frozen_sources
         ) VALUES (
             {up_pgt_id}, 'public', 'st_up_pin', 1, 'BUILDING', 'MANUAL_FULL',
             1, {up_relid}::oid, '{fuse_shadow_name}', 1, '\\x01'::bytea, '{src_frozen}'::jsonb
         )
         RETURNING build_id"
    )))
    .fetch_one(&mut *sess_a)
    .await
    .unwrap();
    sqlx::query("COMMIT").execute(&mut *sess_a).await.unwrap();

    let skip_err = tokio::time::timeout(Duration::from_secs(15), sess_b)
        .await
        .expect("session B reset_fuse did not unblock")
        .unwrap()
        .expect_err("skip_changes must refuse after seeing committed shadow pin");
    let err_msg = skip_err.to_string();
    assert!(
        err_msg.contains("shadow"),
        "expected shadow pin error from reset_fuse('skip_changes'), got: {err_msg}"
    );

    db.execute(&format!(
        "UPDATE pgtrickle.pgt_shadow_builds
            SET state = 'ABORTED', completed_at = now()
          WHERE build_id = {fuse_build_id}"
    ))
    .await;
    db.execute("SELECT pgtrickle.reset_fuse('st_up_pin', 'skip_changes')")
        .await;
    let armed: String = db
        .query_scalar(
            "SELECT fuse_state FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_up_pin'",
        )
        .await;
    assert_eq!(armed, "armed");
}

#[tokio::test]
async fn test_shadow_lifecycle_pin_blocks_partitioned_buffer_gc() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE public.part_pin_src (id int PRIMARY KEY, val text)")
        .await;
    db.execute("INSERT INTO public.part_pin_src VALUES (1, 'v1')")
        .await;

    db.execute_seq(&[
        "SET pg_trickle.buffer_partitioning = 'on'",
        "SELECT pgtrickle.create_stream_table('st_part_pin', \
         'SELECT id, val FROM public.part_pin_src', '1h', 'DIFFERENTIAL')",
    ])
    .await;
    db.refresh_st("st_part_pin").await;

    let src_oid: i64 = db
        .query_scalar("SELECT 'public.part_pin_src'::regclass::oid::bigint")
        .await;
    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_part_pin'",
        )
        .await;
    let relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_part_pin'",
        )
        .await as u32;

    let lsn1: String = db
        .query_scalar(&format!(
            "SELECT frontier->'sources'->'{src_oid}'->>'lsn'
               FROM pgtrickle.pgt_stream_tables
              WHERE pgt_id = {pgt_id}"
        ))
        .await;

    let frozen_json = format!(r#"[{{"source_oid": {src_oid}, "relkind": "r"}}]"#);
    let pin_json = format!(r#"{{"sources": {{"{src_oid}": {{"lsn": "{lsn1}"}}}}}}"#);
    let part_shadow_name = format!("__pgt_shadow_{pgt_id}_part");
    let build_id = insert_shadow_build_row(
        &db,
        ShadowBuildInsert {
            pgt_id,
            schema: "public",
            name: "st_part_pin",
            live_relid: relid,
            state: "BUILDING",
            shadow_relid: None,
            shadow_table_name: &part_shadow_name,
            diff_relid: None,
            diff_table_name: None,
            retired_relid: None,
            retired_table_name: None,
            frozen_sources_json: &frozen_json,
            pin_frontier_json: Some(&pin_json),
        },
    )
    .await;

    // Insert changes strictly above LSN1 and create a child partition containing
    // high-change-id rows; refresh must preserve changes above pin_frontier.
    db.execute("INSERT INTO public.part_pin_src VALUES (2, 'v2'), (3, 'v3')")
        .await;
    db.refresh_st("st_part_pin").await;

    let buf_table = db.change_buffer_table(src_oid).await;
    let retained: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buf_table}
              WHERE action IN ('I', 'D', 'T')
                AND lsn > '{lsn1}'::pg_lsn"
        ))
        .await;
    assert!(
        retained >= 2,
        "partitioned buffer cleanup/detach must preserve changes above pin_frontier (got {retained})"
    );

    db.execute(&format!(
        "UPDATE pgtrickle.pgt_shadow_builds
            SET state = 'COMPLETED', pin_frontier = NULL, completed_at = now()
          WHERE build_id = {build_id}"
    ))
    .await;
    db.refresh_st("st_part_pin").await;

    let remaining: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buf_table} WHERE action IN ('I', 'D', 'T')"
        ))
        .await;
    assert_eq!(
        remaining, 0,
        "after pin release, partitioned buffer cleanup must drain consumed rows"
    );
}

#[tokio::test]
async fn test_shadow_lifecycle_retention_lock_serialization_blocks_concurrent_gc() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE public.lock_src (id int PRIMARY KEY, val text)")
        .await;
    db.execute("INSERT INTO public.lock_src VALUES (1, 'one')")
        .await;
    db.create_st(
        "st_lock_test",
        "SELECT id, val FROM public.lock_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("st_lock_test").await;

    let src_oid: i64 = db
        .query_scalar("SELECT 'public.lock_src'::regclass::oid::bigint")
        .await;
    let src_oid_i32 = src_oid as i32;
    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_lock_test'",
        )
        .await;
    let relid: i64 = db
        .query_scalar("SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_lock_test'")
        .await;

    db.execute("INSERT INTO public.lock_src VALUES (2, 'two')")
        .await;

    // Session A acquires unified retention lock (RETENTION_LOCK_NS, src_oid) in a txn.
    // Because GC paths use non-blocking pg_try_advisory_xact_lock on this same key,
    // concurrent refresh skips destructive cleanup cleanly instead of blocking or
    // racing ahead of Session A's pin commit.
    let mut sess_a = db.pool.acquire().await.expect("acquire session A");
    sqlx::query("BEGIN").execute(&mut *sess_a).await.unwrap();
    sqlx::query("SELECT pg_catalog.pg_advisory_xact_lock($1, $2)")
        .bind(RETENTION_LOCK_NS)
        .bind(src_oid_i32)
        .execute(&mut *sess_a)
        .await
        .unwrap();

    let buf_name = db.change_buffer_table(src_oid).await;

    // Session B refreshes st_lock_test while Session A holds (RETENTION_LOCK_NS, src_oid).
    // GC must skip cleanly without blocking and without deleting row 2's change row.
    db.refresh_st("st_lock_test").await;
    let rows_while_locked: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {buf_name}"))
        .await;
    assert!(
        rows_while_locked >= 1,
        "GC must skip rather than delete while retention lock is contended"
    );

    // While holding the lock, Session A registers an active SNAPSHOT_FENCING pin and commits.
    let frozen_json = format!(r#"[{{"source_oid": {src_oid}, "relkind": "r"}}]"#);
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO pgtrickle.pgt_shadow_builds (
             pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
             owner_lock_key, live_relid, shadow_table_name, start_contract_gen,
             storage_fingerprint, frozen_sources
         ) VALUES (
             {pgt_id}, 'public', 'st_lock_test', 1, 'SNAPSHOT_FENCING', 'MANUAL_FULL',
             1, {relid}::oid, '__pgt_shadow_{pgt_id}_9', 1, '\\x01'::bytea, '{frozen_json}'::jsonb
         )"
    )))
    .execute(&mut *sess_a)
    .await
    .unwrap();
    sqlx::query("COMMIT").execute(&mut *sess_a).await.unwrap();

    // Subsequent refresh now acquires the retention lock, sees Session A's committed pin,
    // and keeps preserving row 2's change record!
    db.refresh_st("st_lock_test").await;
    let buf_rows: i64 = db
        .query_scalar(&format!("SELECT count(*) FROM {buf_name}"))
        .await;
    assert!(
        buf_rows >= 1,
        "GC after pin commit must observe SNAPSHOT_FENCING pin and preserve buffered change rows"
    );
}

#[tokio::test]
async fn test_shadow_lifecycle_drop_st_survives_and_reaper_cleans_abandoned_and_respects_lock() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    setup_fast_scheduler(&db).await;

    db.execute("CREATE TABLE public.reap_src (id int PRIMARY KEY, val text)")
        .await;
    db.execute("INSERT INTO public.reap_src VALUES (1, 'a')")
        .await;
    db.create_st(
        "st_reap_test",
        "SELECT id, val FROM public.reap_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "st_live_owner",
        "SELECT id, val FROM public.reap_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("st_reap_test").await;
    db.refresh_st("st_live_owner").await;

    let reap_pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_reap_test'",
        )
        .await;
    let reap_relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_reap_test'",
        )
        .await as u32;
    let live_pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_live_owner'",
        )
        .await;
    let live_relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_live_owner'",
        )
        .await as u32;

    // 1. A live owner lock protects a build; after release the reaper must
    // distinguish an abandoned build from an explicitly cancelled one.
    for cancelled in [false, true] {
        let generation: i64 = if cancelled { 11 } else { 10 };
        let live_shadow_name = format!("__pgt_shadow_{live_pgt_id}_{generation}");
        db.execute(&format!("CREATE TABLE public.{live_shadow_name} (id int)"))
            .await;
        let live_shadow_oid: i64 = db
            .query_scalar(&format!(
                "SELECT 'public.{live_shadow_name}'::regclass::oid::bigint"
            ))
            .await;

        // Reserve the build identity and acquire the owner session lock before
        // publishing the inventory row, so the reaper cannot race fixture setup.
        let mut owner_conn = db.pool.acquire().await.expect("acquire owner connection");
        let live_build_id: i64 = sqlx::query_scalar(
            "SELECT nextval(pg_get_serial_sequence('pgtrickle.pgt_shadow_builds', 'build_id'))",
        )
        .fetch_one(&mut *owner_conn)
        .await
        .unwrap();
        let live_owner_key = owner_lock_key_for(live_build_id);
        let acquired: bool =
            sqlx::query_scalar("SELECT pg_catalog.pg_try_advisory_lock($1::bigint)")
                .bind(live_owner_key)
                .fetch_one(&mut *owner_conn)
                .await
                .unwrap();
        assert!(acquired, "owner session lock must be acquired");
        sqlx::query(
            "INSERT INTO pgtrickle.pgt_shadow_builds (
                 build_id, pgt_id, pgt_schema, pgt_name, generation, state,
                 trigger_kind, owner_lock_key, live_relid, shadow_relid,
                 shadow_table_name, start_contract_gen, storage_fingerprint,
                 frozen_sources
             ) VALUES (
                 $1, $2, 'public', 'st_live_owner', $3, 'BUILDING',
                 'MANUAL_FULL', $4, $5::bigint::oid, $6::bigint::oid,
                 $7, 1, decode('01', 'hex'), '[]'::jsonb
             )",
        )
        .bind(live_build_id)
        .bind(live_pgt_id)
        .bind(generation)
        .bind(live_owner_key)
        .bind(i64::from(live_relid))
        .bind(live_shadow_oid)
        .bind(&live_shadow_name)
        .execute(&mut *owner_conn)
        .await
        .unwrap();

        // Wait past a reaper tick; a live owner must not be reaped.
        tokio::time::sleep(Duration::from_secs(6)).await;
        let live_state: String = db
            .query_scalar(&format!(
                "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = {live_build_id}"
            ))
            .await;
        assert_eq!(
            live_state, "BUILDING",
            "periodic reaper must respect the worker's owner lock"
        );

        if cancelled {
            let accepted: bool = db
                .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.st_live_owner')")
                .await;
            assert!(
                accepted,
                "public cancel API must accept a pre-cutover build"
            );
            let (state, code, detail): (String, Option<String>, Option<String>) = sqlx::query_as(
                "SELECT state, error_code, error_detail
                       FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
            )
            .bind(live_build_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(state, "ABORTING");
            assert_eq!(code.as_deref(), Some("SHADOW_CANCELLED"));
            assert_eq!(
                detail.as_deref(),
                Some("Cancelled by cancel_shadow_refresh()")
            );
        }

        // Simulate owner exit by releasing its lock. The real periodic reaper
        // must drop the private relation and finalize the recorded outcome.
        let unlocked: bool = sqlx::query_scalar("SELECT pg_catalog.pg_advisory_unlock($1::bigint)")
            .bind(live_owner_key)
            .fetch_one(&mut *owner_conn)
            .await
            .unwrap();
        assert!(unlocked);
        drop(owner_conn);

        assert!(
            db.wait_for_condition(
                "reaper cleans newly unheld shadow build",
                &format!(
                    "SELECT state = 'ABORTED' FROM pgtrickle.pgt_shadow_builds WHERE build_id = {live_build_id}"
                ),
                Duration::from_secs(20),
                Duration::from_millis(250),
            )
            .await,
            "periodic reaper must finalize abandoned/cancelled build"
        );
        let (code, detail): (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT error_code, error_detail
               FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
        )
        .bind(live_build_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        if cancelled {
            assert_eq!(code.as_deref(), Some("SHADOW_CANCELLED"));
            assert_eq!(
                detail.as_deref(),
                Some("Cancelled by cancel_shadow_refresh()")
            );
        } else {
            assert_eq!(code.as_deref(), Some("SHADOW_WORKER_CRASHED"));
        }
        let shadow_exists: bool = db
            .query_scalar(&format!(
                "SELECT pg_catalog.to_regclass('public.{live_shadow_name}') IS NOT NULL"
            ))
            .await;
        assert!(!shadow_exists, "reaper must drop orphaned shadow table");
    }

    // 2. Non-cascading drop survival + RETIRED_PENDING_DROP AccessShareLock deferral.
    let retired_name = format!("__pgt_retired_{reap_pgt_id}_1");
    let diff_name = format!("__pgt_shadow_diff_{reap_pgt_id}_1");
    db.execute(&format!("CREATE TABLE public.{retired_name} (id int)"))
        .await;
    db.execute(&format!(
        "CREATE TABLE pgtrickle_changes.{diff_name} (id int)"
    ))
    .await;
    let retired_oid = db
        .query_scalar::<i64>(&format!(
            "SELECT 'public.{retired_name}'::regclass::oid::bigint"
        ))
        .await as u32;
    let diff_oid = db
        .query_scalar::<i64>(&format!(
            "SELECT 'pgtrickle_changes.{diff_name}'::regclass::oid::bigint"
        ))
        .await as u32;

    let reap_shadow_name = format!("__pgt_shadow_{reap_pgt_id}_1");
    let retired_build_id = insert_shadow_build_row(
        &db,
        ShadowBuildInsert {
            pgt_id: reap_pgt_id,
            schema: "public",
            name: "st_reap_test",
            live_relid: reap_relid,
            state: "RETIRED_PENDING_DROP",
            shadow_relid: None,
            shadow_table_name: &reap_shadow_name,
            diff_relid: Some(diff_oid),
            diff_table_name: Some(&diff_name),
            retired_relid: Some(retired_oid),
            retired_table_name: Some(&retired_name),
            frozen_sources_json: "[]",
            pin_frontier_json: None,
        },
    )
    .await;

    // Hold AccessShareLock on the retired table BEFORE dropping the stream table!
    let mut reader_conn = db.pool.acquire().await.expect("acquire reader connection");
    sqlx::query("BEGIN")
        .execute(&mut *reader_conn)
        .await
        .unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "SELECT * FROM public.{retired_name}"
    )))
    .fetch_all(&mut *reader_conn)
    .await
    .unwrap();

    // Dropping the ST succeeds despite RETIRED_PENDING_DROP row (non-cascading!), leaving cleanup inventory intact.
    db.drop_st("st_reap_test").await;
    let surviving_state: String = db
        .query_scalar(&format!(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = {retired_build_id}"
        ))
        .await;
    assert_eq!(surviving_state, "RETIRED_PENDING_DROP");

    // Wait past one 5s reaper tick: AccessShareLock holder prevents drop without blocking scheduler.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let retired_still_there: bool = db
        .query_scalar(&format!(
            "SELECT pg_catalog.to_regclass('public.{retired_name}') IS NOT NULL"
        ))
        .await;
    assert!(
        retired_still_there,
        "reaper must defer dropping RETIRED_PENDING_DROP relation while AccessShareLock is held"
    );

    // Commit reader -> reaper drops retired + diff tables and transitions row to COMPLETED.
    sqlx::query("COMMIT")
        .execute(&mut *reader_conn)
        .await
        .unwrap();
    drop(reader_conn);

    let retired_completed = db
        .wait_for_condition(
            "reaper completes deferred RETIRED_PENDING_DROP cleanup",
            &format!(
                "SELECT state = 'COMPLETED' FROM pgtrickle.pgt_shadow_builds WHERE build_id = {retired_build_id}"
            ),
            Duration::from_secs(20),
            Duration::from_millis(250),
        )
        .await;
    assert!(
        retired_completed,
        "reaper should mark RETIRED_PENDING_DROP COMPLETED"
    );

    let retired_after: bool = db
        .query_scalar(&format!(
            "SELECT pg_catalog.to_regclass('public.{retired_name}') IS NOT NULL"
        ))
        .await;
    let diff_after: bool = db
        .query_scalar(&format!(
            "SELECT pg_catalog.to_regclass('pgtrickle_changes.{diff_name}') IS NOT NULL"
        ))
        .await;
    assert!(
        !retired_after && !diff_after,
        "retired and diff tables must be dropped"
    );
}

#[tokio::test]
async fn test_shadow_lifecycle_cancel_shadow_refresh_api_and_authorization() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE public.cancel_src (id int PRIMARY KEY, val text)")
        .await;
    db.execute("INSERT INTO public.cancel_src VALUES (1, 'a')")
        .await;
    db.create_st(
        "st_cancel_test",
        "SELECT id, val FROM public.cancel_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("st_cancel_test").await;

    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_cancel_test'",
        )
        .await;
    let relid: u32 = db
        .query_scalar::<i64>(
            "SELECT pgt_relid::oid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_cancel_test'",
        )
        .await as u32;

    // 1. No active build -> returns false.
    let none_active: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.st_cancel_test')")
        .await;
    assert!(!none_active);

    // 2. Non-operator cannot execute cancel_shadow_refresh; operator who is not
    //    the ST owner cannot cancel another role's ST shadow build.
    db.execute("CREATE ROLE shadow_unpriv LOGIN").await;
    let unpriv_err = db
        .try_execute_with_role(
            "SET ROLE shadow_unpriv",
            "SELECT pgtrickle.cancel_shadow_refresh('public.st_cancel_test')",
            "RESET ROLE",
        )
        .await
        .expect_err("unprivileged non-operator must be rejected");
    assert!(
        unpriv_err.to_string().contains("permission denied"),
        "expected function permission denied for non-operator, got: {unpriv_err}"
    );

    db.execute("GRANT pgtrickle_operator TO shadow_unpriv")
        .await;
    let non_owner_err = db
        .try_execute_with_role(
            "SET ROLE shadow_unpriv",
            "SELECT pgtrickle.cancel_shadow_refresh('public.st_cancel_test')",
            "RESET ROLE",
        )
        .await
        .expect_err("non-owner operator must be rejected by ownership check");
    assert!(
        non_owner_err.to_string().contains("must be owner"),
        "expected ownership error for non-owner operator, got: {non_owner_err}"
    );

    // 3. Transfer ST ownership to shadow_unpriv (with operator role):
    //    (a) When worker holds owner_lock_key, cancel marks state ABORTING.
    db.execute("ALTER TABLE public.st_cancel_test OWNER TO shadow_unpriv")
        .await;
    let cancel_shadow1 = format!("__pgt_shadow_{pgt_id}_1");
    let build_id = insert_shadow_build_row(
        &db,
        ShadowBuildInsert {
            pgt_id,
            schema: "public",
            name: "st_cancel_test",
            live_relid: relid,
            state: "BUILDING",
            shadow_relid: None,
            shadow_table_name: &cancel_shadow1,
            diff_relid: None,
            diff_table_name: None,
            retired_relid: None,
            retired_table_name: None,
            frozen_sources_json: "[]",
            pin_frontier_json: None,
        },
    )
    .await;

    let live_key = owner_lock_key_for(build_id);
    let mut lock_conn = db.pool.acquire().await.expect("acquire worker lock conn");
    let locked: bool = sqlx::query_scalar("SELECT pg_catalog.pg_try_advisory_lock($1::bigint)")
        .bind(live_key)
        .fetch_one(&mut *lock_conn)
        .await
        .unwrap();
    assert!(locked);

    let mut op_conn = db.pool.acquire().await.expect("acquire operator conn");
    let mut tx = op_conn.begin().await.unwrap();
    sqlx::query("SET LOCAL ROLE shadow_unpriv")
        .execute(&mut *tx)
        .await
        .unwrap();
    let cancelled: bool =
        sqlx::query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.st_cancel_test')")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    assert!(
        cancelled,
        "cancel_shadow_refresh should abort active BUILDING build"
    );
    tx.commit().await.unwrap();

    let state_after_cancel: String = db
        .query_scalar(&format!(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    assert_eq!(state_after_cancel, "ABORTING");

    //    (b) Releasing owner_lock_key allows cancel_shadow_refresh to synchronously
    //        complete cleanup to ABORTED.
    let unlocked: bool = sqlx::query_scalar("SELECT pg_catalog.pg_advisory_unlock($1::bigint)")
        .bind(live_key)
        .fetch_one(&mut *lock_conn)
        .await
        .unwrap();
    assert!(unlocked);
    drop(lock_conn);

    let idle_cancelled: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.st_cancel_test')")
        .await;
    assert!(idle_cancelled);
    let state_after_idle_cancel: String = db
        .query_scalar(&format!(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    assert_eq!(state_after_idle_cancel, "ABORTED");

    // 4. RETIRED_PENDING_DROP must return false (cutover already committed).
    let cancel_shadow2 = format!("__pgt_shadow_{pgt_id}_2");
    let retired_id = insert_shadow_build_row(
        &db,
        ShadowBuildInsert {
            pgt_id,
            schema: "public",
            name: "st_cancel_test",
            live_relid: relid,
            state: "RETIRED_PENDING_DROP",
            shadow_relid: None,
            shadow_table_name: &cancel_shadow2,
            diff_relid: None,
            diff_table_name: None,
            retired_relid: None,
            retired_table_name: None,
            frozen_sources_json: "[]",
            pin_frontier_json: None,
        },
    )
    .await;
    let retired_cancel: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.st_cancel_test')")
        .await;
    assert!(
        !retired_cancel,
        "RETIRED_PENDING_DROP build must not be cancelled"
    );
    let retired_state: String = db
        .query_scalar(&format!(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = {retired_id}"
        ))
        .await;
    assert_eq!(retired_state, "RETIRED_PENDING_DROP");
}
